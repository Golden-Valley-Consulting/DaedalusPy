"""
O que o config.py do pipeline declara: ``PipelineConfig``, ``Engine``, ``Source``, ``Target``, ``Window`` e
``WriteMode``.
"""

from __future__ import annotations

import inspect
import logging
import re
import sys
import traceback
from dataclasses import asdict, dataclass, field, is_dataclass
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from functools import partial
from pathlib import Path
from types import MappingProxyType
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    NoReturn,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)

import polars as pl

from daedaluspy.lib_template.config.config import ConfigError
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    DataLayerOptions,
    LocalContainer,
    SparkWriter,
    SqlWriter,
    StorageError,
    StorageNotFound,
)
from daedaluspy.lib_template.data.base.columns import (
    ContractError,
    declared_identifiers,
)
from daedaluspy.lib_template.data.base.entity import key_texts
from daedaluspy.lib_template.data.base.handlers import ParquetParts
from daedaluspy.lib_template.data.base.save_by import (
    SaveByDatetime,
    SaveByDatetimeLegacy,
    SaveByFile,
    SaveBySufix,
    SaveByTable,
)
from daedaluspy.lib_template.governance.masks import (
    REDACTED,
    MaskError,
    MaskKey,
    apply_masks,
    hide_source_names,
    shown_entity_path,
)
from daedaluspy.lib_template.tools.frames import (
    concat_frames,
    frame_attrs,
    is_frame,
    series_of,
    to_polars,
    with_attrs,
)
from daedaluspy.lib_template.tools.lineage import Lineage
from daedaluspy.lib_template.tools.logger.core import Logger
from daedaluspy.lib_template.tools.logger.redact import (
    Identifier,
    scrub_text,
    shown_path,
    verbose_log,
    verbose_text,
)
from daedaluspy.lib_template.tools.text import ServiceNames

from .errors import MissingDateReference, PipelineConfigError, PipelineError, SourceNotFound, SourceReadError

logger = logging.getLogger(__name__)


_PIPELINE_NAME = re.compile(r"^[a-z][a-z0-9]*_[a-z0-9]+(?:_[a-z0-9]+)*_(raw|clear|model)$")


_SOURCE_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


_ALLOWED_SOURCE_TIERS = {
    "raw": ("raw",),
    "clear": ("raw", "clear"),
    "model": ("clear", "model"),
}


DateLike = Union[date, datetime, str]


_ONE_MICROSECOND = timedelta(microseconds=1)


def utc_timestamp(moment: Optional[datetime] = None) -> str:
    """Horário em UTC, ISO 8601 com ``Z`` e sem fração (``2026-12-20T17:53:57Z``), como o ``generated_at`` do CLI."""
    moment = datetime.now(timezone.utc) if moment is None else moment.astimezone(timezone.utc)
    return moment.replace(microsecond=0, tzinfo=None).isoformat() + "Z"


class Engine(Enum):
    """Onde os steps rodam: ``POLARS`` (padrão), ``PANDAS``, ``SPARK`` ou ``SQL`` (no banco, só com ``SqlStep``)."""

    POLARS = "polars"
    PANDAS = "pandas"
    SPARK = "spark"
    SQL = "sql"


def _as_date(value: DateLike) -> date:
    if value is None:
        raise MissingDateReference(
            "Data de referência ausente: passe a data do run (ex.: run('2026-12-18')); nada foi executado."
        )
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value[:10])
        except ValueError as exc:
            raise PipelineError(f"Data inválida: {value!r}. Use AAAA-MM-DD.") from exc
    raise PipelineError(f"Data inválida: {value!r}. Use date, datetime ou 'AAAA-MM-DD'.")


def _as_datetime(value: DateLike) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and "T" in value:
        return datetime.fromisoformat(value)
    return datetime.combine(_as_date(value), datetime.min.time())


def _entity_at(entity: Any, date_reference: DateLike, path_sufix: Optional[str] = None) -> BaseEntity:
    """Instância da entidade para a data do run (ou para o sufixo fixo)."""
    if path_sufix is not None:
        return cast(BaseEntity, entity(path_sufix=path_sufix))
    if "date_reference" not in inspect.signature(entity).parameters:  # SaveByTable: a tabela inteira, sem data
        return cast(BaseEntity, entity())
    return cast(BaseEntity, entity(date_reference=_as_datetime(date_reference)))


class _EntityAtDate:
    """``Source`` e ``Target``: a entidade na data do run (ou no sufixo fixo), pela mesma regra."""

    entity: Any
    path_sufix: Optional[str]

    def entity_for(self, date_reference: DateLike) -> BaseEntity:
        """A entidade na data do run (``SaveBySufix``: no sufixo fixo da fonte ou do alvo)."""
        return _entity_at(self.entity, date_reference, self.path_sufix)

    _entity_for = entity_for  # nome antigo (engines.py até a 2.1.0)


class WriteMode(Enum):
    OVERWRITE = "overwrite"  # substitui o arquivo
    OVERWRITE_PARTITION = "overwrite_partition"  # substitui a partição da data do run (padrão)
    APPEND = "append"  # acrescenta à partição
    MERGE = "merge"  # casa pela primary_key: troca as linhas existentes


@dataclass(frozen=True)
class Window:
    """Janela de leitura relativa à data do run."""

    kind: str
    size: int = 1

    @classmethod
    def day(cls) -> "Window":
        """A partição da data do run."""
        return cls("day", 1)

    @classmethod
    def days(cls, n: int) -> "Window":
        """As ``n`` partições que terminam na data do run."""
        if not isinstance(n, int) or n < 1:
            raise PipelineConfigError("Window.days(n) pede n inteiro maior que zero.")
        return cls("days", n)

    @classmethod
    def latest(cls) -> "Window":
        """A partição mais recente até a data do run."""
        return cls("latest", 1)

    def dates(self, date_reference: date) -> List[date]:
        if self.kind == "latest":
            return [date_reference]
        return [date_reference - timedelta(days=offset) for offset in range(self.size - 1, -1, -1)]

    def __str__(self) -> str:
        return {"day": "day()", "days": f"days({self.size})", "latest": "latest()"}[self.kind]


def _is_entity_class(obj: Any) -> bool:
    return isinstance(obj, type) and issubclass(obj, BaseEntity)


def _located(shown: str, entity: BaseEntity, client: Any) -> str:
    """O caminho completo para mostrar: a pasta em disco no lake local; na nuvem, a partir do container."""
    if isinstance(client, LocalContainer):
        return f"{client.base.as_posix()}/{shown}"
    container = entity.storage_provider.container
    return f"{container}/{shown}" if container else shown


# Quem dá o nome fora do raw de um arquivo de origem lido inteiro: (entidade na data, caminho no raw) → nome.
SourceNamer = Callable[[BaseEntity, str], str]


def is_source_file(entity: Any) -> bool:
    """Entidade ``SaveByFile`` do raw: o nome do objeto é o nome de origem (pode ter dado pessoal)."""
    return isinstance(getattr(entity, "save_by", None), SaveByFile) and entity.data_layer is DataLayerOptions.RAW


def file_label(entity: BaseEntity, path: str, names: Optional[SourceNamer]) -> str:
    """O valor de ``_arquivo`` de um arquivo de entidade ``SaveByFile`` lido inteiro, igual em todo motor."""
    name = str(path).rsplit("/", 1)[-1]
    if is_source_file(entity):
        if names is None:
            raise PipelineError(
                f"{entity.name}: arquivo de origem do raw lido inteiro sem o nome fora do raw. Onde: Source.read "
                "chamado fora do FlowBuilder. Como corrigir: rode o pipeline (FlowBuilder.run, run_until ou o "
                "collect), que dá o nome <filename>_<timestamp> a cada arquivo pelo controle. Nada foi lido."
            )
        return names(entity, path)
    return name if entity.is_output_name(name) else REDACTED


def _read_file_with_name(
    entity: BaseEntity, name: str, client: Any, names: Optional[SourceNamer], mask_key: Optional[MaskKey]
) -> Any:
    """Lê um arquivo SaveByFile e marca cada linha com o nome fora do raw (``_arquivo``), nunca o de origem."""
    path = entity.path_by_file(name)
    label = file_label(entity, path, names)
    try:
        df = entity.read_data_by_file(name, client, mask_key)
    except StorageNotFound:
        raise  # Source._read_or_missing: "dado não encontrado em <caminho sem o nome>", sem o texto do SDK
    except Exception as exc:
        raise_read_failure(exc, entity, path, label)
    if isinstance(df, pl.DataFrame):
        df = with_attrs(df.with_columns(pl.lit(label).alias("_arquivo")), frame_attrs(df))
    return df


# O py4j põe "An error occurred while calling o123.count. :" antes do erro Java; o corte de 500
# caracteres guarda o caminho (já sem o nome de origem) que o Spark põe depois da pilha.
_PY4J_PREFIX = re.compile(r"^An error occurred while calling o\d+\.\w+\.\s*:\s*")


_MAX_READ_TEXT = 500


# Exceções que não são de leitura: o contrato (sem valor desde o AUD-44), a chave da máscara, a configuração
# da conexão (AUD-54: o texto diz a variável e a correção, nunca o arquivo) e o erro já fechado seguem como vieram.
_NOT_READ_ERRORS = (ContractError, MaskError, ConfigError, PipelineError)


def _is_io_error(exc: BaseException) -> bool:
    """Erro de storage, de SDK ou do Spark (o texto costuma trazer o caminho do arquivo)."""
    root = type(exc).__module__.split(".")[0]
    return isinstance(exc, (StorageError, OSError)) or root in ("pyspark", "py4j", "azure", "botocore", "google")


def read_failure_message(
    exc: BaseException, what: str, paths: Mapping[str, str], identifiers: Sequence[Identifier] = ()
) -> str:
    """Mensagem do erro de leitura de um arquivo de origem, sem o nome dele (AUD-45)."""
    kind = type(exc).__name__
    text = _PY4J_PREFIX.sub("", " ".join(str(exc).split()))
    hidden = hide_source_names(text, paths) if _is_io_error(exc) else None
    if hidden is not None:
        cleaned = scrub_text(hidden, identifiers)
        cut = cleaned if len(cleaned) <= _MAX_READ_TEXT else cleaned[: _MAX_READ_TEXT - 1] + "…"
        return f"{kind} ao ler {what}: {cut}"
    safe = hide_source_names(text, paths)
    shown = verbose_text(safe if safe is not None else text, identifiers)
    verbose_log.debug("%s ao ler %s: %s", kind, what, shown)
    where = _position(exc)
    return (
        f"{kind} ao ler {what}"
        + (f" ({where})" if where else "")
        + "; o texto da exceção não é guardado (pode ter o nome ou valor do arquivo de origem): rode com "
        "--verbose para vê-lo no terminal"
    )


def raise_read_failure(exc: BaseException, entity: Any, path: str, label: Optional[str] = None) -> NoReturn:
    """Relança ``exc`` como ``SourceReadError`` com o caminho sem o nome de origem; erro da lib segue como está."""
    if isinstance(exc, _NOT_READ_ERRORS):
        raise exc
    shown = shown_entity_path(entity, path)
    what = f"o arquivo de origem {shown}" + (f" (saída {label})" if label else "")
    message = read_failure_message(exc, what, {path: shown}, declared_identifiers(entity.columns()))
    raise SourceReadError(message, cause=exc) from None


# "conversion from `str` to `i64` failed in column 'x' for 1 out of 2 values: ["Ana"]": o Polars repete os valores
_POLARS_VALUES = re.compile(r"(\bout of \d+ values:)\s*\[.*", re.DOTALL)


def _code_location(exc: BaseException, step: Optional[type]) -> str:
    """``steps.py:21``: a última linha do arquivo do step no traceback (o código do usuário, nunca dado)."""
    if step is None:
        return ""
    try:
        source = inspect.getsourcefile(step)
    except TypeError:
        return ""
    frames = [f for f in traceback.extract_tb(exc.__traceback__) if source and f.filename == source]
    return f"{Path(frames[-1].filename).name}:{frames[-1].lineno}" if frames else ""


def _closed_error(
    exc: BaseException, origin: str, step: Optional[type], identifiers: Sequence[Identifier] = ()
) -> str:
    """Erro de um step que leu dado aberto de fora do lake mascarado (AUD-37."""
    where = ", ".join(part for part in (_code_location(exc, step), _position(exc)) if part)
    shown = verbose_text(str(exc), identifiers)
    verbose_log.debug("%s %s (%s): %s", type(exc).__name__, origin, where or "-", shown)
    return (
        f"{type(exc).__name__} {origin}"
        + (f" ({where})" if where else "")
        + "; o texto da exceção não é guardado (pode ter valor do dado de origem): rode com --verbose "
        "para vê-lo no terminal"
    )


def own_error(exc: BaseException) -> bool:
    """A exceção é da lib ou do pipeline base, que já escrevem a mensagem sem valor do dado?"""
    lib = BaseEntity.__module__.rpartition(".data.base.")[0]
    bases = (__name__.rpartition(".")[0], *(f"{lib}.{part}" for part in ("data.base", "config", "governance", "tools")))
    return type(exc).__module__.startswith(tuple(f"{base}." for base in bases))


def guarded_text(
    exc: BaseException, source_paths: Optional[Mapping[str, str]], identifiers: Sequence[Identifier] = ()
) -> str:
    """``Tipo."""
    text = _POLARS_VALUES.sub(r"\1 ***", f"{type(exc).__name__}: {exc}")
    if source_paths and _is_io_error(exc):
        hidden = hide_source_names(text, source_paths)
        if hidden is None:
            verbose_log.debug("%s", verbose_text(text, identifiers))
            return (
                f"{type(exc).__name__}: o texto da exceção não é guardado (tem o nome de um arquivo de "
                "origem): rode com --verbose para vê-lo no terminal"
            )
        text = hidden
    return scrub_text(text, identifiers)


def _call_with_date(func: Callable[..., Any], date_reference: date) -> Any:
    params: Mapping[str, Any]
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        params = {}
    if "date_reference" in params:
        return func(date_reference=date_reference)
    return func()


def _records_to_frame(result: Any) -> pl.DataFrame:
    if is_frame(result):
        return to_polars(result)
    if is_dataclass(result) and not isinstance(result, type):
        result = [result]
    if isinstance(result, dict):
        result = [result]
    if isinstance(result, (list, tuple)):
        rows = [asdict(item) if is_dataclass(item) and not isinstance(item, type) else item for item in result]
        if any(not isinstance(row, dict) for row in rows):
            raise PipelineError("O serviço deve devolver DataFrame, dataclasses ou dicionários.")
        names = list(dict.fromkeys(name for row in rows for name in row))
        return pl.DataFrame([series_of(name, [row.get(name) for row in rows]) for name in names])
    expected = "esperado DataFrame, dataclasses ou dicionários."
    raise PipelineError(f"O serviço devolveu {type(result).__name__}; {expected}")


def _service_of(method: Any) -> Tuple[type, str]:
    """A classe do serviço e o nome do método, a partir do método (``MeuerpService.listar_regioes``)."""
    bound = getattr(method, "__self__", None)
    function = getattr(method, "__func__", method)
    name = getattr(function, "__name__", None)
    if bound is not None and not isinstance(bound, type):
        return type(bound), str(name)
    qualname = getattr(function, "__qualname__", "")
    owner_name = qualname.rsplit(".", 1)[0] if "." in qualname else ""
    module = sys.modules.get(getattr(function, "__module__", "") or "")
    owner = getattr(module, owner_name, None) if module is not None and owner_name else None
    if not callable(method) or name is None or not isinstance(owner, type):
        raise PipelineConfigError(
            f"Source.service espera um método de uma classe de serviço da lib (ex.: MeuerpService.listar_regioes); "
            f"recebeu {method!r}."
        )
    return owner, name


def _client_label(client: Any) -> Optional[str]:
    """O tipo do cliente, para descrever a fonte sem mostrar o cliente (nem credencial)."""
    if client is None:
        return None
    return str(getattr(client, "client_label", None) or type(client).__name__)


@dataclass(frozen=True, eq=False)
class Source(_EntityAtDate):
    """Uma fonte do pipeline."""

    entity: Any = None
    client: Any = None
    window: Optional[Window] = None
    columns: Tuple[str, ...] = ()
    optional: bool = False
    path_sufix: Optional[str] = None
    kind: str = "entity"
    service_class: Any = None
    service_method: Optional[str] = None
    model: Any = None
    name: Optional[str] = field(default=None, init=False, repr=False)  # o atributo do config, dado pelo config

    def bind(self, name: str) -> None:
        """Dá o nome do atributo do config a esta fonte. Uma fonte é de um atributo só."""
        if self.name is not None and self.name != name:
            raise PipelineConfigError(
                f"A mesma fonte {self.label} está em dois atributos do config ('{self.name}' e '{name}'); "
                "crie um Source para cada atributo."
            )
        object.__setattr__(self, "name", name)

    @property
    def shown_name(self) -> str:
        """O nome para mensagens: o atributo do config, ou a entidade/serviço quando a fonte ainda não tem config."""
        return self.name or self.label

    def __post_init__(self) -> None:
        object.__setattr__(self, "columns", tuple(str(c) for c in self.columns))
        if self.kind in ("entity", "each_file"):
            if not _is_entity_class(self.entity):
                raise PipelineConfigError(f"Source espera uma classe de entidade da lib; recebeu {self.entity!r}.")
            if self.window is not None and not isinstance(self.window, Window):
                raise PipelineConfigError("Source: window deve ser Window.day(), Window.days(n) ou Window.latest().")

    @classmethod
    def service(
        cls,
        method: Any,
        client: Any = None,
        model: Any = None,
        columns: Sequence[str] = (),
    ) -> "Source":
        """Fonte que chama um método de um serviço da lib."""
        if isinstance(method, type):
            names = ServiceNames.of_service_class(method)
            raise PipelineConfigError(
                f"Source.service espera o método do serviço, não a classe: "
                f"Source.service({method.__name__}.<método>, client=<serviço recebido no config>, "
                f"model={names.model_class})."
            )
        if isinstance(method, str):
            raise PipelineConfigError(
                "Source.service espera o método do serviço, não o nome dele: "
                "Source.service(<Serviço>.<método>, client=<serviço recebido no config>, "
                "model=<Modelo do serviço>)."
            )
        service_class, method_name = _service_of(method)
        if client is None and getattr(method, "__self__", None) is not None:
            client = method.__self__
        names = ServiceNames.of_service_class(service_class)  # a mesma regra de nomes do create-service
        if model is None:
            package, _, module = service_class.__module__.rpartition(".")
            where = (
                f" (o create-service gera {names.model_class} em {package}.{names.models_module})"
                if package and module == names.service_module
                else ""
            )
            raise PipelineConfigError(
                f"Source.service({service_class.__name__}.{method_name}) sem model. Onde: config do pipeline. "
                f"Como corrigir: passe model=<dataclass do modelo do serviço>, ex.: "
                f"Source.service({service_class.__name__}.{method_name}, client=..., "
                f"model={names.model_class}){where}. "
                "Sem o contrato a lib não sabe o que é pessoal, então a fonte não é lida aberta: "
                "nada foi executado."
            )
        if not is_dataclass(model):
            raise PipelineConfigError("Source.service: model deve ser a dataclass do modelo do serviço.")
        return cls(
            entity=None,
            client=client,
            kind="service",
            service_class=service_class,
            service_method=method_name,
            model=model,
            columns=tuple(columns),
        )

    @classmethod
    def each_file(
        cls,
        entity: Any,
        client: Any = None,
        window: Optional[Window] = None,
        columns: Sequence[str] = (),
    ) -> "Source":
        """Os arquivos de uma entidade ``SaveByFile``."""
        return cls(entity=entity, client=client, window=window, columns=tuple(columns), kind="each_file")

    # --- descrição ----------------------------------------------------------
    @property
    def label(self) -> str:
        if self.kind == "service":
            return f"{self.service_class.__name__}.{self.service_method}"
        return str(self.entity.__name__)

    def describe(self) -> Dict[str, Any]:
        info: Dict[str, Any] = {
            "kind": self.kind,
            "label": self.label,
            "client": _client_label(self.client),
            "columns": list(self.columns),
            "optional": self.optional,
        }
        if self.kind == "service":
            info.update(
                service=self.service_class.__name__,
                service_module=self.service_class.__module__,
                method=self.service_method,
                model=None if self.model is None else self.model.__name__,
            )
        else:
            sample = self.entity.sample()
            info.update(
                entity=self.entity.__name__,
                entity_module=self.entity.__module__,
                tier=sample.tier,
                window=None if self.window is None else str(self.window),
                path_sufix=self.path_sufix,
            )
        return info

    # --- leitura -------------------------------------------------------------
    def _select(self, df: pl.DataFrame) -> pl.DataFrame:
        if not self.columns:
            return df
        missing = [c for c in self.columns if c not in df.columns]
        if missing:
            raise PipelineError(f"Fonte {self.label}: colunas pedidas não existem no dado: {', '.join(missing)}.")
        return with_attrs(df.select(self.columns), frame_attrs(df))  # type: ignore[no-any-return]

    def _empty(self) -> pl.DataFrame:
        names = list(self.columns) or (self.entity.column_names() if self.entity is not None else [])
        types = self.entity.sample().schema() if self.entity is not None else {}
        return pl.DataFrame(schema={name: types.get(name, pl.String) for name in names})

    def read(
        self, date_reference: date, client: Any, mask_key: Optional[MaskKey], names: Optional[SourceNamer] = None
    ) -> pl.DataFrame:
        """Lê a fonte para a data do run pela entidade ou pelo serviço da lib, com a chave da máscara."""
        if self.kind == "service":
            if self.service_method is None:
                raise PipelineConfigError(f"Fonte {self.label}: Source.service sem método.")
            method = getattr(client, self.service_method)
            frame = _records_to_frame(_call_with_date(method, date_reference))
            frame = apply_masks(frame, self.model, mask_key)  # pessoal mascarado; campo fora do model sai ***
            return self._select(frame)
        frames = self._read_entity(date_reference, client, mask_key, names)
        if not frames:
            return self._empty()
        return self._select(concat_frames(frames))

    def _read_entity(
        self, date_reference: date, client: Any, mask_key: Optional[MaskKey], names: Optional[SourceNamer] = None
    ) -> List[pl.DataFrame]:
        sample = self.entity_for(date_reference)
        if sample.is_legacy:
            raise PipelineError(f"{self.label} não declara save_by; declare o layout para usar no pipeline.")
        layout = sample.save_by
        if isinstance(layout, SaveBySufix):
            return self._read_or_missing(
                [(shown_path(sample.path_by_sufix()), lambda: sample.read_data_by_sufix(client, mask_key))],
                sample,
                client,
            )
        if isinstance(layout, SaveByTable):
            return self._read_or_missing(
                [(shown_path(sample.path_by_table()), lambda: sample.read_data_by_table(client, mask_key))],
                sample,
                client,
            )
        window = self.window or Window.day()
        days = window.dates(date_reference)
        if window.kind == "latest":
            days = self._latest_day(sample, date_reference, client)
        attempts = []
        for day in days:
            entity = self.entity_for(day)
            if isinstance(layout, SaveByFile):
                attempts.extend(self._file_attempts(entity, client, mask_key, names))
            elif isinstance(layout, SaveByDatetime):
                attempts.extend(
                    (shown_path(path), read) for path, read in self._datetime_attempts(entity, day, client, mask_key)
                )
            else:
                attempts.append(
                    (shown_path(entity.path_by_date()), partial(entity.read_data_by_date, client, mask_key))
                )
        return self._read_or_missing(attempts, sample, client)

    def _read_or_missing(
        self, attempts: List[Tuple[str, Callable[[], Any]]], sample: BaseEntity, client: Any
    ) -> List[pl.DataFrame]:
        """Cada tentativa é (caminho para mostrar, leitura): o arquivo de origem do raw vem sem o nome (AUD-45)."""
        frames, missing = [], []
        for shown, reader in attempts:
            try:
                frames.append(reader())
            except StorageNotFound:
                missing.append(_located(shown, sample, client))
        if missing and not self.optional:
            raise SourceNotFound(
                f"Fonte {self.label}: dado não encontrado em {', '.join(missing)}. "
                "Confira a data, o pipeline que grava essa entidade ou declare optional=True.",
                entity=self.entity,
            )
        if not attempts and not self.optional:
            raise self._nothing_in_window(sample, client)
        return frames

    def _nothing_in_window(self, sample: BaseEntity, client: Any) -> SourceNotFound:
        folder = _located(f"{sample.partition_prefix()}/", sample, client)
        return SourceNotFound(f"Fonte {self.label}: nenhum arquivo da janela em {folder}", entity=self.entity)

    def _latest_day(self, sample: BaseEntity, date_reference: date, client: Any) -> List[date]:
        """A última data com dado, numa lista. Vazia se não há nenhuma e a fonte é ``optional``."""
        prefix = sample.partition_prefix()
        found = []
        if sample.is_table:
            found = [p.day for p in sample.table_partitions(client) if p.day is not None and p.day <= date_reference]
        for path in [] if sample.is_table else sample.storage_provider.list_paths(prefix, client):
            match = re.search(r"/(\d{4})\.(\d{2})\.(\d{2})/", path)
            if match:
                day = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
                if day <= date_reference:
                    found.append(day)
        if not found and self.optional:
            return []
        if not found:
            raise SourceNotFound(
                f"Fonte {self.label}: nenhuma partição até {date_reference} em "
                f"{_located(prefix, sample, client)}/", entity=self.entity
            )
        return [max(found)]

    def _file_attempts(
        self, entity: BaseEntity, client: Any, mask_key: Optional[MaskKey], names: Optional[SourceNamer] = None
    ) -> List[Tuple[str, Callable[[], Any]]]:
        attempts: List[Tuple[str, Callable[[], Any]]] = []
        for name in entity.list_files_by_date(client):
            shown = shown_entity_path(entity, entity.path_by_file(name))  # arquivo de origem: ***.<extensão>
            attempts.append((shown, partial(_read_file_with_name, entity, name, client, names, mask_key)))
        return attempts

    def _datetime_attempts(
        self, entity: BaseEntity, day: date, client: Any, mask_key: Optional[MaskKey] = None
    ) -> List[Tuple[str, Callable[[], Any]]]:
        return [
            (path, partial(item.read_data_by_datetime, client, mask_key))
            for item, path in self._datetime_parts(entity, day, client)
        ]

    def _datetime_parts(self, entity: BaseEntity, day: date, client: Any) -> List[Tuple[BaseEntity, str]]:
        """As partições do dia, cada uma com a entidade da sua hora."""
        if entity.is_table:
            moments = [datetime.fromisoformat(p.partition) for p in entity.table_partitions(client) if p.day == day]
            items = [self.entity(date_reference=moment) for moment in moments]
            return [(item, item.path_by_datetime()) for item in items]
        folder = f"{entity.data_layer.value}/{entity.path_prefix}/{entity.save_by.folder()}"
        ext = re.escape(entity.file_handler.extension)
        name = re.escape(entity.filename or "")
        legacy = isinstance(entity.save_by, SaveByDatetimeLegacy)
        pattern = re.compile(
            rf"^(\d{{1,2}})\.(\d{{1,2}}){name}\.{ext}$" if legacy else rf"^(\d{{2}})\.(\d{{2}})_{name}\.{ext}$"
        )
        found: List[Tuple[BaseEntity, str]] = []
        paths = {ParquetParts.owner(path) for path in entity.storage_provider.list_paths(folder, client)}
        for path in sorted(paths):  # a partição que o Spark gravou em partes conta uma vez
            match = pattern.match(path.rsplit("/", 1)[-1])
            if match:
                moment = datetime.combine(day, datetime.min.time()).replace(
                    hour=int(match.group(1)), minute=int(match.group(2))
                )
                found.append((self.entity(date_reference=moment), path))
        return found


@dataclass(frozen=True, eq=False)
class Target(_EntityAtDate):
    """O único alvo do pipeline: uma entidade da lib, o cliente onde ela grava e o modo de escrita."""

    entity: Any
    client: Any = None
    mode: WriteMode = WriteMode.OVERWRITE_PARTITION
    path_sufix: Optional[str] = None

    def __post_init__(self) -> None:
        if not _is_entity_class(self.entity):
            raise PipelineConfigError(f"Target espera uma classe de entidade da lib; recebeu {self.entity!r}.")
        if not isinstance(self.mode, WriteMode):
            raise PipelineConfigError("Target: mode deve ser um WriteMode.")

    def describe(self) -> Dict[str, Any]:
        sample = self.entity.sample()
        return {
            "entity": self.entity.__name__,
            "entity_module": self.entity.__module__,
            "tier": sample.tier,
            "mode": self.mode.value,
            "client": _client_label(self.client),
        }

    def write(
        self,
        df: Any,
        date_reference: DateLike,
        client: Any,
        mask_key: Optional[MaskKey],
        file_name: Optional[str] = None,
        spark: Optional[Union[SparkWriter, SqlWriter]] = None,
    ) -> Tuple[BaseEntity, str]:
        """
        Grava pelo ``write_data_by_*`` do ``save_by`` da entidade, com a chave da máscara que o config recebeu.

        ``spark`` é quem grava sem trazer o dado para cá: com o Spark, cada nó grava a sua parte; com ``Engine.SQL``, o
        banco grava o resultado da consulta.
        """
        entity = self.entity_for(date_reference)
        if entity.is_legacy:
            raise PipelineError(f"{self.entity.__name__} não declara save_by; declare o layout para usar como alvo.")
        layout = entity.save_by
        if isinstance(layout, SaveByFile):
            if file_name is None:
                raise PipelineError(f"{self.entity.__name__} grava por arquivo: o alvo precisa do nome do arquivo.")
            path = entity.path_by_file(file_name)
            writer: Callable[[pl.DataFrame], str] = lambda data: entity.write_data_by_file(  # noqa: E731
                data, file_name, client, mask_key
            )
        else:
            suffix = layout.method_suffix
            path = getattr(entity, f"path_by_{suffix}")()
            writer = lambda data: getattr(entity, f"write_data_by_{suffix}")(data, client, mask_key)  # noqa: E731
        if self.mode is WriteMode.MERGE and not entity.primary_key:
            if entity.is_table or entity.path_exists(path, client):
                raise PipelineError(f"WriteMode.MERGE pede primary_key em {entity.name}.")
        if spark is not None:
            table_mode = "overwrite" if self.mode is WriteMode.OVERWRITE_PARTITION else self.mode.value
            return entity, spark.write(entity, df, path, client, mask_key, table_mode)
        if self.mode in (WriteMode.APPEND, WriteMode.MERGE):
            if entity.is_table:  # a tabela troca ou acrescenta as linhas numa transação, sem reler a parte
                return entity, entity._write(df, path, client, mask_key, table_mode=self.mode.value)
            # o arquivo atual é lido sem máscara só dentro da gravação; daqui volta só o caminho
            return entity, entity._write_combined(df, path, client, partial(self._combine, entity, mask_key), writer)
        return entity, writer(df)

    def _combine(
        self, entity: BaseEntity, mask_key: Optional[MaskKey], existing: pl.DataFrame, new: pl.DataFrame
    ) -> pl.DataFrame:
        if entity.is_typed():  # no tipo do contrato antes de juntar: o dado gravado não passa pelo tipo do que chegou
            new = entity._coerce(to_polars(new))
        if self.mode is WriteMode.MERGE:
            keys = [str(k) for k in entity.primary_key]
            position = "__daedalus_posicao__"
            arriving = entity.comparable_keys(new, mask_key)
            current = key_texts(existing, keys).with_row_index(position)
            existing = existing[current.join(key_texts(arriving, keys), on=keys, how="anti")[position].sort()]
        return with_attrs(concat_frames([existing, new]), frame_attrs(new))  # type: ignore[no-any-return]


def _checked_name(label: str, name: Any) -> str:
    """O nome do pipeline no padrão ``[sistema]_[dado]_[tier]`` em snake_case; fora dele, ``PipelineConfigError``."""
    if not isinstance(name, str) or not _PIPELINE_NAME.match(name):
        raise PipelineConfigError(
            f"{label}: name '{name}' fora do padrão [sistema]_[dado]_[tier] em snake_case "
            "(ex.: vendas_venda_cliente_clear)."
        )
    return name


class PipelineConfig:
    """O pipeline declarado em um objeto."""

    target: Target  # o alvo: a subclasse atribui no __init__ (self.target = Target(...)); validate() confere

    def __init__(
        self,
        name: str,
        logger: Logger,
        success_message: str,
        error_message: str,
        tags: Sequence[str] = (),
        engine: Engine = Engine.POLARS,
        mask_key: Optional[MaskKey] = None,
        spark_session: Any = None,
        lineage: Optional[Lineage] = None,
    ) -> None:
        """Args."""
        self.name = _checked_name(type(self).__name__, name)  # erro aponta o config.py, onde o nome foi escrito
        self.logger = logger
        self.success_message = success_message
        self.error_message = error_message
        self.tags = tuple(tags) if not isinstance(tags, str) else tags
        self.engine = engine
        self.mask_key = mask_key
        self.spark_session = spark_session
        self.lineage = lineage  # sem ele, o run não envia linhagem

    @property
    def sources(self) -> Mapping[str, Source]:
        """As fontes do config, na ordem em que foram atribuídas (o nome é o atributo)."""
        found: Dict[str, Source] = {}
        for name, value in vars(self).items():
            if isinstance(value, Source):
                value.bind(name)
                found[name] = value
        return MappingProxyType(found)

    def source_names(self) -> List[str]:
        return list(self.sources)

    def validate(self) -> None:
        """Confere nome, alvo único, fontes e direção do medalhão. Não conecta nem lê nada."""
        sources = self.sources
        label = type(self).__name__
        if not isinstance(getattr(self, "target", None), Target):
            raise PipelineConfigError(
                f"{label}: declare exatamente um alvo: self.target = Target(Entidade, client=..., mode=...)."
            )
        target_tier = self.target.entity.sample().tier
        match = _PIPELINE_NAME.match(_checked_name(label, self.name))
        if match is None:  # _checked_name já barrou; aqui é para o tipo
            raise PipelineConfigError(f"{label}: name '{self.name}' fora do padrão.")
        if match.group(1) != target_tier:
            raise PipelineConfigError(
                f"{label}: o tier do nome ({match.group(1)}) difere do tier do alvo "
                f"{self.target.entity.__name__} ({target_tier})."
            )
        if not isinstance(self.tags, tuple) or any(not isinstance(t, str) for t in self.tags):
            raise PipelineConfigError(f"{label}: tags deve ser uma tupla de textos.")
        if not isinstance(self.engine, Engine):
            raise PipelineConfigError(
                f"{label}: engine deve ser Engine.POLARS, Engine.PANDAS, Engine.SPARK ou Engine.SQL.")
        if self.logger is None:
            raise PipelineConfigError(
                f"{label}: logger=None. Onde: {label}.__init__. Como corrigir: receba o logger no __init__ e passe "
                "super().__init__(..., logger=logger); quem chama monta Logger([BlobStorageDestination(...), ...])."
            )
        for attribute in ("success_message", "error_message"):
            text = getattr(self, attribute)
            if not isinstance(text, str) or not text.strip():
                raise PipelineConfigError(
                    f"{label}: {attribute} vazio. Onde: {label}.__init__. Como corrigir: passe o texto do log, ex.: "
                    f'super().__init__(..., {attribute}="... de {self.name}").'
                )
        if self.engine is Engine.SPARK and self.spark_session is None:
            raise PipelineConfigError(
                f"{label}: engine=Engine.SPARK pede a sessão do Spark. Onde: {label}.__init__. Como corrigir: receba "
                "a sessão no __init__ e passe super().__init__(..., spark_session=spark)."
            )
        each_file = 0
        for name, source in sources.items():
            if not isinstance(name, str) or not _SOURCE_NAME.match(name):
                raise PipelineConfigError(f"{label}: nome de fonte inválido {name!r}; use snake_case.")
            if not isinstance(source, Source):
                raise PipelineConfigError(f"{label}: fonte '{name}' deve ser Source(...), recebeu {source!r}.")
            if source.kind == "service":
                continue
            sample = source.entity.sample()
            if sample.is_legacy:
                raise PipelineConfigError(f"{label}: fonte '{name}' ({source.label}) não declara save_by.")
            if sample.tier not in _ALLOWED_SOURCE_TIERS[target_tier]:
                raise PipelineConfigError(
                    f"{label}: alvo {target_tier} não lê {sample.tier} (fonte '{name}' = {source.label}). "
                    f"Um pipeline {target_tier} lê {' ou '.join(_ALLOWED_SOURCE_TIERS[target_tier])}."
                )
            is_sufix = isinstance(sample.save_by, SaveBySufix)
            if is_sufix and source.window is not None:
                raise PipelineConfigError(f"{label}: fonte '{name}' grava por sufixo; declare path_sufix, não window.")
            if is_sufix and source.path_sufix is None:
                raise PipelineConfigError(f"{label}: fonte '{name}' grava por sufixo; declare path_sufix='...'.")
            if not is_sufix and source.path_sufix is not None:
                raise PipelineConfigError(f"{label}: fonte '{name}' não grava por sufixo; tire o path_sufix.")
            if isinstance(sample.save_by, SaveByTable) and source.window is not None:
                raise PipelineConfigError(f"{label}: fonte '{name}' lê a tabela inteira (SaveByTable); tire a window.")
            if source.kind == "each_file":
                each_file += 1
                if not isinstance(sample.save_by, SaveByFile):
                    raise PipelineConfigError(f"{label}: Source.each_file só vale para SaveByFile ('{name}').")
        if each_file > 1:
            raise PipelineConfigError(f"{label}: no máximo um Source.each_file por pipeline.")
        target_sample = self.target.entity.sample()
        if target_sample.is_legacy:
            raise PipelineConfigError(f"{label}: o alvo {self.target.entity.__name__} não declara save_by.")
        target_by_file = isinstance(target_sample.save_by, SaveByFile)
        if target_by_file and not each_file:
            raise PipelineConfigError(
                f"{label}: o alvo {self.target.entity.__name__} grava por arquivo (SaveByFile); "
                "declare a fonte de arquivos com Source.each_file(...)."
            )
        if each_file and not target_by_file and self.target.mode is not WriteMode.MERGE:
            raise PipelineConfigError(
                f"{label}: com Source.each_file e alvo que grava {target_sample.save_by.label}, use "
                "Target(..., mode=WriteMode.MERGE) para reprocessar um arquivo sem duplicar linhas."
            )
        names_files = each_file or any(
            s.kind != "service" and is_source_file(s.entity.sample()) for s in sources.values()
        )
        if names_files and not target_sample.filename:
            raise PipelineConfigError(
                f"{label}: o pipeline lê arquivos de origem do raw e o alvo "
                f"{self.target.entity.__name__} não declara filename: fora do raw, cada arquivo de origem "
                "se chama <filename do alvo>_<timestamp UTC>.<extensão>. "
                f"Onde: {self.target.entity.__name__}.__init__. Como corrigir: declare self.filename em snake_case. "
                "Nada foi lido nem gravado."
            )
        if isinstance(target_sample.save_by, SaveBySufix) and self.target.path_sufix is None:
            raise PipelineConfigError(f"{label}: o alvo grava por sufixo; declare Target(..., path_sufix='...').")

    def describe(self) -> Dict[str, Any]:
        """Metadados do pipeline sem abrir conexão (manifest, docs, check)."""
        return {
            "name": self.name,
            "config": type(self).__name__,
            "module": type(self).__module__,
            "description": (inspect.getdoc(type(self)) or "").split("\n", 1)[0],
            "tags": list(self.tags),
            "engine": self.engine.value,
            "target": self.target.describe() if isinstance(getattr(self, "target", None), Target) else None,
            "sources": {name: source.describe() for name, source in self.sources.items()},
        }


_PARSER_POSITION = re.compile(r"\b(?:line|linha)\s+(\d+)(?:,?\s*(?:column|coluna|col|char)\s+(\d+))?", re.IGNORECASE)


def _position(exc: BaseException) -> str:
    """Posição do erro de parser, só os números (linha e coluna)."""
    position = getattr(exc, "position", None)
    if isinstance(position, tuple) and len(position) == 2 and all(isinstance(n, int) for n in position):
        return f"linha {position[0]}, coluna {position[1]}"
    line, column = getattr(exc, "lineno", None), getattr(exc, "colno", None) or getattr(exc, "offset", None)
    if isinstance(line, int):
        return f"linha {line}" + (f", coluna {column}" if isinstance(column, int) else "")
    match = _PARSER_POSITION.search(str(exc))
    if match:
        return f"linha {match.group(1)}" + (f", coluna {match.group(2)}" if match.group(2) else "")
    return ""
