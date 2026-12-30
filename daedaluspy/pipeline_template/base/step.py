"""``ProcessStep``: o step faz uma coisa só; ``run()`` cronometra, mede e fecha o erro sem valor do dado."""

from __future__ import annotations

import inspect
import numbers
import pkgutil
import re
import time as _time
import traceback
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import polars as pl

from daedaluspy.lib_template.data.base.columns import (
    ContractError,
)
from daedaluspy.lib_template.data.base.sql_guard import POLARS_DIALECT, SPARK_DIALECT, SqlQuery, SqlTextError
from daedaluspy.lib_template.data.base.storage import StorageError, StorageUnsupported
from daedaluspy.lib_template.governance.masks import (
    REDACTED,
    redact_personal,
    sample_shown_columns,
    shown_column_names,
)
from daedaluspy.lib_template.tools.frames import is_frame, is_pandas, to_polars
from daedaluspy.lib_template.tools.logger.redact import (
    Identifier,
    scrub_text,
    verbose_log,
    verbose_text,
)
from daedaluspy.lib_template.tools.text import plural

from .config import _SOURCE_NAME, Engine, PipelineConfig, Source, _is_entity_class, _position, guarded_text
from .errors import DataCheckFailed, PipelineConfigError, PipelineError, StepFailed, StepReturnError

if TYPE_CHECKING:
    from .data import PipelineData


class StepStatus(Enum):
    SUCCESS = "success"
    FAILED = "failed"
    WARN = "warn"


@dataclass(frozen=True)
class StepMetric:
    """Uma métrica do step: ``self.add_metric("linhas_sem_cpf", 12)``."""

    step: str
    name: str
    value: Union[int, float]

    def to_dict(self) -> Dict[str, Any]:
        return {"step": self.step, "name": self.name, "value": self.value}

    def format(self) -> str:
        shown = _fmt_rows(self.value) if isinstance(self.value, int) else f"{self.value:,.4g}".replace(",", ".")
        return f"{self.name} = {shown}"


@dataclass(frozen=True)
class StepResult:
    """Registro imutável de uma etapa do run (collect, step, validate ou save)."""

    step: str
    status: StepStatus
    kind: str = "step"
    number: Optional[int] = None
    total: Optional[int] = None
    rows_in: int = 0
    rows_out: int = 0
    duration_s: float = 0.0
    message: str = ""
    error: Optional[str] = None
    columns_added: Tuple[str, ...] = ()
    columns_removed: Tuple[str, ...] = ()
    reads: Tuple[str, ...] = ()
    metrics: Tuple[StepMetric, ...] = ()
    output: Any = field(default=None, compare=False, repr=False)

    @property
    def success(self) -> bool:
        return self.status is not StepStatus.FAILED

    def to_dict(self) -> Dict[str, Any]:
        return {
            "step": self.step,
            "kind": self.kind,
            "number": self.number,
            "total": self.total,
            "status": self.status.value,
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "duration_s": round(self.duration_s, 4),
            "message": self.message,
            "error": self.error,
            "columns_added": list(self.columns_added),
            "columns_removed": list(self.columns_removed),
            "reads": list(self.reads),
            "metrics": [m.to_dict() for m in self.metrics],
        }

    def format(self) -> str:
        """A linha do terminal e, embaixo, as métricas que o step registrou."""
        line = self._line()
        if not self.metrics:
            return line
        return "\n".join([line, *(f"         {metric.format()}" for metric in self.metrics)])

    def _line(self) -> str:
        if self.kind == "step":
            label = f"{self.number}/{self.total}" if self.number is not None else "  "
            if self.status is StepStatus.FAILED:
                return f"  {label:<5}{self.step:<28}FALHOU: {(self.error or '').splitlines()[0]}"
            if self.rows_in == 0 and self.reads:
                detail = f"{', '.join(self.reads)} → {_fmt_count(self.rows_out)}"
            elif self.columns_added or self.columns_removed:
                parts = []
                if self.columns_added:
                    parts.append("+ " + _fmt_names(self.columns_added))
                if self.columns_removed:
                    parts.append("- " + _fmt_names(self.columns_removed))
                detail = "  ".join(parts)
            else:
                detail = f"{_fmt_rows(self.rows_in)} → {_fmt_rows(self.rows_out)}"
            return f"  {label:<5}{self.step:<28}{detail:<46} {_fmt_seconds(self.duration_s)}"
        if self.kind == "files":
            return f"  arquivos  {self.message}"
        if self.status is StepStatus.FAILED:  # validate que falhou: a primeira linha do erro, nunca "0 linhas"
            detail = f"FALHOU: {(self.error or 'falhou').splitlines()[0]}"
        else:
            detail = self.message or _fmt_count(self.rows_out)
        return f"  {self.kind:<10}{self.step:<28}{detail:<46} {_fmt_seconds(self.duration_s)}"


def _fmt_rows(value: int) -> str:
    return f"{value:,}".replace(",", ".")


def _fmt_count(rows: int) -> str:
    """``1 linha``, ``1.234 linhas``: o número no formato brasileiro e a palavra concordada."""
    return plural(rows, "linha", number=_fmt_rows(rows))


def _fmt_names(names: Sequence[str]) -> str:
    shown = ", ".join(names[:4])
    return shown + (f" (+{len(names) - 4})" if len(names) > 4 else "")


def _fmt_seconds(value: float) -> str:
    return f"{value:.1f}s".replace(".", ",")


class ProcessStep(ABC):
    """Um step faz uma coisa só."""

    def __init__(self, reads: Sequence[Source] = ()) -> None:
        if isinstance(reads, (str, Source)) or not isinstance(reads, (list, tuple)):
            raise PipelineConfigError(
                f"{type(self).__name__}: reads deve ser uma lista de Source, ex.: reads=[pedidos]."
            )
        for item in reads:
            if not isinstance(item, Source):
                raise PipelineConfigError(
                    f"{type(self).__name__}: reads recebe os Source do config (ex.: reads=[pedidos]); recebeu {item!r}."
                )
        self.sources: Tuple[Source, ...] = tuple(reads)

    @property
    def reads(self) -> Tuple[str, ...]:
        """Os nomes das fontes que o step lê (o atributo do config de cada uma)."""
        return tuple(source.shown_name for source in self.__dict__.get("sources", ()))

    @property
    def name(self) -> str:
        return type(self).__name__

    @property
    def description(self) -> str:
        return (inspect.getdoc(type(self)) or "").split("\n", 1)[0]

    @abstractmethod
    def execute(self, data: PipelineData) -> Any:
        """Faz a única coisa do step e devolve o alvo atualizado (um DataFrame)."""

    def add_metric(self, name: str, value: Union[int, float]) -> None:
        """Registra uma métrica do step no resumo do run (log, run_results.json e terminal):."""
        label = f"{self.name}.add_metric"
        if not isinstance(name, str) or not _SOURCE_NAME.match(name):
            raise PipelineError(
                f"{label}: nome de métrica inválido {name!r}; use snake_case (ex.: linhas_sem_cliente)."
            )
        if isinstance(value, bool) or not isinstance(value, numbers.Real):
            raise PipelineError(
                f"{label}('{name}'): a métrica é número (int ou float), recebeu {type(value).__name__}. "
                "Ela vai para o log: nunca passe valor do dado."
            )
        metrics: List[StepMetric] = self.__dict__.setdefault("_metrics", [])
        if any(metric.name == name for metric in metrics):
            raise PipelineError(f"{label}('{name}'): a métrica já foi registrada neste run do step.")
        shown: Union[int, float] = int(value) if isinstance(value, numbers.Integral) else float(value)
        metrics.append(StepMetric(self.name, name, shown))

    def run(self, data: PipelineData, number: Optional[int] = None, total: Optional[int] = None) -> StepResult:
        """Template Method: mede tempo e linhas, confere o retorno, troca data.target e levanta StepFailed se falhar."""
        engine = data._engine
        before = data.target
        rows_in = engine.count(before)
        columns_in = engine.columns(before)
        self.__dict__["_metrics"] = []
        started = _time.perf_counter()
        try:
            output = self.execute(data.for_step(self))
            if not engine.is_frame(output):
                raise _return_error(self, output, engine.name)
        except Exception as exc:
            result = StepResult(
                step=self.name,
                status=StepStatus.FAILED,
                number=number,
                total=total,
                rows_in=rows_in,
                duration_s=_time.perf_counter() - started,
                error=_describe_error(
                    exc,
                    data.contract,
                    raw_file=data.raw_file,
                    step=type(self),
                    source_paths=data.source_paths,
                    identifiers=data.identifiers,
                    has_values=bool(getattr(self, "_values", None)),
                )
                + _step_hint(exc, self, data),
                reads=tuple(self.reads),
                metrics=tuple(self.__dict__.get("_metrics", ())),
            )
            raise StepFailed(self.name, number, total, exc, result) from exc
        columns_out = engine.columns(output)
        data.target = output
        return StepResult(
            step=self.name,
            status=StepStatus.SUCCESS,
            number=number,
            total=total,
            rows_in=rows_in,
            rows_out=engine.count(output),
            duration_s=_time.perf_counter() - started,
            columns_added=tuple(shown_column_names([c for c in columns_out if c not in columns_in])),
            columns_removed=tuple(shown_column_names([c for c in columns_in if c not in columns_out])),
            reads=tuple(self.reads),
            metrics=tuple(self.__dict__.get("_metrics", ())),
            output=output,
        )


class SqlStep(ProcessStep):
    """
    Um step escrito em SQL: um ``SELECT`` que devolve o alvo atualizado.

    A subclasse só declara ``sql``: o nome de um arquivo da pasta ``sql/`` do pipeline, ou o próprio texto. Cada fonte
    entra pelo nome que o flowbuilder deu a ela, entre chaves, já filtrada na data do run; ``{alvo}`` é o alvo::

        class SomaPorTipo(SqlStep):
            sql = "soma_por_tipo.sql"  # SELECT tipo, SUM(valor) AS valor FROM {vendas} v GROUP BY tipo

        SomaPorTipo(vendas=config.vendas)

    Um valor do Python entra do mesmo jeito, sempre como literal: ``SomaPorTipo(vendas=config.vendas, minimo=10)`` e
    ``WHERE valor >= {minimo}``. ``{data_run}`` é a data do run. Nunca monte o texto com f-string.

    O mesmo SQL roda no motor do config: Polars, pandas, Spark ou, com ``Engine.SQL``, dentro do banco. Antes, ele é
    conferido: só lê as fontes do step e só chama função que calcula. ``functions`` declara as funções suas no banco.
    """

    sql: str = ""
    functions: ClassVar[Tuple[str, ...]] = ()
    TARGET: ClassVar[str] = "alvo"
    RUN_DATE: ClassVar[str] = "data_run"

    def __init__(self, **given: Any) -> None:
        for name in (self.TARGET, self.RUN_DATE):
            if name in given:
                raise PipelineConfigError(f"{type(self).__name__}: '{name}' já é do pipeline; use outro nome.")
        self._by_name = {name: value for name, value in given.items() if isinstance(value, Source)}
        self._values = {name: value for name, value in given.items() if not isinstance(value, Source)}
        super().__init__(reads=list(self._by_name.values()))

    def _query(self, run_date: Any) -> SqlQuery:
        if isinstance(self.functions, str):
            raise PipelineConfigError(f"{self.name}: functions é uma tupla: (\"{self.functions}\",).")
        values = {**self._values, **({} if run_date is None else {self.RUN_DATE: run_date})}
        return SqlQuery(self.text(), values, tuple(self.functions))

    def review(self, config: PipelineConfig) -> None:
        """Confere o SQL no dialeto do motor, sem ler nada. O ``daedaluspy check`` e o começo do run passam por aqui."""
        dialect = {Engine.SPARK: SPARK_DIALECT, Engine.SQL: None}.get(config.engine, POLARS_DIALECT)
        if dialect is None:
            provider = config.target.entity.sample().storage_provider
            dialect = "redshift" if provider.provider_name == "redshift" else "snowflake"
        try:
            self._query(date.min).review(dialect, [*self._by_name, self.TARGET])
        except (SqlTextError, StorageUnsupported) as exc:
            raise PipelineConfigError(f"{self.name}: {exc}") from None

    def text(self) -> str:
        """O SQL do step, do arquivo ou da própria classe."""
        given = self.sql.strip()
        if not given:
            raise PipelineConfigError(
                f"{self.name}: declare sql = \"<arquivo>.sql\" (na pasta sql/ do pipeline) ou o texto.")
        if not given.endswith(".sql") or len(given.split()) > 1:
            return given
        if not re.fullmatch(r"[\w-]+\.sql", given):
            raise PipelineConfigError(f"{self.name}: sql é só o nome do arquivo, sem pasta: \"soma_por_tipo.sql\".")
        package = type(self).__module__.rpartition(".")[0]
        try:  # pelo pacote, e não pelo disco: no job do Spark o pipeline pode estar num zip
            found = pkgutil.get_data(package, f"sql/{given}") if package else None
        except OSError:
            found = None
        if found is None:
            raise PipelineConfigError(f"{self.name}: não achei sql/{given} na pasta do pipeline.")
        return found.decode("utf-8-sig")

    def execute(self, data: PipelineData) -> Any:
        frames = {name: data.read(source) for name, source in self._by_name.items()}
        if data._engine.columns(data.target):  # no primeiro step o alvo ainda está vazio
            frames[self.TARGET] = data.target
        return data._engine.sql(self._query(data.date_reference), frames)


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


def _return_error(step: ProcessStep, output: Any, engine: str) -> StepReturnError:
    """O ``execute`` sem ``return`` (ou com outro objeto): a mensagem é da lib e aponta o step, não a base."""
    hint = ""
    if output is None:
        hint = " (faltou o return?)"
    elif isinstance(output, pl.LazyFrame):
        hint = " (faltou o .collect()?)"
    if is_frame(output):  # o DataFrame é de outra biblioteca
        other = "PANDAS" if is_pandas(output) else "POLARS"
        hint = f" do {other.lower()}, e o motor do config é {engine} (use engine=Engine.{other} ou mude o step)"
    execute = inspect.unwrap(type(step).execute)
    try:
        file, line = inspect.getsourcefile(execute), inspect.getsourcelines(execute)[1]
    except (OSError, TypeError):  # classe sem arquivo (notebook, exec)
        file, line = None, None
    return StepReturnError(
        f"execute() devolveu {type(output).__name__}{hint}; devolva o alvo atualizado (DataFrame).", file, line
    )


_DECIMAL_FLOAT = re.compile(
    r"unsupported operand type\(s\).*(?:Decimal' and '\w*\.?float|float\d*' and '[\w.]*Decimal)"
)


def _step_hint(exc: BaseException, step: ProcessStep, data: PipelineData) -> str:
    """
    O que ajuda a corrigir o step sem mostrar dado: as colunas que existem (só nomes do contrato, nunca a
    chave procurada, que pode ser um valor) e o conserto de ``Decimal`` com ``float``.
    """
    if isinstance(exc, TypeError) and _DECIMAL_FLOAT.search(str(exc)):
        return (
            '\n  dica: a coluna é Decimal e a conta usa float; escreva o número como Decimal("0.9"), não 0.9 '
            "(from decimal import Decimal)"
        )
    if not isinstance(exc, (KeyError, pl.exceptions.ColumnNotFoundError)) or isinstance(exc, PipelineError):
        return ""
    lines = []
    entities = (data.contract, *data.source_entities, *(s.entity for s in step.sources))
    declared = {str(c) for e in entities if _is_entity_class(e) for c in e.columns()}
    target = data._engine.columns(data.target)
    frames = [("data.target", target), *((f"a fonte {s.shown_name}", data.source_columns(s)) for s in step.sources)]
    for label, columns in frames:
        shown = [c for c in columns if c in declared]
        others = len(columns) - len(shown)
        text = ", ".join(shown) or "(nenhuma coluna)"
        lines.append(f"\n  {label} tem: {text}" + (f" (e {others} fora do contrato)" if others else ""))
    return "\n  dica: se o step procurou uma coluna, estas são as que existem" + "".join(lines)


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


def _describe_error(
    exc: BaseException,
    contract: Any = None,
    raw_file: Optional[str] = None,
    step: Optional[type] = None,
    source_paths: Optional[Mapping[str, str]] = None,
    identifiers: Sequence[Identifier] = (),
    has_values: bool = False,
) -> str:
    from_the_engine = has_values and not isinstance(exc, (PipelineError, StorageError))
    if raw_file is None and step is not None and issubclass(step, SqlStep) and from_the_engine:
        raw_file = "no SQL do step"  # o motor repete na mensagem o SQL já com os valores do Python
    if raw_file is not None and not isinstance(exc, (DataCheckFailed, ContractError, StepReturnError)):
        return _closed_error(exc, raw_file, step, identifiers)
    if isinstance(exc, DataCheckFailed):
        text = exc.message
        sample = exc.sample
        if is_frame(sample) and len(sample):
            sample = to_polars(sample)
            shown: Set[str] = set()  # sem contrato, nenhum valor sai
            if contract is not None:
                sample = redact_personal(sample, contract)  # avisa a coluna fora do contrato
                shown = sample_shown_columns(contract)
            row = sample.row(0, named=True)
            text += "\n  amostra: " + " ".join(f"{k}={v if k in shown else REDACTED}" for k, v in row.items())
        return scrub_text(text, identifiers)
    # A mensagem da exceção vai para o run_results.json, o terminal e o controle no lake:
    # segredo, CPF, e-mail, telefone, identificador declarado e nome de arquivo de origem saem como *** (SEC-06)
    return guarded_text(exc, source_paths, identifiers)
