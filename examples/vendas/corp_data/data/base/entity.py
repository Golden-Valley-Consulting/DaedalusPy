# daedaluspy-template: data/base/entity.py v2.4.0 sha256:1db23d65d8b9f7b1
"""
``BaseEntity``: onde a entidade mora, como se chama, e a leitura e gravação pelo contrato (dado pessoal sai
mascarado). No fim, como na 1.x, a ``HandlerFactory`` e o ``PROVIDERS``.
"""

from __future__ import annotations

import inspect
import re
import traceback
import warnings
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timezone
from decimal import InvalidOperation
from enum import Enum
from functools import wraps
from io import BytesIO
from pathlib import PurePath
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
)

import polars as pl

from ...governance.masks import (
    MASKED_ATTR,
    REDACTED,
    MaskKey,
    apply_masks,
    masked_in_values,
    personal_columns,
    sample_shown_columns,
    shown_column_names,
)
from ...governance.types import (
    Classification,
    Domain,
    Freshness,
    Mask,
    Retention,
    Role,
    classify,
    subjects_of,
)
from ...tools.frames import (
    concat_frames,
    frame_attrs,
    is_frame,
    is_null,
    is_pandas,
    null_mask,
    series_of,
    text,
    to_pandas,
    to_polars,
    with_attrs,
)
from ...tools.logger.redact import verbose_log, verbose_text
from ...tools.text import plural
from .clouds import (
    AWSStorageProvider,
    AzureStorageProvider,
    DatabricksStorageProvider,
    GoogleStorageProvider,
    OneLakeStorageProvider,
    SnowflakeStageProvider,
)
from .columns import (
    _CHECK_ATTR,
    _COLUMN_NAME,
    ROW_RULES,
    SAMPLE_ROWS,
    CheckOptions,
    Column,
    ContractError,
    Decimal,
    EntityDeclarationError,
    Rule,
    RuleResult,
    ValidationReport,
    _arrow_type,
    _convert_series,
    _fake_values,
    dtype_name,
    polars_type,
    rules,
    type_problem_message,
    unconvertible_rows,
)
from .handlers import (
    CSVHandler,
    ExcelHandler,
    FileExtensionHandler,
    JSONHandler,
    ParquetHandler,
    ParquetParts,
    PDFHandler,
    XMLHandler,
    ZipHandler,
    _to_arrow,
)
from .save_by import (
    _LAYOUTS,
    SaveBy,
    SaveByDate,
    SaveByDatetime,
    SaveByDatetimeLegacy,
    SaveByFile,
    SaveBySufix,
    SaveByTable,
    _require_snake_case,
    _snake_name,
)
from .storage import DatasetAddress, LocalStorageProvider, StorageNotFound, StorageProvider, StorageUnsupported
from .tables import (
    ICEBERG_PROVIDERS,
    LIB_TABLE_COLUMNS,
    WRITTEN_AT,
    DeltaHandler,
    IcebergHandler,
    IcebergStorageProvider,
    SQLHandler,
    SQLStorageProvider,
    TableHandler,
    TableRef,
    TableSchemaError,
    TSQLStorageProvider,
)
from .warehouses import (
    BigQueryStorageProvider,
    FabricWarehouseStorageProvider,
    GlueStorageProvider,
    RedshiftStorageProvider,
    SnowflakeStorageProvider,
    SynapseStorageProvider,
    UnityCatalogStorageProvider,
)

if TYPE_CHECKING:
    from .storage import ObjectInfo


class LayoutError(EntityDeclarationError):
    """Método de leitura ou gravação de um layout diferente do ``save_by`` da entidade."""


class OutputNameRequired(EntityDeclarationError):
    """Gravação ``*_by_file`` fora do raw com um nome que não é o da saída (``<filename>_<timestamp>.<ext>``)."""


class UnmaskedReadRefused(RuntimeError):
    """Leitura sem máscara pedida fora da gravação (APPEND/MERGE). Só ``read_data_by_*`` lê dado."""


PROVIDERS: Dict[str, type] = {
    "local": LocalStorageProvider,
    "azure": AzureStorageProvider,
    "onelake": OneLakeStorageProvider,
    "aws": AWSStorageProvider,
    "google": GoogleStorageProvider,
    "databricks": DatabricksStorageProvider,
    "snowflake": SnowflakeStageProvider,
    "sql": SQLStorageProvider,
    "tsql": TSQLStorageProvider,
    "iceberg": IcebergStorageProvider,
    "unity": UnityCatalogStorageProvider,
    "snowflake_db": SnowflakeStorageProvider,
    "bigquery": BigQueryStorageProvider,
    "redshift": RedshiftStorageProvider,
    "glue": GlueStorageProvider,
    "synapse_sql": SynapseStorageProvider,
    "fabric_warehouse": FabricWarehouseStorageProvider,
}


class DataLayerOptions(Enum):
    """Camada do medalhão."""

    RAW = "raw"
    CLEAR = "clear"
    MODEL = "model"


_MASKED_CHECK = (
    "As linhas novas passam sozinhas: a regra falhou junto das já gravadas, que têm a coluna pessoal mascarada. Se ela olha uma "
    "linha por vez (o formato de um valor, por exemplo), declare @check(each_row=True)"
)


_MASKED_DOUBT = (
    "Só linhas já gravadas, e pode vir da máscara: PARTIAL e REDACT igualam pessoas diferentes, e a regra usa uma coluna assim. "
    "Por isso a carga não foi recusada"
)


class MaskedComparison(UserWarning):
    """O ``@check`` não teve como comparar pessoas entre cargas, pela máscara ou por olhar o formato: a linha foi aceita."""


class _Doubt(Enum):
    """Por que o ``@check`` não soube dizer se uma pessoa se repete."""

    MASK = "mask"  # a máscara não distingue pessoas
    VALUE = "value"  # a regra acusa (ou não lê) o próprio token


class CheckNeedsOpenValue(TypeError):
    """O ``@check`` do alvo inteiro usa coluna pessoal que não é texto, e as linhas já gravadas só têm o valor mascarado."""


PERSONAL_CHECKS_ATTR = "daedalus_personal_checks"
_OPEN_CHECKS = "daedalus_open_checks"  # os @check do APPEND e do MERGE, que rodaram antes da máscara


_ROWS = "__daedalus_linhas__"  # quantas linhas tem cada chave repetida


def key_texts(df: pl.DataFrame, keys: Sequence[str]) -> pl.DataFrame:
    """As colunas da chave como texto, para comparar com as de outro DataFrame."""
    return df.select([text(df[k]).fill_null("None") for k in keys])


_DATE_FOLDER = re.compile(r"(?:^|/)(\d{4})/(\d{2})/(\d{4})\.(\d{2})\.(\d{2})(?:/|$)")


_UTC = timezone.utc


def _picked_columns(df: pl.DataFrame, found: Any) -> bool:
    """``df[máscara]`` num quadro com tantas linhas quanto colunas: o Polars escolhe colunas, sem reclamar."""
    if not isinstance(found, pl.DataFrame) or len(df) != df.width or not df.width:
        return False
    return found.width == 0 or (found.width < df.width and len(found) == len(df))


@dataclass(frozen=True)
class Partition:
    """A partição mais recente de uma entidade: pasta, data do layout e horário de gravação (UTC)."""

    prefix: str
    partition: str  # "2026-12-18" ou a pasta do sufixo
    day: Optional[date]
    written_at: datetime
    files: int


@dataclass(frozen=True)
class FreshnessStatus:
    """Resultado do frescor de uma entidade: ok, warn, error ou none (sem freshness declarado)."""

    entity: str
    status: str
    prefix: str
    partition: Optional[str] = None
    written_at: Optional[datetime] = None
    age_hours: Optional[float] = None
    warn_after_hours: Optional[float] = None
    error_after_hours: Optional[float] = None
    files: int = 0
    message: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "entity": self.entity, "status": self.status, "prefix": self.prefix, "partition": self.partition,
            "written_at": None if self.written_at is None else self.written_at.astimezone(_UTC).isoformat().replace("+00:00", "Z"),
            "age_hours": None if self.age_hours is None else round(self.age_hours, 3),
            "warn_after_hours": self.warn_after_hours, "error_after_hours": self.error_after_hours,
            "files": self.files, "message": self.message,
        }


class BaseEntity:
    """Base de toda entidade da lib."""

    class Columns:
        """Colunas da entidade (``Column`` ou texto, nas entidades antigas)."""

    # Contrato e governança (valores padrão; a subclasse declara os seus)
    primary_key: Tuple[str, ...] = ()
    domain: Optional[Domain] = None
    freshness: Optional[Freshness] = None
    subject_key: Optional[str] = None
    retention: Optional[Retention] = None
    subjects: Any = None  # Subjects ou tupla de Subjects (categorias de titulares, ROPA)
    laws: Any = None  # só parte das leis da empresa vale aqui, ex.: (GDPR,); None: todas as de Company.ORGANIZATION
    best_interest: Optional[str] = None  # como o tratamento atende ao melhor interesse do menor
    certified_by: Optional[Role] = None  # papel (steward) que certificou a entidade model
    classification_floor: Optional[Classification] = None  # só sobe a classificação calculada
    min_rows: Optional[int] = None
    version: int = 1
    last_report: Optional["ValidationReport"] = None  # relatório da última gravação

    # Compatibilidade com entidades antigas (sem save_by)
    date_reference: Optional[datetime] = None
    path_sufix: Optional[str] = None

    data_layer: DataLayerOptions
    path_prefix: str
    filename: Optional[str]
    file_handler: FileExtensionHandler
    storage_provider: StorageProvider
    save_by: SaveBy  # ausente nas entidades 1.x (is_legacy)

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._validate_columns_class()
        original = cls.__dict__.get("__init__")
        if original is None:
            return

        @wraps(original)
        def __init__(self: "BaseEntity", *args: Any, **kw: Any) -> None:
            original(self, *args, **kw)
            if type(self).__init__ is __init__:
                self._validate_declaration()

        cls.__init__ = __init__  # type: ignore[method-assign,assignment]

    # --- declaração --------------------------------------------------------
    @classmethod
    def _validate_columns_class(cls) -> None:
        seen: Dict[str, str] = {}
        for attr, value in vars(cls.Columns).items():
            if attr.startswith("_") or not isinstance(value, str):
                continue
            if str(value) in seen:
                raise EntityDeclarationError(
                    f"{cls.__name__}.Columns: '{value}' declarada em {seen[str(value)]} e em {attr}."
                )
            seen[str(value)] = attr

    @property
    def is_legacy(self) -> bool:
        """Entidade antiga: não declara ``save_by``."""
        return getattr(self, "save_by", None) is None

    def _validate_declaration(self) -> None:
        name = type(self).__name__
        for attr in ("data_layer", "path_prefix", "filename", "file_handler", "storage_provider"):
            if not hasattr(self, attr):
                raise EntityDeclarationError(f"{name}: declare self.{attr} no __init__.")
        if not isinstance(self.data_layer, DataLayerOptions):
            raise EntityDeclarationError(f"{name}: data_layer deve ser DataLayerOptions.RAW, CLEAR ou MODEL.")
        if not isinstance(self.file_handler, FileExtensionHandler):
            raise EntityDeclarationError(f"{name}: file_handler deve vir de HandlerFactory.get_file_handler(...).")
        if not isinstance(self.storage_provider, StorageProvider):
            raise EntityDeclarationError(f"{name}: storage_provider deve ser um StorageProvider.")
        if self.is_legacy:
            return
        if not isinstance(self.save_by, SaveBy):
            raise EntityDeclarationError(
                f"{name}: save_by deve ser SaveByDate, SaveByDatetime, SaveBySufix, SaveByFile ou SaveByTable.")
        self._validate_table(name)
        _require_snake_case(self.path_prefix, f"{name}.path_prefix", allow_slash=True)
        if isinstance(self.save_by, SaveByFile):
            if self.filename is None and self.data_layer is not DataLayerOptions.RAW:
                raise EntityDeclarationError(
                    f"{name} grava por arquivo (SaveByFile) no {self.data_layer.value} sem filename: fora do raw, "
                    "cada arquivo se chama <filename>_<timestamp UTC>.<extensão> (o nome de origem fica no raw). "
                    f"Onde: {name}.__init__ (self.filename = None). Como corrigir: declare self.filename em "
                    f"snake_case, ex.: self.filename = \"{_snake_name(name)}\". Nada foi lido nem gravado."
                )
            if self.filename is not None:
                _require_snake_case(self.filename, f"{name}.filename")
        else:
            _require_snake_case(self.filename, f"{name}.filename")
        if (self.data_layer in (DataLayerOptions.CLEAR, DataLayerOptions.MODEL)
                and self.file_handler.extension != "parquet" and not self.is_table):
            raise EntityDeclarationError(
                f"{name}: entidade {self.data_layer.value} grava em Parquet ou em tabela "
                f"(HandlerFactory.get_file_handler(\"parquet\"), \"delta\", \"iceberg\" ou \"sql\"); recebeu "
                f"{self.file_handler.extension}."
            )
        declared = set(self.column_names())
        for key in self.primary_key:
            if declared and str(key) not in declared:
                raise EntityDeclarationError(f"{name}.primary_key: coluna '{key}' não está em Columns.")
        if self.subject_key is not None and declared and str(self.subject_key) not in declared:
            raise EntityDeclarationError(f"{name}.subject_key: coluna '{self.subject_key}' não está em Columns.")
        if self.retention is not None and self.retention.after is not None and str(self.retention.after) not in declared:
            raise EntityDeclarationError(f"{name}.retention.after: coluna '{self.retention.after}' não está em Columns.")
        self._validate_governance(name)

    @property
    def is_table(self) -> bool:
        """A entidade grava linhas numa tabela (delta, iceberg ou sql), e não um arquivo."""
        return isinstance(self.file_handler, TableHandler)

    def _validate_table(self, name: str) -> None:
        """O par ``file_handler`` e ``storage_provider`` e o ``save_by`` de uma tabela."""
        provider = self.storage_provider
        handler = self.file_handler
        if not isinstance(handler, TableHandler):
            if not provider.stores_files:
                expected = "iceberg" if provider.provider_name in ICEBERG_PROVIDERS else "sql"
                raise EntityDeclarationError(
                    f"{name}: {type(provider).__name__} guarda tabela, não arquivo {handler.extension}. Use "
                    f"HandlerFactory.get_file_handler(\"{expected}\")."
                )
            if isinstance(self.save_by, SaveByTable):
                raise EntityDeclarationError(f"{name}: SaveByTable vale só para tabela (delta, iceberg ou sql).")
            return
        if not handler.accepts(provider):
            expected = {
                "iceberg": "IcebergStorageProvider ou GlueStorageProvider",
                "sql": "o provedor do banco ou da plataforma (SQLStorageProvider, TSQLStorageProvider, "
                       "UnityCatalogStorageProvider, SnowflakeStorageProvider...)",
            }.get(handler.extension, "um provedor de lake (Azure, OneLake, AWS, Google...)")
            raise EntityDeclarationError(
                f"{name}: tabela {handler.extension} pede {expected}; recebeu {type(provider).__name__}.")
        if isinstance(self.save_by, SaveByFile):
            raise EntityDeclarationError(
                f"{name}: SaveByFile grava arquivos; a tabela {handler.extension} usa SaveByDate, SaveByDatetime, "
                "SaveBySufix ou SaveByTable (no arquivo a arquivo, com WriteMode.MERGE no alvo)."
            )
        declared = self.column_names()
        if not declared:
            raise EntityDeclarationError(f"{name}: tabela {handler.extension} pede as colunas em Columns.")
        reserved = [c for c in declared if c in LIB_TABLE_COLUMNS]
        if reserved:
            raise EntityDeclarationError(f"{name}.Columns: {', '.join(reserved)} é coluna da lib na tabela; use outro nome.")

    def _validate_governance(self, name: str) -> None:
        """Tipos dos campos de governança: o check cobra o conteúdo; aqui só o tipo errado falha."""
        checks = (
            ("domain", self.domain, Domain, "Domains.<NOME> (governance/domains.py)"),
            ("certified_by", self.certified_by, Role, "o Role do steward que certificou"),
            ("retention", self.retention, Retention, "Retention(years=..., then=Erasure...)"),
            ("freshness", self.freshness, Freshness, "Freshness(warn_after_hours=..., error_after_hours=...)"),
            ("classification_floor", self.classification_floor, Classification, "Classification.<NÍVEL>"),
        )
        for attr, value, expected, hint in checks:
            if value is not None and not isinstance(value, expected):
                raise EntityDeclarationError(f"{name}.{attr}: esperado {hint}; recebido {value!r}.")
        try:
            subjects_of(self.subjects)
        except TypeError as exc:
            raise EntityDeclarationError(f"{name}.subjects: {exc} Use Subjects.CUSTOMERS ou uma tupla.") from None

    # --- metadados ----------------------------------------------------------
    @classmethod
    def columns(cls) -> List[Column]:
        """Colunas na ordem do contrato. Texto solto (entidade antiga) vira ``Column`` sem tipo."""
        result = []
        for attr, value in vars(cls.Columns).items():
            if isinstance(value, Column):
                result.append(value)
            elif attr.startswith("_"):  # a docstring e o __module__ também são texto
                continue
            elif isinstance(value, str) and not value.startswith("_") and _COLUMN_NAME.match(value):
                result.append(Column(value))
        return result

    @classmethod
    def column_names(cls) -> List[str]:
        return [str(c) for c in cls.columns()]

    @classmethod
    def is_typed(cls) -> bool:
        """O contrato declara ``Column`` (não só texto solto)."""
        return any(isinstance(v, Column) for v in vars(cls.Columns).values())

    @property
    def tier(self) -> str:
        return self.data_layer.value

    @property
    def name(self) -> str:
        return type(self).__name__

    @property
    def classification(self) -> Classification:
        """Calculada: sensível ou de menores vira RESTRICTED; com dado pessoal, no mínimo CONFIDENTIAL."""
        return classify(personal_columns(self).values(), self.subjects, self.classification_floor)

    @classmethod
    def sample(cls, date_reference: Optional[datetime] = None, path_sufix: Optional[str] = None) -> "BaseEntity":
        """Instância de exemplo para inspecionar a entidade sem ler dado (docs, check, path)."""
        params = [p for p in inspect.signature(cls.__init__).parameters.values() if p.name != "self"]
        kwargs: Dict[str, Any] = {}
        for param in params:
            if param.name == "date_reference":
                kwargs["date_reference"] = date_reference or datetime(2026, 12, 18, 9, 5)
            elif param.name == "path_sufix":
                kwargs["path_sufix"] = path_sufix or "exemplo"
            elif param.default is inspect.Parameter.empty and param.kind not in (param.VAR_POSITIONAL, param.VAR_KEYWORD):
                raise EntityDeclarationError(
                    f"{cls.__name__}.__init__ pede '{param.name}'; uma entidade pede só date_reference ou path_sufix."
                )
        instance = cls(**kwargs)
        if instance.is_legacy and date_reference is not None:
            instance.date_reference = date_reference
        return instance

    def describe(self) -> Dict[str, Any]:
        """Metadados da entidade para manifest, catálogo e docs (sem tocar no lake)."""
        layout = None if self.is_legacy else type(self.save_by).__name__
        return {
            "name": self.name,
            "module": type(self).__module__,
            "description": (inspect.getdoc(type(self)) or "").split("\n", 1)[0],
            "tier": self.tier,
            "path_prefix": self.path_prefix,
            "filename": self.filename,
            "format": self.file_handler.extension,
            "storage": self.storage_provider.describe(),
            "save_by": layout,
            "legacy": self.is_legacy,
            "layout": None if self.is_legacy else self.layout(),
            "columns": [c.describe() for c in self.columns()],
            "typed": self.is_typed(),
            "primary_key": [str(c) for c in self.primary_key],
            "domain": self.domain.name if self.domain is not None else None,
            "owner": self.domain.owner.name if self.domain is not None and self.domain.owner else None,
            "freshness": None if self.freshness is None else {
                "warn_after_hours": self.freshness.warn_after_hours,
                "error_after_hours": self.freshness.error_after_hours,
            },
            "subject_key": None if self.subject_key is None else str(self.subject_key),
            "retention": None if self.retention is None else {
                "years": self.retention.years,
                "days": self.retention.days,
                "after": None if self.retention.after is None else str(self.retention.after),
                "then": self.retention.then.value,
            },
            "classification": self.classification.value,
            "pii_columns": list(personal_columns(self)),
            "subjects": [s.value for s in subjects_of(self.subjects)],
            "certified_by": None if self.certified_by is None else getattr(self.certified_by, "name", str(self.certified_by)),
            "version": self.version,
            "checks": [name for name, _options in self._checks()],
        }

    # --- caminho -----------------------------------------------------------
    def _legacy_layout(self, kind: str) -> SaveBy:
        if kind == "sufix":
            if not self.path_sufix:
                raise ValueError("path_sufix deve ser definido para leitura e escrita por sufixo")
            return SaveBySufix(self.path_sufix)
        if self.date_reference is None:
            raise ValueError("date_reference deve ser definida para leitura e escrita por data")
        if kind == "datetime":
            return SaveByDatetimeLegacy(self.date_reference)
        if kind == "file":
            return SaveByFile(self.date_reference)
        return SaveByDate(self.date_reference)

    def _layout_for(self, kind: str) -> SaveBy:
        if self.is_legacy:
            return self._legacy_layout(kind)
        if not isinstance(self.save_by, _LAYOUTS[kind]):
            raise LayoutError(
                f"{self.name} grava {self.save_by.label} ({type(self.save_by).__name__}); "
                f"use os métodos *_by_{self.save_by.method_suffix}, não *_by_{kind}."
            )
        return self.save_by

    def _path(self, layout: SaveBy, file_name: Optional[str] = None) -> str:
        """O único lugar que monta caminho: camada/prefixo/pasta/nome (ou a tabela e a parte dela)."""
        if isinstance(self.file_handler, TableHandler):
            table = self.file_handler.table_name(self)
            value = layout.partition_value()
            return table if value is None else f"{table}/{layout.partition_column}={layout.partition_text(value)}"
        name = layout.file_name(file_name if file_name is not None else self.filename or "", self.file_handler.extension)
        return f"{self.data_layer.value}/{self.path_prefix}/{layout.folder()}/{name}"

    def output_name(self, written_at: datetime) -> str:
        """Nome de um arquivo desta entidade fora do raw: ``<filename>_<timestamp>.<extensão>``."""
        return SaveByFile.output_name(self.filename or "", self.file_handler.extension, written_at)

    def is_output_name(self, name: str) -> bool:
        """``name`` é ``<filename>_<timestamp>.<extensão>`` desta entidade?"""
        return SaveByFile.is_output_name(name, self.filename or "", self.file_handler.extension)

    def _require_output_name(self, file_name: str) -> None:
        """Fora do raw, uma entidade ``SaveByFile`` só grava com o nome da saída (``output_name``)."""
        if self.data_layer is DataLayerOptions.RAW or self.is_output_name(file_name):
            return
        example = self.output_name(datetime(2026, 12, 21, 14, 47, 10, 123456, tzinfo=timezone.utc))
        raise OutputNameRequired(
            f"{self.name} ({self.tier}) grava por arquivo fora do raw e o nome recebido não é o nome da saída "
            f"(<filename>_<timestamp UTC>.{self.file_handler.extension}). Onde: write_data_by_file de {self.name}. "
            f"Como corrigir: grave com entidade.output_name(instante) (ex.: {example}); o pipeline arquivo a "
            "arquivo já faz isso. Nada foi gravado: o nome de origem não sai do raw."
        )

    def _names_outputs(self) -> bool:
        """Entidade ``SaveByFile`` fora do raw: cada arquivo se chama ``<filename>_<timestamp UTC>.<ext>``."""
        return isinstance(self.save_by, SaveByFile) and self.data_layer is not DataLayerOptions.RAW

    def layout(self) -> str:
        """Caminho com marcadores: ``clear/vendas/x/{yyyy}/{mm}/{yyyy}.{mm}.{dd}/x.parquet``."""
        layout = self.save_by if not self.is_legacy else self._legacy_layout("date")
        if isinstance(self.file_handler, TableHandler):
            table = self.file_handler.table_name(self)
            return f"{table}/{layout.partition_column}={layout.partition_cli}" if layout.partition_column else table
        file_part = layout.cli_file(self.filename or "", self.file_handler.extension)
        if not self.is_legacy and self._names_outputs():
            file_part = f"{self.filename}_{{timestamp}}.{self.file_handler.extension}"
        return f"{self.data_layer.value}/{self.path_prefix}/{layout.cli_folder}/{file_part}"

    def path_doc(self) -> str:
        """Bloco da docstring que mostra onde a entidade grava (gerado pelo create-data, conferido pelo check)."""
        layout = self.save_by
        if self.is_table:
            return self._table_doc(layout)
        file_part = layout.doc_file(self.filename or "", self.file_handler.extension)
        if self._names_outputs():
            file_part = f"{self.filename}_<timestamp UTC>.{self.file_handler.extension}"
        pattern = f"{self.data_layer.value}/{self.path_prefix}/{layout.doc_folder}/{file_part}"
        if isinstance(layout, SaveBySufix):
            example_label = f"exemplo {layout.path_sufix!r}"
            example = self._path(layout)
        elif isinstance(layout, SaveByFile) and self._names_outputs():
            example_label = f"exemplo {layout.date_reference:%Y-%m-%d}"
            moment = datetime.combine(layout.date_reference.date(), time(10, 15, 0, 123456), tzinfo=timezone.utc)
            example = self._path(layout, self.output_name(moment))
        elif isinstance(layout, SaveByFile):
            example_label = f"exemplo {layout.date_reference:%Y-%m-%d}"
            example = self._path(layout, "nome_do_arquivo.ext")
        elif isinstance(layout, SaveByDatetime):
            example_label = f"exemplo {layout.date_reference:%Y-%m-%d %H:%M}"
            example = self._path(layout)
        elif isinstance(layout, SaveByDate):
            example_label = f"exemplo {layout.date_reference:%Y-%m-%d}"
            example = self._path(layout)
        else:
            raise LayoutError(f"{self.name}: save_by {type(layout).__name__} desconhecido.")
        container = self.storage_provider.container or "(sem container declarado)"
        return (
            f"Grava {layout.label} ({type(layout).__name__}) no container {container}:\n"
            f"    {pattern}\n"
            f"    {example_label}: {example}"
        )

    def _table_doc(self, layout: SaveBy) -> str:
        """O ``path_doc`` de uma tabela: o nome e, se houver, a coluna da lib que separa as partes."""
        table = self._path(SaveByTable())
        where = f"{layout.label} ({type(layout).__name__}) na tabela {self.file_handler.extension} de " \
                f"{self.storage_provider.container}"
        if layout.partition_column is None:
            return f"Grava {where}:\n    {table}"
        text = layout.partition_text(layout.partition_value())
        return (f"Grava {where}:\n    {table}/{layout.partition_column}={layout.partition_doc}\n"
                f"    exemplo {text}: {self._path(layout)}")

    def path_by_date(self) -> str:
        """Caminho que read_data_by_date e write_data_by_date usam."""
        return self._path(self._layout_for("date"))

    def path_by_datetime(self) -> str:
        """Caminho que read_data_by_datetime e write_data_by_datetime usam."""
        return self._path(self._layout_for("datetime"))

    def path_by_sufix(self) -> str:
        """Caminho que read_data_by_sufix e write_data_by_sufix usam."""
        return self._path(self._layout_for("sufix"))

    def path_by_table(self) -> str:
        """Tabela que read_data_by_table e write_data_by_table usam."""
        return self._path(self._layout_for("table"))

    def path_by_file(self, file_name: str) -> str:
        """Caminho de um arquivo recebido, na pasta da data."""
        return self._path(self._layout_for("file"), file_name)

    # apelidos da 1.x
    _build_path_by_date = path_by_date
    _build_path_by_datetime = path_by_datetime
    _build_path_by_sufix = path_by_sufix

    def uri_by_date(self, storage_client: Any) -> str:
        """Endereço completo, com a conta e o container do cliente recebido."""
        return self.storage_provider.url(self.path_by_date(), storage_client)

    def uri_by_datetime(self, storage_client: Any) -> str:
        return self.storage_provider.url(self.path_by_datetime(), storage_client)

    def uri_by_sufix(self, storage_client: Any) -> str:
        return self.storage_provider.url(self.path_by_sufix(), storage_client)

    def uri_by_table(self, storage_client: Any) -> str:
        return self.storage_provider.url(self.path_by_table(), storage_client)

    def uri_by_file(self, file_name: str, storage_client: Any) -> str:
        return self.storage_provider.url(self.path_by_file(file_name), storage_client)

    # --- leitura ---------------------------------------------------------------
    # ``mask_key``: a chave da máscara (``MaskKey``) que quem lê recebeu. Coluna pessoal HMAC sem ela
    # falha fechado (``MaskKeyMissing``); entidade sem coluna HMAC lê sem chave.
    def read_data_by_date(self, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> Any:
        """Lê a partição da data. Dado pessoal sai mascarado."""
        return self._read(self.path_by_date(), storage_client, mask_key)

    def read_data_by_datetime(self, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> Any:
        """Lê o arquivo da data e hora. Dado pessoal sai mascarado."""
        return self._read(self.path_by_datetime(), storage_client, mask_key)

    def read_data_by_sufix(self, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> Any:
        """Lê o arquivo do sufixo. Dado pessoal sai mascarado."""
        return self._read(self.path_by_sufix(), storage_client, mask_key)

    def read_data_by_table(self, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> Any:
        """Lê a tabela inteira. Dado pessoal sai mascarado."""
        return self._read(self.path_by_table(), storage_client, mask_key)

    def read_data_by_file(self, file_name: str, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> Any:
        """Lê um arquivo recebido na data. Dado pessoal sai mascarado."""
        return self._read(self.path_by_file(file_name), storage_client, mask_key)

    def list_files_by_date(self, storage_client: Any = None) -> List[str]:
        """Nomes dos arquivos gravados na pasta da data (SaveByFile)."""
        layout = self._layout_for("file")
        folder = f"{self.data_layer.value}/{self.path_prefix}/{layout.folder()}"
        paths = self.storage_provider.list_paths(folder, storage_client)
        return sorted(p.rsplit("/", 1)[-1] for p in paths if p.rsplit("/", 1)[0] == folder)

    def stat_by_file(self, file_name: str, storage_client: Any = None) -> ObjectInfo:
        """Metadado (tamanho, horário de gravação, etag) de um arquivo recebido na data, sem ler o conteúdo."""
        return self.storage_provider.stat(self.path_by_file(file_name), storage_client)

    # --- partições e frescor (só metadado, nunca o conteúdo) ---------------------------
    def partition_prefix(self) -> str:
        """Pasta da entidade no container (``<camada>/<path_prefix>``) ou o nome da tabela."""
        if self.is_table:
            return self._path(SaveByTable())
        return f"{self.data_layer.value}/{self.path_prefix}"

    def address(self, storage_client: Any) -> DatasetAddress:
        """Onde a entidade mora, sem a partição, com o nome que os catálogos usam (OpenLineage)."""
        return self.storage_provider.address(self.partition_prefix(), storage_client)

    def last_partition(self, storage_client: Any = None) -> Optional["Partition"]:
        """Partição mais recente (pela data do layout ou, por sufixo, a última gravada) e quando foi gravada."""
        prefix = self.partition_prefix()
        if self.is_table:
            parts = self.table_partitions(storage_client)
            return max(parts, key=lambda p: (p.day or date.min, p.written_at), default=None)
        paths = [p for p in self.storage_provider.list_paths(prefix, storage_client) if p.startswith(prefix + "/")]
        if not paths:
            return None
        layout = self.save_by if not self.is_legacy else self._legacy_layout("date")
        if isinstance(layout, SaveBySufix):
            written = {p: self.storage_provider.last_modified(p, storage_client) for p in paths}
            newest = max(written, key=written.__getitem__)
            rest = ParquetParts.owner(newest)[len(prefix) + 1:]
            folder = rest.rsplit("/", 1)[0] if "/" in rest else ""
            files = [p for p in paths if p.startswith(f"{prefix}/{folder}/")] if folder else [newest]
            return Partition(prefix, folder or newest, None, written[newest], len({ParquetParts.owner(p) for p in files}))
        by_day: Dict[date, List[str]] = {}
        for path in paths:
            match = _DATE_FOLDER.search(path[len(prefix):])
            if match:
                day = date(int(match.group(3)), int(match.group(4)), int(match.group(5)))
                by_day.setdefault(day, []).append(path)
        while by_day and not self._holds_data(by_day[max(by_day)], storage_client):
            del by_day[max(by_day)]
        if not by_day:
            return None
        day = max(by_day)
        files = sorted(by_day[day])
        written_at = max(self.storage_provider.last_modified(p, storage_client) for p in files)
        return Partition(prefix, day.isoformat(), day, written_at, len({ParquetParts.owner(p) for p in files}))

    def freshness_status(self, storage_client: Any, now: datetime) -> "FreshnessStatus":
        """Idade da partição mais recente comparada com ``freshness``."""
        if now is None or not isinstance(now, datetime):
            raise ValueError("freshness_status pede now (datetime, de preferência em UTC).")
        now = now if now.tzinfo is not None else now.replace(tzinfo=_UTC)
        prefix = self.partition_prefix()
        if self.freshness is None:
            return FreshnessStatus(self.name, "none", prefix, message="sem freshness declarado")
        partition = self.last_partition(storage_client)
        warn_h, error_h = self.freshness.warn_after_hours, self.freshness.error_after_hours
        if partition is None:
            return FreshnessStatus(
                self.name, "error", prefix, warn_after_hours=warn_h, error_after_hours=error_h,
                message=f"nenhuma partição encontrada em {prefix}/",
            )
        age = (now - partition.written_at).total_seconds() / 3600
        status = "ok"
        if error_h is not None and age > error_h:
            status = "error"
        elif warn_h is not None and age > warn_h:
            status = "warn"
        return FreshnessStatus(
            self.name, status, prefix, partition=partition.partition, written_at=partition.written_at,
            age_hours=age, warn_after_hours=warn_h, error_after_hours=error_h, files=partition.files,
        )

    def _holds_data(self, paths: Sequence[str], storage_client: Any) -> bool:
        """Algum arquivo vale? As partes que o Spark ainda está gravando, ou que uma queda deixou, não contam."""
        owners = {p: ParquetParts.owner(p) for p in paths}
        if any(path == owner for path, owner in owners.items()):
            return True
        return any(self.part_paths(owner, storage_client) for owner in set(owners.values()))

    def _read_dtypes(self) -> Dict[str, Any]:
        return {str(c): c.dtype for c in self.columns()}

    # --- tabela -------------------------------------------------------------------
    def _table(self, storage_client: Any) -> Tuple["TableHandler", TableRef]:
        """O handler e a tabela da entidade, com o schema do contrato e as colunas da lib."""
        import pyarrow as pa

        handler = self.file_handler
        if not isinstance(handler, TableHandler):
            raise StorageUnsupported(f"{self.name} grava arquivo {handler.extension}, não tabela.")
        personal = tuple(personal_columns(self))
        masked = () if self.data_layer is DataLayerOptions.RAW else personal
        fields = [pa.field(str(c), _arrow_type(c, str(c) in masked) or pa.string()) for c in self.columns()]
        partition = self.save_by.partition_column
        if partition is not None:
            value = self.save_by.partition_value()
            kind = pa.timestamp("us") if isinstance(value, datetime) else pa.date32() if isinstance(value, date) else pa.string()
            fields.append(pa.field(partition, kind))
        fields.append(pa.field(WRITTEN_AT, pa.timestamp("us", tz="UTC")))
        table = TableRef(name=self.partition_prefix(), provider=self.storage_provider, client=storage_client,
                         schema=pa.schema(fields), contract=tuple(self.column_names()), personal=personal,
                         partition=partition, about=inspect.cleandoc(type(self).__doc__ or "").split("\n", 1)[0],
                         notes=self._catalog_notes())
        return handler.for_client(self.storage_provider, storage_client), table

    def _catalog_notes(self) -> Dict[str, str]:
        """O que o catálogo da plataforma mostra de cada coluna: a descrição e a marca de dado pessoal."""
        notes = {}
        for column in self.columns():
            text = " ".join((column.description or column.definition or "").split())
            mark = f"[dado pessoal: {column.personal.category.value}]" if column.personal is not None else ""
            if text or mark:
                size = self.storage_provider.note_size - len(mark) - 1  # a marca cabe sempre
                notes[str(column)] = f"{text[:size]} {mark}".strip()
        return notes

    def _table_part(self, path: str) -> Any:
        """O valor da coluna de partição de um caminho ``<tabela>/<coluna>=<valor>`` (``None``: a tabela inteira)."""
        text = path[len(self.partition_prefix()):].partition("=")[2]
        return self.save_by.parse_partition(text) if text else None

    def table_partitions(self, storage_client: Any) -> List[Partition]:
        """As partes gravadas da tabela, sem ler o dado: ``prefix`` é o caminho de cada uma."""
        handler, table = self._table(storage_client)
        found = []
        for part in handler.parts(table):
            if part.rows == 0:
                continue
            if part.written_at is None:
                raise TableSchemaError(
                    f"{table.name}: tabela sem {WRITTEN_AT} (não foi gravada pela lib): não dá para saber quando foi gravada."
                )
            day = part.value.date() if isinstance(part.value, datetime) else part.value if isinstance(part.value, date) else None
            text = "" if part.value is None else SaveBy.partition_text(part.value)
            found.append(Partition(table.part_name(part.value), text, day, part.written_at, 1))
        return found

    def path_exists(self, path: str, storage_client: Any) -> bool:
        """O caminho (arquivo, tabela ou parte da tabela) está gravado?"""
        if not self.is_table:
            return bool(self.part_paths(path, storage_client)) or self.storage_provider.exists(path, storage_client)
        handler, table = self._table(storage_client)
        return handler.exists(table, self._table_part(path))

    def _parts(self, path: str, storage_client: Any) -> Optional[ParquetParts]:
        """As partes da partição, onde o Spark pode gravar em partes (Parquet, menos o arquivo a arquivo)."""
        if self.file_handler.extension != "parquet" or isinstance(self.save_by, SaveByFile):
            return None
        return ParquetParts(self.storage_provider, storage_client, path)

    def part_paths(self, path: str, storage_client: Any) -> List[str]:
        """Os arquivos da partição que o Spark gravou em partes; vazio se ela é um arquivo só."""
        parts = self._parts(path, storage_client)
        return parts.paths() if parts is not None else []

    def _load(self, path: str, storage_client: Any) -> Any:
        """O dado como está gravado, sem máscara: só a leitura (que mascara) e o job de retenção chamam."""
        if self.is_table:
            handler, table = self._table(storage_client)
            return handler.load(table, self._table_part(path))
        return self._load_file(path, storage_client)

    def _load_file(self, path: str, storage_client: Any, exact: bool = False) -> Any:
        """O arquivo da partição, ou as partes que o Spark gravou, juntas. ``exact``: para regravar, sem adivinhar tipo."""
        load = self.file_handler.read_exact if exact else self.file_handler.read_data

        def read(paths: Sequence[str]) -> List[Any]:
            return [load(self.storage_provider.get_data_buffer(p, storage_client), self._read_dtypes()) for p in paths]

        parts = self.part_paths(path, storage_client)
        try:
            found = read(parts or [path])
        except StorageNotFound:  # o Spark trocou as partes entre a lista e a leitura: vale a lista nova
            now = self.part_paths(path, storage_client)
            if now == parts:
                raise
            found = read(now or [path])
        return found[0] if len(found) == 1 else concat_frames(found)

    def _save_table(self, data: Any, path: str, storage_client: Any, mode: str = "overwrite") -> None:
        """Grava as linhas na parte da tabela que ``path`` diz, com as colunas da lib."""
        handler, table = self._table(storage_client)
        part = self._required_part(table, path)
        frame = to_polars(data)
        columns = [frame[c] if c in frame.columns else pl.Series(c, [None] * len(frame), dtype=pl.Null) for c in table.contract]
        if table.partition is not None:
            columns.append(pl.Series(table.partition, [part] * len(frame)))
        frame = pl.DataFrame([*columns, pl.Series(WRITTEN_AT, [datetime.now(_UTC)] * len(frame), dtype=pl.Datetime("us", "UTC"))])
        arrow = _to_arrow(frame, {f.name: f.type for f in table.schema}).replace_schema_metadata(None)
        handler.save(table, arrow, part, mode, [str(k) for k in self.primary_key])

    def _delete_table_part(self, path: str, storage_client: Any) -> None:
        handler, table = self._table(storage_client)
        handler.delete(table, self._required_part(table, path))

    def _required_part(self, table: TableRef, path: str) -> Any:
        """A parte que ``path`` diz. Sem ela, numa tabela com partes, a gravação trocaria a tabela inteira."""
        part = self._table_part(path)
        if part is None and table.partition is not None:
            raise StorageUnsupported(f"{self.name}: o caminho não diz a parte ({table.partition}) da tabela {table.name}. Nada foi alterado.")
        return part

    def _purge_table(self, storage_client: Any) -> None:
        """Apaga as versões antigas da tabela: depois da retenção, o histórico não pode guardar o que ela apagou."""
        handler, table = self._table(storage_client)
        handler.purge(table)

    def _read(self, path: str, storage_client: Any, mask_key: Optional[MaskKey]) -> Any:
        data = self._load(path, storage_client)
        if isinstance(data, pl.DataFrame) and self.is_typed():
            self.require_header(data.columns)
            data = self._coerce(data, path)
            data = self._check_personal_rules(data)
        return apply_masks(data, self, mask_key)

    def require_header(self, found: Sequence[str]) -> None:
        """Arquivo sem nenhuma coluna do contrato: sem cabeçalho, a primeira pessoa do CSV viraria nome de coluna."""
        if found and self.is_typed() and not set(found) & set(self.column_names()):
            raise ContractError(ValidationReport(self.name, 0, (RuleResult(
                entity=self.name, rule="cabeçalho", severity="error", failed_rows=1, total_rows=1,
                message=f"{self.name}: nenhuma coluna do arquivo está no contrato ({len(found)} no total). Ele veio sem "
                        "cabeçalho, ou com outro separador? Os nomes não são mostrados porque podem ser dado",
            ),)))

    def mask(self, df: Any, mask_key: Optional[MaskKey]) -> Any:
        """Aplica a máscara nas colunas pessoais (o que todo read_data_by_* faz antes de devolver)."""
        return apply_masks(df, self, mask_key)

    def _coerce(self, df: pl.DataFrame, path: Optional[str] = None) -> pl.DataFrame:
        masked = masked_in_values(df, self)  # pelo valor, nunca pelo marcador do arquivo
        converted, problems = [], []
        for column in self.columns():
            if column not in df.columns or column.dtype is None or str(column) in masked:
                continue
            try:
                converted.append(_convert_series(df[str(column)], column))
            except (ValueError, TypeError, InvalidOperation, OverflowError):
                problems.append(self._type_problem(column, df))
        if problems:
            raise ContractError(ValidationReport(self.name, len(df), tuple(problems)), path=None)
        return with_attrs(df.with_columns(converted), frame_attrs(df))  # type: ignore[no-any-return]

    def _type_problem(self, column: Column, df: pl.DataFrame) -> RuleResult:
        """Valor que não converte para o tipo do contrato."""
        series = df[str(column)]
        failing = unconvertible_rows(series, column)
        return RuleResult(
            entity=self.name, rule="tipo", severity="error", failed_rows=int(failing.sum()) or len(df),
            total_rows=len(df), column=str(column),
            message=type_problem_message(self.name, str(column), dtype_name(column.dtype), series, failing),
        )

    def _check_personal_rules(self, df: pl.DataFrame) -> pl.DataFrame:
        """Roda as regras das colunas pessoais no valor aberto, antes da máscara; guarda só o resultado."""
        masked = masked_in_values(df, self)
        results = []
        for column in self.columns():
            if column.personal is None or str(column) not in df.columns or str(column) in masked:
                continue
            for rule in column.rules:
                results.append(self._run_rule(rule, column, df).to_dict())
        return with_attrs(df, {**frame_attrs(df), PERSONAL_CHECKS_ATTR: {self.name: results}}) if results else df

    # --- contrato ----------------------------------------------------------------
    def conform(self, df: Any) -> pl.DataFrame:
        """Colunas na ordem do contrato, tipos convertidos, default aplicado; recusa coluna a mais em clear e model."""
        if not is_frame(df):
            raise TypeError(f"{self.name}.conform espera um DataFrame (Polars ou pandas); recebeu {type(df).__name__}.")
        df = to_polars(df)
        columns = self.columns()
        if not columns:
            return df  # type: ignore[no-any-return]
        names = [str(c) for c in columns]
        present = list(df.columns)
        problems = []
        missing = [c for c in columns if str(c) not in present and not c.has_default]
        for column in missing:
            problems.append(RuleResult(
                entity=self.name, rule="coluna ausente", severity="error", failed_rows=len(df), total_rows=len(df),
                column=str(column), message=f"{self.name}: coluna '{column}' do contrato não veio no DataFrame",
            ))
        extras = [c for c in present if c not in names]
        if extras and (self.is_table or self.data_layer in (DataLayerOptions.CLEAR, DataLayerOptions.MODEL)):
            problems.append(RuleResult(
                entity=self.name, rule="coluna a mais", severity="error", failed_rows=len(df), total_rows=len(df),
                message=f"{self.name} ({self.tier}): colunas fora do contrato: {', '.join(shown_column_names(extras))}",
            ))
        if problems:
            raise ContractError(ValidationReport(self.name, len(df), tuple(problems)))
        masked = masked_in_values(df, self)  # token já mascarado continua texto; valor aberto vai para o tipo
        out = []
        for column in columns:
            key = str(column)
            values = df[key] if key in present else pl.Series(key, [None] * len(df), dtype=pl.Null)
            try:
                if key in masked:
                    out.append(text(self._with_default(values, column) if column.has_default else values))
                    continue
                nulls = null_mask(values)
                found = _convert_series(values, column)
                if column.has_default and column.default is not None and nulls.any():
                    # os dois já no tipo do contrato: no tipo que chegou, o padrão 0.5 viraria 0 numa coluna de inteiros
                    padding = _convert_series(series_of(key, [column.default]), column)
                    if column.dtype is None and padding.dtype != found.dtype:
                        found = self._with_default(values, column)
                    else:
                        found = found.zip_with(~nulls, padding.new_from_index(0, len(found)))
                out.append(found)
            except (ValueError, TypeError, InvalidOperation, OverflowError):
                problems.append(self._type_problem(column, df))
        if problems:
            raise ContractError(ValidationReport(self.name, len(df), tuple(problems)))
        return with_attrs(pl.DataFrame([*out, *(df[extra] for extra in extras)]), frame_attrs(df))  # type: ignore[no-any-return]

    @staticmethod
    def _with_default(values: pl.Series, column: Column) -> pl.Series:
        """O ``default`` da coluna no lugar de cada nulo."""
        nulls = null_mask(values)
        if column.default is None or not nulls.any():
            return values
        if values.dtype == pl.Null:
            return series_of(values.name, [column.default] * len(values))
        try:
            given = pl.Series(values.name, [column.default])
            filled = given.cast(values.dtype)
            if filled.dtype != pl.String and filled.cast(given.dtype)[0] != column.default:
                raise TypeError("o tipo que veio perderia parte do padrão")
            return values.zip_with(~nulls, pl.select(pl.repeat(filled[0], len(values), dtype=values.dtype)).to_series())
        except (pl.exceptions.PolarsError, TypeError):  # o padrão não cabe no tipo que veio: o contrato converte
            return series_of(values.name, [column.default if is_null(v) else v for v in values.to_list()])

    def _checks(self) -> List[Tuple[str, CheckOptions]]:
        found = []
        for attr in dir(type(self)):
            options = getattr(getattr(type(self), attr, None), _CHECK_ATTR, None)
            if options is not None:
                found.append((attr, options))
        return found

    def _sample(self, df: pl.DataFrame, rows: pl.Series, extra: Sequence[str] = ()) -> Tuple[Dict[str, Any], ...]:
        """Até 5 linhas que falharam."""
        shown = sample_shown_columns(self)
        keys = [str(k) for k in self.primary_key if str(k) in df.columns]
        wanted = list(dict.fromkeys([*keys, *[c for c in extra if c in df.columns]]))
        if not wanted:
            wanted = df.columns[:3]
        hidden = {c for c in wanted if c not in shown}
        sample = []
        for n in rows.arg_true()[:SAMPLE_ROWS]:
            row = {k: df[k][n] for k in wanted if k not in hidden}
            sample.append({k: (REDACTED if k in hidden else (None if is_null(row[k]) else str(row[k]))) for k in wanted})
        return tuple(sample)

    def _run_rule(self, rule: Rule, column: Column, df: pl.DataFrame) -> RuleResult:
        try:
            failing = rule.failing(df[str(column)])
        except Exception as exc:
            raise self._rule_failure(f"a regra {rule.name} de {self.name}.{column}", exc, rule.engine) from None
        count = int(failing.sum())
        return RuleResult(
            entity=self.name, rule=rule.name, severity=rule.severity, failed_rows=count, total_rows=len(df),
            column=str(column), sample=self._sample(df, failing, [str(column)]) if count else (),
        )

    def validate(self, df: Any, rows_only: bool = False) -> ValidationReport:
        """
        Roda primary_key, nulidade, rules e @check. Devolve o relatório; não levanta.

        ``rows_only``: só as regras que olham uma linha por vez. É o que cada nó do Spark confere na sua parte; a chave
        repetida, o ``unique`` e o ``min_rows`` o pipeline confere no conjunto.
        """
        if not is_frame(df):
            raise TypeError(f"{self.name}.validate espera um DataFrame (Polars ou pandas); recebeu {type(df).__name__}.")
        df = to_polars(df)
        results: List[RuleResult] = []
        masked = masked_in_values(df, self)  # regra que não vale para token só é pulada se o valor é token
        precomputed = (frame_attrs(df).get(PERSONAL_CHECKS_ATTR) or {}).get(self.name, [])
        for column in self.columns():
            key = str(column)
            if key not in df.columns:
                results.append(RuleResult(
                    entity=self.name, rule="coluna ausente", severity="error", failed_rows=len(df),
                    total_rows=len(df), column=key, message=f"{self.name}: coluna '{key}' do contrato não veio no DataFrame",
                ))
                continue
            if not column.nullable:
                results.append(self._run_rule(rules.not_null(), column, df))
            for position, rule in enumerate(column.rules):
                if rows_only and rule.kind not in ROW_RULES:
                    continue
                if key in masked and not rule.applies_to_masked:
                    done = [r for r in precomputed if r["column"] == key and r["rule"] == rule.name]
                    if done:  # com nome repetido, cada regra fica com o resultado dela
                        item = done[min(sum(r.name == rule.name for r in column.rules[:position]), len(done) - 1)]
                        results.append(RuleResult(
                            entity=self.name, rule=rule.name, severity=item["severity"], failed_rows=item["failed_rows"],
                            total_rows=item["total_rows"], column=key, sample=tuple(item["sample"]),
                        ))
                    else:
                        results.append(RuleResult(
                            entity=self.name, rule=rule.name, severity=rule.severity, failed_rows=0, total_rows=len(df),
                            column=key, message=f"{rule.name} conferida antes da máscara", skipped=True,
                        ))
                    continue
                results.append(self._run_rule(rule, column, df))
        results.extend(self._validate_primary_key(df, rows_only))
        opened = frame_attrs(df).get(_OPEN_CHECKS) or {}
        for attr, options in self._checks():
            if attr in opened:
                results.append(opened[attr])
            elif options.each_row or not rows_only:
                results.append(self.run_check(attr, options, df))
        if self.min_rows is not None and not rows_only:
            results.append(self.enough_rows(len(df)))
        return ValidationReport(entity=self.name, rows=len(df), results=tuple(results))

    def enough_rows(self, rows: int) -> RuleResult:
        """O resultado do ``min_rows``."""
        enough = rows >= (self.min_rows or 0)
        return RuleResult(
            entity=self.name, rule=f"min_rows({self.min_rows})", severity="error", failed_rows=0 if enough else 1,
            total_rows=rows, message="" if enough else f"{self.name}: {plural(rows, 'linha')}, mínimo {self.min_rows}",
        )

    def run_check(self, attr: str, options: CheckOptions, df: pl.DataFrame) -> RuleResult:
        """O resultado de um ``@check`` em ``df``."""
        violating = self._violating(attr, options, df)
        count = len(violating)
        return RuleResult(
            entity=self.name, rule=attr, severity=options.severity, failed_rows=count, total_rows=len(df),
            message=self.check_message(attr, count),
            sample=self._sample(violating, pl.Series([True] * count, dtype=pl.Boolean)) if count else (),
        )

    def _violating(self, attr: str, options: CheckOptions, df: pl.DataFrame) -> pl.DataFrame:
        """Violam a regra as linhas que o método devolve (ou que a expressão ou ``Series`` booleana marca)."""
        frame = to_pandas(df) if options.engine == "pandas" else df
        try:
            found = getattr(self, attr)(frame)
            if options.engine != "pandas" and _picked_columns(df, found):
                raise TypeError("df[máscara] escolhe colunas no Polars")
            if isinstance(found, pl.Expr) or (isinstance(found, pl.Series) and found.dtype == pl.Boolean):
                found = df.filter(found)
            elif type(found).__name__ == "Series" and is_pandas(frame):
                found = frame[found.fillna(False).astype(bool)]
        except Exception as exc:  # a regra roda no valor aberto: o texto do erro pode repetir um dado pessoal
            raise self._rule_failure(f"@check {self.name}.{attr}", exc, options.engine) from None
        if not is_frame(found):
            raise TypeError(f"@check {self.name}.{attr} deve devolver as linhas que violam (DataFrame).")
        return to_polars(found)

    @staticmethod
    def _rule_failure(rule: str, exc: Exception, engine: str = "polars") -> TypeError:
        """O erro de uma regra que não rodou: o tipo e a linha do código, nunca o texto (só no ``--verbose``)."""
        verbose_log.debug("%s em %s: %s", type(exc).__name__, rule, verbose_text(str(exc)))
        frames = traceback.extract_tb(exc.__traceback__)
        where = f", {PurePath(frames[-1].filename).name}:{frames[-1].lineno}" if frames else ""
        if engine == "pandas":
            return TypeError(f"{rule} falhou ({type(exc).__name__}{where}). Rode com --verbose para ver o texto do erro.")
        return TypeError(
            f"{rule} falhou com o DataFrame do Polars ({type(exc).__name__}{where}). Como corrigir: escreva "
            "a regra em Polars (df.filter(pl.col(...) > ...)) ou, se ela é em pandas, declare engine=\"pandas\". "
            "Rode com --verbose para ver o texto do erro."
        )

    def check_message(self, attr: str, count: int) -> str:
        """A mensagem de um ``@check`` que falhou em ``count`` linhas."""
        doc = (getattr(type(self), attr).__doc__ or attr).strip().split("\n", 1)[0]
        return f"{self.name}.{attr}: {doc} ({plural(count, 'linha')})" if count else ""

    def _validate_primary_key(self, df: pl.DataFrame, rows_only: bool = False) -> List[RuleResult]:
        keys = [str(k) for k in self.primary_key]
        if not keys or any(k not in df.columns for k in keys):
            return []
        nulls = pl.select(pl.any_horizontal([null_mask(df[k]) for k in keys])).to_series()
        count = int(nulls.sum())
        results = [RuleResult(
            entity=self.name, rule="primary_key not_null", severity="error", failed_rows=count, total_rows=len(df),
            message=self.key_null_message(count), sample=self._sample(df, nulls) if count else (),
        )]
        if rows_only:
            return results
        repeated = (df.filter(~nulls).select(keys).group_by(keys, maintain_order=True).len(_ROWS)
                    .filter(pl.col(_ROWS) > 1).sort(_ROWS, descending=True, maintain_order=True))
        shown = [(*row[:-1], int(row[-1])) for row in repeated.head(SAMPLE_ROWS).iter_rows()]
        return [*results, self.repeated_keys(len(repeated), int(repeated[_ROWS].sum()), len(df), shown)]

    def key_null_message(self, count: int) -> str:
        label = f"{self.name}.primary_key ({', '.join(map(str, self.primary_key))})"
        return f"{label} com nulo em {plural(count, 'linha')}" if count else ""

    def repeated_keys(self, groups: int, rows: int, total: int, sample: Sequence[Tuple[Any, ...]]) -> RuleResult:
        """O resultado da chave repetida: quantas chaves, quantas linhas e até 5 chaves (com o total de linhas no fim)."""
        keys = [str(k) for k in self.primary_key]
        shown = sample_shown_columns(self)
        return RuleResult(
            entity=self.name, rule="primary_key unique", severity="error", failed_rows=rows, total_rows=total,
            message=(f"{self.name}.primary_key ({', '.join(keys)}) duplicada em {plural(groups, 'chave')} "
                     f"({rows} de {plural(total, 'linha')})") if rows else "",
            sample=tuple({**{k: (str(v) if k in shown else REDACTED) for k, v in zip(keys, item[:-1], strict=True)},
                          "linhas": item[-1]} for item in sample),
        )

    # --- gravação ----------------------------------------------------------------
    # ``mask_key``: fora do raw a gravação mascara de novo (confere cada valor); coluna HMAC sem a chave
    # falha fechado (``MaskKeyMissing``). No raw a chave não é usada: o raw guarda o dado como veio.
    def write_data_by_date(self, data: Any, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> str:
        """Valida o contrato e grava na partição da data. Devolve o caminho gravado."""
        return self._write(data, self.path_by_date(), storage_client, mask_key)

    def write_data_by_datetime(self, data: Any, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> str:
        """Valida o contrato e grava no arquivo da data e hora. Devolve o caminho gravado."""
        return self._write(data, self.path_by_datetime(), storage_client, mask_key)

    def write_data_by_sufix(self, data: Any, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> str:
        """Valida o contrato e grava no arquivo do sufixo. Devolve o caminho gravado."""
        return self._write(data, self.path_by_sufix(), storage_client, mask_key)

    def write_data_by_table(self, data: Any, storage_client: Any = None, mask_key: Optional[MaskKey] = None) -> str:
        """Valida o contrato e troca o conteúdo da tabela inteira. Devolve o nome da tabela."""
        return self._write(data, self.path_by_table(), storage_client, mask_key)

    def write_data_by_file(self, data: Any, file_name: str, storage_client: Any = None,
                           mask_key: Optional[MaskKey] = None) -> str:
        """Valida o contrato e grava o arquivo, na pasta da data."""
        self._require_output_name(file_name)
        return self._write(data, self.path_by_file(file_name), storage_client, mask_key)

    def _write(self, data: Any, path: str, storage_client: Any, mask_key: Optional[MaskKey],
               table_mode: str = "overwrite") -> str:
        """Valida, mascara e grava. ``table_mode``: overwrite, append ou merge, que a tabela faz sem reler tudo."""
        self.storage_provider.validate_client(storage_client)
        schema = None
        if self.file_handler.tabular:
            if not is_frame(data):
                raise TypeError(f"{self.name} grava {self.file_handler.extension}: passe um DataFrame (Polars ou pandas).")
            data = self.conform(data)
            report = self.validate(data)
            self.last_report = report
            if report.errors:
                raise ContractError(report, path=path)
            if self.data_layer is not DataLayerOptions.RAW:
                data = apply_masks(data, self, mask_key)  # confere cada valor: o marcador herdado do read não vale
                self._require_unique_masked_key(data, path)
            else:
                data = with_attrs(data, {**frame_attrs(data), MASKED_ATTR: masked_in_values(data, self)})  # descreve o valor
            if self.is_table:
                if table_mode == "append":
                    self._refuse_repeated_keys(data, path, storage_client)
                self._save_table(data, path, storage_client, table_mode)
                return path
            schema = self._arrow_schema(data)
        buffer = BytesIO()
        self.file_handler.write_data(data, buffer, schema=schema)
        self.storage_provider.save_data_buffer(buffer, path, storage_client)
        parts = self._parts(path, storage_client)
        if parts is not None:  # a gravação anterior pode ter sido do Spark, em partes
            parts.discard()
        return path

    def personal_key(self) -> List[str]:
        """As colunas da chave que são dado pessoal: fora do raw elas são comparadas pelo valor mascarado."""
        if self.data_layer is DataLayerOptions.RAW:
            return []
        personal = personal_columns(self)
        return [str(k) for k in self.primary_key if str(k) in personal and personal[str(k)].effective_mask is Mask.HMAC]

    def _require_unique_masked_key(self, data: pl.DataFrame, path: str) -> None:
        """Duas formas do mesmo valor (CPF com e sem pontos) viram o mesmo token: a chave é conferida de novo."""
        if not self.personal_key():
            return
        failed = tuple(r for r in self._validate_primary_key(data) if r.failed_rows)
        if failed:
            self.last_report = ValidationReport(self.name, len(data), failed)
            raise ContractError(self.last_report, path=path)

    def _refuse_repeated_keys(self, data: pl.DataFrame, path: str, storage_client: Any) -> None:
        """APPEND em tabela: a chave que já está na parte seria linha duplicada, e o contrato recusa."""
        keys = [str(k) for k in self.primary_key]
        if not keys or not self.path_exists(path, storage_client):
            return
        handler, table = self._table(storage_client)
        existing = handler.load(replace(table, contract=tuple(keys)), self._table_part(path))
        current = key_texts(self._coerce(existing), keys)
        repeated = len(key_texts(data, keys).join(current, on=keys, how="semi"))
        if repeated:
            result = self.keys_already_saved(repeated, len(data), path)
            raise ContractError(ValidationReport(self.name, len(data), (result,)), path=path)

    def keys_already_saved(self, repeated: int, total: int, path: str) -> RuleResult:
        """O resultado do APPEND que traz chave já gravada."""
        return RuleResult(
            entity=self.name, rule="primary_key unique", severity="error", failed_rows=repeated, total_rows=total,
            message=f"{self.name}.primary_key ({', '.join(map(str, self.primary_key))}): "
            f"{plural(repeated, 'linha')} com chave que já está em {path}; use WriteMode.MERGE para trocar",
        )

    def _write_combined(self, data: Any, path: str, storage_client: Any,
                        combine: Callable[[pl.DataFrame, Any], Any], write: Callable[[Any], str]) -> str:
        """APPEND e MERGE."""
        self._writing_path: Optional[str] = path
        try:
            existing = self._load_existing_for_write(path, storage_client)
        finally:
            self._writing_path = None
        return write(data if existing is None else combine(existing, data))

    def _load_existing_for_write(self, path: str, storage_client: Any) -> Optional[pl.DataFrame]:
        """Lê o arquivo atual sem máscara, só para APPEND e MERGE."""
        if getattr(self, "_writing_path", None) != path:
            raise UnmaskedReadRefused(
                f"{self.name}: leitura sem máscara só dentro da gravação (APPEND/MERGE em {path}). "
                "Para ler o dado, use read_data_by_* (dado pessoal sai mascarado)."
            )
        if not self.path_exists(path, storage_client):
            return None
        data = self._load_file(path, storage_client, exact=True)
        return self._coerce(data) if self.is_typed() else data

    def comparable_keys(self, data: pl.DataFrame, mask_key: Optional[MaskKey]) -> pl.DataFrame:
        """As colunas da chave como ficam gravadas (no tipo do contrato e com máscara), para casar com o que já existe."""
        keys = [str(k) for k in self.primary_key]
        found = self._coerce(data.select(keys)) if self.is_typed() else data.select(keys)
        return apply_masks(found, self, mask_key) if self.personal_key() else found

    def _joins_masked(self) -> bool:
        """O APPEND e o MERGE desta entidade juntam linha nova a linha já mascarada?"""
        return self.is_typed() and self.data_layer is not DataLayerOptions.RAW and bool(personal_columns(self))

    def open_rows(self, data: pl.DataFrame, existing: pl.DataFrame) -> pl.DataFrame:
        """
        As linhas novas no tipo do contrato, ainda abertas e com as regras da coluna pessoal conferidas. Coluna que já está
        no arquivo e não veio entra nula, como em qualquer junção.
        """
        if not self.is_typed():
            return data
        if not self._joins_masked():
            return self._coerce(data)
        absent = [str(c) for c in self.columns() if str(c) in existing.columns and str(c) not in data.columns]
        data = with_attrs(data.with_columns(pl.lit(None).alias(name) for name in absent), frame_attrs(data))
        return self._check_personal_rules(self.conform(data))

    def as_saved(self, opened: pl.DataFrame, mask_key: Optional[MaskKey]) -> pl.DataFrame:
        """As linhas de ``open_rows`` como ficam no arquivo. O token que está lá não converte para data nem número."""
        return apply_masks(opened, self, mask_key) if self._joins_masked() else opened  # type: ignore[no-any-return]

    def join_saved(self, existing: pl.DataFrame, opened: pl.DataFrame, saved: pl.DataFrame) -> pl.DataFrame:
        """O alvo inteiro, com os ``@check`` já conferidos no valor aberto das linhas novas: depois só há token."""
        attrs = frame_attrs(saved)
        if self._joins_masked() and self._checks():
            attrs[_OPEN_CHECKS] = self._open_checks(existing, opened, saved)
        return with_attrs(concat_frames([existing, saved]), attrs)  # type: ignore[no-any-return]

    def _open_checks(self, existing: pl.DataFrame, opened: pl.DataFrame, saved: pl.DataFrame,
                     only: Optional[Sequence[str]] = None) -> Dict[str, RuleResult]:
        """
        ``each_row`` olha só as linhas novas: as outras passaram por ela quando foram gravadas. O ``@check`` do alvo inteiro
        roda com as linhas novas abertas, para a regra que olha o valor, e depois com todas em token (``_repeated_people``), para
        a que compara linhas: a mesma pessoa só é igual a ela mesma na mesma forma. Basta uma falhar. Coluna pessoal que não é
        texto não tem como vir aberta ao lado do token: ela fica fora da primeira, e a regra que a usa é recusada.
        """
        mixed = [str(c) for c in personal_columns(self) if str(c) in opened.columns
                 and opened[str(c)].dtype not in (pl.String, pl.Null)]
        if existing.is_empty():  # o MERGE que refaz o dia: nenhuma linha em token continua
            mixed = []
        old = existing.drop(mixed, strict=False)
        old_told = self._told_apart(old, self._weak_columns())
        whole, told = (concat_frames([rows, opened.drop(mixed)]) if len(existing) else opened for rows in (old, old_told))
        results = {}
        for attr, options in self._checks():
            if only is not None and attr not in only:
                continue
            if options.each_row:
                results[attr] = self.run_check(attr, options, opened)
                continue
            try:
                found = self.run_check(attr, options, whole)
            except TypeError as exc:
                if not mixed:
                    raise
                raise CheckNeedsOpenValue(
                    f"{exc} No APPEND e no MERGE este @check não recebe {', '.join(mixed)}: nas linhas já gravadas só há o valor "
                    "mascarado. Se a regra olha uma linha por vez, declare @check(each_row=True): ela recebe as linhas novas "
                    "com o valor aberto. Nada foi gravado."
                ) from None
            blurred = None if whole.equals(told) else self._blurred(attr, options, (whole, old), (told, old_told), opened)
            unsure = blurred is not None
            if blurred is not None:  # a carga entra, e a falha que pode ser real continua contada, como alerta
                message = f"{self.check_message(attr, blurred)}. {_MASKED_DOUBT}" if blurred else ""
                found = replace(found, failed_rows=blurred, severity="warn" if blurred else found.severity, message=message, sample=())
            if unsure or not found.failed_rows:
                repeated, doubt = self._repeated_people(attr, options, existing, opened, saved)
                found = repeated or found
                if unsure or doubt is _Doubt.MASK:
                    doubt = _Doubt.MASK
                if doubt and not repeated and len(existing):  # sem linha gravada, a regra já viu tudo aberto
                    self._warn_doubt(attr, doubt)
            elif not self.run_check(attr, options, opened).failed_rows:
                found = replace(found, message=f"{found.message}. {_MASKED_CHECK}")
            results[attr] = found
        return results

    def _blurred(self, attr: str, options: CheckOptions, plain: Tuple[pl.DataFrame, pl.DataFrame],
                 told: Tuple[pl.DataFrame, pl.DataFrame], opened: pl.DataFrame) -> Optional[int]:
        """
        A falha pode vir só da máscara que iguala pessoas nas linhas já gravadas? Cada par é (alvo inteiro, só o gravado), com a
        máscara como está e com um texto por linha. Devolve quantas linhas a regra acusa dos dois jeitos, as que podem ser
        falha de verdade, ou ``None`` se a falha vale como está: a regra não usa a coluna mascarada, ou acusa uma linha nova.
        """
        weak = self._weak_columns()
        common = [name for name in plain[0].columns if name not in weak]
        accused = [self._violating(attr, options, frames[0]) for frames in (plain, told)]
        if accused[0].is_empty() and accused[1].is_empty():
            return None
        rows = self._tally(accused[0], accused[1], common)
        both = min(map(len, accused)) if rows is None else int(rows.select(pl.min_horizontal("__real", "__apart").sum()).item())
        if accused[0].is_empty() or accused[1].is_empty():
            return both
        try:
            alone = self._violating(attr, options, plain[0].drop(weak, strict=False))
            rows = self._tally(accused[0], alone, common)
            if len(alone) == len(accused[0]) and (rows is None or rows.filter(pl.col("__real") != pl.col("__apart")).is_empty()):
                return None
        except TypeError:  # a regra usa a coluna
            pass
        if self.run_check(attr, options, opened).failed_rows or all(
                self._newly_accused(attr, options, frames)[0] for frames in (plain, told)):
            return None
        return both

    def _weak_columns(self) -> List[str]:
        """As colunas pessoais cuja máscara dá o mesmo texto a pessoas diferentes."""
        return [name for name, personal in personal_columns(self).items() if personal.effective_mask is not Mask.HMAC]

    @staticmethod
    def _told_apart(frame: pl.DataFrame, names: Iterable[str]) -> pl.DataFrame:
        """
        As linhas sem valor repetido em ``names``: da segunda vez em diante, o texto ganha um número e mantém o formato. Conta
        nas colunas juntas, porque uma regra pode cruzar duas (o comprador que também é vendedor).
        """
        present = [name for name in names if name in frame.columns]
        if not present or frame.is_empty():
            return frame
        pool = pl.DataFrame({"text": pl.concat([frame[name].cast(pl.String) for name in present])})
        times = pl.int_range(pl.len()).over("text")
        pool = pool.with_columns(pl.when(pl.col("text").is_not_null() & (times > 0))
                                 .then(pl.col("text") + times.cast(pl.String)).otherwise(pl.col("text")).alias("text"))
        return frame.with_columns(pool["text"].slice(n * len(frame), len(frame)).alias(name) for n, name in enumerate(present))

    @staticmethod
    def _plain(values: pl.Series) -> pl.Series:
        """A coluna como texto, só para comparar: lista, estrutura e bytes não convertem no Polars."""
        simple = not (values.dtype.is_nested() or values.dtype in (pl.Binary, pl.Object))
        return values.cast(pl.String) if simple else text(values)

    def _linked(self, existing: pl.DataFrame, opened: pl.DataFrame, saved: pl.DataFrame, names: Sequence[str]) -> pl.DataFrame:
        """
        Os textos das linhas novas que só a máscara iguala: o que já está gravado e o que chegou aberto em mais de uma forma.
        Cada forma, ``text`` (mascarado) e ``open`` (aberto), ganha outro texto em ``mark``, o mesmo em todas as colunas: o texto
        de trás para frente, que guarda o tamanho, e um número se ele já existe ou a partir da segunda forma.
        """
        def texts(frame: pl.DataFrame) -> pl.Series:
            found = [self._plain(frame[name]).alias("text") for name in names if name in frame.columns]
            return pl.concat(found) if found else pl.Series("text", [], dtype=pl.String)

        stored = texts(existing).drop_nulls().unique().to_frame()
        pairs = pl.DataFrame({"text": texts(saved), "open": texts(opened)}).drop_nulls("text").unique().sort("text", "open")
        pairs = pairs.join(stored.with_columns(pl.lit(True).alias("stored")), on="text", how="left", maintain_order="left")
        pairs = pairs.with_columns(pl.int_range(pl.len()).over("text").alias("form"), pl.len().over("text").alias("forms"),
                                   pl.col("text").str.reverse().alias("mark"))
        pairs = pairs.filter(pl.col("stored").is_not_null() | (pl.col("forms") > 1))
        used = pl.concat([stored["text"], pairs["text"]]).unique().to_frame("mark").with_columns(pl.lit(True).alias("used"))
        pairs = pairs.join(used, on="mark", how="left", maintain_order="left")
        fresh = pl.col("used").is_null() & (pl.col("form") == 0)
        mark = pl.when(fresh).then(pl.col("mark")).otherwise(pl.col("mark") + "~" + pl.col("form").cast(pl.String))
        return pairs.select("text", "open", mark.alias("mark"))

    def _unlinked(self, opened: pl.DataFrame, saved: pl.DataFrame, names: Iterable[str], marks: pl.DataFrame) -> pl.DataFrame:
        """As linhas novas com os textos de ``_linked`` trocados: iguais entre si só onde o valor aberto é igual."""
        columns = []
        for name in names:
            if name in saved.columns:
                pairs = pl.DataFrame({"text": self._plain(saved[name]), "open": self._plain(opened[name])})
                found = pairs.join(marks, on=["text", "open"], how="left", nulls_equal=True, maintain_order="left")
                columns.append(found.select(pl.coalesce("mark", "text").alias(name)).to_series())
        return saved.with_columns(columns)

    @staticmethod
    def _comparable(real: pl.DataFrame, apart: pl.DataFrame, columns: Iterable[str]) -> List[str]:
        """As colunas que servem para reconhecer a linha nas duas respostas: lista, estrutura e objeto ficam de fora."""
        return [name for name in columns if name in real.columns and name in apart.columns
                and not any(frame[name].dtype.is_nested() or frame[name].dtype == pl.Object for frame in (real, apart))]

    @staticmethod
    def _tally(real: pl.DataFrame, apart: pl.DataFrame, columns: Sequence[str]) -> Optional[pl.DataFrame]:
        """Quantas vezes cada linha, por ``columns``, sai em ``real`` e em ``apart``; ``None`` se nenhuma coluna serve para comparar."""
        names = BaseEntity._comparable(real, apart, columns)
        if not names:
            return None
        rows = pl.concat([real.select(*names, pl.lit(1).alias("__real"), pl.lit(0).alias("__apart")),
                          apart.select(*names, pl.lit(0).alias("__real"), pl.lit(1).alias("__apart"))], how="vertical_relaxed")
        return rows.group_by(names).agg(pl.col("__real").sum(), pl.col("__apart").sum())

    def _newly_accused(self, attr: str, options: CheckOptions, frames: Tuple[pl.DataFrame, pl.DataFrame],
                       marks: Optional[pl.DataFrame] = None) -> Tuple[bool, bool]:
        """
        Compara as linhas que a regra acusa nos dados como estão e sem a igualdade que só a máscara mostra. Devolve se alguma só é
        acusada por causa dessa igualdade, e se alguma que tem um desses valores é acusada de qualquer jeito.
        """
        real, apart = (self._violating(attr, options, frame) for frame in frames)
        back = {} if marks is None else dict(zip(marks["mark"].to_list(), marks["text"].to_list(), strict=True))
        personal = [name for name in personal_columns(self) if name in self._comparable(real, apart, real.columns)]
        apart = apart.with_columns(pl.col(name).cast(pl.String).replace(back) for name in personal)
        real = real.with_columns(pl.col(name).cast(pl.String) for name in personal)
        rows = self._tally(real, apart, frames[0].columns)
        if rows is None:  # a regra devolve um resumo: só dá para contar
            return len(real) > len(apart), bool(len(real) and len(apart))
        both = rows.filter((pl.col("__real") > 0) & (pl.col("__apart") > 0))
        if personal:
            both = both.filter(pl.any_horizontal(pl.col(name).is_in(list(back.values())) for name in personal))
        return not rows.filter(pl.col("__real") > pl.col("__apart")).is_empty(), not both.is_empty()

    def _repeated_people(self, attr: str, options: CheckOptions, existing: pl.DataFrame, opened: pl.DataFrame,
                         saved: pl.DataFrame) -> Tuple[Optional[RuleResult], Optional[_Doubt]]:
        """
        A falha que só aparece em token: a pessoa da linha nova já está gravada, ou veio no lote em duas formas. A regra roda com
        os tokens como estão e com essa igualdade desfeita, e recusa se acusa uma linha só no primeiro caso. A que olha o
        formato acusa o token nos dois, e isso não diz nada do dado. ``PARTIAL`` e ``REDACT`` dão o mesmo texto a pessoas
        diferentes, e o texto igual não prova nem que é a mesma, nem que é outra: só recusa a falha que aparece com a máscara
        como está e também com um texto por linha. Devolve também por que não deu para saber, se não deu.
        """
        names, weak = list(personal_columns(self)), self._weak_columns()
        masked = concat_frames([existing, saved])
        told = self._told_apart(masked, weak)

        def accused(frame: pl.DataFrame, columns: Sequence[str]) -> Tuple[bool, bool]:
            old, new = frame.head(len(existing)), frame.tail(len(saved))
            marks = self._linked(old, opened, new, columns)
            if marks.is_empty():
                return False, False
            return self._newly_accused(attr, options, (frame, concat_frames([old, self._unlinked(opened, new, columns, marks)])), marks)

        try:
            found, fixed = accused(masked, names)
            sure = found if masked.equals(told) else accused(told, [name for name in names if name not in weak])[0]
            if weak and not found and not sure:  # a máscara esconde o nome diferente, ou nunca é igual à de outra coluna
                sure = any(self.run_check(attr, options, self._told_apart(masked, [name])).failed_rows for name in weak)
                sure = sure or self._crosses_masks(attr, options, existing, saved)
        except TypeError:  # a regra converte o valor, e o token não converte
            return None, _Doubt.VALUE
        if found != sure:
            return None, _Doubt.MASK
        if found:
            return self.run_check(attr, options, masked), None
        return None, _Doubt.VALUE if fixed else None

    def _crosses_masks(self, attr: str, options: CheckOptions, existing: pl.DataFrame, saved: pl.DataFrame) -> bool:
        """
        A regra cruza duas colunas pessoais de máscaras diferentes? A mesma pessoa nunca tem o mesmo texto nas duas, e a regra
        passaria calada. Para saber, a coluna fraca recebe os textos da outra coluna, do outro lado (gravado e novo), e a regra é
        comparada com esses mesmos textos alterados: se acusa a mais, ela compara as duas.
        """
        masks = {name: personal.effective_mask for name, personal in personal_columns(self).items() if name in saved.columns}
        few = concat_frames([existing.head(3), saved.head(3)])

        def used(name: str) -> bool:
            try:
                self._violating(attr, options, few.drop(name, strict=False))
            except TypeError:
                return True
            return False

        def filled(frame: pl.DataFrame, other: pl.DataFrame, weak: str, name: str) -> pl.DataFrame:
            texts = other[name].cast(pl.String).drop_nulls() if name in other.columns else pl.Series([], dtype=pl.String)
            if texts.is_empty() or weak not in frame.columns:
                return frame
            values = texts.gather(pl.int_range(0, len(frame), eager=True) % len(texts)).alias(weak)
            return frame.with_columns(pl.when(pl.col(weak).is_not_null()).then(values).otherwise(None).alias(weak))

        names = [name for name in masks if used(name)]
        for weak in (name for name in names if masks[name] is not Mask.HMAC):
            for name in (other for other in names if masks[other] is not masks[weak]):
                crossed = concat_frames([filled(existing, saved, weak, name), filled(saved, existing, weak, name)])
                control = crossed.with_columns(pl.col(weak).cast(pl.String) + "~")
                real, apart = (self._violating(attr, options, frame) for frame in (crossed, control))
                rows = self._tally(real, apart, [column for column in crossed.columns if column != weak])
                if len(real) > len(apart) if rows is None else not rows.filter(pl.col("__real") > pl.col("__apart")).is_empty():
                    return True
        return False

    def _warn_doubt(self, attr: str, doubt: _Doubt) -> None:
        """A linha entrou sem a regra ter como comparar pessoas: nunca em silêncio."""
        why = (
            f"depende de saber se duas linhas são da mesma pessoa, e a máscara de {', '.join(self._weak_columns())} não diz: PARTIAL "
            "e REDACT podem dar o mesmo texto a pessoas diferentes, e nunca o de outra máscara. A linha foi aceita. Para comparar pessoas entre cargas, use "
            "Mask.HMAC na coluna." if doubt is _Doubt.MASK else
            "acusa o próprio valor mascarado, então não deu para conferir se uma pessoa se repete entre as linhas novas e as já "
            "gravadas. A linha foi aceita. Se a regra olha uma linha por vez, declare @check(each_row=True). Se também compara "
            "linhas, separe em dois @check."
        )
        warnings.warn(f"{self.name}: o @check {attr} {why}", MaskedComparison, stacklevel=2)

    def _arrow_schema(self, df: Any) -> Dict[str, Any]:
        """Tipos do Parquet: em clear e model toda coluna pessoal é texto mascarado; no raw, só a que já é token."""
        return self._arrow_types(masked_in_values(df, self) if self.data_layer is DataLayerOptions.RAW else personal_columns(self))

    def _arrow_types(self, masked: Collection[str]) -> Dict[str, Any]:
        """O tipo Arrow de cada coluna com tipo; as de ``masked`` são texto."""
        schema = {}
        for column in self.columns():
            arrow_type = _arrow_type(column, str(column) in masked)
            if arrow_type is not None:
                schema[str(column)] = arrow_type
        return schema

    def schema(self, engine: str = "polars") -> Any:
        """Schema do contrato: ``polars`` (``pl.Schema``), ``pandas`` (dtypes), ``pyarrow`` ou ``spark`` (StructType)."""
        columns = self.columns()
        if engine == "polars":
            return pl.Schema({str(c): polars_type(c.dtype) or pl.String for c in columns})
        if engine == "pandas":
            mapping = {int: "Int64", float: "float64", str: "object", bool: "boolean", date: "object", datetime: "datetime64[ns]"}
            return {str(c): ("object" if isinstance(c.dtype, Decimal) else mapping.get(c.dtype, "object")) for c in columns}
        if engine == "pyarrow":
            import pyarrow as pa

            return pa.schema([pa.field(str(c), _arrow_type(c, False) or pa.string(), nullable=c.nullable) for c in columns])
        if engine == "spark":
            from pyspark.sql import types as T  # noqa: N812

            def spark_type(column: Column) -> Any:
                if isinstance(column.dtype, Decimal):
                    return T.DecimalType(column.dtype.precision, column.dtype.scale)
                return {
                    int: T.LongType(), float: T.DoubleType(), bool: T.BooleanType(),
                    date: T.DateType(), datetime: T.TimestampType(),
                }.get(column.dtype, T.StringType())

            return T.StructType([T.StructField(str(c), spark_type(c), c.nullable) for c in columns])
        raise ValueError(f"engine '{engine}' não suportado: use polars, pandas, pyarrow ou spark.")

    @classmethod
    def fake(cls, rows: int = 10, seed: Optional[int] = None, engine: str = "polars") -> Any:
        """DataFrame falso que respeita tipos, nulidade, chave e regras de coluna. ``engine``: polars ou pandas."""
        if engine not in ("polars", "pandas"):
            raise ValueError(f"engine '{engine}' não suportado: use polars ou pandas.")
        import numpy as np

        rng = np.random.default_rng(seed)
        instance = cls.sample()
        keys = [str(k) for k in instance.primary_key]
        data = []
        for column in cls.columns():
            unique = bool(keys) and str(column) == keys[0]
            values = _fake_values(column, rows, rng, unique)
            data.append(_convert_series(series_of(str(column), values), column))
        frame = pl.DataFrame(data)
        return frame if engine == "polars" else to_pandas(frame)

    def __repr__(self) -> str:
        return f"{self.name}({self.tier})"


class HandlerFactory:
    """Cria handlers de arquivo por extensão (e providers, por compatibilidade com a 1.x)."""

    _file_handlers: Dict[str, Type[FileExtensionHandler]] = {
        "csv": CSVHandler,
        "json": JSONHandler,
        "parquet": ParquetHandler,
        "xlsx": ExcelHandler,
        "zip": ZipHandler,
        "xml": XMLHandler,
        "pdf": PDFHandler,
        "delta": DeltaHandler,
        "iceberg": IcebergHandler,
        "sql": SQLHandler,
    }

    _storage_providers: Dict[str, Type[StorageProvider]] = {
        "aws": AWSStorageProvider,
        "azure": AzureStorageProvider,
        "google": GoogleStorageProvider,
    }

    @classmethod
    def get_file_handler(cls, extension: str, *, separator: Optional[str] = None,
                         encoding: Optional[str] = None) -> FileExtensionHandler:
        """O handler da extensão. ``separator`` e ``encoding`` valem só para CSV; sem eles, vírgula e UTF-8."""
        handler_class = cls._file_handlers.get(str(extension).lower())
        if handler_class is None:
            raise ValueError(
                f"Handler não encontrado para a extensão '{extension}'. Opções: {', '.join(sorted(cls._file_handlers))}."
            )
        options = {key: value for key, value in (("separator", separator), ("encoding", encoding)) if value is not None}
        if options and str(extension).lower() != "csv":
            raise ValueError(f"{' e '.join(options)} vale só para csv; recebeu a extensão '{extension}'.")
        return handler_class(**options)

    @classmethod
    def register_file_handler(cls, extension: str, handler_class: Type[FileExtensionHandler]) -> None:
        if not (isinstance(handler_class, type) and issubclass(handler_class, FileExtensionHandler)):
            raise TypeError("register_file_handler espera uma subclasse de FileExtensionHandler.")
        cls._file_handlers[extension.lower()] = handler_class

    @classmethod
    def get_storage_provider(cls, provider_name: str, container: Optional[str] = None) -> StorageProvider:
        provider_class = cls._storage_providers.get(str(provider_name).lower())
        if provider_class is None:
            raise ValueError(f"Storage provider não encontrado: {provider_name}")
        return provider_class(container=container)
