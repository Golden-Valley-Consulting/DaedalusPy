# daedaluspy-template: data/base/entity.py v2.2.0 sha256:3aca813b6fcf5292
"""
``BaseEntity``: onde a entidade mora, como se chama, e a leitura e gravação pelo contrato (dado pessoal sai
mascarado). No fim, como na 1.x, a ``HandlerFactory`` e o ``PROVIDERS``.
"""

from __future__ import annotations

import inspect
import re
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timezone
from decimal import InvalidOperation
from enum import Enum
from functools import wraps
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
)

import pandas as pd

from ...governance.masks import (
    MASKED_ATTR,
    REDACTED,
    MaskKey,
    apply_masks,
    masked_in_values,
    personal_columns,
    sample_shown_columns,
)
from ...governance.types import (
    Classification,
    Domain,
    Freshness,
    Retention,
    Role,
    classify,
    subjects_of,
)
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
    SAMPLE_ROWS,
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
    _is_null,
    dtype_name,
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
from .storage import LocalStorageProvider, StorageProvider, StorageUnsupported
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


CATALOG_NOTE_SIZE = 900  # o BigQuery aceita 1.024 caracteres na descrição da coluna; o resto é a marca de dado pessoal


PERSONAL_CHECKS_ATTR = "daedalus_personal_checks"


_DATE_FOLDER = re.compile(r"(?:^|/)(\d{4})/(\d{2})/(\d{4})\.(\d{2})\.(\d{2})(?:/|$)")


_UTC = timezone.utc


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
        for value in vars(cls.Columns).values():
            if isinstance(value, Column):
                result.append(value)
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
            "checks": [name for name, _severity in self._checks()],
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
            rest = newest[len(prefix) + 1:]
            folder = rest.rsplit("/", 1)[0] if "/" in rest else ""
            files = [p for p in paths if p.startswith(f"{prefix}/{folder}/")] if folder else [newest]
            return Partition(prefix, folder or newest, None, written[newest], len(files))
        by_day: Dict[date, List[str]] = {}
        for path in paths:
            match = _DATE_FOLDER.search(path[len(prefix):])
            if match:
                day = date(int(match.group(3)), int(match.group(4)), int(match.group(5)))
                by_day.setdefault(day, []).append(path)
        if not by_day:
            return None
        day = max(by_day)
        files = sorted(by_day[day])
        written_at = max(self.storage_provider.last_modified(p, storage_client) for p in files)
        return Partition(prefix, day.isoformat(), day, written_at, len(files))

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
            text = " ".join((column.description or column.definition or "").split())[:CATALOG_NOTE_SIZE]
            mark = f"[dado pessoal: {column.personal.category.value}]" if column.personal is not None else ""
            if text or mark:
                notes[str(column)] = f"{text} {mark}".strip()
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
            return self.storage_provider.exists(path, storage_client)
        handler, table = self._table(storage_client)
        return handler.exists(table, self._table_part(path))

    def _load(self, path: str, storage_client: Any) -> Any:
        """O dado como está gravado, sem máscara: só a leitura (que mascara) e o job de retenção chamam."""
        if self.is_table:
            handler, table = self._table(storage_client)
            return handler.load(table, self._table_part(path))
        buffer = self.storage_provider.get_data_buffer(path, storage_client)
        return self.file_handler.read_data(buffer, dtypes=self._read_dtypes())

    def _save_table(self, data: pd.DataFrame, path: str, storage_client: Any, mode: str = "overwrite") -> None:
        """Grava as linhas na parte da tabela que ``path`` diz, com as colunas da lib."""
        handler, table = self._table(storage_client)
        part = self._table_part(path)
        frame = data.reindex(columns=list(table.contract))
        if table.partition is not None:
            frame[table.partition] = pd.Series([part] * len(frame), index=frame.index, dtype=object)
        frame[WRITTEN_AT] = datetime.now(_UTC)
        arrow = _to_arrow(frame, {f.name: f.type for f in table.schema}).replace_schema_metadata(None)
        handler.save(table, arrow, part, mode, [str(k) for k in self.primary_key])

    def _delete_table_part(self, path: str, storage_client: Any) -> None:
        handler, table = self._table(storage_client)
        handler.delete(table, self._table_part(path))

    def _purge_table(self, storage_client: Any) -> None:
        """Apaga as versões antigas da tabela: depois da retenção, o histórico não pode guardar o que ela apagou."""
        handler, table = self._table(storage_client)
        handler.purge(table)

    def _read(self, path: str, storage_client: Any, mask_key: Optional[MaskKey]) -> Any:
        data = self._load(path, storage_client)
        if isinstance(data, pd.DataFrame) and self.is_typed():
            data = self._coerce(data, path)
            data = self._check_personal_rules(data)
        return apply_masks(data, self, mask_key)

    def mask(self, df: pd.DataFrame, mask_key: Optional[MaskKey]) -> pd.DataFrame:
        """Aplica a máscara nas colunas pessoais (o que todo read_data_by_* faz antes de devolver)."""
        return apply_masks(df, self, mask_key)

    def _coerce(self, df: pd.DataFrame, path: Optional[str] = None) -> pd.DataFrame:
        masked = masked_in_values(df, self)  # pelo valor, nunca pelo marcador do arquivo
        out = df.copy()
        problems = []
        for column in self.columns():
            if column not in out.columns or column.dtype is None or str(column) in masked:
                continue
            try:
                out[str(column)] = _convert_series(out[str(column)], column)
            except (ValueError, TypeError, InvalidOperation) as exc:
                problems.append(self._type_problem(column, out, exc))
        if problems:
            raise ContractError(ValidationReport(self.name, len(df), tuple(problems)), path=None)
        out.attrs = dict(df.attrs)
        return out

    def _type_problem(self, column: Column, df: pd.DataFrame, exc: Exception) -> RuleResult:
        """Valor que não converte para o tipo do contrato (AUD-44)."""
        series = df[str(column)]
        failing = unconvertible_rows(series, column)
        return RuleResult(
            entity=self.name, rule="tipo", severity="error", failed_rows=int(failing.sum()) or len(df),
            total_rows=len(df), column=str(column),
            message=type_problem_message(self.name, str(column), dtype_name(column.dtype), series, failing),
        )

    def _check_personal_rules(self, df: pd.DataFrame) -> pd.DataFrame:
        """Roda as regras das colunas pessoais no valor aberto, antes da máscara; guarda só o resultado."""
        masked = masked_in_values(df, self)
        results = []
        for column in self.columns():
            if column.personal is None or str(column) not in df.columns or str(column) in masked:
                continue
            for rule in column.rules:
                results.append(self._run_rule(rule, column, df).to_dict())
        out = df
        if results:
            out = df.copy()
            out.attrs = dict(df.attrs)
            out.attrs[PERSONAL_CHECKS_ATTR] = {self.name: results}
        return out

    # --- contrato ----------------------------------------------------------------
    def conform(self, df: pd.DataFrame) -> pd.DataFrame:
        """Colunas na ordem do contrato, tipos convertidos, default aplicado; recusa coluna a mais em clear e model."""
        if not isinstance(df, pd.DataFrame):
            raise TypeError(f"{self.name}.conform espera um pandas.DataFrame; recebeu {type(df).__name__}.")
        columns = self.columns()
        if not columns:
            return df
        names = [str(c) for c in columns]
        present = [str(c) for c in df.columns]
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
                message=f"{self.name} ({self.tier}): colunas fora do contrato: {', '.join(extras)}",
            ))
        if problems:
            raise ContractError(ValidationReport(self.name, len(df), tuple(problems)))
        masked = masked_in_values(df, self)  # token já mascarado continua texto; valor aberto vai para o tipo
        source = df.reset_index(drop=True)
        source.columns = present
        out = pd.DataFrame(index=source.index)
        for column in columns:
            key = str(column)
            series = source[key] if key in source.columns else pd.Series([None] * len(source), index=source.index)
            if column.has_default:
                series = series.astype(object).where(series.notna(), column.default)
            if key in masked:
                out[key] = series.map(lambda value: None if _is_null(value) else str(value)).astype(object)
                continue
            try:
                out[key] = _convert_series(series, column)
            except (ValueError, TypeError, InvalidOperation) as exc:
                problems.append(self._type_problem(column, source, exc))
        if problems:
            raise ContractError(ValidationReport(self.name, len(df), tuple(problems)))
        for extra in extras:
            out[extra] = source[extra]
        out.attrs = dict(df.attrs)
        return out

    def _checks(self) -> List[Tuple[str, str]]:
        found = []
        for attr in dir(type(self)):
            method = getattr(type(self), attr, None)
            severity = getattr(method, _CHECK_ATTR, None)
            if severity is not None:
                found.append((attr, severity))
        return found

    def _sample(self, df: pd.DataFrame, rows: pd.Series, extra: Sequence[str] = ()) -> Tuple[Dict[str, Any], ...]:
        """Até 5 linhas que falharam."""
        shown = sample_shown_columns(self)
        keys = [str(k) for k in self.primary_key if str(k) in df.columns]
        wanted = list(dict.fromkeys([*keys, *[c for c in extra if c in df.columns]]))
        if not wanted:
            wanted = [str(c) for c in df.columns[:3]]
        hidden = {c for c in wanted if c not in shown}
        sample = []
        for _, row in df.loc[rows, wanted].head(SAMPLE_ROWS).iterrows():
            sample.append({k: (REDACTED if k in hidden else (None if _is_null(row[k]) else str(row[k]))) for k in wanted})
        return tuple(sample)

    def _run_rule(self, rule: Rule, column: Column, df: pd.DataFrame) -> RuleResult:
        failing = rule.failing(df[str(column)])
        count = int(failing.sum())
        return RuleResult(
            entity=self.name, rule=rule.name, severity=rule.severity, failed_rows=count, total_rows=len(df),
            column=str(column), sample=self._sample(df, failing, [str(column)]) if count else (),
        )

    def validate(self, df: pd.DataFrame) -> ValidationReport:
        """Roda primary_key, nulidade, rules e @check. Devolve o relatório; não levanta."""
        if not isinstance(df, pd.DataFrame):
            raise TypeError(f"{self.name}.validate espera um pandas.DataFrame; recebeu {type(df).__name__}.")
        results: List[RuleResult] = []
        masked = masked_in_values(df, self)  # regra que não vale para token só é pulada se o valor é token
        precomputed = (df.attrs.get(PERSONAL_CHECKS_ATTR) or {}).get(self.name, [])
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
            for rule in column.rules:
                if key in masked and not rule.applies_to_masked:
                    done = [r for r in precomputed if r["column"] == key and r["rule"] == rule.name]
                    if done:
                        item = done[0]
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
        results.extend(self._validate_primary_key(df))
        for attr, severity in self._checks():
            violating = getattr(self, attr)(df)
            if isinstance(violating, pd.Series):
                violating = df[violating.fillna(False).astype(bool)]
            if not isinstance(violating, pd.DataFrame):
                raise TypeError(f"@check {self.name}.{attr} deve devolver as linhas que violam (DataFrame).")
            mask = df.index.isin(violating.index)
            doc = (getattr(type(self), attr).__doc__ or attr).strip().split("\n", 1)[0]
            results.append(RuleResult(
                entity=self.name, rule=attr, severity=severity, failed_rows=len(violating), total_rows=len(df),
                message=f"{self.name}.{attr}: {doc} ({plural(len(violating), 'linha')})" if len(violating) else "",
                sample=self._sample(df, pd.Series(mask, index=df.index)) if len(violating) else (),
            ))
        if self.min_rows is not None:
            results.append(RuleResult(
                entity=self.name, rule=f"min_rows({self.min_rows})", severity="error",
                failed_rows=0 if len(df) >= self.min_rows else 1, total_rows=len(df),
                message="" if len(df) >= self.min_rows else f"{self.name}: {plural(len(df), 'linha')}, mínimo {self.min_rows}",
            ))
        return ValidationReport(entity=self.name, rows=len(df), results=tuple(results))

    def _validate_primary_key(self, df: pd.DataFrame) -> List[RuleResult]:
        keys = [str(k) for k in self.primary_key]
        if not keys or any(k not in df.columns for k in keys):
            return []
        label = f"{self.name}.primary_key ({', '.join(keys)})"
        nulls = df[keys].isna().any(axis=1)
        results = [RuleResult(
            entity=self.name, rule="primary_key not_null", severity="error", failed_rows=int(nulls.sum()),
            total_rows=len(df), message=f"{label} com nulo em {plural(int(nulls.sum()), 'linha')}" if nulls.any() else "",
            sample=self._sample(df, nulls) if nulls.any() else (),
        )]
        duplicated = df[keys].duplicated(keep=False) & ~nulls
        message = ""
        sample: Tuple[Dict[str, Any], ...] = ()
        if duplicated.any():
            groups = df.loc[duplicated, keys].astype(str).value_counts()
            message = (f"{label} duplicada em {plural(len(groups), 'chave')} "
                       f"({int(duplicated.sum())} de {plural(len(df), 'linha')})")
            shown = sample_shown_columns(self)
            sample = tuple(
                {**dict(zip(keys, (v if k in shown else REDACTED for k, v in zip(keys, idx, strict=True)), strict=True)),
                 "linhas": int(n)}
                for idx, n in groups.head(SAMPLE_ROWS).items()
            )
        results.append(RuleResult(
            entity=self.name, rule="primary_key unique", severity="error", failed_rows=int(duplicated.sum()),
            total_rows=len(df), message=message, sample=sample,
        ))
        return results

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
            if not isinstance(data, pd.DataFrame):
                raise TypeError(f"{self.name} grava {self.file_handler.extension}: passe um pandas.DataFrame.")
            data = self.conform(data)
            report = self.validate(data)
            self.last_report = report
            if report.errors:
                raise ContractError(report, path=path)
            if self.data_layer is not DataLayerOptions.RAW:
                data = apply_masks(data, self, mask_key)  # confere cada valor: o marcador herdado do read não vale
            else:
                data = data.copy()
                data.attrs = {**data.attrs, MASKED_ATTR: masked_in_values(data, self)}  # o metadata descreve o valor
            if self.is_table:
                if table_mode == "append":
                    self._refuse_repeated_keys(data, path, storage_client)
                self._save_table(data, path, storage_client, table_mode)
                return path
            schema = self._arrow_schema(data)
        buffer = BytesIO()
        self.file_handler.write_data(data, buffer, schema=schema)
        self.storage_provider.save_data_buffer(buffer, path, storage_client)
        return path

    def _refuse_repeated_keys(self, data: pd.DataFrame, path: str, storage_client: Any) -> None:
        """APPEND em tabela: a chave que já está na parte seria linha duplicada, e o contrato recusa."""
        keys = [str(k) for k in self.primary_key]
        if not keys or not self.path_exists(path, storage_client):
            return
        handler, table = self._table(storage_client)
        existing = handler.load(replace(table, contract=tuple(keys)), self._table_part(path))
        current = set(self._coerce(existing)[keys].astype(str).apply(tuple, axis=1)) if len(existing) else set()
        repeated = data[keys].astype(str).apply(tuple, axis=1).isin(current) if len(data) else pd.Series(dtype=bool)
        if repeated.any():
            result = RuleResult(
                entity=self.name, rule="primary_key unique", severity="error", failed_rows=int(repeated.sum()),
                total_rows=len(data), message=f"{self.name}.primary_key ({', '.join(keys)}): "
                f"{plural(int(repeated.sum()), 'linha')} com chave que já está em {path}; use WriteMode.MERGE para trocar",
            )
            raise ContractError(ValidationReport(self.name, len(data), (result,)), path=path)

    def _write_combined(self, data: Any, path: str, storage_client: Any,
                        combine: Callable[[pd.DataFrame, Any], Any], write: Callable[[Any], str]) -> str:
        """APPEND e MERGE."""
        self._writing_path: Optional[str] = path
        try:
            existing = self._load_existing_for_write(path, storage_client)
        finally:
            self._writing_path = None
        return write(data if existing is None else combine(existing, data))

    def _load_existing_for_write(self, path: str, storage_client: Any) -> Optional[pd.DataFrame]:
        """Lê o arquivo atual sem máscara, só para APPEND e MERGE."""
        if getattr(self, "_writing_path", None) != path:
            raise UnmaskedReadRefused(
                f"{self.name}: leitura sem máscara só dentro da gravação (APPEND/MERGE em {path}). "
                "Para ler o dado, use read_data_by_* (dado pessoal sai mascarado)."
            )
        if not self.storage_provider.exists(path, storage_client):
            return None
        buffer = self.storage_provider.get_data_buffer(path, storage_client)
        data = self.file_handler.read_data(buffer, dtypes=self._read_dtypes())
        return self._coerce(data) if self.is_typed() else data

    def _arrow_schema(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Tipos do Parquet: em clear e model toda coluna pessoal é texto mascarado; no raw, só a que já é token."""
        if self.data_layer is DataLayerOptions.RAW:
            masked = set(masked_in_values(df, self))
        else:
            masked = set(personal_columns(self))
        schema = {}
        for column in self.columns():
            arrow_type = _arrow_type(column, str(column) in masked)
            if arrow_type is not None:
                schema[str(column)] = arrow_type
        return schema

    def schema(self, engine: str = "pandas") -> Any:
        """Schema do contrato: ``pandas`` (dtypes), ``pyarrow`` ou ``spark`` (StructType)."""
        columns = self.columns()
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
        raise ValueError(f"engine '{engine}' não suportado: use pandas, pyarrow ou spark.")

    @classmethod
    def fake(cls, rows: int = 10, seed: Optional[int] = None) -> pd.DataFrame:
        """DataFrame falso que respeita tipos, nulidade, chave e regras de coluna. Para testar steps."""
        import numpy as np

        rng = np.random.default_rng(seed)
        instance = cls.sample()
        keys = [str(k) for k in instance.primary_key]
        data = {}
        for column in cls.columns():
            unique = bool(keys) and str(column) == keys[0]
            values = _fake_values(column, rows, rng, unique)
            series = pd.Series(values, dtype=object)
            data[str(column)] = _convert_series(series, column) if column.dtype is not None else series
        return pd.DataFrame(data)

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
    def get_file_handler(cls, extension: str) -> FileExtensionHandler:
        handler_class = cls._file_handlers.get(str(extension).lower())
        if handler_class is None:
            raise ValueError(
                f"Handler não encontrado para a extensão '{extension}'. Opções: {', '.join(sorted(cls._file_handlers))}."
            )
        return handler_class()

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
