# daedaluspy-template: base/__init__.py v2.4.0 sha256:e9205f2bbf2c6615
"""
Base do pipeline, um arquivo por tema. Mora na pasta do pipeline, separada da lib.

- ``config.py``: ``PipelineConfig``, ``Source``, ``Target``, ``Window`` e ``WriteMode`` (o que o seu config.py usa).
- ``step.py``: ``ProcessStep``, ``StepResult`` e as métricas (o que o seu steps.py usa).
- ``flow.py``: ``FlowBuilder``, ``RunResult`` e ``RunSummary`` (o que o seu flowbuilder.py usa).
- ``data.py``: ``PipelineData``, as fontes lidas e o alvo em montagem.
- ``each_file.py``: o modo arquivo a arquivo (``Source.each_file``) e o controle de arquivos.
- ``lineage.py``: a linhagem do run, no padrão OpenLineage.
- ``engines.py``: motores Polars (padrão), pandas e Spark.
- ``sql.py``: motor SQL, que roda o step dentro do banco.
- ``cli.py``: a linha de comando do main.
- ``errors.py``: os erros do pipeline.

Importe daqui: ``from .base import FlowBuilder, ProcessStep, Source``.
"""
from corp_data.data.base import DataLayerOptions, OutputNameRequired, SaveByDate

from .cli import EXIT_INTERRUPTED
from .config import (
    DateLike,
    Engine,
    PipelineConfig,
    Source,
    SourceNamer,
    Target,
    Window,
    WriteMode,
    file_label,
    guarded_text,
    is_source_file,
    raise_read_failure,
    read_failure_message,
    utc_timestamp,
)
from .data import PipelineData
from .each_file import FILE_PENDING, EachFileRun, FileLedger, FileRecord, written_at_text
from .engines import (
    FILE_COLUMN,
    MASK_METADATA_KEY,
    SPARK_FORMATS,
    PandasEngine,
    PolarsEngine,
    SparkEngine,
    engine_adapter,
    is_uri_engine,
    read_source,
    spark_path,
)
from .errors import (
    DataCheckFailed,
    EngineError,
    FilesFailed,
    MissingDateReference,
    OwnershipMissing,
    PipelineConfigError,
    PipelineError,
    SourceNotFound,
    SourceReadError,
    StepFailed,
    StepReturnError,
    UnknownFile,
    UnknownSource,
)
from .flow import (
    GITIGNORED_RUN_RESULTS_DIR,
    RUN_RESULTS_SCHEMA_VERSION,
    FlowBuilder,
    LogNotDelivered,
    PipelineFailed,
    RunResult,
    RunSummary,
)
from .lineage import RunLineage
from .sql import SqlEngine
from .step import ProcessStep, SqlStep, StepMetric, StepResult, StepStatus

__all__ = [
    "DataCheckFailed",
    "DataLayerOptions",
    "DateLike",
    "EXIT_INTERRUPTED",
    "EachFileRun",
    "Engine",
    "EngineError",
    "FILE_COLUMN",
    "FILE_PENDING",
    "FileLedger",
    "FileRecord",
    "FilesFailed",
    "FlowBuilder",
    "GITIGNORED_RUN_RESULTS_DIR",
    "LogNotDelivered",
    "MASK_METADATA_KEY",
    "MissingDateReference",
    "OutputNameRequired",
    "OwnershipMissing",
    "PandasEngine",
    "PipelineConfig",
    "PipelineConfigError",
    "PipelineData",
    "PipelineError",
    "PipelineFailed",
    "PolarsEngine",
    "ProcessStep",
    "RUN_RESULTS_SCHEMA_VERSION",
    "RunLineage",
    "RunResult",
    "RunSummary",
    "SPARK_FORMATS",
    "SaveByDate",
    "Source",
    "SourceNamer",
    "SourceNotFound",
    "SourceReadError",
    "SparkEngine",
    "SqlEngine",
    "SqlStep",
    "StepFailed",
    "StepMetric",
    "StepResult",
    "StepReturnError",
    "StepStatus",
    "Target",
    "UnknownFile",
    "UnknownSource",
    "Window",
    "WriteMode",
    "engine_adapter",
    "file_label",
    "guarded_text",
    "is_source_file",
    "is_uri_engine",
    "raise_read_failure",
    "read_failure_message",
    "read_source",
    "spark_path",
    "utc_timestamp",
    "written_at_text",
]
