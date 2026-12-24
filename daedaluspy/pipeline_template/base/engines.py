"""Motores de DataFrame: Polars (padrão), pandas e Spark (Synapse, Databricks, Fabric)."""

from __future__ import annotations

import unicodedata
import warnings
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Optional,
    Sequence,
    Tuple,
)
from urllib.parse import quote

import polars as pl

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    SparkCatalog,
    SparkWriter,
)
from daedaluspy.lib_template.data.base.columns import (
    ContractError,
    RuleResult,
    ValidationReport,
    dtype_name,
    type_problem_text,
)
from daedaluspy.lib_template.data.base.save_by import (
    SaveByDatetime,
    SaveByFile,
    SaveBySufix,
    SaveByTable,
)
from daedaluspy.lib_template.data.base.spark import spark_path, spark_to_polars
from daedaluspy.lib_template.governance.masks import (
    MASKED_ATTR,
    REDACTED,
    UNDECLARED_MASK,
    MaskBatches,
    MaskKey,
    UndeclaredColumns,
    masked_columns,
    personal_columns,
    require_key,
    shown_entity_path,
    undeclared_columns,
    undeclared_message,
    uri_file_name,
)
from daedaluspy.lib_template.governance.types import Mask
from daedaluspy.lib_template.tools.frames import frame_attrs, is_pandas, to_pandas, to_polars, with_attrs

from .config import Engine, Window, _located, file_label
from .errors import EngineError, PipelineError, SourceNotFound

if TYPE_CHECKING:
    from .config import SourceNamer


class PolarsEngine:
    """Motor Polars: steps com ``polars.DataFrame``. É também o que a lib usa por dentro."""

    name = "polars"

    def is_frame(self, obj: Any) -> bool:
        return isinstance(obj, pl.DataFrame)

    def count(self, obj: Any) -> int:
        return 0 if obj is None else len(obj)

    def columns(self, obj: Any) -> List[str]:
        return [] if obj is None else [str(c) for c in obj.columns]

    def empty(self) -> Any:
        return pl.DataFrame()

    def from_polars(self, df: Any, entity: Optional[BaseEntity] = None) -> Any:
        """O que a lib leu, no DataFrame em que o step escreve (arquivo não tabular vai como veio)."""
        return df

    def to_polars(self, obj: Any) -> pl.DataFrame:
        """O alvo montado pelos steps, para a lib validar e gravar."""
        found: pl.DataFrame = obj
        return found

    def select(self, obj: Any, columns: Sequence[str]) -> Any:
        return with_attrs(obj.select(columns), frame_attrs(obj))

    def head(self, obj: Any, rows: int) -> pl.DataFrame:
        return self.to_polars(obj.head(rows))

    def writer(self, entity: BaseEntity, client: Any) -> Optional[SparkWriter]:
        """Quem grava o alvo direto do motor; ``None``: o alvo vai para o Polars e a entidade grava."""
        return None

    def read_only(self, obj: Any) -> Any:
        if isinstance(obj, pl.DataFrame):
            return obj.clone()
        if isinstance(obj, BytesIO):  # arquivo não tabular (XML, PDF, ZIP): cada step lê do começo
            return BytesIO(obj.getvalue())
        return obj


class PandasEngine(PolarsEngine):
    """Motor pandas: steps com ``pandas.DataFrame``; a leitura, o contrato e a gravação seguem em Polars."""

    name = "pandas"

    def is_frame(self, obj: Any) -> bool:
        return is_pandas(obj)

    def empty(self) -> Any:
        return to_pandas(pl.DataFrame())

    def from_polars(self, df: Any, entity: Optional[BaseEntity] = None) -> Any:
        return to_pandas(df) if isinstance(df, pl.DataFrame) else df

    def to_polars(self, obj: Any) -> pl.DataFrame:
        return to_polars(obj)

    def select(self, obj: Any, columns: Sequence[str]) -> Any:
        return with_attrs(obj[list(columns)], frame_attrs(obj))

    def read_only(self, obj: Any) -> Any:
        return obj.copy(deep=False) if is_pandas(obj) else super().read_only(obj)


def engine_adapter(engine: Engine, spark_session: Any = None) -> Any:
    """O motor do pipeline. Spark usa a sessão que o config recebeu (nunca cria nem procura uma)."""
    if engine is Engine.SPARK:
        return SparkEngine(spark_session)
    return PandasEngine() if engine is Engine.PANDAS else PolarsEngine()


MASK_METADATA_KEY = "daedalus.masked"  # metadata da coluna Spark já mascarada: o mesmo nome do Parquet


FILE_COLUMN = "_arquivo"


SPARK_FORMATS = ("parquet", "csv")


_TOTAL_ROWS = "__daedalus_linhas__"  # contagem de linhas junto com a conferência de tipo (um job só)


class SparkEngine:
    """Motor Spark: steps com ``pyspark.sql.DataFrame``, leitura pela URI do lake e máscara por partição."""

    name = "spark"
    reads_by_uri = True

    def __init__(self, session: Any):
        try:
            from pyspark.sql import DataFrame as SparkDataFrame
            from pyspark.sql import SparkSession
        except ImportError as exc:
            raise EngineError(
                "engine=Engine.SPARK pede o pyspark (Synapse, Fabric, Databricks, EMR e Dataproc já trazem; "
                "local: pip install <sua_lib>[spark])."
            ) from exc
        self._frame_type = SparkDataFrame
        self._session_type = SparkSession
        if session is None:
            raise EngineError(
                "engine=Engine.SPARK pede a sessão do Spark: passe spark_session=spark no config "
                "(a sessão do notebook ou do job; a lib não cria nem procura uma)."
            )
        self._session = session
        # caminho de cada arquivo de origem (entidade SaveByFile) lido pela URI → caminho sem o nome, para a
        # mensagem de erro preguiçoso do Spark (Parquet truncado, nome com "[") trocar o nome (AUD-45)
        self.source_paths: Dict[str, str] = {}

    # --- sessão ------------------------------------------------------------------
    @property
    def session(self) -> Any:
        return self._session

    # --- interface do motor (a mesma do Polars) ------------------------------------
    def is_frame(self, obj: Any) -> bool:
        return isinstance(obj, self._frame_type)

    def count(self, obj: Any) -> int:
        return 0 if obj is None else int(obj.count())

    def columns(self, obj: Any) -> List[str]:
        return [] if obj is None else list(obj.columns)

    def empty(self) -> Any:
        return None

    def select(self, obj: Any, columns: Sequence[str]) -> Any:
        return obj.select(*columns)

    def read_only(self, obj: Any) -> Any:
        return obj  # DataFrame Spark é imutável

    def writer(self, entity: BaseEntity, client: Any) -> Optional[SparkWriter]:
        """Parquet, Delta e Unity Catalog são gravados direto dos nós; os outros alvos passam pelo driver."""
        writer = SparkWriter(self.session)
        return writer if writer.supports(entity, client) else None

    def head(self, obj: Any, rows: int) -> pl.DataFrame:
        return self.to_polars(obj.limit(rows))

    def from_polars(self, df: Any, entity: Optional[BaseEntity] = None) -> Any:
        """Polars → Spark com os tipos do contrato (colunas mascaradas viram texto e ficam marcadas)."""
        if not isinstance(df, pl.DataFrame):
            return df  # arquivo não tabular (XML, PDF): o step recebe como veio
        from pyspark.sql import types as T  # noqa: N812

        masked = masked_columns(df)
        contract = (
            {f.name: f.dataType for f in entity.schema("spark").fields}
            if entity is not None and entity.is_typed()
            else {}
        )
        fields = []
        for name, kind in df.schema.items():
            metadata = {MASK_METADATA_KEY: masked[name]} if name in masked else {}
            data_type = T.StringType() if name in masked else contract.get(name) or self._spark_type(kind)
            fields.append(T.StructField(name, data_type, True, metadata))
        return self.session.createDataFrame(df.rows(), T.StructType(fields))

    @staticmethod
    def _spark_type(kind: Any) -> Any:
        from pyspark.sql import types as T  # noqa: N812

        if kind.is_integer():
            return T.LongType()
        if kind.is_float():
            return T.DoubleType()
        if kind.is_decimal():
            return T.DecimalType(kind.precision or 38, kind.scale)
        return {pl.Boolean: T.BooleanType(), pl.Date: T.DateType(), pl.Datetime: T.TimestampType()}.get(
            kind.base_type(), T.StringType()
        )

    def to_polars(self, obj: Any) -> pl.DataFrame:
        """Spark → Polars, no driver; as colunas mascaradas seguem marcadas."""
        if obj is None:
            return pl.DataFrame()
        frame = spark_to_polars(obj)
        masked = {
            f.name: f.metadata[MASK_METADATA_KEY] for f in obj.schema.fields if MASK_METADATA_KEY in (f.metadata or {})
        }
        found: pl.DataFrame = with_attrs(frame, {MASKED_ATTR: masked} if masked else {})
        return found

    # --- leitura pela URI ------------------------------------------------------------
    def read_source(
        self,
        source: Any,
        date_reference: Any,
        client: Any,
        mask_key: Optional[MaskKey],
        names: Optional[SourceNamer] = None,
    ) -> Any:
        """Lê uma fonte do pipeline."""
        if source.kind == "service":
            return self.from_polars(source.read(date_reference, client, mask_key))
        sample = source._entity_for(date_reference)
        if sample.is_table and sample.file_handler.extension != "delta" and not isinstance(client, SparkCatalog):
            # banco e Iceberg: pelo cliente do config, no driver. Delta e Unity Catalog: direto pelo Spark
            return self.from_polars(source.read(date_reference, client, mask_key), sample)
        located = self.locate(source, date_reference, client)
        if not located:
            return self.empty_frame(sample, source.columns)
        if sample.is_table:
            return self._chosen(source, self.read_delta(sample, [entity for entity, _ in located], client, mask_key))
        files = [file for entity, path in located for file in entity.part_paths(path, client) or [path]]
        uris = [sample.storage_provider.spark_uri(path, client) for path in files]
        labels: Optional[Dict[Tuple[str, str], str]] = None
        if isinstance(sample.save_by, SaveByFile):
            self.source_paths.update({path: shown_entity_path(entity, path) for entity, path in located})
            labels = {}
            for entity, path in located:
                folder, _, name = path.rpartition("/")
                labels[(folder.rsplit("/", 1)[-1], name)] = file_label(entity, path, names)
        return self._chosen(source, self.read_entity(sample, uris, mask_key, labels=labels))

    @staticmethod
    def _chosen(source: Any, frame: Any) -> Any:
        """As colunas que a fonte pede; coluna que não existe no dado é erro."""
        if source.columns:
            missing = [c for c in source.columns if c not in frame.columns]
            if missing:
                raise EngineError(f"Fonte {source.label}: colunas pedidas não existem no dado: {', '.join(missing)}.")
            frame = frame.select(*source.columns)
        return frame

    def locate(self, source: Any, date_reference: Any, client: Any) -> List[Tuple[BaseEntity, str]]:
        """Os arquivos da fonte na janela, como o ``Source.read`` do Polars: falta de arquivo é ``SourceNotFound``."""
        sample = source._entity_for(date_reference)
        if sample.is_legacy:
            raise PipelineError(
                f"{source.label} não declara save_by; declare o layout para usar a entidade em pipeline."
            )
        layout = sample.save_by
        candidates: List[Tuple[BaseEntity, str]] = []
        if isinstance(layout, SaveBySufix):
            candidates.append((sample, sample.path_by_sufix()))
        elif isinstance(layout, SaveByTable):
            candidates.append((sample, sample.path_by_table()))
        else:
            window = source.window or Window.day()
            days = window.dates(date_reference)
            if window.kind == "latest":
                days = [source._latest_day(sample, date_reference, client)]
            for day in days:
                entity = source._entity_for(day)
                if isinstance(layout, SaveByFile):
                    candidates.extend((entity, entity.path_by_file(name)) for name in entity.list_files_by_date(client))
                elif isinstance(layout, SaveByDatetime):
                    candidates.extend((entity, path) for path, _ in source._datetime_attempts(entity, day, client))
                else:
                    candidates.append((entity, entity.path_by_date()))
        if isinstance(layout, SaveByFile):
            # Registra os caminhos antes de voltar ao storage: um erro que repete o caminho (nome com
            # ``\\`` ou caractere de controle, recusado pelo exists ou pelo spark_uri) já sai com o nome
            # escondido (AUD-59).
            self.source_paths.update({path: shown_entity_path(entity, path) for entity, path in candidates})
        present = [e.path_exists(p, client) for e, p in candidates]
        found = [item for item, ok in zip(candidates, present, strict=True) if ok]
        missing = [
            _located(shown_entity_path(e, p), e, client)
            for (e, p), ok in zip(candidates, present, strict=True)
            if not ok
        ]
        if missing and not source.optional:
            raise SourceNotFound(
                f"Fonte {source.label}: dado não encontrado em {', '.join(missing)}. "
                "Confira a data, o pipeline que grava essa entidade ou declare optional=True.",
                entity=source.entity,
            )
        if not candidates and not source.optional:
            raise source._nothing_in_window(sample, client)
        return found

    def read_delta(
        self, sample: BaseEntity, entities: Sequence[BaseEntity], client: Any, mask_key: Optional[MaskKey]
    ) -> Any:
        """Lê as partes de uma tabela Delta (lake ou Unity Catalog) pelo Spark: as colunas do contrato, com máscara."""
        from pyspark.sql import functions as F  # noqa: N812

        try:
            if isinstance(client, SparkCatalog):
                frame = client.frame(sample)
            else:
                uri = spark_path(sample.storage_provider.spark_uri(sample.partition_prefix(), client))
                frame = self.session.read.format("delta").load(uri)
        except Exception as exc:
            if "DATA_SOURCE_NOT_FOUND" not in str(exc) and "ClassNotFound" not in str(exc):
                raise
            raise EngineError(
                f"A sessão do Spark não lê Delta ({sample.name}). Fabric, Synapse e Databricks já trazem; nas outras, "
                "suba a sessão com o pacote io.delta:delta-spark, ou use engine=Engine.POLARS."
            ) from None
        column = sample.save_by.partition_column
        if column is not None:
            frame = frame.where(F.col(column).isin([entity.save_by.partition_value() for entity in entities]))
        types = {f.name: f.dataType for f in sample.schema("spark").fields}
        frame = frame.select(
            *[F.col(n) if n in frame.columns else F.lit(None).cast(types[n]).alias(n) for n in sample.column_names()]
        )
        return self.mask(sample, self.conform(sample, frame), mask_key)

    def read_entity(
        self,
        entity: BaseEntity,
        uris: Sequence[str],
        mask_key: Optional[MaskKey],
        labels: Optional[Dict[Tuple[str, str], str]] = None,
    ) -> Any:
        """Lê os arquivos da entidade, converte para o contrato e mascara o dado pessoal."""
        extension = entity.file_handler.extension
        reader = self.session.read
        paths = [spark_path(uri) for uri in uris]
        if extension == "parquet":
            frame = reader.parquet(*paths)
        elif extension == "csv":
            options = {"header": True, "inferSchema": False, "quote": '"', "escape": '"', "encoding": "UTF-8"}
            # AUD-55: o multiLine infere o cabeçalho pelo binaryFiles, que lê o caminho já resolvido de novo
            # como glob ("[ ]" e "{ }" no nome dão PATH_NOT_FOUND). O cabeçalho vem da leitura por linha (que
            # não refaz o glob) e vai como schema para a leitura multiLine, que então não infere nada.
            header = self.session.read.options(**options).option("multiLine", False).csv(paths).schema
            frame = reader.options(**options).option("multiLine", True).schema(header).csv(paths)
        else:
            raise EngineError(
                f"O engine Spark lê {', '.join(SPARK_FORMATS)}; {entity.name} grava {extension}. "
                "Use engine=Engine.POLARS no config desse pipeline."
            )
        if labels is not None:
            from itertools import chain

            from pyspark.sql import functions as F  # noqa: N812

            # _arquivo (AUD-51): o nome fora do raw é decidido no driver (file_label, o mesmo dos outros motores) e
            # casado pela pasta da data e pelo nome que o Spark mostra no _metadata (o nome da URI do Java,
            # com %XX, em NFC ou NFD) ou cru; nome que não está no mapa sai *** e nunca aberto.
            keys: Dict[str, str] = {}
            for (folder, name), label in labels.items():
                for form in _spark_name_forms(name):
                    keys[f"{folder}/{form}"] = label
            mapping = F.create_map(*[F.lit(value) for value in chain.from_iterable(keys.items())])
            where = F.concat(
                F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+)/[^/]+$", 1),
                F.lit("/"),
                F.col("_metadata.file_name"),
            )
            frame = frame.withColumn(FILE_COLUMN, F.coalesce(F.element_at(mapping, where), F.lit(REDACTED)))
        frame = self.conform(entity, frame)
        return self.mask(entity, frame, mask_key, lib_columns=(FILE_COLUMN,) if labels is not None else ())

    def empty_frame(self, entity: BaseEntity, columns: Sequence[str] = ()) -> Any:
        frame = self.session.createDataFrame([], entity.schema("spark"))
        return frame.select(*columns) if columns else frame

    def conform(self, entity: BaseEntity, frame: Any) -> Any:
        """Converte as colunas do contrato para o tipo da entidade. Valor que não converte é ContractError."""
        if not entity.is_typed():
            return frame
        from pyspark.sql import functions as F  # noqa: N812

        types = {f.name: f.dataType for f in entity.schema("spark").fields}
        personal = personal_columns(entity)
        columns = {str(c): c for c in entity.columns()}
        current = {f.name: f.dataType for f in frame.schema.fields}
        casts = {
            name: dtype
            for name, dtype in types.items()
            if name in current and name not in personal and current[name] != dtype
        }
        if not casts:
            return frame
        converted = frame.select(
            *[
                F.expr(f"try_cast(`{name}` AS {casts[name].simpleString()})").alias(name)
                if name in casts
                else F.col(f"`{name}`")
                for name in frame.columns
            ]
        )
        checks = [
            F.sum(
                F.when(
                    F.col(f"`{name}`").isNotNull() & F.expr(f"try_cast(`{name}` AS {dtype.simpleString()})").isNull(), 1
                ).otherwise(0)
            ).alias(name)
            for name, dtype in casts.items()
        ]
        row = frame.select(F.count(F.lit(1)).alias(_TOTAL_ROWS), *checks).collect()[0].asDict()
        total = int(row.pop(_TOTAL_ROWS) or 0)
        # AUD-44: contagem e tipo encontrado, nunca o valor; o Spark não tem posição de linha
        problems = tuple(
            RuleResult(
                entity=entity.name,
                rule="tipo",
                severity="error",
                failed_rows=int(count),
                total_rows=total,
                column=name,
                message=type_problem_text(
                    entity.name, name, dtype_name(columns[name].dtype), int(count), total, current[name].simpleString()
                ),
            )
            for name, count in row.items()
            if count
        )
        if problems:
            raise ContractError(ValidationReport(entity.name, total, problems))
        return converted

    def mask(self, entity: Any, frame: Any, mask_key: Optional[MaskKey], lib_columns: Sequence[str] = ()) -> Any:
        """Mascara as colunas pessoais com o ``apply_masks`` da lib, em cada partição (o mesmo HMAC em todo motor)."""
        personal = personal_columns(entity)
        present = [c for c in frame.columns if c in personal]
        undeclared = undeclared_columns(frame, entity, allow=tuple(lib_columns))
        if not present and not undeclared:
            return frame
        from pyspark.sql import types as T  # noqa: N812

        if undeclared:
            warnings.warn(
                undeclared_message(entity if isinstance(entity, type) else type(entity), undeclared),
                UndeclaredColumns,
                stacklevel=2,
            )
        if any(personal[c].effective_mask is Mask.HMAC for c in present):  # falha no driver, antes de tocar no dado
            require_key(
                mask_key,
                f"Leitura de {getattr(entity, 'name', entity)} (colunas HMAC) sem chave de máscara",
                "quem leu não passou mask_key",
            )
        key = mask_key
        fields = []
        for spark_field in frame.schema.fields:
            if spark_field.name in present or spark_field.name in undeclared:
                mask = (
                    personal[spark_field.name].effective_mask.value if spark_field.name in present else UNDECLARED_MASK
                )
                metadata = {**(spark_field.metadata or {}), MASK_METADATA_KEY: mask}
                fields.append(T.StructField(spark_field.name, T.StringType(), True, metadata))
            else:
                fields.append(spark_field)
        contract = entity if isinstance(entity, type) else type(entity)
        batches = MaskBatches(contract, key, [c for c in lib_columns if c in frame.columns])
        return frame.mapInArrow(batches, T.StructType(fields))


def _spark_name_forms(name: str) -> List[str]:
    """As formas do nome de um arquivo no ``_metadata.file_name`` do Spark (URI, cru, NFC e NFD)."""
    forms = set()
    for text in {name, unicodedata.normalize("NFC", name), unicodedata.normalize("NFD", name)}:
        forms.update({text, uri_file_name(text), quote(text, safe="")})
    return sorted(forms)


def is_uri_engine(engine: Any) -> bool:
    """O motor lê as fontes pela URI do lake (Spark)?"""
    return bool(getattr(engine, "reads_by_uri", False))


def read_source(
    engine: Any,
    source: Any,
    date_reference: Any,
    client: Any,
    entity: Optional[BaseEntity],
    mask_key: Optional[MaskKey],
    names: Optional[SourceNamer] = None,
) -> Any:
    """Gancho do ``FlowBuilder.collect``."""
    if is_uri_engine(engine):
        return engine.read_source(source, date_reference, client, mask_key, names=names)
    return engine.from_polars(source.read(date_reference, client, mask_key, names=names), entity)
