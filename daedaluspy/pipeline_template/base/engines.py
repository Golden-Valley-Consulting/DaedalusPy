"""Motores de DataFrame: Polars (padrão), pandas e Spark (Synapse, Databricks, Fabric)."""

from __future__ import annotations

import json
import unicodedata
import uuid
import warnings
from concurrent.futures import ThreadPoolExecutor
from functools import reduce
from io import BytesIO
from itertools import chain
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Mapping,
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
from daedaluspy.lib_template.data.base.spark import ReadBatches, spark_path, spark_to_polars
from daedaluspy.lib_template.data.base.sql_guard import POLARS_DIALECT, SPARK_DIALECT, SqlQuery, source_name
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

    def sql(self, query: SqlQuery, frames: Mapping[str, Any]) -> Any:
        """O ``SELECT`` do step sobre as fontes, pelo SQL do Polars."""
        tables = {source_name(name): self.to_polars(frame) for name, frame in frames.items()}
        text = query.render(POLARS_DIALECT, {name: f'"{source_name(name)}"' for name in frames})
        return self.from_polars(pl.SQLContext(frames=tables, eager=True).execute(text))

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
    if engine is Engine.SQL:
        from .sql import SqlEngine

        return SqlEngine()
    return PandasEngine() if engine is Engine.PANDAS else PolarsEngine()


MASK_METADATA_KEY = "daedalus.masked"  # metadata da coluna Spark já mascarada: o mesmo nome do Parquet


FILE_COLUMN = "_arquivo"


SPARK_FORMATS = ("parquet", "csv")


def _quiet_query_errors() -> None:
    """O PySpark 4 escreve no stderr cada erro de consulta, com o valor do dado. O erro segue na exceção."""
    try:
        from pyspark.logger import PySparkLogger
    except ImportError:  # antes do PySpark 4 ele não escreve
        return
    for name in ("SQLQueryContextLogger", "DataFrameQueryContextLogger"):
        PySparkLogger.getLogger(name).disabled = True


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
        _quiet_query_errors()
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

    def sql(self, query: SqlQuery, frames: Mapping[str, Any]) -> Any:
        """O ``SELECT`` do step no cluster. Cada fonte vira uma view da sessão, com um nome que não se repete."""
        views = {}
        for name, frame in frames.items():
            views[name] = f"`{source_name(name)}_{uuid.uuid4().hex[:12]}`"
            frame.createOrReplaceTempView(views[name].strip("`"))
        # a view não é apagada: no Spark Connect o DataFrame só procura por ela quando roda
        return self.session.sql(query.render(SPARK_DIALECT, views))

    def head(self, obj: Any, rows: int) -> pl.DataFrame:
        return self.to_polars(obj.limit(rows))

    def from_polars(self, df: Any, entity: Optional[BaseEntity] = None) -> Any:
        """Polars → Spark com os tipos do contrato (colunas mascaradas viram texto e ficam marcadas)."""
        if not isinstance(df, pl.DataFrame):
            return df  # arquivo não tabular (XML, PDF): o step recebe como veio
        from pyspark.sql import functions as F  # noqa: N812
        from pyspark.sql import types as T  # noqa: N812

        masked = masked_columns(df)
        contract = (
            {f.name: f.dataType for f in entity.schema("spark").fields}
            if entity is not None and entity.is_typed()
            else {}
        )
        fields, moments = [], {}
        for name, kind in df.schema.items():
            metadata = {MASK_METADATA_KEY: masked[name]} if name in masked else {}
            data_type = T.StringType() if name in masked else contract.get(name) or self._spark_type(kind)
            if isinstance(data_type, T.TimestampType):
                # entra sem fuso e o Spark a põe no fuso da sessão; direto, ela seria lida no fuso desta máquina
                data_type, moments[name] = T.TimestampNTZType(), metadata
            fields.append(T.StructField(name, data_type, True, metadata))
        frame = self.session.createDataFrame(df.rows(), T.StructType(fields))
        for name, metadata in moments.items():
            frame = frame.withColumn(name, F.col(f"`{name}`").cast("timestamp").alias(name, metadata=metadata))
        return frame

    @staticmethod
    def _spark_type(kind: Any) -> Any:
        from pyspark.sql import types as T  # noqa: N812

        if kind.is_integer():
            return T.LongType()
        if kind.is_float():
            return T.DoubleType()
        if kind.is_decimal():
            return T.DecimalType(kind.precision or 38, kind.scale)
        if isinstance(kind, (pl.List, pl.Array, pl.Struct)):  # como texto, a lista e os campos se perderiam
            return SparkEngine._nested_type(kind)
        return {pl.Boolean: T.BooleanType(), pl.Date: T.DateType(), pl.Datetime: T.TimestampType()}.get(
            kind.base_type(), T.StringType()
        )

    @classmethod
    def _nested_type(cls, kind: Any) -> Any:
        """O tipo de uma lista ou de um campo aninhado. A hora de dentro fica sem fuso: o relógio não muda."""
        from pyspark.sql import types as T  # noqa: N812

        if isinstance(kind, (pl.List, pl.Array)):
            return T.ArrayType(cls._nested_type(kind.inner))
        if isinstance(kind, pl.Struct):
            return T.StructType([T.StructField(f.name, cls._nested_type(f.dtype)) for f in kind.fields])
        return T.TimestampNTZType() if kind.base_type() is pl.Datetime else cls._spark_type(kind)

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
                days = source._latest_day(sample, date_reference, client)
            for day in days:
                entity = source._entity_for(day)
                if isinstance(layout, SaveByFile):
                    candidates.extend((entity, entity.path_by_file(name)) for name in entity.list_files_by_date(client))
                elif isinstance(layout, SaveByDatetime):
                    candidates.extend(source._datetime_parts(entity, day, client))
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
                frame = client._open_frame(sample)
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
        paths = [spark_path(uri) for uri in uris]
        if extension == "parquet":
            groups = [self._in_utc(frame) for frame in self._parquet(paths)]
        elif extension == "csv":
            groups = self._csv(paths, entity.file_handler)
        else:
            raise EngineError(
                f"O engine Spark lê {', '.join(SPARK_FORMATS)}; {entity.name} grava {extension}. "
                "Use engine=Engine.POLARS no config desse pipeline."
            )
        # cada grupo no tipo do contrato antes da união: assim ela casa pelo nome, e nunca pela posição
        frames = []
        for frame in groups:
            entity.require_header(frame.drop(ReadBatches.EXCESS).columns)
            if labels is not None:
                frame = frame.withColumn(FILE_COLUMN, self._file_names(labels))
            frames.append(self._convert(entity, frame, csv=extension == "csv"))
        frame = reduce(lambda one, other: one.unionByName(other, allowMissingColumns=True), frames)
        return self.mask(entity, frame, mask_key, lib_columns=(FILE_COLUMN,) if labels is not None else ())

    def _parquet(self, paths: Sequence[str]) -> List[Any]:
        """Os arquivos juntos, com as colunas de todos; se os tipos não batem entre eles, um por vez."""
        try:
            return [self.session.read.option("mergeSchema", len(paths) > 1).parquet(*paths)]
        except Exception as exc:
            if len(paths) == 1 or "MERGE" not in str(exc).upper():
                raise
            return self._by_schema(paths, lambda path: self.session.read.parquet(path).schema,
                                   lambda schema, same: self.session.read.parquet(*same))

    def _in_utc(self, frame: Any) -> Any:
        """Data e hora gravada com fuso (por outro sistema) vira o horário UTC, como nos outros motores."""
        from pyspark.sql import functions as F  # noqa: N812
        from pyspark.sql import types as T  # noqa: N812

        zone = self.session.conf.get("spark.sql.session.timeZone")
        zoned = [f.name for f in frame.schema.fields if isinstance(f.dataType, T.TimestampType)]
        for name in zoned:
            frame = frame.withColumn(name, F.to_utc_timestamp(f"`{name}`", zone))
        return frame

    def _csv(self, paths: Sequence[str], handler: Any) -> List[Any]:
        """Um DataFrame por cabeçalho diferente: no Spark, o cabeçalho de um arquivo valeria para todos."""
        from pyspark.sql import types as T  # noqa: N812

        # o Spark 4 não aceita cp1252: lê como latin-1, byte a byte, e o ReadBatches acerta os caracteres em cada nó
        options = {"header": True, "inferSchema": False, "quote": '"', "escape": '"', "sep": handler.separator,
                   "encoding": "UTF-8" if handler.encoding == "utf-8" else "ISO-8859-1"}

        def header(path: str) -> Any:
            # AUD-55: o multiLine infere o cabeçalho pelo binaryFiles, que lê o caminho já resolvido de novo como glob
            # ("[ ]" e "{ }" no nome dão PATH_NOT_FOUND). O cabeçalho vem da leitura por linha, que não refaz o glob.
            return self.session.read.options(**options).option("multiLine", False).csv(path).schema

        def read(schema: Any, same: Sequence[str]) -> Any:
            wider = T.StructType([*schema.fields, T.StructField(ReadBatches.EXCESS, T.StringType())])
            return self.session.read.options(**options).option("multiLine", True).schema(wider).csv(list(same))

        return self._by_schema(paths, header, read)

    @staticmethod
    def _by_schema(paths: Sequence[str], schema_of: Any, read: Any) -> List[Any]:
        """``read(schema, arquivos)`` para cada grupo de arquivos com o mesmo schema."""
        with ThreadPoolExecutor(max_workers=8) as pool:
            schemas = list(pool.map(schema_of, paths))
        groups: Dict[str, Tuple[Any, List[str]]] = {}
        for path, schema in zip(paths, schemas, strict=True):
            groups.setdefault(schema.json(), (schema, []))[1].append(path)
        return [read(schema, same) for schema, same in groups.values()]

    @staticmethod
    def _file_names(labels: Dict[Tuple[str, str], str]) -> Any:
        """A coluna ``_arquivo``."""
        from pyspark.sql import functions as F  # noqa: N812

        # AUD-51: o nome fora do raw é decidido no driver (file_label, o mesmo dos outros motores) e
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
        return F.coalesce(F.element_at(mapping, where), F.lit(REDACTED))

    def empty_frame(self, entity: BaseEntity, columns: Sequence[str] = ()) -> Any:
        frame = self.session.createDataFrame([], entity.schema("spark"))
        return frame.select(*columns) if columns else frame

    def conform(self, entity: BaseEntity, frame: Any) -> Any:
        """Converte as colunas do contrato para o tipo da entidade. Valor que não converte é ContractError."""
        return self._convert(entity, frame) if entity.is_typed() else frame

    def _convert(self, entity: BaseEntity, frame: Any, csv: bool = False) -> Any:
        """A conversão da lib em cada nó: o mesmo valor vira o mesmo dado no Polars, no pandas e no Spark."""
        from pyspark.sql import functions as F  # noqa: N812
        from pyspark.sql import types as T  # noqa: N812
        from pyspark.sql.pandas.types import to_arrow_schema

        personal = personal_columns(entity)
        types = {f.name: f.dataType for f in entity.schema("spark").fields} if entity.is_typed() else {}
        current = {f.name: f.dataType for f in frame.schema.fields}
        differ = [n for n, kind in types.items() if n in current and n not in personal and current[n] != kind]
        moved = [n for n in differ if not self._same_value(current[n], types[n])]
        if moved or csv:
            self._refuse_unreadable(entity, frame, moved, csv)
            fields = []
            for item in frame.drop(ReadBatches.EXCESS).schema.fields:
                kind = types[item.name] if item.name in moved else item.dataType
                kind = T.TimestampNTZType() if isinstance(kind, T.TimestampType) else kind  # sem fuso, como no contrato
                fields.append(T.StructField(item.name, kind, True, item.metadata))
            schema = T.StructType(fields)
            frame = frame.mapInArrow(ReadBatches(entity, moved, to_arrow_schema(schema), csv), schema)
        columns = []
        for item in frame.schema.fields:
            found = F.col(f"`{item.name}`")
            if item.name in types and item.name not in personal and item.dataType != types[item.name]:
                found = found.cast(types[item.name])
            if isinstance(types.get(item.name), T.DoubleType) and item.name not in personal:
                found = F.when(~F.isnan(found), found)  # NaN é nulo em todo motor
            columns.append(found.alias(item.name, metadata=item.metadata))
        return frame.select(*columns)

    @staticmethod
    def _same_value(found: Any, wanted: Any) -> bool:
        """O Spark converte sozinho sem mudar o valor? (inteiro e real menores, data e hora sem fuso)"""
        pair = (found.typeName(), wanted.typeName())
        return pair in {
            ("byte", "long"), ("short", "long"), ("integer", "long"), ("float", "double"),
            ("timestamp_ntz", "timestamp"), ("date", "timestamp"),
        }

    @staticmethod
    def _refuse_unreadable(entity: BaseEntity, frame: Any, columns: Sequence[str], csv: bool) -> None:
        """Valor que não converte ou linha quebrada é erro, com a contagem e nunca o valor (AUD-44)."""
        names = [f"`{c}`" for c in (frame.columns if csv else columns)]
        check = ReadBatches(entity, columns, None, csv, check=True)
        parts = [json.loads(row[0]) for row in frame.select(*names).mapInArrow(check, check.SCHEMA).collect()]
        broken = sum(part["broken"] for part in parts)
        if broken:
            raise EngineError(
                f"{entity.name}: {broken} linha(s) do CSV com campos a mais que o cabeçalho ou texto fora do "
                f"{getattr(entity.file_handler, 'encoding', 'utf-8').upper()}; o "
                "conteúdo não é mostrado."
            )
        total = sum(part["rows"] for part in parts)
        kinds = {f.name: f.dataType.simpleString() for f in frame.schema.fields}
        declared = {str(c): c for c in entity.columns()}
        problems = []
        for name in columns:
            count = sum(part["failed"][name] for part in parts)
            if count:
                expected = dtype_name(declared[name].dtype)
                message = type_problem_text(entity.name, name, expected, count, total, kinds[name])
                problems.append(RuleResult(entity=entity.name, rule="tipo", severity="error", failed_rows=count,
                                           total_rows=total, column=name, message=message))
        if problems:
            raise ContractError(ValidationReport(entity.name, total, tuple(problems)))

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
