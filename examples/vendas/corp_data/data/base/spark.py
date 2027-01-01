# daedaluspy-template: data/base/spark.py v2.4.0 sha256:d328b1c514bb06e2
"""
Gravação direta pelo Spark: cada nó confere, mascara e grava a sua parte (Parquet, Delta e Unity Catalog).

As regras são as mesmas da gravação sem Spark: cada nó roda o ``conform``, o ``validate`` e a máscara da entidade no lote
dele. O que depende do conjunto (chave repetida, ``unique``, ``min_rows``) é contado no cluster; para o driver só vêm
contagens e até 5 exemplos. As classes ``*Batches`` rodam nos nós, e por isso moram na lib, que está instalada neles.
"""
from __future__ import annotations

import json
import re
import warnings
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from decimal import InvalidOperation
from typing import Any, Iterator, List, Optional, Sequence, Set, Tuple

import polars as pl

from ...governance.masks import (
    apply_masks,
    masked_in_values,
    personal_columns,
    require_key,
    require_same_contract,
    spark_column_marks,
)
from ...governance.types import Mask
from ...tools.frames import frame_attrs, rows_frame, text, with_attrs
from ...tools.logger.redact import verbose_log, verbose_text
from .columns import (
    ROW_RULES,
    Column,
    ContractError,
    RuleResult,
    ValidationReport,
    _convert_series,
    dtype_name,
    numbered_rules,
    type_problem_text,
    unconvertible_rows,
)
from .entity import _OPEN_CHECKS, SAMPLE_ROWS, BaseEntity, DataLayerOptions
from .handlers import CSV_NULLS, _to_arrow
from .save_by import SaveByFile
from .storage import StorageError, StorageUnsupported
from .tables import WRITTEN_AT, _SparkDelta
from .warehouses import SparkCatalog

_GLOB_CHARS = re.compile(r"([\[\]{}*?\\])")
_TYPE_RULE = "tipo"


class DriverCheck(UserWarning):
    """Uma regra trouxe o alvo inteiro para o driver: num volume grande, ele pode não caber na memória."""


def spark_path(uri: str) -> str:
    """O caminho para o ``spark.read`` com os caracteres de glob escapados."""
    return _GLOB_CHARS.sub(r"\\\1", str(uri))


def _local_time(frame: pl.DataFrame, zone: Optional[str] = None) -> pl.DataFrame:
    """Data e hora sem o fuso, como o contrato guarda. O lote do nó já vem no fuso da sessão; no driver ele vem em ``zone``."""
    zoned = [n for n, kind in frame.schema.items() if isinstance(kind, pl.Datetime) and kind.time_zone]
    moments = [pl.col(n) if zone is None else pl.col(n).dt.convert_time_zone(zone) for n in zoned]
    return frame.with_columns([moment.dt.replace_time_zone(None) for moment in moments])


def spark_to_polars(frame: Any) -> pl.DataFrame:
    """O DataFrame do Spark inteiro no driver."""
    if hasattr(frame, "toArrow"):  # Spark 4
        zone = frame.sparkSession.conf.get("spark.sql.session.timeZone")  # o toArrow devolve sempre em UTC
        return _local_time(pl.from_arrow(frame.toArrow()), zone)  # type: ignore[arg-type]
    return rows_frame([tuple(row) for row in frame.collect()], frame.columns)


# --- o que roda em cada nó ----------------------------------------------------------------


@dataclass
class ContractCheck:
    """O contrato conferido num pedaço do dado: linhas, regras e que colunas pessoais chegaram mascaradas."""

    rows: int = 0
    results: List[RuleResult] = field(default_factory=list)
    masked: Set[str] = field(default_factory=set)
    opened: Set[str] = field(default_factory=set)  # coluna pessoal com algum valor que não tem a forma da máscara

    @classmethod
    def of(cls, entity: BaseEntity, frame: pl.DataFrame, joined: bool = False) -> "ContractCheck":
        """``joined``: as linhas já estão em token, e os ``@check`` rodaram antes, no valor aberto."""
        if joined:
            done = {attr: RuleResult(entity.name, attr, options.severity, 0, len(frame)) for attr, options in entity._checks()}
            frame = with_attrs(frame, {**frame_attrs(frame), _OPEN_CHECKS: done})
        masked = set(masked_in_values(frame, entity))
        opened = {c for c in personal_columns(entity) if c in frame.columns and c not in masked and frame[c].count()}
        try:
            report = entity.validate(entity.conform(frame), rows_only=True)
        except ContractError as exc:
            report = exc.report
        return cls(len(frame), list(report.results), masked, opened)

    def add(self, other: "ContractCheck") -> None:
        """Soma o que outro pedaço achou."""
        known = {key: n for n, (key, _) in enumerate(numbered_rules(self.results))}
        for key, result in numbered_rules(other.results):
            position = known.get(key)
            if position is None:
                self.results.append(result)
                continue
            mine = self.results[position]
            self.results[position] = replace(
                mine, failed_rows=mine.failed_rows + result.failed_rows, skipped=mine.skipped and result.skipped,
                sample=(*mine.sample, *result.sample)[:SAMPLE_ROWS],
            )
        self.rows += other.rows
        self.masked |= other.masked
        self.opened |= other.opened

    def to_json(self) -> str:
        return json.dumps({"rows": self.rows, "results": [r.to_dict() for r in self.results],
                           "masked": sorted(self.masked), "opened": sorted(self.opened)}, ensure_ascii=False, default=str)

    @classmethod
    def from_json(cls, content: str) -> "ContractCheck":
        found = json.loads(content)
        results = [RuleResult(**{**item, "sample": tuple(item["sample"])}) for item in found["results"]]
        return cls(found["rows"], results, set(found["masked"]), set(found["opened"]))


class CheckBatches:
    """``mapInArrow``: confere as linhas de uma partição do Spark e devolve só o resumo, em JSON."""

    SCHEMA = "resumo string"

    def __init__(self, entity: BaseEntity, joined: bool = False):
        self.entity = entity
        self.joined = joined

    def __call__(self, batches: Iterator[Any]) -> Iterator[Any]:
        import pyarrow as pa

        found = ContractCheck()
        for batch in batches:
            frame = _local_time(pl.from_arrow(batch))  # type: ignore[arg-type]
            found.add(ContractCheck.of(self.entity, frame, self.joined))
        yield pa.RecordBatch.from_pydict({"resumo": [found.to_json()]})


class TextBatches:
    """``mapInArrow``: ``columns`` como texto no tipo do contrato, para comparar valores; com ``keep``, a linha vai junto."""

    PREFIX = "__chave_"

    def __init__(self, entity: BaseEntity, columns: Sequence[str], keep: bool = False, mask_key: Any = None):
        self.entity = entity
        self.columns = tuple(columns)
        self.keep = keep
        self.mask_key = mask_key  # com ela, a chave pessoal é comparada como fica gravada: mascarada

    def names(self) -> List[str]:
        return [f"{self.PREFIX}{n}" for n in range(len(self.columns))]

    def __call__(self, batches: Iterator[Any]) -> Iterator[Any]:
        import pyarrow as pa

        declared = {str(c): c for c in self.entity.columns()}
        for batch in batches:
            frame: pl.DataFrame = _local_time(pl.from_arrow(batch.select(list(self.columns))))  # type: ignore[arg-type]
            masked = masked_in_values(frame, self.entity)
            texts = [self._text(frame[c], None if c in masked else declared[c]).alias(c) for c in self.columns]
            if self.mask_key is not None and self.entity.personal_key():
                hidden = apply_masks(pl.DataFrame(texts), self.entity, self.mask_key)
                texts = [hidden[c] for c in self.columns]
            arrays = [pa.array(values.to_list(), pa.string()) for values in texts]
            kept = zip(batch.schema.names, batch.columns, strict=True) if self.keep else ()
            pairs = [*kept, *zip(self.names(), arrays, strict=True)]
            yield pa.RecordBatch.from_arrays([array for _, array in pairs], names=[name for name, _ in pairs])

    @staticmethod
    def _text(values: pl.Series, column: Optional[Column]) -> pl.Series:
        try:
            return text(values if column is None else _convert_series(values, column))
        except (ValueError, TypeError, InvalidOperation, OverflowError):  # o contrato acusa o valor, com a contagem
            return text(values)


def _cp1252(text: str) -> str:
    """O texto em cp1252 que o Spark leu como latin-1; byte que o cp1252 não tem vira ``\ufffd`` e a leitura para."""
    return text.encode("latin-1", "replace").decode("cp1252", "replace")


class ReadBatches:
    """``mapInArrow``: as ``columns`` de uma fonte no tipo do contrato, com a mesma conversão dos outros motores."""

    EXCESS = "__campo_a_mais__"  # o que passou do cabeçalho numa linha do CSV
    SCHEMA = "resumo string"

    def __init__(self, entity: BaseEntity, columns: Sequence[str], schema: Any, csv: bool = False, check: bool = False):
        self.entity = entity
        self.columns = tuple(columns)
        self.schema = schema
        self.csv = csv
        self.check = check

    def __call__(self, batches: Iterator[Any]) -> Iterator[Any]:
        return self._summary(batches) if self.check else self._converted(batches)

    def _frames(self, batches: Iterator[Any]) -> Iterator[pl.DataFrame]:
        for batch in batches:
            frame: pl.DataFrame = _local_time(pl.from_arrow(batch))  # type: ignore[arg-type]
            if self.csv:
                texts = [n for n, kind in frame.schema.items() if kind == pl.String and n != self.EXCESS]
                if getattr(self.entity.file_handler, "encoding", None) == "cp1252":
                    frame = frame.with_columns([pl.col(n).map_elements(_cp1252, return_dtype=pl.String) for n in texts])
                frame = frame.with_columns([pl.col(n).replace(dict.fromkeys(CSV_NULLS)) for n in texts])
            yield frame

    def _summary(self, batches: Iterator[Any]) -> Iterator[Any]:
        """Só a contagem: linhas, valores que não convertem por coluna e linhas de CSV que não dá para ler."""
        import pyarrow as pa

        declared = {str(c): c for c in self.entity.columns()}
        rows, broken, failed = 0, 0, dict.fromkeys(self.columns, 0)
        for frame in self._frames(batches):
            rows += len(frame)
            for name in self.columns:
                failed[name] += int(unconvertible_rows(frame[name], declared[name]).sum())
            if self.csv:
                spoiled = [pl.col(n).str.contains("\ufffd", literal=True) for n, k in frame.schema.items() if k == pl.String]
                bad = pl.any_horizontal([pl.col(self.EXCESS).is_not_null(), *spoiled]).fill_null(False)
                broken += int(frame.select(bad.sum()).item())
        yield pa.RecordBatch.from_pydict({"resumo": [json.dumps({"rows": rows, "broken": broken, "failed": failed})]})

    def _converted(self, batches: Iterator[Any]) -> Iterator[Any]:
        declared = {str(c): c for c in self.entity.columns()}
        types = {f.name: f.type for f in self.schema}
        for frame in self._frames(batches):
            frame = frame.with_columns([_convert_series(frame[n], declared[n]) for n in self.columns])
            yield from _to_arrow(frame.select(self.schema.names), types).to_batches()


class WriteBatches:
    """``mapInArrow``: as linhas no tipo do contrato e, fora do raw, mascaradas valor a valor: o que vai para o disco."""

    def __init__(self, entity: BaseEntity, mask_key: Any, schema: Any):
        self.entity = entity
        self.mask_key = mask_key
        self.schema = schema
        self.personal = tuple(personal_columns(entity))

    def __call__(self, batches: Iterator[Any]) -> Iterator[Any]:
        require_same_contract(self.entity, self.personal)
        types = {f.name: f.type for f in self.schema}
        for batch in batches:
            frame = self.entity.conform(_local_time(pl.from_arrow(batch)))  # type: ignore[arg-type]
            if self.entity.data_layer is not DataLayerOptions.RAW:
                frame = apply_masks(frame, self.entity, self.mask_key)
            yield from _to_arrow(frame.select(self.schema.names), types).to_batches()


# --- o tipo comum de duas gravações -------------------------------------------------------


def _is_nested(kind: Any) -> bool:
    from pyspark.sql import types as T  # noqa: N812

    return isinstance(kind, (T.ArrayType, T.MapType, T.StructType, T.BinaryType))  # em texto, o binário também se perde


def _common_type(one: Any, other: Any) -> Any:
    """O tipo que guarda os dois sem mudar nenhum valor; ``None`` se não há."""
    from pyspark.sql import types as T  # noqa: N812

    if one == other or isinstance(other, T.NullType):
        return one
    if isinstance(one, T.NullType):
        return other
    if {type(one), type(other)} == {T.TimestampType, T.TimestampNTZType}:
        return T.TimestampNTZType()
    whole = {T.ByteType: 3, T.ShortType: 5, T.IntegerType: 10, T.LongType: 19}
    if type(one) in whole and type(other) in whole:
        return max(one, other, key=lambda kind: whole[type(kind)])
    if {type(one), type(other)} == {T.FloatType, T.DoubleType}:
        return T.DoubleType()
    sizes = [(k.precision, k.scale) if isinstance(k, T.DecimalType) else (whole.get(type(k), 0), 0) for k in (one, other)]
    if all(precision for precision, _ in sizes):
        scale = max(s for _, s in sizes)
        precision = scale + max(p - s for p, s in sizes)
        return T.DecimalType(precision, scale) if precision <= 38 else None
    if isinstance(one, T.ArrayType) and isinstance(other, T.ArrayType):
        item = _common_type(one.elementType, other.elementType)
        return None if item is None else T.ArrayType(item, True)
    if isinstance(one, T.MapType) and isinstance(other, T.MapType):
        key, value = _common_type(one.keyType, other.keyType), _common_type(one.valueType, other.valueType)
        return None if key is None or value is None else T.MapType(key, value, True)
    if isinstance(one, T.StructType) and isinstance(other, T.StructType):
        left, right = {f.name: f.dataType for f in one.fields}, {f.name: f.dataType for f in other.fields}
        fields = {n: _common_type(left.get(n, T.NullType()), right.get(n, T.NullType())) for n in [*left, *right]}
        return None if None in fields.values() else T.StructType([T.StructField(n, kind) for n, kind in fields.items()])
    return None


def _as_type(column: Any, kind: Any, common: Any) -> Any:
    """A coluna no tipo comum. O campo entra pelo nome (o ``cast`` do Spark casa os campos pela posição)."""
    from pyspark.sql import functions as F  # noqa: N812
    from pyspark.sql import types as T  # noqa: N812

    if kind == common or isinstance(kind, T.NullType):
        return column.cast(common)
    if isinstance(common, T.ArrayType):
        return F.transform(column, lambda item: _as_type(item, kind.elementType, common.elementType)).cast(common)
    if isinstance(common, T.MapType):
        return F.transform_values(F.transform_keys(column, lambda k, _: _as_type(k, kind.keyType, common.keyType)),
                                  lambda _, v: _as_type(v, kind.valueType, common.valueType)).cast(common)
    if isinstance(common, T.StructType):
        given = {f.name: f.dataType for f in kind.fields}
        fields = [_as_type(column.getField(f.name), given[f.name], f.dataType) if f.name in given else F.lit(None).cast(f.dataType)
                  for f in common.fields]
        return F.when(column.isNull(), F.lit(None)).otherwise(
            F.struct(*[field.alias(f.name) for field, f in zip(fields, common.fields, strict=True)])).cast(common)
    return column.cast(common)


# --- o que roda no driver -----------------------------------------------------------------


class SparkWriter:
    """Confere e grava um DataFrame do Spark no alvo da entidade, sem trazer as linhas para o driver."""

    def __init__(self, session: Any):
        self._session = session

    def supports(self, entity: BaseEntity, client: Any) -> bool:
        """Dá para gravar este alvo direto do cluster? (Parquet, Delta e Unity Catalog, com as colunas declaradas)"""
        if entity.is_legacy or not entity.is_typed():
            return False
        extension = entity.file_handler.extension
        if extension == "parquet":
            return not isinstance(entity.save_by, SaveByFile) and self._has_uri(entity, client)
        if extension == "delta":
            return self._has_delta(entity, client)
        return extension == "sql" and isinstance(client, SparkCatalog)

    @staticmethod
    def _has_uri(entity: BaseEntity, client: Any) -> bool:
        """O Spark alcança o container? O stage do Snowflake não tem URI, e um emulador só atende por HTTP."""
        try:
            uri = str(entity.storage_provider.spark_uri(entity.partition_prefix(), client))
        except StorageUnsupported:
            return False
        return not uri.startswith(("http://", "https://"))

    def _has_delta(self, entity: BaseEntity, client: Any) -> bool:
        uri = spark_path(entity.storage_provider.spark_uri(entity.partition_prefix(), client))
        try:
            self._session.read.format("delta").load(uri)
        except Exception as exc:
            if "DATA_SOURCE_NOT_FOUND" in str(exc) or "ClassNotFound" in str(exc):
                warnings.warn(
                    f"{entity.name}: a sessão do Spark não tem o Delta, então a gravação passa pelo driver. Para gravar "
                    "direto do cluster, suba a sessão com o pacote io.delta:delta-spark.", DriverCheck, stacklevel=2)
                return False
        return True  # a tabela pode ainda não existir: a gravação cria

    def write(self, entity: BaseEntity, frame: Any, path: str, client: Any, mask_key: Any, mode: str = "overwrite") -> str:
        """Confere o contrato no cluster e grava. Com erro no contrato, ``ContractError`` e nada gravado."""
        entity.storage_provider.validate_client(client)
        personal = personal_columns(entity)
        if entity.data_layer is not DataLayerOptions.RAW and any(p.effective_mask is Mask.HMAC for p in personal.values()):
            require_key(mask_key, f"Gravação de {entity.name} (colunas HMAC) sem chave de máscara", "quem gravou não passou mask_key")
        self._require_columns(entity, frame)
        opened, before, kept = frame, None, False
        joins = mode != "overwrite" and not entity.is_table and entity.path_exists(path, client)
        kept_new = self._keep(frame) if joins and entity._joins_masked() else False
        try:
            if joins and entity._joins_masked():
                frame, before = self._join_saved(entity, frame, path, client, mode, mask_key)
            elif joins:
                frame = self._combined(entity, frame, path, client, mode, mask_key)
            kept = self._keep(frame)
            report, masked = self.validate(entity, frame, mask_key, before)
            entity.last_report = report
            if report.errors:
                raise ContractError(report, path=path)
            if entity.is_table:
                self._save_table(entity, frame, path, client, mask_key, masked, mode, report.rows)
            else:
                self._save_parts(entity, frame, path, client, mask_key, masked)
        finally:
            if kept:
                frame.unpersist()
            if kept_new:
                opened.unpersist()
        return path

    @staticmethod
    def _keep(frame: Any) -> bool:
        """Guarda o resultado dos steps no cluster: conferir e gravar leem as mesmas linhas, sem refazer a conta."""
        try:
            frame.persist()
            return True
        except Exception:  # o serverless não guarda; o Spark refaz a conta
            return False

    # --- contrato ---------------------------------------------------------------------
    @staticmethod
    def _require_columns(entity: BaseEntity, frame: Any) -> None:
        """Coluna que falta ou sobra é erro antes de rodar qualquer job."""
        entity.conform(pl.DataFrame({name: [None] for name in frame.columns}))  # uma linha: erro em zero linha não conta

    def validate(self, entity: BaseEntity, frame: Any, mask_key: Any = None,
                 before: Optional[List[RuleResult]] = None) -> Tuple[ValidationReport, Set[str]]:
        """
        O relatório do contrato e, para o raw, que colunas pessoais já chegaram mascaradas. ``before``: as regras que
        ``_join_saved`` conferiu no valor aberto, porque ``frame`` já está em token.
        """
        found = self._in_nodes(entity, frame, joined=before is not None)
        results = [self._worded(entity, frame, r, found.rows) for r in found.results]
        wrong_type = tuple(r for r in results if r.rule == _TYPE_RULE)
        if wrong_type:  # como na gravação sem Spark: as outras regras esperam o tipo certo
            return ValidationReport(entity.name, found.rows, wrong_type), set()
        if before is not None:
            done = {(r.rule, r.column) for r in before}
            results = [*before, *(r for r in results if (r.rule, r.column) not in done)]
        results.extend(self._whole(entity, frame, found.rows, mask_key, before))
        return ValidationReport(entity.name, found.rows, tuple(results)), found.masked - found.opened

    def _in_nodes(self, entity: BaseEntity, frame: Any, joined: bool = False) -> ContractCheck:
        """As regras que olham uma linha por vez, conferidas em cada nó."""
        found = ContractCheck(results=list(self._empty(entity).results))
        try:
            checked = frame.mapInArrow(CheckBatches(entity, joined), CheckBatches.SCHEMA).collect()
        except Exception as exc:  # o texto do Spark repete o do Python, que pode ter um valor da linha
            verbose_log.debug("%s ao conferir %s: %s", type(exc).__name__, entity.name, verbose_text(str(exc)))
            rule = re.search(r"TypeError: ((?:@check|a regra) [^\n]+)", str(exc))  # a frase da lib, que não tem valor
            raise StorageError(
                f"O Spark não conferiu {entity.name} ({type(exc).__name__}): "
                + (rule.group(1) if rule else "rode com --verbose para ver o texto do erro") + ". Nada foi gravado."
            ) from None
        for row in checked:
            found.add(ContractCheck.from_json(row[0]))
        return found

    @staticmethod
    def _empty(entity: BaseEntity) -> ValidationReport:
        """As regras com zero linha: elas constam do relatório mesmo num alvo vazio."""
        return entity.validate(entity.conform(entity.schema().to_frame()), rows_only=True)

    @staticmethod
    def _worded(entity: BaseEntity, frame: Any, result: RuleResult, total: int) -> RuleResult:
        """A mensagem com a contagem do conjunto."""
        message = result.message
        if result.rule == _TYPE_RULE:
            column = next(c for c in entity.columns() if str(c) == result.column)
            message = type_problem_text(entity.name, str(column), dtype_name(column.dtype), result.failed_rows, total,
                                        frame.schema[str(column)].dataType.simpleString())
        elif result.rule == "primary_key not_null":
            message = entity.key_null_message(result.failed_rows)
        elif result.column is None and result.rule in dict(entity._checks()):
            message = entity.check_message(result.rule, result.failed_rows)
        return replace(result, total_rows=total, message=message)

    @staticmethod
    def _driver_checks(entity: BaseEntity) -> List[Tuple[str, Any]]:
        """Os ``@check`` do alvo inteiro, que o Spark traz ao driver."""
        whole = [(attr, options) for attr, options in entity._checks() if not options.each_row]
        if whole:
            names = ", ".join(attr for attr, _ in whole)
            warnings.warn(
                f"{entity.name}: o @check {names} recebe o alvo inteiro, então ele veio para o driver. Se a regra olha uma "
                "linha por vez, declare @check(each_row=True): cada nó confere a sua parte.", DriverCheck, stacklevel=2)
        return whole

    def _whole(self, entity: BaseEntity, frame: Any, total: int, mask_key: Any,
               before: Optional[List[RuleResult]] = None) -> List[RuleResult]:
        """As regras que olham o conjunto, menos as de ``before``: ``unique``, chave repetida, ``@check`` e ``min_rows``."""
        results, opened = [], personal_columns(entity) if before is not None else {}
        for column in entity.columns():
            for rule in column.rules:
                if rule.kind == "unique":
                    _, rows, sample = self._repeated(entity, frame, [str(column)])
                    shown = pl.DataFrame({str(column): [item[0] for item in sample]}, schema={str(column): pl.String})
                    results.append(RuleResult(
                        entity=entity.name, rule=rule.name, severity=rule.severity, failed_rows=rows, total_rows=total,
                        column=str(column),
                        sample=entity._sample(shown, pl.Series([True] * len(shown), dtype=pl.Boolean), [str(column)]),
                    ))
                elif rule.kind in ROW_RULES or (str(column) in opened and not rule.applies_to_masked):
                    continue  # já conferida em cada nó, ou no valor aberto: o nome não basta, porque pode se repetir
                else:  # regra própria: pode olhar a coluna inteira
                    values = spark_to_polars(frame.select(f"`{column}`"))[str(column)]
                    if str(column) not in opened:  # o token de uma data continua texto
                        values = _convert_series(values, column)
                    results.append(entity._run_rule(rule, column, values.to_frame()))
        keys = [str(k) for k in entity.primary_key]
        if keys:
            groups, rows, sample = self._repeated(entity, frame, keys, mask_key)
            results.append(entity.repeated_keys(groups, rows, total, sample))
        whole = self._driver_checks(entity) if before is None else []
        if whole:
            data = entity.conform(spark_to_polars(frame))
            results.extend(entity.run_check(attr, options, data) for attr, options in whole)
        if entity.min_rows is not None:
            results.append(entity.enough_rows(total))
        return results

    def _repeated(self, entity: BaseEntity, frame: Any, columns: Sequence[str],
                  mask_key: Any = None) -> Tuple[int, int, List[Tuple[Any, ...]]]:
        """Quantos valores se repetem, em quantas linhas, e até 5 deles com a contagem no fim. Nulo não conta."""
        from pyspark.sql import functions as F  # noqa: N812

        texts = self._texts(entity, frame, columns, mask_key=mask_key)
        names = texts.columns
        groups = texts.dropna(subset=names).groupBy(*names).agg(F.count(F.lit(1)).alias("linhas")).where("linhas > 1")
        count, rows = groups.agg(F.count(F.lit(1)), F.sum("linhas")).collect()[0]
        if not count:
            return 0, 0, []
        shown = groups.orderBy(F.desc("linhas"), *names).limit(SAMPLE_ROWS).collect()
        return int(count), int(rows), [tuple(row) for row in shown]

    @staticmethod
    def _texts(entity: BaseEntity, frame: Any, columns: Sequence[str], keep: bool = False, mask_key: Any = None) -> Any:
        from pyspark.sql import types as T  # noqa: N812

        batches = TextBatches(entity, columns, keep, mask_key)
        source = frame if keep else frame.select(*[f"`{c}`" for c in columns])
        fields = [T.StructField(name, T.StringType()) for name in batches.names()]
        return source.mapInArrow(batches, T.StructType([*(source.schema.fields if keep else ()), *fields]))

    # --- acrescentar e trocar por chave ---------------------------------------------------
    def _combined(self, entity: BaseEntity, frame: Any, path: str, client: Any, mode: str, mask_key: Any) -> Any:
        """APPEND e MERGE num arquivo: o que já está gravado (menos as chaves que chegaram, no MERGE) e as linhas novas."""
        return self._same_types(self._current(entity, frame, path, client, mode, mask_key), frame)

    def _join_saved(self, entity: BaseEntity, frame: Any, path: str, client: Any, mode: str,
                    mask_key: Any) -> Tuple[Any, List[RuleResult]]:
        """
        O mesmo, quando o arquivo guarda coluna pessoal em token: as linhas novas são conferidas abertas e entram já
        mascaradas. Devolve também o que foi conferido no valor aberto.
        """
        existing = self._current(entity, frame, path, client, mode, mask_key)
        found = self._in_nodes(entity, frame)
        results = [self._worded(entity, frame, r, found.rows) for r in found.results]
        failed = tuple(r for r in results if r.failed_rows and r.severity == "error")
        if failed:
            entity.last_report = ValidationReport(entity.name, found.rows, failed)
            raise ContractError(entity.last_report, path=path)
        personal, by_row = personal_columns(entity), {attr for attr, options in entity._checks() if options.each_row}
        before = [r for r in results if (r.column in personal and r.rule != "not_null") or (r.column is None and r.rule in by_row)]
        for name, column in ((str(c), c) for c in entity.columns() if str(c) in personal):
            for rule in column.rules:
                if rule.kind in ROW_RULES or rule.applies_to_masked:
                    continue
                if name in found.masked - found.opened:  # já chegou em token: a regra rodou antes, na origem
                    before.append(RuleResult(entity.name, rule.name, rule.severity, 0, found.rows, column=name, skipped=True))
                    continue
                values = _convert_series(spark_to_polars(frame.select(f"`{name}`"))[name], column)
                before.append(entity._run_rule(rule, column, values.to_frame()))
        saved = self._output(entity, frame, mask_key, set())
        whole = self._driver_checks(entity)
        if whole:
            opened, tokens = entity.conform(spark_to_polars(frame)), spark_to_polars(saved)
            current = entity._coerce(spark_to_polars(existing))  # o tipo da coluna pode ter mudado desde a gravação
            before.extend(entity._open_checks(current, opened, tokens, [attr for attr, _ in whole]).values())
        return self._same_types(existing, saved), before

    def _current(self, entity: BaseEntity, frame: Any, path: str, client: Any, mode: str, mask_key: Any) -> Any:
        """O que já está gravado e continua: no MERGE, menos as chaves que chegaram."""
        paths = entity.part_paths(path, client) or [path]
        existing = self._session.read.parquet(*[spark_path(entity.storage_provider.spark_uri(p, client)) for p in paths])
        if entity.data_layer is not DataLayerOptions.RAW:  # o raw guarda também o que o contrato não declara
            existing = existing.select(*[f"`{c}`" for c in entity.column_names() if c in existing.columns])
        if mode == "merge":
            keys = [str(k) for k in entity.primary_key]
            current = self._texts(entity, existing, keys, keep=True, mask_key=mask_key)
            names = TextBatches(entity, keys).names()
            existing = current.join(self._texts(entity, frame, keys, mask_key=mask_key).distinct(), on=names,
                                    how="left_anti").drop(*names)
        return existing

    @classmethod
    def _same_types(cls, existing: Any, new: Any) -> Any:
        """A união das linhas. Coluna simples com tipo diferente vai como texto, e o contrato converte de novo."""
        from pyspark.sql import functions as F  # noqa: N812

        kinds = {f.name: f.dataType for f in new.schema.fields}
        for item in existing.schema.fields:
            name = item.name
            if name not in kinds or kinds[name] == item.dataType:
                continue
            common = _common_type(item.dataType, kinds[name])
            if common is None and any(_is_nested(kind) for kind in (item.dataType, kinds[name])):
                raise StorageUnsupported(
                    f"A coluna {name} já está gravada como {item.dataType.simpleString()} e chega como {kinds[name].simpleString()}. "
                    "Como texto, ela perderia os nomes dos campos. Como corrigir: converta a coluna no step. Nada foi gravado.")
            column = F.col(f"`{name}`")
            if common is None:
                existing, new = existing.withColumn(name, column.cast("string")), new.withColumn(name, column.cast("string"))
            else:
                existing = existing.withColumn(name, _as_type(column, item.dataType, common))
                new = new.withColumn(name, _as_type(column, kinds[name], common))
        return existing.unionByName(new, allowMissingColumns=True)

    # --- gravação ---------------------------------------------------------------------
    def _output(self, entity: BaseEntity, frame: Any, mask_key: Any, masked: Set[str]) -> Any:
        """O alvo como vai para o disco, com as marcas da máscara no metadata das colunas."""
        import pyarrow as pa
        from pyspark.sql import functions as F  # noqa: N812
        from pyspark.sql import types as T  # noqa: N812
        from pyspark.sql.pandas.types import from_arrow_schema, to_arrow_schema

        personal = personal_columns(entity)
        hidden = masked if entity.data_layer is DataLayerOptions.RAW else set(personal)
        types = entity._arrow_types(hidden)
        schema = pa.schema([pa.field(c, types.get(c, pa.string())) for c in entity.column_names()])
        extras = [f for f in frame.schema.fields if f.name not in schema.names]  # só no raw: nas outras camadas é erro antes daqui
        for item in to_arrow_schema(T.StructType([T.StructField(f.name, self._without_zone(f.dataType)) for f in extras])):
            schema = schema.append(item)
        for item in extras:  # dentro de lista ou campo, quem tira o fuso é o Spark: no lote do nó a hora já viria em UTC
            if _is_nested(item.dataType) and self._without_zone(item.dataType) != item.dataType:
                frame = frame.withColumn(item.name, F.col(f"`{item.name}`").cast(self._without_zone(item.dataType)))
        kid = mask_key.key_id() if mask_key is not None else None
        fields = [
            T.StructField(f.name, f.dataType, True,
                          spark_column_marks(personal[f.name].effective_mask.value, kid) if f.name in hidden else {})
            for f in from_arrow_schema(schema, prefer_timestamp_ntz=True).fields
        ]
        return frame.mapInArrow(WriteBatches(entity, mask_key, schema), T.StructType(fields))

    @classmethod
    def _without_zone(cls, kind: Any) -> Any:
        """O tipo do Spark com data e hora sem fuso, como a lib grava."""
        from pyspark.sql import types as T  # noqa: N812

        if isinstance(kind, T.TimestampType):
            return T.TimestampNTZType()
        if isinstance(kind, T.ArrayType):
            return T.ArrayType(cls._without_zone(kind.elementType), kind.containsNull)
        if isinstance(kind, T.MapType):
            return T.MapType(cls._without_zone(kind.keyType), cls._without_zone(kind.valueType), kind.valueContainsNull)
        if isinstance(kind, T.StructType):
            return T.StructType([T.StructField(f.name, cls._without_zone(f.dataType), f.nullable) for f in kind.fields])
        return kind

    def _save_parts(self, entity: BaseEntity, frame: Any, path: str, client: Any, mask_key: Any, masked: Set[str]) -> None:
        """Parquet: cada nó grava um arquivo numa pasta nova, que só passa a valer no fim."""
        parts = entity._parts(path, client)
        if parts is None:
            raise StorageError(f"{entity.name}: o Spark grava em partes só Parquet.")
        folder = parts.new_folder()
        uri = entity.storage_provider.spark_uri(folder, client)
        try:
            (self._output(entity, frame, mask_key, masked).write
             .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false").parquet(uri))
        except Exception as exc:  # o texto do Spark pode repetir valores da linha: só no --verbose
            verbose_log.debug("%s ao gravar %s: %s", type(exc).__name__, uri, verbose_text(str(exc)))
            parts.drop(folder)
            raise StorageError(
                f"O Spark não gravou {path} ({type(exc).__name__}). A partição ficou como estava. Confira se a sessão do "
                f"Spark tem permissão de escrita no container de {entity.name}; rode com --verbose para ver o texto do erro."
            ) from None
        parts.publish(folder)

    def _save_table(self, entity: BaseEntity, frame: Any, path: str, client: Any, mask_key: Any, masked: Set[str],
                    mode: str, rows: int) -> None:
        """Delta e Unity Catalog: a mesma transação da gravação sem Spark, com as linhas vindas dos nós."""
        from pyspark.sql import functions as F  # noqa: N812
        from pyspark.sql.pandas.types import from_arrow_schema

        handler, table = entity._table(client)
        if not isinstance(client, SparkCatalog):
            table = replace(table, spark=self._session)
        part = entity._table_part(path)
        if mode == "append" and entity.primary_key and handler.columns(table) is not None:
            self._refuse_repeated_keys(entity, frame, table, path, part, rows, mask_key)
        out = self._output(entity, frame, mask_key, masked)
        if table.partition is not None:
            out = out.withColumn(table.partition, self._literal(part))
        out = out.withColumn(WRITTEN_AT, F.lit(datetime.now(timezone.utc)))
        kinds = from_arrow_schema(table.schema, prefer_timestamp_ntz=True).fields
        out = out.select(*[F.col(f"`{f.name}`").cast(f.dataType).alias(f.name) for f in kinds])
        handler.save(table, out, part, mode, [str(k) for k in entity.primary_key])

    @staticmethod
    def _literal(value: Any) -> Any:
        """O valor da parte da tabela como coluna."""
        from pyspark.sql import functions as F  # noqa: N812

        if isinstance(value, datetime):
            return F.lit(value.isoformat(sep=" ")).cast("timestamp_ntz")
        return F.lit(value.isoformat()).cast("date") if isinstance(value, date) else F.lit(value)

    def _refuse_repeated_keys(self, entity: BaseEntity, frame: Any, table: Any, path: str, part: Any, rows: int,
                              mask_key: Any) -> None:
        """APPEND em tabela: chave que já está na parte seria linha duplicada, e o contrato recusa."""
        keys = [str(k) for k in entity.primary_key]
        if isinstance(table.client, SparkCatalog):
            existing = table.client._open_frame(entity)
        else:
            uri = spark_path(table.provider.spark_uri(table.name, table.client))
            existing = self._session.read.format("delta").load(uri)
        where = _SparkDelta.where(table.partition, part)
        existing = self._texts(entity, existing.where(where) if where else existing, keys, mask_key=mask_key)
        arriving = self._texts(entity, frame, keys, mask_key=mask_key)
        repeated = arriving.join(existing, on=TextBatches(entity, keys).names(), how="left_semi").count()
        if repeated:
            raise ContractError(ValidationReport(entity.name, rows, (entity.keys_already_saved(repeated, rows, path),)), path=path)


__all__ = ["DriverCheck", "ReadBatches", "SparkWriter", "spark_path", "spark_to_polars"]
