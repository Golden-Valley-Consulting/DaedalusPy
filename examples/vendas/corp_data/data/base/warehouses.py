# daedaluspy-template: data/base/warehouses.py v2.4.0 sha256:d709fd443b91afef
"""
Tabelas registradas no catálogo de cada plataforma: Databricks (Unity Catalog), Snowflake, BigQuery, Redshift,
Glue (Iceberg), Synapse e Fabric. O dev declara o provedor na entidade; o resto é igual às outras tabelas.

Cada gravação carrega as linhas numa área temporária e só então troca a parte da tabela, de uma vez. Depois dela,
a descrição da entidade e das colunas vai para o catálogo, com a marca de dado pessoal.
"""

from __future__ import annotations

import re
import uuid
import warnings
from abc import abstractmethod
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from io import BytesIO
from typing import Any, Callable, ClassVar, Dict, Iterator, List, Optional, Sequence, Tuple

import polars as pl

from ...tools.frames import rows_frame
from .storage import DatasetAddress, StorageError, StorageNotFound, StorageProvider
from .tables import (
    WRITTEN_AT,
    CatalogWarning,
    IcebergStorageProvider,
    TableHandler,
    TablePart,
    TableRef,
    _moment,
    _spark_rows,
    _table_package,
    _TableStoreProvider,
    _type_kind,
    publish_notes,
)

# tipo da plataforma, em minúsculas e sem tamanho → ``_type_kind``
_KINDS = {
    **dict.fromkeys(("bigint", "int", "integer", "smallint", "tinyint", "int64"), "inteiro"),
    **dict.fromkeys(("float", "double", "double precision", "real", "float64"), "real"),
    **dict.fromkeys(("boolean", "bool", "bit"), "booleano"),
    "date": "data",
    **dict.fromkeys(("timestamp", "timestamptz", "timestamp_ntz", "timestamp_ltz", "timestamp_tz", "timestamp without time zone",
                     "timestamp with time zone", "datetime", "datetime2", "datetimeoffset"), "data e hora"),
    **dict.fromkeys(("string", "text", "varchar", "nvarchar", "character varying", "char", "character", "nchar"), "texto"),
}


def _kind_of(type_text: str, precision: Any = None, scale: Any = None) -> str:
    """O tipo da plataforma nos nomes de ``_type_kind``: ``decimal(18,2)``, ``NUMBER`` com precisão e escala..."""
    text = str(type_text).strip().lower()
    base, _, size = text.partition("(")
    base = base.strip()
    if base in ("decimal", "numeric", "number", "bignumeric"):
        found = re.findall(r"\d+", size) or [str(value) for value in (precision, scale) if value is not None]
        numbers = [*found, "0"][:2] if found else []
        if base == "number" and numbers == ["38", "0"]:  # o Snowflake guarda BIGINT como NUMBER(38,0)
            return "inteiro"
        return f"decimal({','.join(numbers)})"
    return _KINDS.get(base, text)


class WarehouseHandler(TableHandler):
    """O que é comum às plataformas que falam SQL. Só nomes conferidos e literais escapados chegam ao comando."""

    provider_names = ("unity", "snowflake_db", "redshift", "synapse_sql", "fabric_warehouse")
    TYPES: ClassVar[Dict[str, str]] = {}  # ``_type_kind`` → tipo da coluna; "utc" é data e hora com fuso
    QUOTES: ClassVar[Tuple[str, str]] = ('"', '"')
    BEGIN: ClassVar[str] = "BEGIN"
    ROLLBACK: ClassVar[str] = "ROLLBACK"
    keeps_history: ClassVar[str] = ""  # o que a plataforma guarda e a lib não consegue apagar
    runs_queries: ClassVar[bool] = False  # grava o resultado de um step em SQL sem o dado sair do banco
    RESULT_TYPES: ClassVar[Dict[Any, str]] = {}  # código de tipo do driver → nome em TYPES
    dialect: ClassVar[str] = ""  # o dialeto em que o SQL do step é conferido

    @property
    def extension(self) -> str:
        return "sql"

    # --- nomes, tipos e literais ------------------------------------------------------
    def _fold(self, name: str) -> str:
        """O nome como a plataforma o guarda."""
        return name

    def _quote(self, *names: str) -> str:
        start, end = self.QUOTES
        return ".".join(f"{start}{self._fold(n).replace(end, end * 2)}{end}" for n in names)

    @staticmethod
    def _short_name(t: TableRef) -> str:
        return str(t.provider.table or t.name.rsplit(".", 1)[-1])  # type: ignore[attr-defined]

    def _schema_name(self, t: TableRef) -> str:
        return self._quote(str(t.provider.container), t.provider.schema)  # type: ignore[attr-defined]

    def _name(self, t: TableRef) -> str:
        return f"{self._schema_name(t)}.{self._quote(self._short_name(t))}"

    def _sql_type(self, item: Any) -> str:
        kind = _type_kind(item.type)
        if kind.startswith("decimal"):
            return kind.upper()
        return self.TYPES["utc" if kind == "data e hora" and item.type.tz is not None else kind]

    def _text(self, value: str) -> str:
        """Texto entre aspas simples: a barra invertida, que algumas plataformas leem como escape, vira ``/``."""
        return "'" + value.replace("\\", "/").replace("'", "''") + "'"

    def _literal(self, value: Any) -> str:
        """O valor da parte da tabela: data, data e hora, ou o sufixo."""
        if isinstance(value, datetime):
            return f"CAST('{value.isoformat(sep=' ')}' AS {self.TYPES['data e hora']})"
        return f"CAST('{value.isoformat()}' AS DATE)" if isinstance(value, date) else self._text(str(value))

    def _where(self, t: TableRef, part: Any) -> str:
        return "1 = 1" if part is None or t.partition is None else f"{self._quote(t.partition)} = {self._literal(part)}"

    def _list(self, names: Sequence[str], prefix: str = "") -> str:
        return ", ".join(prefix + self._quote(n) for n in names)

    # --- conexão ----------------------------------------------------------------------
    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        """Uma conexão em que cada comando vale na hora; a troca da parte abre a própria transação."""
        t.provider.validate_client(t.client)
        with t.client.connect() as connection:
            yield connection.execution_options(isolation_level="AUTOCOMMIT")

    def _run(self, session: Any, sql: str) -> List[Tuple[Any, ...]]:
        result = session.exec_driver_sql(sql, execution_options={"no_parameters": True})  # % no texto não é parâmetro
        return [tuple(row) for row in result] if result.returns_rows else []

    @contextmanager
    def _transaction(self, session: Any) -> Iterator[None]:
        self._run(session, self.BEGIN)
        try:
            yield
        except BaseException:
            with suppress(Exception):  # a plataforma pode já ter desfeito: vale o erro original
                self._run(session, self.ROLLBACK)
            raise
        self._run(session, "COMMIT")

    # --- catálogo ---------------------------------------------------------------------
    @abstractmethod
    def _describe(self, session: Any, t: TableRef) -> List[Tuple[Any, ...]]:
        """``(coluna, tipo, precisão, escala, comentário)`` de cada coluna; vazio sem a tabela."""

    def _table_comment(self, session: Any, t: TableRef) -> str:
        return ""

    def _known(self, t: TableRef, name: str) -> str:
        """O nome do catálogo como o contrato o escreve (a plataforma pode mudar maiúsculas e minúsculas)."""
        plain = name.lower() if self._fold(name.lower()) == name else name
        return next((n for n in t.schema.names if self._fold(n) == name), plain)

    def _columns(self, session: Any, t: TableRef) -> Optional[Dict[str, str]]:
        found = self._describe(session, t)
        return {self._known(t, str(c[0])): _kind_of(c[1], c[2], c[3]) for c in found} or None

    def _create_schema(self, session: Any, t: TableRef) -> None:
        """Só cria se faltar: o banco confere a permissão de criar antes do IF NOT EXISTS."""
        if not self._has_schema(session, t):
            self._run(session, f"CREATE SCHEMA IF NOT EXISTS {self._schema_name(t)}")

    @abstractmethod
    def _has_schema(self, session: Any, t: TableRef) -> bool:
        """O schema existe e esta identidade o vê?"""

    def _table_options(self, t: TableRef) -> str:
        """O que vem depois das colunas no CREATE TABLE."""
        return ""

    def _create(self, session: Any, t: TableRef) -> None:
        self._create_schema(session, t)
        columns = ", ".join(f"{self._quote(f.name)} {self._sql_type(f)}" for f in t.schema)
        self._run(session, f"CREATE TABLE IF NOT EXISTS {self._name(t)} ({columns}){self._table_options(t)}")

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        for item in new:
            self._run(session, f"ALTER TABLE {self._name(t)} ADD COLUMN {self._quote(item.name)} {self._sql_type(item)}")

    def _comment_table(self, session: Any, t: TableRef, text: str) -> None:
        self._run(session, f"COMMENT ON TABLE {self._name(t)} IS {self._text(text)}")

    def _comment_column(self, session: Any, t: TableRef, column: str, text: str) -> None:
        self._run(session, f"COMMENT ON COLUMN {self._name(t)}.{self._quote(column)} IS {self._text(text)}")

    def save(self, t: TableRef, data: Any, part: Any, mode: str = "overwrite", keys: Sequence[str] = ()) -> None:
        super().save(t, data, part, mode, keys)
        publish_notes(self, t)

    def _catalog(self, session: Any, t: TableRef) -> Optional[Tuple[str, Dict[str, str]]]:
        notes = {self._known(t, str(c[0])): self._saved(c[4]) for c in self._describe(session, t)}
        return self._saved(self._table_comment(session, t)), notes

    def _publish_notes(self, session: Any, t: TableRef) -> None:
        """Leva ao catálogo só a descrição que mudou."""
        about, saved = self._catalog(session, t) or ("", {})
        if t.about and about != self._saved(t.about):
            self._comment_table(session, t, t.about)
        for column, text in t.notes.items():
            if saved.get(column) != self._saved(text):
                self._comment_column(session, t, column, text)

    @staticmethod
    def _saved(text: Any) -> str:
        return str(text or "").replace("\\", "/")

    # --- dado -------------------------------------------------------------------------
    def _read(self, session: Any, t: TableRef, columns: Sequence[str], part: Any) -> pl.DataFrame:
        rows = self._run(session, f"SELECT {self._list(columns)} FROM {self._name(t)} "  # noqa: S608 - nomes do contrato
                                  f"WHERE {self._where(t, part)}")
        return rows_frame(rows, columns)

    def _instant(self) -> str:
        """A última gravação, em SQL."""
        return f"MAX({self._quote(WRITTEN_AT)})"

    def _when(self, value: Any) -> Optional[datetime]:
        return _moment(value)

    def _parts(self, session: Any, t: TableRef, stamped: bool) -> List[TablePart]:
        written = self._instant() if stamped else "NULL"
        if t.partition is None:
            rows, moment = self._run(session, f"SELECT COUNT(*), {written} FROM {self._name(t)}")[0]  # noqa: S608
            return [TablePart(None, int(rows), self._when(moment))]
        column = self._quote(t.partition)
        found = self._run(session, f"SELECT {column}, COUNT(*), {written} FROM {self._name(t)} "  # noqa: S608
                                   f"GROUP BY {column} ORDER BY {column}")
        return self._known_parts(t, [TablePart(value, int(rows), self._when(moment)) for value, rows, moment in found])

    def _write(self, session: Any, t: TableRef, data: Any, part: Any, mode: str, keys: Tuple[str, ...]) -> None:
        with self._staged(session, t, data) as source:
            self._swap(session, t, source, t.schema.names, self._where(t, part), mode, keys)

    @abstractmethod
    @contextmanager
    def _staged(self, session: Any, t: TableRef, data: Any) -> Iterator[str]:
        """As linhas novas numa relação temporária: o nome (ou a expressão) que vem depois do FROM."""

    def _swap(self, session: Any, t: TableRef, source: str, names: Sequence[str], where: str, mode: str,
              keys: Tuple[str, ...]) -> None:
        """Troca a parte numa transação: apaga o que sai e insere o que chegou."""
        target = self._name(t)
        with self._transaction(session):
            self._lock(session, t)
            if mode == "overwrite":
                self._run(session, f"DELETE FROM {target} WHERE {where}")  # noqa: S608
            elif mode == "merge":
                same = " AND ".join(self._same_key(t, f"s.{self._quote(k)}", f"{target}.{self._quote(k)}", k) for k in keys)
                self._run(session, f"DELETE FROM {target} WHERE {where} "  # noqa: S608
                                   f"AND EXISTS (SELECT 1 FROM {source} s WHERE {same})")
            self._run(session, f"INSERT INTO {target} ({self._list(names)}) "  # noqa: S608
                               f"SELECT {self._list(names)} FROM {source}")

    def _require_loaded(self, session: Any, t: TableRef, name: str, expected: int) -> None:
        """A carga por arquivo pode aceitar menos linhas do que foi enviado: confere antes de trocar a parte."""
        loaded = int(self._run(session, f"SELECT COUNT(*) FROM {name}")[0][0])  # noqa: S608
        if loaded != expected:
            raise StorageError(f"{t.name}: o banco carregou {loaded} de {expected} linha(s). Nada foi gravado.")

    def _same_key(self, t: TableRef, arrived: str, saved: str, key: str) -> str:
        """A condição de que a chave é a mesma."""
        return f"{arrived} = {saved}"

    def _lock(self, session: Any, t: TableRef) -> None:
        """Faz esperar outra gravação na mesma tabela, onde a plataforma tem como."""

    # --- o resultado de uma consulta (Engine.SQL) ----------------------------------------
    def save_query(self, t: TableRef, query: str, typed: Callable[[str], str], part: Any, mode: str, keys: Sequence[str],
                   check: Callable[..., Any]) -> Any:
        """
        Guarda o resultado de ``query`` numa tabela temporária, confere e só então troca a parte da tabela.

        ``typed`` recebe a temporária e devolve a consulta que a põe nos tipos do contrato. ``check`` recebe quem roda SQL,
        as duas temporárias (a segunda é ``None`` antes da conversão) e se o alvo já existe; com erro no relatório que ele
        devolve, a tabela não é criada nem gravada. O schema que falta é criado antes, porque a temporária mora nele.
        """
        run_on = self._run
        with self._errors("gravar", t), self._session(t) as session:

            def run(sql: str) -> List[Tuple[Any, ...]]:
                return run_on(session, sql)

            existing = self._columns(session, t)
            if existing is None:
                self._create_schema(session, t)
            with self._staged_query(session, t, query) as raw:
                report = check(run, raw, None, existing is not None)
                if report.errors:
                    return report
                with self._staged_query(session, t, typed(raw)) as source:
                    report = check(run, raw, source, existing is not None)
                    if report.errors:
                        return report
                    if existing is None:
                        self._create(session, t)
                    else:
                        self._evolve(session, t, existing)
                    self._swap(session, t, source, t.schema.names, self._where(t, part), mode, tuple(keys))
        publish_notes(self, t)
        return report

    def _work_name(self, t: TableRef) -> str:
        """O nome de uma tabela temporária nova."""
        return self._quote(_temporary())

    @contextmanager
    def _staged_query(self, session: Any, t: TableRef, query: str) -> Iterator[str]:
        """O resultado da consulta numa tabela temporária, que some com a sessão mesmo se o job cair."""
        name = self._work_name(t)
        self._run(session, f"CREATE TEMPORARY TABLE {name} AS\n{query}")
        try:
            yield name
        finally:
            self._run(session, f"DROP TABLE IF EXISTS {name}")

    def _query_columns(self, session: Any, query: str) -> List[Tuple[str, str]]:
        """``(nome, tipo)`` das colunas de uma consulta, sem ler nenhuma linha."""
        sql = f"SELECT * FROM (\n{query}\n) nomes WHERE 1 = 0"  # noqa: S608
        return self._result_columns(session.exec_driver_sql(sql, execution_options={"no_parameters": True}).cursor.description)

    def _result_columns(self, description: Any) -> List[Tuple[str, str]]:
        """O tipo como o driver o informa, nos nomes de ``TYPES``; ``""`` se não for um deles."""
        found = []
        for item in description:
            kind = self.RESULT_TYPES.get(item[1], "")
            found.append((str(item[0]), "decimal" if kind == "inteiro" and item[5] else kind))
        return found

    def _quote_found(self, name: str) -> str:
        """Um nome que o banco devolveu, exatamente como ele o guarda."""
        start, end = self.QUOTES
        return f"{start}{name.replace(end, end * 2)}{end}"

    def _delete(self, session: Any, t: TableRef, part: Any) -> None:
        self._run(session, f"DELETE FROM {self._name(t)} WHERE {self._where(t, part)}")  # noqa: S608

    def _purge(self, session: Any, t: TableRef) -> None:
        if self.keeps_history:
            warnings.warn(f"{t.name}: {self.keeps_history}", CatalogWarning, stacklevel=2)


def _parquet(data: Any) -> BytesIO:
    import pyarrow.parquet as pq

    buffer = BytesIO()
    pq.write_table(data, buffer)
    buffer.seek(0)
    return buffer


def _temporary() -> str:
    return f"daedalus_{uuid.uuid4().hex[:12]}"


# --- carga por arquivo: COPY no lugar de INSERT --------------------------------------------

_LOAD_AREA = "daedalus_load_area"
_IAM_ROLE = re.compile(r"arn:aws[a-z-]*:iam::\d{12}:role/[\w+=,.@/-]+\Z")
_GUID = r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"


@dataclass(frozen=True)
class LoadArea:
    """
    Onde a carga deixa o arquivo que o banco lê com ``COPY``: um container do lake, com o cliente que grava nele.

    O arquivo é o que iria para a tabela, e é apagado no fim, mesmo com erro: mascarado em clear e model, aberto no raw. ``identity`` é quem lê o
    arquivo do lado do banco: no Redshift, o ARN do papel IAM (sem ele, o papel padrão do cluster); no Synapse, sem ela
    vale a managed identity do workspace; no Fabric, sem ela vale quem está conectado.
    """

    storage: StorageProvider
    client: Any
    prefix: str = "daedaluspy/carga"
    identity: Optional[str] = None

    def attach(self, engine: Any) -> Any:
        """O mesmo ``Engine``, que passa a carregar por aqui."""
        return engine.execution_options(**{_LOAD_AREA: self})

    @staticmethod
    def of(session: Any) -> Optional["LoadArea"]:
        """A área da conexão, ou ``None``: a carga vai por ``INSERT``."""
        options = getattr(session, "get_execution_options", None)
        found: Optional[LoadArea] = options().get(_LOAD_AREA) if options is not None else None
        return found

    @contextmanager
    def file(self, data: Any) -> Iterator[str]:
        """Grava o Parquet e devolve o endereço dele; apaga no fim."""
        path = f"{self.prefix.strip('/')}/{_temporary()}.parquet".lstrip("/")
        try:
            self.storage.save_data_buffer(_parquet(data), path, self.client)
            yield self.storage.url(path, self.client)
        finally:
            self._discard(path)

    def _discard(self, path: str) -> None:
        try:
            self.storage.delete(path, self.client)
        except StorageNotFound:  # a gravação do arquivo falhou: não há o que apagar
            pass
        except Exception as exc:  # nunca esconde o erro da carga, e o arquivo que sobrou é avisado
            warnings.warn(f"O arquivo de carga {path} não foi apagado ({type(exc).__name__}). Apague-o, e dê à identidade a "
                          "permissão de apagar nesse container.", CatalogWarning, stacklevel=2)


def _without_zone(data: Any) -> Any:
    """Data e hora com fuso como UTC sem fuso: o ``COPY`` de Parquet não documenta o tipo com fuso."""
    import pyarrow as pa

    for n, item in enumerate(data.schema):
        if pa.types.is_timestamp(item.type) and item.type.tz is not None:
            moment = data.column(n).cast(pa.timestamp("us", tz="UTC")).cast(pa.timestamp("us"))
            data = data.set_column(n, pa.field(item.name, pa.timestamp("us")), moment)
    return data


# --- Databricks: Unity Catalog ----------------------------------------------------------


class SparkCatalog:
    """Um catálogo do Unity Catalog pela sessão do Spark do notebook ou do job, inclusive serverless."""

    def __init__(self, spark: Any, catalog: str):
        self.spark = spark
        self.catalog_name = catalog

    def _open_frame(self, entity: Any) -> Any:
        """A tabela como está gravada, SEM máscara: só o motor e a gravação do Spark chamam, e eles mascaram."""
        handler, table = entity._table(self)
        return self.spark.table(handler._name(table))

    def __repr__(self) -> str:
        return f"SparkCatalog({self.catalog_name!r})"


class UnityHandler(WarehouseHandler):
    """Tabela Delta gerenciada pelo Unity Catalog: pelo Spark, ou por um SQL warehouse fora do cluster."""

    TYPES = {"inteiro": "BIGINT", "real": "DOUBLE", "booleano": "BOOLEAN", "data": "DATE", "data e hora": "TIMESTAMP_NTZ",
             "utc": "TIMESTAMP", "texto": "STRING"}
    QUOTES = ("`", "`")
    DELETION_VECTORS: ClassVar[str] = "delta.enableDeletionVectors"  # com eles, a linha apagada continua no arquivo
    STAGING_VOLUME: ClassVar[str] = "daedalus_carga"  # onde o SQL warehouse recebe o arquivo; apagado depois da carga

    def _text(self, value: str) -> str:
        return "'" + value.replace("\\", "/").replace("'", "\\'") + "'"

    def _literal(self, value: Any) -> str:
        if isinstance(value, datetime):
            return f"TIMESTAMP_NTZ'{value.isoformat(sep=' ')}'"
        return f"DATE'{value.isoformat()}'" if isinstance(value, date) else self._text(str(value))

    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        t.provider.validate_client(t.client)
        if isinstance(t.client, SparkCatalog):
            yield t.client
            return
        with t.client.connect() as connection:  # cada comando do SQL warehouse já vale na hora
            yield connection

    def _run(self, session: Any, sql: str) -> List[Tuple[Any, ...]]:
        if isinstance(session, SparkCatalog):
            return [tuple(row) for row in session.spark.sql(sql).collect()]
        return super()._run(session, sql)

    def _rows(self, session: Any, sql: str) -> List[Tuple[Any, ...]]:
        """As linhas de um DESCRIBE; vazio quando a tabela ou o schema não existe."""
        try:
            return self._run(session, sql)
        except Exception as exc:
            if re.search(r"TABLE_OR_VIEW_NOT_FOUND|SCHEMA_NOT_FOUND", str(exc)):
                return []
            raise

    def _has_schema(self, session: Any, t: TableRef) -> bool:
        schema = t.provider.schema  # type: ignore[attr-defined]
        found = self._run(session, f"SHOW SCHEMAS IN {self._quote(str(t.provider.container))} LIKE {self._text(schema)}")
        return any(str(row[0]).lower() == schema.lower() for row in found)

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        found = self._rows(session, f"SHOW TABLES IN {self._schema_name(t)}")
        return sorted(str(row[1]) for row in found if str(row[2]).lower() != "true")

    def _describe(self, session: Any, t: TableRef) -> List[Tuple[Any, ...]]:
        found = []
        for name, kind, comment, *_ in self._rows(session, f"DESCRIBE TABLE {self._name(t)}"):
            if not name or name.startswith("#"):  # daqui em diante é a lista das colunas de partição ou cluster
                break
            found.append((name, kind, None, None, comment))
        return found

    def _table_comment(self, session: Any, t: TableRef) -> str:
        rows = self._rows(session, f"DESCRIBE TABLE EXTENDED {self._name(t)}")
        detail = rows[next((i for i, row in enumerate(rows) if str(row[0]).startswith("# Detailed")), 0):]
        return next((str(row[1]) for row in detail if row[0] == "Comment"), "")

    def _table_options(self, t: TableRef) -> str:
        # Mesma regra do DeltaHandler: sem min e max de coluna pessoal no log da tabela.
        shown = ",".join(f"`{f.name}`" for f in t.schema if f.name not in t.personal and _type_kind(f.type) != "booleano")
        cluster = f" CLUSTER BY ({self._quote(t.partition)})" if t.partition else ""
        return (f" USING DELTA{cluster} TBLPROPERTIES ('delta.dataSkippingStatsColumns' = '{shown}', "
                f"'{self.DELETION_VECTORS}' = 'false')")

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        if any(self._sql_type(item) == "TIMESTAMP_NTZ" for item in new):  # o Delta só a aceita com o recurso ligado
            self._run(session, f"ALTER TABLE {self._name(t)} SET TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')")
        super()._add_columns(session, t, new)

    def _comment_column(self, session: Any, t: TableRef, column: str, text: str) -> None:
        self._run(session, f"ALTER TABLE {self._name(t)} ALTER COLUMN {self._quote(column)} COMMENT {self._text(text)}")

    def _instant(self) -> str:
        return f"unix_micros({super()._instant()})"  # um número: a sessão do Spark não muda o fuso dele

    def _when(self, value: Any) -> Optional[datetime]:
        return None if value is None else datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=int(value))

    @contextmanager
    def _staged(self, session: Any, t: TableRef, data: Any) -> Iterator[str]:
        view = _temporary()
        if isinstance(session, SparkCatalog):
            _spark_rows(session.spark, data).createOrReplaceTempView(view)
            try:
                yield view
            finally:
                session.spark.catalog.dropTempView(view)
            return
        provider = t.provider
        self._run(session, f"CREATE VOLUME IF NOT EXISTS {self._schema_name(t)}.{self._quote(self.STAGING_VOLUME)}")
        path = f"/Volumes/{provider.container}/{provider.schema}/{self.STAGING_VOLUME}/{view}.parquet"  # type: ignore[attr-defined]
        cursor = session.connection.cursor()
        try:
            cursor.execute(f"PUT '__input_stream__' INTO '{path}' OVERWRITE", input_stream=_parquet(data))
            columns = ", ".join(f"CAST({self._quote(f.name)} AS {self._sql_type(f)}) AS {self._quote(f.name)}"
                                for f in data.schema)
            yield f"(SELECT {columns} FROM read_files('{path}', format => 'parquet'))"  # noqa: S608
        finally:
            try:
                cursor.execute(f"REMOVE '{path}'")
            finally:
                cursor.close()

    def _swap(self, session: Any, t: TableRef, source: str, names: Sequence[str], where: str, mode: str,
              keys: Tuple[str, ...]) -> None:
        """Um comando só, que o Delta aplica inteiro ou não aplica."""
        target = self._name(t)
        columns = self._list([str(c[0]) for c in self._describe(session, t)])  # INSERT ... REPLACE WHERE casa por posição
        if mode == "merge":
            on = " AND ".join(f"t.{self._quote(c)} = s.{self._quote(c)}" for c in (*keys, *([t.partition] if t.partition else [])))
            self._run(session, f"MERGE INTO {target} t USING {source} s ON {on} "
                               "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
            return
        replace = "" if mode == "append" else f" REPLACE WHERE {'true' if where == '1 = 1' else where}"
        self._run(session, f"INSERT INTO {target}{replace} SELECT {columns} FROM {source}")  # noqa: S608

    def _drop_deletion_vectors(self, session: Any, t: TableRef) -> None:
        """
        Tabela criada por fora, com deletion vectors: a linha apagada continua no arquivo, só marcada, e o ``VACUUM``
        não a tira. Desliga o recurso e regrava as linhas que valem, uma vez.
        """
        name = self._name(t)
        found = {str(row[0]): str(row[1]) for row in self._rows(session, f"SHOW TBLPROPERTIES {name}")}
        if found.get(self.DELETION_VECTORS) == "false" or "delta.feature.deletionVectors" not in found:
            return
        self._run(session, f"ALTER TABLE {name} SET TBLPROPERTIES ('{self.DELETION_VECTORS}' = 'false')")
        self._run(session, f"INSERT INTO {name} REPLACE WHERE true SELECT * FROM {name}")  # noqa: S608

    def _purge(self, session: Any, t: TableRef) -> None:
        """Zera o prazo na própria tabela: o SQL warehouse e o serverless não deixam mudar o da sessão."""
        self._drop_deletion_vectors(session, t)
        name, key = self._name(t), "delta.deletedFileRetentionDuration"
        self._run(session, f"ALTER TABLE {name} SET TBLPROPERTIES ('{key}' = 'interval 0 hours')")
        try:
            self._run(session, f"VACUUM {name}")
        finally:
            self._run(session, f"ALTER TABLE {name} UNSET TBLPROPERTIES IF EXISTS ('{key}')")


# --- Snowflake --------------------------------------------------------------------------


class SnowflakeHandler(WarehouseHandler):
    """Tabela do Snowflake, pelo snowflake-connector-python."""

    TYPES = {"inteiro": "NUMBER(38,0)", "real": "FLOAT", "booleano": "BOOLEAN", "data": "DATE", "data e hora": "TIMESTAMP_NTZ",
             "utc": "TIMESTAMP_TZ", "texto": "VARCHAR"}

    runs_queries = True
    dialect = "snowflake"
    RESULT_TYPES = {0: "inteiro", 1: "real", 2: "texto", 3: "data", 4: "data e hora", 6: "utc", 7: "utc", 8: "data e hora", 13: "booleano"}

    def _work_name(self, t: TableRef) -> str:
        return f"{self._schema_name(t)}.{self._quote(_temporary())}"  # a sessão pode não ter um schema corrente

    def _query_columns(self, session: Any, query: str) -> List[Tuple[str, str]]:
        session.execute(f"SELECT * FROM (\n{query}\n) nomes WHERE 1 = 0")  # noqa: S608
        return self._result_columns(session.description)

    @staticmethod
    def _same_kind(existing: str, declared: str) -> bool:
        """BIGINT e DECIMAL(38,0) são o mesmo NUMBER(38,0) no Snowflake."""
        return existing == declared or (existing == "inteiro" and declared == "decimal(38,0)")

    def _fold(self, name: str) -> str:
        return name.upper()  # como o Snowflake guarda nome sem aspas: VENDAS.VENDA e vendas.venda são a mesma tabela

    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        t.provider.validate_client(t.client)
        cursor = t.client.cursor()
        try:
            yield cursor
        finally:
            cursor.close()

    def _run(self, session: Any, sql: str) -> List[Tuple[Any, ...]]:
        return list(session.execute(sql).fetchall() or [])

    def _in_schema(self, t: TableRef, view: str, column: str = "table_schema") -> str:
        return (f"FROM {self._quote(str(t.provider.container))}.information_schema.{view} "
                f"WHERE {column} = {self._text(self._fold(t.provider.schema))}")  # type: ignore[attr-defined]

    def _has_schema(self, session: Any, t: TableRef) -> bool:
        return bool(self._run(session, f"SELECT 1 {self._in_schema(t, 'schemata', 'schema_name')}"))

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        found = self._run(session, f"SELECT table_name {self._in_schema(t, 'tables')} AND table_type = 'BASE TABLE'")
        return sorted(str(row[0]).lower() for row in found)

    def _information(self, t: TableRef, view: str) -> str:
        return (f"FROM {self._quote(str(t.provider.container))}.information_schema.{view} "
                f"WHERE table_schema = {self._text(self._fold(t.provider.schema))} "  # type: ignore[attr-defined]
                f"AND table_name = {self._text(self._fold(self._short_name(t)))}")

    def _describe(self, session: Any, t: TableRef) -> List[Tuple[Any, ...]]:
        return self._run(session, "SELECT column_name, data_type, numeric_precision, numeric_scale, comment "
                                  f"{self._information(t, 'columns')} ORDER BY ordinal_position")

    def _table_comment(self, session: Any, t: TableRef) -> str:
        rows = self._run(session, f"SELECT comment {self._information(t, 'tables')}")
        return str(rows[0][0] or "") if rows else ""

    def _table_options(self, t: TableRef) -> str:
        return f" CLUSTER BY ({self._quote(t.partition)})" if t.partition else ""

    @contextmanager
    def _staged(self, session: Any, t: TableRef, data: Any) -> Iterator[str]:
        """Stage e tabela temporários, que somem com a sessão mesmo se o job cair."""
        name = f"{self._schema_name(t)}.{self._quote(_temporary())}"
        columns = ", ".join(f"{self._quote(f.name)} {self._sql_type(f)}" for f in data.schema)
        self._run(session, f"CREATE TEMPORARY STAGE {name}")
        self._run(session, f"CREATE TEMPORARY TABLE {name} ({columns})")
        try:
            session.execute(f"PUT 'file:///carga.parquet' @{name} AUTO_COMPRESS=FALSE OVERWRITE=TRUE", file_stream=_parquet(data))
            self._run(session, f"COPY INTO {name} FROM @{name} FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE) "
                               "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE")
            loaded = self._run(session, f"SELECT COUNT(*) FROM {name}")[0][0]  # noqa: S608
            if int(loaded) != data.num_rows:
                raise StorageError(f"{t.name}: o Snowflake carregou {loaded} de {data.num_rows} linha(s). Nada foi gravado.")
            yield name
        finally:
            self._run(session, f"DROP TABLE IF EXISTS {name}")
            self._run(session, f"DROP STAGE IF EXISTS {name}")

    def _purge(self, session: Any, t: TableRef) -> None:
        self._run(session, f"ALTER TABLE {self._name(t)} SET DATA_RETENTION_TIME_IN_DAYS = 0")
        warnings.warn(f"{t.name}: o Time Travel da tabela foi zerado, mas o Fail-safe do Snowflake guarda o dado apagado por "
                      "mais 7 dias, só para o suporte do Snowflake.", CatalogWarning, stacklevel=2)


# --- Redshift, Synapse e Fabric: pelo Engine do SQLAlchemy ------------------------------


class RedshiftHandler(WarehouseHandler):
    """Tabela do Amazon Redshift."""

    TYPES = {"inteiro": "BIGINT", "real": "DOUBLE PRECISION", "booleano": "BOOLEAN", "data": "DATE", "data e hora": "TIMESTAMP",
             "utc": "TIMESTAMPTZ", "texto": "VARCHAR(65535)"}
    BATCH_ROWS: ClassVar[int] = 1000
    runs_queries = True
    dialect = "redshift"
    # os OIDs do protocolo do Postgres, que o Redshift usa
    RESULT_TYPES = {20: "inteiro", 21: "inteiro", 23: "inteiro", 1700: "decimal", 700: "real", 701: "real", 16: "booleano",
                    1082: "data", 1114: "data e hora", 1184: "utc", 25: "texto", 1042: "texto", 1043: "texto"}

    def _fold(self, name: str) -> str:
        return name.lower()  # o Redshift guarda todo nome em minúsculas, com aspas ou sem

    def _schema_name(self, t: TableRef) -> str:
        return self._quote(t.provider.schema)  # type: ignore[attr-defined]

    def _has_schema(self, session: Any, t: TableRef) -> bool:
        name = self._text(self._fold(t.provider.schema))  # type: ignore[attr-defined]
        return bool(self._run(session, f"SELECT 1 FROM pg_namespace WHERE nspname = {name}"))  # noqa: S608

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        name = self._text(self._fold(t.provider.schema))  # type: ignore[attr-defined]
        found = self._run(session, f"SELECT table_name FROM svv_tables WHERE table_schema = {name} "  # noqa: S608
                                   "AND table_type = 'BASE TABLE'")
        return sorted(str(row[0]) for row in found)

    def _information(self, t: TableRef, view: str) -> str:
        return (f"FROM {view} WHERE table_schema = {self._text(self._fold(t.provider.schema))} "  # type: ignore[attr-defined]
                f"AND table_name = {self._text(self._fold(self._short_name(t)))}")

    def _describe(self, session: Any, t: TableRef) -> List[Tuple[Any, ...]]:
        return self._run(session, "SELECT column_name, data_type, numeric_precision, numeric_scale, remarks "
                                  f"{self._information(t, 'svv_columns')} ORDER BY ordinal_position")

    def _table_comment(self, session: Any, t: TableRef) -> str:
        rows = self._run(session, f"SELECT remarks {self._information(t, 'svv_tables')}")
        return str(rows[0][0] or "") if rows else ""

    def _table_options(self, t: TableRef) -> str:
        return f" SORTKEY ({self._quote(t.partition)})" if t.partition else ""

    def _lock(self, session: Any, t: TableRef) -> None:
        self._run(session, f"LOCK TABLE {self._name(t)}")

    @contextmanager
    def _staged(self, session: Any, t: TableRef, data: Any) -> Iterator[str]:
        area = LoadArea.of(session)
        if area is not None:
            with self._copied(session, t, data, area) as copied:
                yield copied
            return
        from psycopg2.extras import execute_values

        name = self._quote(_temporary())
        columns = ", ".join(f"{self._quote(f.name)} {self._sql_type(f)}" for f in data.schema)
        self._run(session, f"CREATE TEMPORARY TABLE {name} ({columns})")
        cursor = session.connection.cursor()
        try:
            rows = [tuple(row.values()) for row in data.to_pylist()]
            if rows:
                execute_values(cursor, f"INSERT INTO {name} VALUES %s", rows, page_size=self.BATCH_ROWS)  # noqa: S608
            yield name
        finally:
            cursor.close()
            self._run(session, f"DROP TABLE IF EXISTS {name}")


    @contextmanager
    def _copied(self, session: Any, t: TableRef, data: Any, area: LoadArea) -> Iterator[str]:
        """A tabela temporária carregada por ``COPY`` de um Parquet no S3. As colunas casam pela ordem."""
        if area.identity is not None and not _IAM_ROLE.match(area.identity):
            raise StorageError("LoadArea: identity no Redshift é o ARN do papel IAM (arn:aws:iam::<conta>:role/<papel>).")
        data = _without_zone(data)
        name = self._quote(_temporary())
        columns = ", ".join(f"{self._quote(f.name)} {self._sql_type(f)}" for f in data.schema)
        self._run(session, "SET timezone TO 'UTC'")  # a coluna com fuso da tabela recebe a hora em UTC
        self._run(session, f"CREATE TEMPORARY TABLE {name} ({columns})")
        try:
            with area.file(data) as url:
                if not url.startswith("s3://"):
                    raise StorageError("LoadArea: o Redshift carrega de um bucket do S3 (AWSStorageProvider), na região dele.")
                role = self._text(area.identity) if area.identity is not None else "default"
                self._run(session, f"COPY {name} FROM {self._text(url)} IAM_ROLE {role} FORMAT AS PARQUET")
            self._require_loaded(session, t, name, data.num_rows)
            yield name
        finally:
            self._run(session, f"DROP TABLE IF EXISTS {name}")


class SynapseHandler(WarehouseHandler):
    """Tabela do SQL pool dedicado do Azure Synapse."""

    TYPES = {"inteiro": "BIGINT", "real": "FLOAT", "booleano": "BIT", "data": "DATE", "data e hora": "DATETIME2(6)",
             "utc": "DATETIMEOFFSET(6)", "texto": "NVARCHAR(4000)"}  # NVARCHAR(MAX) não entra em índice columnstore
    BEGIN = "BEGIN TRANSACTION"
    ROLLBACK = "IF @@TRANCOUNT > 0 ROLLBACK"
    TABLE_OPTIONS: ClassVar[str] = " WITH (DISTRIBUTION = ROUND_ROBIN, CLUSTERED COLUMNSTORE INDEX)"
    STAGING_OPTIONS: ClassVar[str] = " WITH (DISTRIBUTION = ROUND_ROBIN, HEAP)"
    TEXT_LIMIT: ClassVar[Tuple[int, str]] = (4000, "utf-16-le")  # caracteres de 2 bytes
    PARAMETERS: ClassVar[int] = 2000  # o servidor aceita 2.100 por comando

    def _same_key(self, t: TableRef, arrived: str, saved: str, key: str) -> str:
        """
        No T-SQL, ``=`` não vê a maiúscula: ``001A`` e ``001a`` seriam a mesma chave. A coluna que já existia pode ser
        ``VARCHAR`` ou ``CHAR``, e a que chegou é ``NVARCHAR``: comparar os bytes nunca acharia a linha.
        """
        same = f"{arrived} = {saved}"
        if _type_kind(t.schema.field(key).type) != "texto":
            return same
        return f"{same} AND {self._exact(arrived)} = {self._exact(saved)}"

    def _exact(self, text: str) -> str:
        return f"CAST({text} AS NVARCHAR(4000)) COLLATE Latin1_General_100_BIN2"

    def _text(self, value: str) -> str:
        return "N" + super()._text(value)

    def _schema_name(self, t: TableRef) -> str:
        return self._quote(t.provider.schema)  # type: ignore[attr-defined]

    def _quote(self, *names: str) -> str:
        return ".".join(f"[{n.replace(']', ']]')}]" for n in names)

    def _information(self, t: TableRef) -> str:
        return (f"FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = {self._text(t.provider.schema)} "  # type: ignore[attr-defined]
                f"AND TABLE_NAME = {self._text(self._short_name(t))}")

    def _describe(self, session: Any, t: TableRef) -> List[Tuple[Any, ...]]:
        return self._run(session, "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, NULL "
                                  f"{self._information(t)} ORDER BY ORDINAL_POSITION")

    def _publish_notes(self, session: Any, t: TableRef) -> None:
        """O SQL pool e o Warehouse não guardam descrição de tabela nem de coluna."""

    def _catalog(self, session: Any, t: TableRef) -> Optional[Tuple[str, Dict[str, str]]]:
        return None

    def _has_schema(self, session: Any, t: TableRef) -> bool:
        name = self._text(t.provider.schema)  # type: ignore[attr-defined]
        return bool(self._run(session, f"SELECT COUNT(*) FROM sys.schemas WHERE name = {name}")[0][0])  # noqa: S608

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        name = self._text(t.provider.schema)  # type: ignore[attr-defined]
        found = self._run(session, f"SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = {name} "  # noqa: S608
                                   "AND TABLE_TYPE = 'BASE TABLE'")
        return sorted(str(row[0]) for row in found)

    def _create_schema(self, session: Any, t: TableRef) -> None:
        if not self._has_schema(session, t):
            self._run(session, f"CREATE SCHEMA {self._quote(t.provider.schema)}")  # type: ignore[attr-defined]

    def _create(self, session: Any, t: TableRef) -> None:
        self._create_schema(session, t)
        columns = ", ".join(f"{self._quote(f.name)} {self._column_type(f, t)} NULL" for f in t.schema)
        self._run(session, f"CREATE TABLE {self._name(t)} ({columns}){self.TABLE_OPTIONS}")

    def _column_type(self, item: Any, t: TableRef) -> str:
        return self._sql_type(item)

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        for item in new:
            self._run(session, f"ALTER TABLE {self._name(t)} ADD {self._quote(item.name)} {self._column_type(item, t)} NULL")

    def _value(self, value: Any) -> Any:
        """O pyodbc não envia data e hora com fuso: ela vai como texto e o servidor converte."""
        return value.isoformat(sep=" ") if isinstance(value, datetime) and value.tzinfo is not None else value

    def _check_text(self, t: TableRef, data: Any) -> None:
        """Texto maior que a coluna: o CAST o cortaria sem avisar."""
        size, encoding = self.TEXT_LIMIT
        width = 2 if encoding == "utf-16-le" else 1
        for item in data.schema:
            if _type_kind(item.type) != "texto":
                continue
            if any(len(v.encode(encoding)) > size * width for v in data.column(item.name).to_pylist() if v is not None):
                raise StorageError(
                    f"{t.name}: a coluna '{item.name}' tem texto maior que {self.TYPES['texto']}, o maior desta plataforma. "
                    "Como corrigir: corte ou divida o texto num step. Nada foi gravado.")

    @staticmethod
    def _input_kinds(data: Any) -> List[Any]:
        """O tipo de cada parâmetro de texto: sem ele, o pyodbc manda texto longo como NTEXT, que coluna UTF-8 recusa."""
        import pyodbc

        kinds: List[Any] = []
        for item in data.schema:
            if _type_kind(item.type) != "texto":
                kinds.append(None)
                continue
            longest = max((len(v) for v in data.column(item.name).to_pylist() if v is not None), default=0)
            kinds.append((pyodbc.SQL_WVARCHAR, 0 if longest > 2000 else 4000, 0))  # 0: NVARCHAR(MAX)
        return kinds

    @contextmanager
    def _staged(self, session: Any, t: TableRef, data: Any) -> Iterator[str]:
        """Tabela temporária preenchida por INSERT ... SELECT com UNION ALL: o SQL pool não tem VALUES de várias linhas."""
        self._check_text(t, data)
        area = LoadArea.of(session)
        if area is not None:
            with self._copied(session, t, data, area) as copied:
                yield copied
            return
        name = f"#{_temporary()}"
        columns = ", ".join(f"{self._quote(f.name)} {self._sql_type(f)} NULL" for f in data.schema)
        self._run(session, f"CREATE TABLE {name} ({columns}){self.STAGING_OPTIONS}")
        row_sql = "SELECT " + ", ".join(f"CAST(? AS {self._sql_type(f)})" for f in data.schema)
        size = max(1, self.PARAMETERS // len(data.schema))
        kinds = self._input_kinds(data)
        cursor = session.connection.cursor()
        try:
            for batch in data.to_batches(max_chunksize=size):
                rows = batch.to_pylist()
                if rows:
                    cursor.setinputsizes(kinds * len(rows))
                    cursor.execute(f"INSERT INTO {name} " + " UNION ALL ".join([row_sql] * len(rows)),  # noqa: S608
                                   [self._value(value) for row in rows for value in row.values()])
            yield name
        finally:
            cursor.close()
            self._run(session, f"DROP TABLE {name}")


    def _copy_table(self, t: TableRef) -> Tuple[str, str]:
        """Onde o ``COPY`` carrega: o nome e as opções da tabela."""
        return f"#{_temporary()}", self.STAGING_OPTIONS

    def _copy_credential(self, area: LoadArea) -> str:
        return f", CREDENTIAL = (IDENTITY = {super()._text(area.identity or 'Managed Identity')})"

    @staticmethod
    def _copy_url(url: str) -> str:
        """``abfss://<container>@<conta>.dfs...`` como o ``COPY INTO`` pede: ``https://<conta>.dfs.../<container>/...``."""
        found = re.match(r"abfss://([^@/]+)@([^/]+)/(.+)\Z", url)
        if found is None:
            raise StorageError("LoadArea: o COPY INTO carrega do ADLS Gen2 ou do OneLake (AzureStorageProvider ou "
                               "OneLakeStorageProvider).")
        container, host, path = found.groups()
        if host.endswith(".fabric.microsoft.com") and not re.match(rf"{_GUID}/{_GUID}/", f"{container}/{path}"):
            raise StorageError("LoadArea: no OneLake, o COPY INTO só aceita o id do workspace e do lakehouse, não o nome.")
        return f"https://{host}/{container}/{path}"

    @contextmanager
    def _copied(self, session: Any, t: TableRef, data: Any, area: LoadArea) -> Iterator[str]:
        """A tabela de carga preenchida por ``COPY INTO`` de um Parquet no lake."""
        data = _without_zone(data)
        name, options = self._copy_table(t)
        columns = ", ".join(f"{self._quote(f.name)} {self._sql_type(f)} NULL" for f in data.schema)
        self._run(session, f"CREATE TABLE {name} ({columns}){options}")
        try:
            with area.file(data) as url:
                self._run(session, f"COPY INTO {name} ({self._list(data.schema.names)}) FROM {super()._text(self._copy_url(url))} "
                                   f"WITH (FILE_TYPE = 'PARQUET'{self._copy_credential(area)})")
            self._require_loaded(session, t, name, data.num_rows)
            yield name
        finally:
            self._run(session, f"DROP TABLE {name}")


class FabricWarehouseHandler(SynapseHandler):
    """Tabela do Warehouse do Microsoft Fabric."""

    TYPES = {**SynapseHandler.TYPES, "utc": "DATETIME2(6)", "texto": "VARCHAR(8000)"}  # sem NVARCHAR nem DATETIMEOFFSET
    TABLE_OPTIONS = ""
    STAGING_OPTIONS = " WITH (DISTRIBUTION = ROUND_ROBIN)"
    TEXT_LIMIT = (8000, "utf-8")
    keeps_history = ("o Warehouse do Fabric guarda as versões antigas (time travel) pelo prazo de retenção do item, e a lib não "
                     "consegue apagá-las antes.")

    def _copy_table(self, t: TableRef) -> Tuple[str, str]:
        # a documentação do COPY do Fabric não cita tabela temporária: a de carga é comum e é apagada no fim
        return f"{self._schema_name(t)}.{self._quote(_temporary())}", ""

    def _copy_credential(self, area: LoadArea) -> str:
        return super()._copy_credential(area) if area.identity else ""

    def _exact(self, text: str) -> str:
        return f"{text} COLLATE Latin1_General_100_BIN2_UTF8"  # o Fabric só tem VARCHAR, em UTF-8

    def _value(self, value: Any) -> Any:
        if isinstance(value, datetime) and value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value


# --- BigQuery ---------------------------------------------------------------------------


class BigQueryHandler(TableHandler):
    """Tabela do BigQuery, pelo google-cloud-bigquery."""

    provider_names = ("bigquery",)
    STAGING_LIFE: ClassVar[timedelta] = timedelta(hours=6)  # a tabela de carga some sozinha se o job cair

    @property
    def extension(self) -> str:
        return "sql"

    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        t.provider.validate_client(t.client)
        yield _table_package("google.cloud.bigquery", "bigquery", "google-cloud-bigquery")

    @staticmethod
    def _id(t: TableRef, table: Optional[str] = None) -> str:
        name = table or WarehouseHandler._short_name(t)
        return f"{t.provider.container}.{t.provider.schema}.{name}"  # type: ignore[attr-defined]

    @staticmethod
    def _get(func: Callable[[], Any]) -> Any:
        """O recurso, ou ``None`` quando ele não existe."""
        try:
            return func()
        except Exception as exc:
            if type(exc).__name__ == "NotFound":
                return None
            raise

    @staticmethod
    def _field(bigquery: Any, item: Any, description: str = "") -> Any:
        kind = _type_kind(item.type)
        extra: Dict[str, Any] = {"description": description} if description else {}
        if kind.startswith("decimal"):
            precision, scale = item.type.precision, item.type.scale
            wide = scale > 9 or precision - scale > 29
            return bigquery.SchemaField(item.name, "BIGNUMERIC" if wide else "NUMERIC", precision=precision, scale=scale, **extra)
        types = {"inteiro": "INTEGER", "real": "FLOAT", "booleano": "BOOLEAN", "data": "DATE", "texto": "STRING",
                 "data e hora": "DATETIME" if getattr(item.type, "tz", None) is None else "TIMESTAMP"}
        return bigquery.SchemaField(item.name, types[kind], **extra)

    def _columns(self, session: Any, t: TableRef) -> Optional[Dict[str, str]]:
        table = self._get(lambda: t.client.get_table(self._id(t)))
        return None if table is None else {f.name: _kind_of(f.field_type, f.precision, f.scale) for f in table.schema}

    def _create(self, session: Any, t: TableRef) -> None:
        name = f"{t.provider.container}.{t.provider.schema}"  # type: ignore[attr-defined]
        if self._get(lambda: t.client.get_dataset(name)) is None:  # criar pede permissão no projeto, não só no dataset
            dataset = session.Dataset(name)
            if t.client.location:
                dataset.location = t.client.location
            t.client.create_dataset(dataset, exists_ok=True)
        table = session.Table(self._id(t), schema=[self._field(session, f, t.notes.get(f.name, "")) for f in t.schema])
        table.description = t.about or None
        kind = _type_kind(t.schema.field(t.partition).type) if t.partition else ""
        if kind in ("data", "data e hora"):
            table.time_partitioning = session.TimePartitioning(field=t.partition)
        elif t.partition:
            table.clustering_fields = [t.partition]
        t.client.create_table(table, exists_ok=True)

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        table = t.client.get_table(self._id(t))
        table.schema = [*table.schema, *(self._field(session, f, t.notes.get(f.name, "")) for f in new)]
        t.client.update_table(table, ["schema"])

    def save(self, t: TableRef, data: Any, part: Any, mode: str = "overwrite", keys: Sequence[str] = ()) -> None:
        super().save(t, data, part, mode, keys)
        publish_notes(self, t)

    def _catalog(self, session: Any, t: TableRef) -> Tuple[str, Dict[str, str]]:
        table = t.client.get_table(self._id(t))
        return table.description or "", {f.name: f.description or "" for f in table.schema}

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        found = t.client.list_tables(f"{t.provider.container}.{t.provider.schema}")  # type: ignore[attr-defined]
        return sorted(str(item.table_id) for item in found)

    def _publish_notes(self, session: Any, t: TableRef) -> None:
        table = t.client.get_table(self._id(t))
        changed = []
        if t.about and table.description != t.about:
            table.description = t.about
            changed.append("description")
        if any(t.notes.get(f.name, f.description or "") != (f.description or "") for f in table.schema):
            table.schema = [session.SchemaField.from_api_repr({**f.to_api_repr(), "description": t.notes[f.name]})
                            if f.name in t.notes else f for f in table.schema]
            changed.append("schema")
        if changed:
            t.client.update_table(table, changed)

    # --- dado ---
    def _query(self, session: Any, t: TableRef, sql: str, part: Any = None) -> List[Tuple[Any, ...]]:
        """O valor da parte vai como parâmetro ``@part``."""
        kind = "DATETIME" if isinstance(part, datetime) else "DATE" if isinstance(part, date) else "STRING"
        values = [] if part is None else [session.ScalarQueryParameter("part", kind, part)]
        job = t.client.query(sql, job_config=session.QueryJobConfig(query_parameters=values))
        return [tuple(row.values()) for row in job.result()]

    @staticmethod
    def _where(t: TableRef, part: Any, prefix: str = "") -> str:
        return "TRUE" if part is None or t.partition is None else f"{prefix}`{t.partition}` = @part"

    def _read(self, session: Any, t: TableRef, columns: Sequence[str], part: Any) -> pl.DataFrame:
        names = ", ".join(f"`{c}`" for c in columns)
        rows = self._query(session, t, f"SELECT {names} FROM `{self._id(t)}` WHERE {self._where(t, part)}", part)  # noqa: S608
        return rows_frame(rows, columns)

    def _parts(self, session: Any, t: TableRef, stamped: bool) -> List[TablePart]:
        written = f"MAX(`{WRITTEN_AT}`)" if stamped else "NULL"
        if t.partition is None:
            rows, moment = self._query(session, t, f"SELECT COUNT(*) AS n, {written} AS w FROM `{self._id(t)}`")[0]  # noqa: S608
            return [TablePart(None, int(rows), _moment(moment))]
        found = self._query(session, t, f"SELECT `{t.partition}` AS p, COUNT(*) AS n, {written} AS w "  # noqa: S608
                                        f"FROM `{self._id(t)}` GROUP BY p ORDER BY p")
        return self._known_parts(t, [TablePart(value, int(rows), _moment(moment)) for value, rows, moment in found])

    def _write(self, session: Any, t: TableRef, data: Any, part: Any, mode: str, keys: Tuple[str, ...]) -> None:
        """Carrega numa tabela de vida curta e troca a parte com um MERGE, que o BigQuery aplica inteiro ou não aplica."""
        staging_id = self._id(t, _temporary())
        staging = session.Table(staging_id, schema=[self._field(session, f) for f in data.schema])
        staging.expires = datetime.now(timezone.utc) + self.STAGING_LIFE
        t.client.create_table(staging)
        try:
            config = session.LoadJobConfig(source_format="PARQUET", schema=staging.schema, write_disposition="WRITE_APPEND")
            t.client.load_table_from_file(_parquet(data), staging_id, job_config=config).result()
            names = ", ".join(f"`{n}`" for n in data.schema.names)
            insert = f"WHEN NOT MATCHED BY TARGET THEN INSERT ({names}) VALUES ({names})"  # noqa: S608
            on, matched = "FALSE", ""
            if mode == "merge":
                on = " AND ".join([*(f"t.`{k}` = s.`{k}`" for k in keys), self._where(t, part, "t.")])
                matched = "WHEN MATCHED THEN UPDATE SET " + ", ".join(f"`{n}` = s.`{n}`" for n in data.schema.names) + " "
            elif mode == "overwrite":
                matched = f"WHEN NOT MATCHED BY SOURCE AND {self._where(t, part, 't.')} THEN DELETE "
            self._query(session, t, f"MERGE `{self._id(t)}` t USING `{staging_id}` s ON {on} {matched}{insert}",
                        None if mode == "append" else part)
        finally:
            t.client.delete_table(staging_id, not_found_ok=True)

    def _delete(self, session: Any, t: TableRef, part: Any) -> None:
        self._query(session, t, f"DELETE FROM `{self._id(t)}` WHERE {self._where(t, part)}", part)  # noqa: S608

    def _purge(self, session: Any, t: TableRef) -> None:
        warnings.warn(f"{t.name}: o BigQuery guarda o dado apagado no time travel (2 a 7 dias, no dataset) e por mais 7 dias no "
                      "fail-safe, e a lib não consegue apagá-lo antes.", CatalogWarning, stacklevel=2)


# --- provedores -------------------------------------------------------------------------


def _is_local(client: Any) -> bool:
    """O sqlite do dev e do CI, que todo provedor de tabela aceita (``LAKE_LOCAL_ROOT``)."""
    return getattr(getattr(client, "dialect", None), "name", None) == "sqlite"


class WarehouseProvider(_TableStoreProvider):
    """Base das plataformas com catálogo próprio."""

    warehouse: ClassVar[type]  # o handler que fala com a plataforma
    dialect: ClassVar[str] = ""  # o dialeto do SQLAlchemy, quando o cliente é um Engine

    def __init__(self, container: str, schema: str, table: Optional[str] = None):
        super().__init__(container, schema, table)
        if not re.match(r"[A-Za-z0-9_-]+\Z", container):
            raise StorageError(f"{type(self).__name__}: nome inválido: {container!r}. Use letras, números, '_' e '-'.")

    def table_handler(self, client: Any) -> Optional[TableHandler]:
        if _is_local(client):
            return None
        handler: TableHandler = self.warehouse()
        return handler

    def _check_native_client(self, client: Any) -> None:
        if _is_local(client):
            self._check_container_name(str(client.url.database or "").replace("\\", "/").rsplit("/", 1)[-1].removesuffix(".db"))
            return
        name = self._client_container(client)
        if name is None:
            super()._check_native_client(client)
        self._check_container_name(name)

    def _address(self, path: str, client: Any) -> DatasetAddress:
        if _is_local(client):
            return DatasetAddress("file", f"{client.url.database}/{path}")
        fold = self.warehouse()._fold if issubclass(self.warehouse, WarehouseHandler) else str
        return DatasetAddress(self._namespace(client), fold(path))

    def _namespace(self, client: Any) -> str:
        """O servidor da plataforma, no padrão de nomes do OpenLineage."""
        return self.provider_name

    def _client_container(self, client: Any) -> Optional[str]:
        """O banco (ou catálogo, ou projeto) do cliente; ``None`` quando ele não é desta plataforma."""
        if getattr(getattr(client, "dialect", None), "name", None) != self.dialect:
            return None
        return str(client.url.database or "")

    def _check_access_native(self, client: Any) -> None:
        with client.connect() as connection:
            connection.exec_driver_sql("SELECT 1")


class UnityCatalogStorageProvider(WarehouseProvider):
    """Tabela do Unity Catalog no Databricks."""

    provider_name = "unity"
    client_description = ("o SparkCatalog (UnityCatalogConfig.from_spark(spark, catalog)) ou o Engine do SQL warehouse "
                          "(UnityCatalogConfig.from_env(environ, catalog, secrets))")
    extra = "unity"
    warehouse = UnityHandler
    dialect = "databricks"

    def __init__(self, catalog: str, schema: str, table: Optional[str] = None):
        super().__init__(catalog, schema, table)

    def _client_container(self, client: Any) -> Optional[str]:
        if isinstance(client, SparkCatalog):
            return client.catalog_name
        if super()._client_container(client) is None:
            return None
        return str(client.url.query.get("catalog") or "")

    def _namespace(self, client: Any) -> str:
        by_spark = isinstance(client, SparkCatalog)
        host = client.spark.conf.get("spark.databricks.workspaceUrl", None) if by_spark else client.url.host
        return f"unitycatalog://{host}" if host else "unitycatalog"

    def _check_access_native(self, client: Any) -> None:
        if isinstance(client, SparkCatalog):
            client.spark.sql("SELECT 1").collect()
            return
        super()._check_access_native(client)

    def _permission_hint(self) -> str:
        return (f"Dê à identidade USE CATALOG em {self.container}, USE SCHEMA, SELECT e MODIFY em {self.container}.{self.schema}, e "
                "CREATE TABLE para a lib criar a tabela (pelo SQL warehouse, também CREATE VOLUME, READ VOLUME e WRITE VOLUME). "
                "Se o schema não existe, crie-o antes, ou dê CREATE SCHEMA no catálogo.")


class SnowflakeStorageProvider(WarehouseProvider):
    """Tabela do Snowflake."""

    provider_name = "snowflake_db"
    client_description = "a conexão do snowflake-connector-python (SnowflakeDatabaseConfig.from_env(environ, database, secrets))"
    extra = "snowflake"
    warehouse = SnowflakeHandler

    def __init__(self, database: str, schema: str, table: Optional[str] = None):
        super().__init__(database, schema, table)

    def _same_container(self, received: Optional[str], declared: str) -> bool:
        return (received or "").upper() == declared.upper()

    def _client_container(self, client: Any) -> Optional[str]:
        if not hasattr(client, "cursor") or not hasattr(client, "database"):
            return None
        return str(client.database or "")

    def _namespace(self, client: Any) -> str:
        return f"snowflake://{client.account}"

    def _check_access_native(self, client: Any) -> None:
        cursor = client.cursor()
        try:
            cursor.execute("SELECT 1").fetchall()
        finally:
            cursor.close()

    def _permission_hint(self) -> str:
        return (f"Dê ao papel USAGE no banco {self.container} e no schema {self.schema}, SELECT, INSERT e DELETE nas tabelas, e "
                "CREATE TABLE e CREATE STAGE no schema (a carga usa os temporários). Se o schema não existe, crie-o antes, ou dê "
                "CREATE SCHEMA no banco.")


class BigQueryStorageProvider(WarehouseProvider):
    """Tabela do BigQuery."""

    provider_name = "bigquery"
    client_description = "o Client do google-cloud-bigquery (BigQueryConfig.from_env(environ, project))"
    extra = "bigquery"
    warehouse = BigQueryHandler

    def __init__(self, project: str, dataset: str, table: Optional[str] = None):
        if not isinstance(project, str) or not re.match(r"[a-z][a-z0-9-]*\Z", project):
            raise StorageError(f"BigQueryStorageProvider: projeto inválido: {project!r}. Use o id do projeto, em minúsculas.")
        super().__init__(project, dataset, table)

    def _client_container(self, client: Any) -> Optional[str]:
        return str(client.project) if hasattr(client, "load_table_from_file") and hasattr(client, "project") else None

    def _check_access_native(self, client: Any) -> None:
        next(iter(client.list_datasets(max_results=1)), None)

    def _permission_hint(self) -> str:
        return (f"Dê à service account roles/bigquery.jobUser no projeto {self.container} e roles/bigquery.dataEditor no dataset "
                f"{self.schema} (roles/bigquery.dataViewer para só ler). Se o dataset não existe, crie-o antes, ou dê "
                "roles/bigquery.user no projeto.")


class RedshiftStorageProvider(WarehouseProvider):
    """Tabela do Amazon Redshift."""

    provider_name = "redshift"
    client_description = "o Engine do Redshift (RedshiftConfig.from_env(environ, database, secrets))"
    extra = "redshift"
    warehouse = RedshiftHandler
    dialect = "redshift"

    def __init__(self, database: str, schema: str, table: Optional[str] = None):
        super().__init__(database, schema, table)

    def _namespace(self, client: Any) -> str:
        host = str(client.url.host)
        labels = host.split(".")  # <cluster>.<id>.<região>.redshift.amazonaws.com
        place = f"{labels[0]}.{labels[2]}" if ".redshift" in host and len(labels) > 4 else host
        return f"redshift://{place}:{client.url.port or 5439}"

    def _permission_hint(self) -> str:
        return (f"Dê ao usuário USAGE no schema {self.schema}, SELECT, INSERT e DELETE nas tabelas, TEMP no banco e CREATE no "
                "schema para a lib criar a tabela. Se o schema não existe, crie-o antes, ou dê CREATE no banco.")


class GlueStorageProvider(IcebergStorageProvider):
    """Tabela Iceberg no catálogo do AWS Glue, com os arquivos num bucket do S3. O Athena, o EMR e o Redshift a leem."""

    note_size = 255
    provider_name = "glue"
    note_size = 255
    client_description = "o catálogo do Glue (GlueConfig.from_env(environ, bucket))"
    extra = "glue"

    def __init__(self, bucket: str, database: str, table: Optional[str] = None):
        super().__init__(bucket, database, table)

    def _address(self, path: str, client: Any) -> DatasetAddress:
        api = getattr(client, "glue", None)
        if api is None:  # o catálogo local do dev e do CI
            return super()._address(path, client)
        region = api.meta.region_name
        account = client.properties.get("glue.id")
        if not account:  # o catálogo é o da conta do job
            import boto3

            account = boto3.client("sts", region_name=region).get_caller_identity()["Account"]
        _, database, table = path.split(".")
        return DatasetAddress(f"arn:aws:glue:{region}:{account}", f"table/{database}/{table}")

    def _permission_hint(self) -> str:
        return (f"Dê ao papel do job glue:GetDatabase, glue:GetTable, glue:CreateTable e glue:UpdateTable no banco {self.schema} do "
                f"Glue, e s3:ListBucket, s3:GetObject, s3:PutObject e s3:DeleteObject no bucket {self.container}. Se o banco do "
                "Glue não existe, crie-o antes, ou dê glue:CreateDatabase.")


class SynapseStorageProvider(WarehouseProvider):
    """Tabela do SQL pool dedicado do Azure Synapse."""

    provider_name = "synapse_sql"
    client_description = "o Engine do SQL pool (SynapseConfig.from_env(environ, database, secrets))"
    extra = "tsql"
    warehouse = SynapseHandler
    dialect = "mssql"

    def __init__(self, database: str, schema: str, table: Optional[str] = None):
        super().__init__(database, schema, table)

    def _address(self, path: str, client: Any) -> DatasetAddress:
        found = super()._address(path, client)
        return found if _is_local(client) else DatasetAddress(found.namespace, path.split(".", 1)[1])  # <schema>.<tabela>

    def _namespace(self, client: Any) -> str:
        return f"sqlserver://{client.url.host}:{client.url.port or 1433}"

    def _permission_hint(self) -> str:
        return (f"Dê à identidade SELECT, INSERT e DELETE no schema {self.schema}, e CREATE TABLE no banco e ALTER no schema para a "
                "lib criar a tabela.")


class FabricWarehouseStorageProvider(SynapseStorageProvider):
    """Tabela do Warehouse do Microsoft Fabric."""

    provider_name = "fabric_warehouse"
    client_description = "o Engine do Warehouse (FabricWarehouseConfig.from_env(environ, warehouse, secrets))"
    warehouse = FabricWarehouseHandler

    def __init__(self, warehouse: str, schema: str, table: Optional[str] = None):
        super().__init__(warehouse, schema, table)

    def _address(self, path: str, client: Any) -> DatasetAddress:
        return WarehouseProvider._address(self, path, client)

    def _namespace(self, client: Any) -> str:
        host = re.sub(r"\.z[0-9a-z]{2}\.", ".", str(client.url.host).lower())
        port = client.url.port or 1433
        return f"fabric-warehouse://{host}" + ("" if port == 1433 else f":{port}")
