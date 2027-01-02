"""
As plataformas de dados sem conta de nuvem, cada uma pelo motor local mais próximo:

- Snowflake: ``fakesnow`` (o conector de verdade, com o SQL traduzido para DuckDB);
- BigQuery: um ``Client`` falso que traduz o SQL do BigQuery para DuckDB com o ``sqlglot``;
- Glue: o servidor do ``moto`` (Glue e S3);
- Redshift: PostgreSQL de ``DAEDALUS_TEST_POSTGRES_URL``, com as views ``svv_*`` e sem ``SORTKEY``;
- Synapse e Fabric: SQL Server de ``DAEDALUS_TEST_MSSQL_URL``, sem as opções de distribuição.

O Unity Catalog está em ``test_table_spark.py``, sobre o Spark com Delta de verdade. Nada disto prova a conta real.
"""
import os
import re
import tempfile
import uuid
from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from daedaluspy.lib_template.config.config import GlueConfig
from daedaluspy.lib_template.data.base import (
    BigQueryStorageProvider,
    FabricWarehouseStorageProvider,
    GlueStorageProvider,
    RedshiftStorageProvider,
    SnowflakeStorageProvider,
    SynapseStorageProvider,
)
from daedaluspy.lib_template.data.base.warehouses import FabricWarehouseHandler, RedshiftHandler, SynapseHandler

WAREHOUSES = ("glue", "snowflake_db", "bigquery", "redshift", "synapse_sql", "fabric_warehouse")


# --- Snowflake ---------------------------------------------------------------------------


class FakeSnowCursor:
    """O cursor do fakesnow, com o que ele não implementa: PUT de um fluxo, DROP STAGE e o prazo do Time Travel."""

    def __init__(self, cursor: Any, statements: list):
        self._cursor = cursor
        self._statements = statements

    def execute(self, sql: str, file_stream: Any = None) -> Any:
        self._statements.append(sql)
        if os.name == "nt" and (file_stream is not None or sql.startswith("COPY INTO")):
            return self._load_on_windows(sql, file_stream)
        if file_stream is not None:
            with tempfile.TemporaryDirectory() as folder:
                file = Path(folder) / "carga.parquet"
                file.write_bytes(file_stream.read())
                return self._cursor.execute(sql.replace("file:///carga.parquet", f"file://{file.as_posix()}"))
        if sql.startswith("DROP STAGE") or "DATA_RETENTION_TIME_IN_DAYS" in sql:
            return SimpleNamespace(fetchall=lambda: [])
        return self._cursor.execute(sql)

    def _load_on_windows(self, sql: str, file_stream: Any) -> Any:
        """O fakesnow não acha no Windows o arquivo do stage: o mesmo Parquet entra por INSERT, com as colunas pelo nome."""
        if file_stream is not None:
            self._parquet = file_stream.read()
            return None
        import pyarrow.parquet as pq

        chegou = pq.read_table(BytesIO(self._parquet))
        name = re.match(r"COPY INTO (\S+) ", sql)[1]
        columns = ", ".join(f'"{c.upper()}"' for c in chegou.column_names)
        for row in chegou.to_pylist():
            values = ", ".join("NULL" if v is None else "'" + str(v).replace("'", "''") + "'" for v in row.values())
            self._cursor.execute(f"INSERT INTO {name} ({columns}) SELECT {values}")
        return SimpleNamespace(fetchall=lambda: [])

    @property
    def description(self) -> Any:
        return self._cursor.description

    def close(self) -> None:
        self._cursor.close()


class FakeSnowConnection:
    def __init__(self, connection: Any):
        self._connection = connection
        self.database = connection.database
        self.statements: list = []

    def cursor(self) -> FakeSnowCursor:
        return FakeSnowCursor(self._connection.cursor(), self.statements)


@contextmanager
def _stage_with_one_separator():
    """No Windows, o fakesnow mistura ``\\`` e ``/`` no caminho do stage, e o COPY não acha o arquivo."""
    with pytest.MonkeyPatch.context() as patch:
        try:
            from fakesnow.storage import StageStorage  # 0.15 em diante
        except ModuleNotFoundError:
            from fakesnow.transforms import stage

            patch.setattr(stage, "LOCAL_BUCKET_PATH", Path(stage.LOCAL_BUCKET_PATH).as_posix())
        else:
            create = StageStorage.__init__

            def with_posix_root(self: Any) -> None:
                create(self)
                self.root = Path(self.root).as_posix()

            patch.setattr(StageStorage, "__init__", with_posix_root)
        yield


@contextmanager
def fake_snowflake(database: str):
    fakesnow = pytest.importorskip("fakesnow")
    with _stage_with_one_separator(), fakesnow.patch():
        import snowflake.connector

        yield FakeSnowConnection(snowflake.connector.connect(database=database, schema="PUBLIC"))


# --- BigQuery ----------------------------------------------------------------------------


class FakeBigQuery:
    """O pedaço do ``bigquery.Client`` que a lib usa, com o dado num DuckDB e os metadados em memória."""

    def __init__(self, project: str):
        self.project = project
        self.location = "southamerica-east1"
        self.tables: dict = {}
        self.statements: list = []
        self._db = pytest.importorskip("duckdb").connect()
        self._db.execute("SET TimeZone = 'UTC'")
        self._db.execute(f'ATTACH \':memory:\' AS "{project}"')

    @staticmethod
    def _type(field: Any) -> str:
        if field.field_type in ("NUMERIC", "BIGNUMERIC"):
            return f"DECIMAL({field.precision},{field.scale})"
        return {"INTEGER": "BIGINT", "FLOAT": "DOUBLE", "BOOLEAN": "BOOLEAN", "DATE": "DATE", "STRING": "VARCHAR",
                "DATETIME": "TIMESTAMP", "TIMESTAMP": "TIMESTAMPTZ"}[field.field_type]

    @staticmethod
    def _sql_name(name: Any) -> str:
        return ".".join(f'"{part}"' for part in str(name).split("."))

    def create_dataset(self, dataset: Any, exists_ok: bool = False) -> None:
        self._db.execute(f'CREATE SCHEMA IF NOT EXISTS "{dataset.project}"."{dataset.dataset_id}"')

    def get_dataset(self, name: str) -> Any:
        from google.api_core.exceptions import NotFound

        project, schema = name.split(".")
        found = self._db.execute("SELECT 1 FROM information_schema.schemata WHERE catalog_name = ? AND schema_name = ?",
                                 [project, schema]).fetchall()
        if not found:
            raise NotFound(name)
        return SimpleNamespace(dataset_id=schema)

    def list_tables(self, dataset: str) -> list:
        return [SimpleNamespace(table_id=name.rsplit(".", 1)[-1]) for name in self.tables if name.startswith(f"{dataset}.")]

    def create_table(self, table: Any, exists_ok: bool = False) -> None:
        columns = ", ".join(f'"{f.name}" {self._type(f)}' for f in table.schema)
        self._db.execute(f"CREATE TABLE {self._sql_name(table)} ({columns})")
        self.tables[str(table)] = table

    def get_table(self, name: str) -> Any:
        from google.api_core.exceptions import NotFound
        from google.cloud import bigquery

        if name not in self.tables:
            raise NotFound(name)
        return bigquery.Table.from_api_repr(self.tables[name].to_api_repr())  # uma cópia, como a que vem da API

    def update_table(self, table: Any, fields: Any) -> None:
        old = {f.name for f in self.tables[str(table)].schema}
        for item in table.schema:
            if item.name not in old:
                self._db.execute(f'ALTER TABLE {self._sql_name(table)} ADD COLUMN "{item.name}" {self._type(item)}')
        self.tables[str(table)] = table

    def delete_table(self, name: str, not_found_ok: bool = False) -> None:
        self._db.execute(f"DROP TABLE IF EXISTS {self._sql_name(name)}")
        self.tables.pop(name, None)

    def load_table_from_file(self, file: Any, name: str, job_config: Any) -> Any:
        import pyarrow.parquet as pq

        chegou = pq.read_table(file)  # noqa: F841 - o DuckDB lê a variável pelo nome
        assert [f.name for f in job_config.schema] == chegou.column_names
        self._db.execute(f"INSERT INTO {self._sql_name(name)} SELECT * FROM chegou")
        return SimpleNamespace(result=lambda: None)

    def query(self, sql: str, job_config: Any) -> Any:
        import sqlglot

        self.statements.append(sql)
        translated = sqlglot.transpile(sql, read="bigquery", write="duckdb")[0]
        values = {p.name: p.value for p in job_config.query_parameters if f"${p.name}" in translated}
        found = self._db.execute(translated, values or None)
        rows = [SimpleNamespace(values=lambda row=row: row) for row in (found.fetchall() if found.description else [])]
        return SimpleNamespace(result=lambda: rows)

    def list_datasets(self, max_results: int) -> list:
        return []


# --- Redshift, Synapse e Fabric ----------------------------------------------------------


class PostgresRedshift(RedshiftHandler):
    """O PostgreSQL não tem SORTKEY nem VARCHAR de 64 mil bytes contado em bytes; o resto do SQL é o mesmo."""

    def _table_options(self, t: Any) -> str:
        assert "SORTKEY" in super()._table_options(t) or t.partition is None
        return ""


class ServerSynapse(SynapseHandler):
    TABLE_OPTIONS = ""
    STAGING_OPTIONS = ""


class ServerFabric(FabricWarehouseHandler):
    STAGING_OPTIONS = ""


SVV = """
CREATE OR REPLACE VIEW public.svv_columns AS
SELECT c.table_schema, c.table_name, c.column_name, c.ordinal_position, c.data_type, c.numeric_precision, c.numeric_scale,
       col_description(format('%I.%I', c.table_schema, c.table_name)::regclass, c.ordinal_position) AS remarks
FROM information_schema.columns c;
CREATE OR REPLACE VIEW public.svv_tables AS
SELECT t.table_schema, t.table_name, obj_description(format('%I.%I', t.table_schema, t.table_name)::regclass) AS remarks
FROM information_schema.tables t
"""


def _server(variable: str, driver: str) -> Any:
    sa = pytest.importorskip("sqlalchemy")
    if not os.environ.get(variable):
        pytest.skip(f"defina {variable} para testar nesta plataforma")
    url = sa.make_url(os.environ[variable])
    return sa.create_engine(url.set(drivername=driver), hide_parameters=True)


def redshift_engine() -> Any:
    """Um Engine do PostgreSQL que se apresenta como Redshift."""
    pytest.importorskip("psycopg2")
    engine = _server("DAEDALUS_TEST_POSTGRES_URL", "postgresql+psycopg2")
    with engine.begin() as connection:
        connection.exec_driver_sql("SELECT pg_advisory_xact_lock(7)")
        for statement in SVV.split(";"):
            connection.exec_driver_sql(statement, execution_options={"no_parameters": True})
    engine.dialect.name = "redshift"
    return engine


def warehouse_store(name: str, request: Any, make: Any) -> Any:
    """``make(formato, provedor, cliente, schema)`` com a plataforma ``name``."""
    schema = f"vendas_{uuid.uuid4().hex[:8]}"
    if name == "glue":
        pytest.importorskip("pyiceberg")
        boto3 = pytest.importorskip("boto3")
        endpoint = request.getfixturevalue("s3_server")
        request.getfixturevalue("monkeypatch").setenv("AWS_ACCESS_KEY_ID", "chave")
        request.getfixturevalue("monkeypatch").setenv("AWS_SECRET_ACCESS_KEY", "segredo")
        bucket = f"lake-{uuid.uuid4().hex[:8]}.corp"
        files = boto3.resource("s3", endpoint_url=endpoint, region_name="us-east-1").create_bucket(Bucket=bucket).objects
        client = GlueConfig.from_env({"AWS_REGION": "us-east-1", "AWS_ENDPOINT_URL_GLUE": endpoint,
                                      "AWS_ENDPOINT_URL_S3": endpoint}, bucket)
        return make("iceberg", lambda: GlueStorageProvider(bucket=bucket, database=schema), client, schema,
                    lambda: b"".join(o.get()["Body"].read() for o in files.all()))
    if name == "snowflake_db":
        opened = fake_snowflake("DW")
        client = opened.__enter__()
        request.addfinalizer(lambda: opened.__exit__(None, None, None))
        return make("sql", lambda: SnowflakeStorageProvider(database="dw", schema=schema), client, schema)
    if name == "bigquery":
        pytest.importorskip("google.cloud.bigquery")
        pytest.importorskip("sqlglot")
        return make("sql", lambda: BigQueryStorageProvider(project="corp-dados", dataset=schema), FakeBigQuery("corp-dados"), schema)
    patch = request.getfixturevalue("monkeypatch")
    if name == "redshift":
        engine, kind = redshift_engine(), RedshiftStorageProvider
        patch.setattr(kind, "warehouse", PostgresRedshift)
    else:
        engine = _server("DAEDALUS_TEST_MSSQL_URL", "mssql+pyodbc")
        if name == "fabric_warehouse":  # o Fabric só tem VARCHAR em UTF-8, e a tabela temporária usa o collation do servidor
            with engine.connect() as connection:
                if "UTF8" not in connection.exec_driver_sql("SELECT CAST(DATABASEPROPERTYEX('tempdb', 'Collation') AS VARCHAR(99))").scalar():
                    pytest.skip("suba o SQL Server com MSSQL_COLLATION=Latin1_General_100_CI_AS_SC_UTF8 para testar o Fabric")
        kind = {"synapse_sql": SynapseStorageProvider, "fabric_warehouse": FabricWarehouseStorageProvider}[name]
        patch.setattr(kind, "warehouse", {"synapse_sql": ServerSynapse, "fabric_warehouse": ServerFabric}[name])
    request.addfinalizer(engine.dispose)
    return make("sql", lambda: kind(engine.url.database, schema), engine, schema)



# --- Unity Catalog -----------------------------------------------------------------------


class FakeDatabricksCursor:
    """
    O cursor do databricks-sql-connector sobre o Spark com Delta local. O Spark aberto não tem volume, ``PUT``,
    ``REMOVE`` nem ``read_files``: o volume vira uma pasta e a função, o leitor de Parquet.
    """

    def __init__(self, connection: Any):
        self._connection = connection
        self._rows: list = []
        self.description: Any = None
        self.rowcount = -1

    def _local(self, path: str) -> Path:
        return self._connection.volumes / path.lstrip("/")

    def execute(self, sql: str, parameters: Any = None, input_stream: Any = None) -> Any:
        self._connection.statements.append(sql)
        self._rows, self.description = [], None
        put = re.match(r"PUT '__input_stream__' INTO '([^']+)' OVERWRITE", sql)
        remove = re.match(r"REMOVE '([^']+)'", sql)
        if put:
            self._local(put[1]).parent.mkdir(parents=True, exist_ok=True)
            self._local(put[1]).write_bytes(input_stream.read())
        elif remove:
            self._local(remove[1]).unlink()
        elif not sql.startswith("CREATE VOLUME"):
            sql = re.sub(r"read_files\('([^']+)', format => 'parquet'\)", lambda m: f"parquet.`{self._local(m[1])}`", sql)
            frame = self._connection.spark.sql(sql)
            self._rows = [tuple(row) for row in frame.collect()]
            self.description = [(name, None, None, None, None, None, None) for name in frame.columns] or None
        return self

    def fetchone(self) -> Any:
        return self._rows.pop(0) if self._rows else None

    def fetchall(self) -> list:
        rows, self._rows = self._rows, []
        return rows

    def close(self) -> None:
        pass


class FakeDatabricksConnection:
    def __init__(self, spark: Any, volumes: Path):
        self.spark = spark
        self.volumes = volumes
        self.statements: list = []

    def cursor(self) -> FakeDatabricksCursor:
        return FakeDatabricksCursor(self)

    def commit(self) -> None:
        pass

    rollback = close = commit


def databricks_engine(spark: Any, volumes: Path, catalog: str) -> Any:
    """Um Engine do dialeto de verdade do Databricks, com a conexão trocada pela local."""
    sa = pytest.importorskip("sqlalchemy")
    pytest.importorskip("databricks.sqlalchemy")
    connection = FakeDatabricksConnection(spark, volumes)
    engine = sa.create_engine(f"databricks://workspace?http_path=/sql/1&catalog={catalog}", creator=lambda: connection)
    engine.fake = connection
    return engine
