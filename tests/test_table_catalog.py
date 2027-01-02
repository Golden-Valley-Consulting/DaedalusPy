"""O catálogo de cada plataforma: descrição, marca de dado pessoal, criação da tabela, troca atômica e conexão."""
import warnings
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import SimpleNamespace

import polars as pl
import pytest

from daedaluspy.lib_template.config.config import (
    BigQueryConfig,
    ConfigError,
    FabricWarehouseConfig,
    GlueConfig,
    RedshiftConfig,
    SnowflakeConfig,
    SnowflakeDatabaseConfig,
    SynapseConfig,
    UnityCatalogConfig,
    _warehouse_uri,
)
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    BigQueryStorageProvider,
    CatalogWarning,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalContainer,
    OneLakeStorageProvider,
    RedshiftStorageProvider,
    SaveByDate,
    SnowflakeStorageProvider,
    SparkCatalog,
    SparkFileSystem,
    StorageClientError,
    StorageError,
    SynapseStorageProvider,
    UnityCatalogStorageProvider,
)
from daedaluspy.lib_template.data.base.warehouses import (
    RedshiftHandler,
    SnowflakeHandler,
    SynapseHandler,
    UnityHandler,
    _kind_of,
)
from daedaluspy.lib_template.governance import Category, Personal
from tests.cloud_fixtures import s3_server  # noqa: F401
from tests.lib_fixtures import FATURAMENTO, MASK
from tests.table_fixtures import make_store
from tests.test_cloud_secrets import DictProvider

DIA = datetime(2026, 12, 18)
DESCRICAO = "Código 'único' do cliente, 100% \\ sem repetir"


def columns(text=DESCRICAO):
    class Columns:
        ID = Column("id_cliente", int, nullable=False, description=text)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]), description="CPF do cliente")
        NOTA = Column("nota", str)

    return Columns


def frame(ids=(1, 2), nota="ok"):
    return pl.DataFrame({"id_cliente": list(ids), "cpf": ["529.982.247-25"] * len(ids), "nota": [nota] * len(ids)})


def published(store):
    """(descrição da tabela, coluna → descrição) como o catálogo da plataforma mostra."""
    client, table = store.client, f"{store.schema}.venda_cliente"
    if store.extension == "iceberg":
        found = client.load_table(table)
        return found.properties.get("Description" if store.name == "glue" else "comment"), {f.name: f.doc for f in found.schema().fields}
    if store.name == "bigquery":
        found = client.get_table(f"corp-dados.{table}")
        return found.description, {f.name: f.description for f in found.schema}
    if store.name == "snowflake_db":
        cursor = client.cursor()
        where = f"WHERE table_schema = '{store.schema.upper()}'"
        about = cursor.execute(f"SELECT comment FROM DW.information_schema.tables {where}").fetchall()[0][0]
        rows = cursor.execute(f"SELECT column_name, comment FROM DW.information_schema.columns {where}").fetchall()
        return about, {name.lower(): note for name, note in rows}
    with client.connect() as connection:
        where = f"WHERE table_schema = '{store.schema}'"
        about = connection.exec_driver_sql(f"SELECT remarks FROM svv_tables {where}").scalar()
        return about, dict(connection.exec_driver_sql(f"SELECT column_name, remarks FROM svv_columns {where}").all())


@pytest.mark.parametrize("backend", ["iceberg", "glue", "snowflake_db", "bigquery", "redshift"])
def test_descriptions_reach_the_catalog(backend, tmp_path, request):
    store = make_store(backend, tmp_path, request)
    store.entity(columns=columns())(DIA).write_data_by_date(frame(), store.client, MASK)
    about, notes = published(store)
    assert about == "Venda por cliente e dia."
    assert notes["id_cliente"].replace("/", "\\") == DESCRICAO
    assert notes["cpf"] == "CPF do cliente [dado pessoal: identifier]" and not notes["nota"]
    store.entity(columns=columns("Outro texto"))(DIA).write_data_by_date(frame(), store.client, MASK)
    assert published(store)[1]["id_cliente"] == "Outro texto"


@pytest.mark.parametrize("backend", ["iceberg", "snowflake_db", "bigquery", "redshift"])
def test_catalog_failure_never_loses_the_data(backend, tmp_path, request, monkeypatch):
    store = make_store(backend, tmp_path, request)
    venda = store.entity(columns=columns())(DIA)

    def denied(*args):
        raise RuntimeError("valor 529.982.247-25 negado")

    monkeypatch.setattr(type(venda._table(store.client)[0]), "_publish_notes", denied)
    with pytest.warns(CatalogWarning, match="o dado foi gravado") as caught:
        venda.write_data_by_date(frame(), store.client, MASK)
    shown = str(caught[0].message)
    assert "529.982" not in shown and "247-25" not in shown and "negado" not in shown  # só "529" pode sair no nome sorteado do esquema
    assert len(venda.read_data_by_date(store.client, MASK)) == 2


@pytest.mark.parametrize("backend", ["snowflake_db", "bigquery", "redshift", "synapse_sql", "fabric_warehouse"])
def test_failed_swap_keeps_the_old_rows(backend, tmp_path, request, monkeypatch):
    """O INSERT que falha depois do DELETE desfaz o DELETE."""
    store = make_store(backend, tmp_path, request)
    venda = store.entity(columns=columns())(DIA)
    venda.write_data_by_date(frame((1, 2, 3)), store.client, MASK)
    handler = type(venda._table(store.client)[0])
    name = "_query" if backend == "bigquery" else "_run"
    original = getattr(handler, name)

    def broken(self, session, *args):
        sql = next(a for a in args if isinstance(a, str))
        if "INSERT" in sql and "SELECT CAST(?" not in sql:
            raise RuntimeError("caiu no meio")
        return original(self, session, *args)

    monkeypatch.setattr(handler, name, broken)
    with pytest.raises(StorageError):
        venda.write_data_by_date(frame((9,)), store.client, MASK)
    monkeypatch.setattr(handler, name, original)
    assert sorted(venda.read_data_by_date(store.client, MASK)["id_cliente"]) == [1, 2, 3]
    if backend == "bigquery":  # a tabela de carga não fica para trás
        assert [t for t in store.client.tables if "daedalus_" in t] == []


@pytest.mark.parametrize("backend, size", [("synapse_sql", 4000), ("fabric_warehouse", 8000)])
def test_long_text_is_refused_not_cut(backend, size, tmp_path, request):
    store = make_store(backend, tmp_path, request)
    venda = store.entity(columns=columns())(DIA)
    venda.write_data_by_date(frame(nota="x" * size), store.client, MASK)
    assert len(venda.read_data_by_date(store.client, MASK).nota[0]) == size
    with pytest.raises(StorageError, match="'nota' tem texto maior"):
        venda.write_data_by_date(frame(nota="x" * (size + 1)), store.client, MASK)


@pytest.mark.parametrize("backend, text", [("snowflake_db", "Fail-safe"), ("bigquery", "time travel"), ("fabric_warehouse", "time travel")])
def test_purge_says_what_the_platform_keeps(backend, text, tmp_path, request):
    store = make_store(backend, tmp_path, request)
    venda = store.entity(columns=columns())(DIA)
    venda.write_data_by_date(frame(), store.client, MASK)
    with pytest.warns(CatalogWarning, match=text):
        venda._purge_table(store.client)


def test_many_rows_cross_the_parameter_limit(tmp_path, request):
    store = make_store("synapse_sql", tmp_path, request)
    venda = store.entity(columns=columns())(DIA)
    venda.write_data_by_date(frame(range(1500)), store.client, MASK)
    assert len(venda.read_data_by_date(store.client, MASK)) == 1500


def test_bigquery_table_shape(tmp_path, request):
    store = make_store("bigquery", tmp_path, request)
    store.entity(columns=columns())(DIA).write_data_by_date(frame(), store.client, MASK)
    table = store.client.get_table(f"corp-dados.{store.schema}.venda_cliente")
    assert table.time_partitioning.field == "_date_reference"
    store.entity("sufix", columns=columns(), filename="outra")("a").write_data_by_sufix(frame(), store.client, MASK)
    assert store.client.get_table(f"corp-dados.{store.schema}.outra").clustering_fields == ["_path_sufix"]


class TestCreate:
    """O que os motores locais não têm, conferido no comando que sairia para a plataforma."""

    def _create(self, handler, provider, layout=None):
        class Venda(BaseEntity):
            """Venda."""

            Columns = columns()

            def __init__(self):
                self.data_layer = DataLayerOptions.CLEAR
                self.path_prefix = self.filename = "venda"
                self.file_handler = HandlerFactory.get_file_handler("sql")
                self.storage_provider = provider
                self.save_by = SaveByDate(DIA)

        table = Venda()._table(SparkCatalog(None, provider.container) if handler is UnityHandler else None)[1]
        sent = []

        class Recorder(handler):
            def _run(self, session, sql):
                sent.append(sql)
                return [(1,)]

        Recorder()._create(None, table)
        return sent[-1]

    def test_unity(self):
        sql = self._create(UnityHandler, UnityCatalogStorageProvider("main", "vendas"))
        assert sql.startswith("CREATE TABLE IF NOT EXISTS `main`.`vendas`.`venda` (`id_cliente` BIGINT, `cpf` STRING")
        assert "USING DELTA CLUSTER BY (`_date_reference`)" in sql

    def test_redshift(self):
        sql = self._create(RedshiftHandler, RedshiftStorageProvider("dw", "vendas"))
        assert sql.endswith('"_written_at" TIMESTAMPTZ) SORTKEY ("_date_reference")')

    def test_synapse(self):
        sql = self._create(SynapseHandler, SynapseStorageProvider("dw", "vendas"))
        assert sql.endswith("WITH (DISTRIBUTION = ROUND_ROBIN, CLUSTERED COLUMNSTORE INDEX)")


class Recorder:
    """Troca o motor por respostas prontas: confere os comandos de cada plataforma sem nenhum pacote dela."""

    def __init__(self, handler, provider, existing):
        self.sent = []
        outer = self

        class Fake(handler):
            @contextmanager
            def _session(self, t):
                yield None

            @contextmanager
            def _staged(self, session, t, data):
                yield "carga"

            def _run(self, session, sql):
                outer.sent.append(" ".join(sql.split()))
                if "COUNT(*)" in sql:
                    return [(date(2026, 12, 18), 2, None)]
                return []

            def _describe(self, session, t):
                return existing(self, t)

        self.handler = Fake()

        class Provider(provider):
            def table_handler(self, client):
                return outer.handler

            def validate_client(self, client):
                pass

        self.provider = Provider("dw", "vendas")

    def entity(self):
        recorder = self

        class Venda(BaseEntity):
            """Venda."""

            Columns = columns()
            primary_key = ["id_cliente"]

            def __init__(self):
                self.data_layer = DataLayerOptions.CLEAR
                self.path_prefix = self.filename = "venda"
                self.file_handler = HandlerFactory.get_file_handler("sql")
                self.storage_provider = recorder.provider
                self.save_by = SaveByDate(DIA)

        return Venda()


@pytest.mark.parametrize("handler, provider, name, day", [
    (UnityHandler, UnityCatalogStorageProvider, "`dw`.`vendas`.`venda`", "`_date_reference` = DATE'2026-12-18'"),
    (SnowflakeHandler, SnowflakeStorageProvider, '"DW"."VENDAS"."VENDA"', "\"_DATE_REFERENCE\" = CAST('2026-12-18' AS DATE)"),
    (RedshiftHandler, RedshiftStorageProvider, '"vendas"."venda"', "\"_date_reference\" = CAST('2026-12-18' AS DATE)"),
    (SynapseHandler, SynapseStorageProvider, "[vendas].[venda]", "[_date_reference] = CAST('2026-12-18' AS DATE)"),
])
def test_commands(handler, provider, name, day):
    def existing(self, t):  # a tabela que já existe, sem a coluna nota
        return [(self._fold(f.name), self._sql_type(f), None, None, "") for f in t.schema if f.name != "nota"]

    recorder = Recorder(handler, provider, existing)
    venda, sent = recorder.entity(), recorder.sent
    for mode in ("overwrite", "append", "merge"):
        sent.clear()
        table = venda._table(None)[1]
        recorder.handler.save(table, table.schema.empty_table(), date(2026, 12, 18), mode, ["id_cliente"])
        text = "\n".join(sent)
        assert f"ALTER TABLE {name} ADD" in text and (day in text) == (mode != "append" and (handler, mode) != (UnityHandler, "merge"))
        if handler is UnityHandler:
            assert ("REPLACE WHERE" in text, "MERGE INTO" in text) == (mode == "overwrite", mode == "merge")
        else:
            assert (f"DELETE FROM {name}" in text) == (mode != "append")
            assert sent.index(handler.BEGIN) < next(i for i, sql in enumerate(sent) if sql.startswith("INSERT")) < sent.index("COMMIT")
        assert ("[dado pessoal: identifier]" in text) == (handler is not SynapseHandler)
    assert [(part.value, part.rows) for part in recorder.handler.parts(table)] == [(date(2026, 12, 18), 2)]
    recorder.handler.delete(table, date(2026, 12, 18))
    assert sent[-1] == f"DELETE FROM {name} WHERE {day}"


def test_type_names():
    assert _kind_of("NUMBER", 38, 0) == "inteiro" and _kind_of("NUMBER", 18, 2) == "decimal(18,2)"
    assert _kind_of("decimal(18, 2)") == "decimal(18,2)" and _kind_of("character varying(65535)") == "texto"
    assert _kind_of("timestamp without time zone") == "data e hora" and _kind_of("VARIANT") == "variant"


class TestDeclaration:
    def test_names_are_checked(self):
        for wrong in (lambda: UnityCatalogStorageProvider("ma'in", "vendas"), lambda: SnowflakeStorageProvider("DW", "a.b"),
                      lambda: BigQueryStorageProvider("Corp", "vendas"), lambda: OneLakeStorageProvider("ws", "lh", schema="a/b")):
            with pytest.raises(StorageError, match="inválido"):
                wrong()

    def test_client_of_another_place(self):
        provider = SnowflakeStorageProvider("dw", "vendas")
        provider.validate_client(SimpleNamespace(cursor=None, database="DW"))  # o Snowflake não diferencia maiúsculas
        with pytest.raises(StorageClientError, match="OUTRO"):
            provider.validate_client(SimpleNamespace(cursor=None, database="OUTRO"))
        for other in (provider, UnityCatalogStorageProvider("main", "v"), BigQueryStorageProvider("main", "v")):
            with pytest.raises(StorageClientError):
                other.validate_client(object())
        with pytest.raises(StorageClientError):
            UnityCatalogStorageProvider("main", "v").validate_client(SparkCatalog(None, "outro"))


class TestOneLake:
    def _entity(self, schema):
        class Venda(BaseEntity):
            """Venda."""

            Columns = columns()

            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.CLEAR
                self.path_prefix = "vendas"
                self.filename = "venda"
                self.file_handler = HandlerFactory.get_file_handler("delta")
                self.storage_provider = OneLakeStorageProvider(workspace="corp", lakehouse="vendas", schema=schema)
                self.save_by = SaveByDate(date_reference)

        return Venda(DIA)

    def test_table_goes_to_the_catalog_folder(self, tmp_path):
        pytest.importorskip("deltalake")
        venda = self._entity("dbo")
        assert venda.partition_prefix() == "Tables/dbo/venda"
        assert self._entity(None).partition_prefix() == "clear/vendas/venda"
        lake = LocalContainer(tmp_path, "corp")
        venda.write_data_by_date(frame(), lake, MASK)
        assert (tmp_path / "corp" / "Tables" / "dbo" / "venda" / "_delta_log").is_dir()
        assert len(venda.read_data_by_date(lake, MASK)) == 2

    def test_paths_leave_files(self):
        provider = OneLakeStorageProvider(workspace="corp", lakehouse="vendas", schema="dbo")
        assert provider._key("Tables/dbo/venda") == "vendas.Lakehouse/Tables/dbo/venda"
        assert provider._key("logs/a.json") == "vendas.Lakehouse/Files/logs/a.json"
        assert provider._unkey("vendas.Lakehouse/Tables/dbo/venda/x") == "Tables/dbo/venda/x"
        assert provider._unkey("vendas.Lakehouse/Files/logs/a.json") == "logs/a.json"
        base = "abfss://corp@onelake.dfs.fabric.microsoft.com/vendas.Lakehouse"
        client = SparkFileSystem(None, f"{base}/Files")
        assert provider.spark_uri("Tables/dbo/venda", client) == f"{base}/Tables/dbo/venda"
        assert provider.spark_uri("clear/a.parquet", client) == f"{base}/Files/clear/a.parquet"
        assert provider.table_client(client).base_uri == base
        assert provider.describe()["schema"] == "dbo"

    def test_file_entity_ignores_the_schema(self):
        venda = self._entity("dbo")
        venda.file_handler = HandlerFactory.get_file_handler("parquet")
        assert venda.path_by_date().startswith("clear/vendas/")


class TestConfig:
    def test_missing_variables(self):
        for config, name, word in (
            (UnityCatalogConfig, "main", "DATABRICKS_HTTP_PATH"), (SnowflakeDatabaseConfig, "DW", "SNOWFLAKE_WAREHOUSE"),
            (RedshiftConfig, "dw", "REDSHIFT_HOST"), (SynapseConfig, "dw", "SYNAPSE_HOST"),
            (FabricWarehouseConfig, "dw", "FABRIC_WAREHOUSE_HOST"),
        ):
            with pytest.raises(ConfigError, match=word):
                config.from_env({}, name)
            with pytest.raises(ConfigError):
                config.from_env({}, "")

    def test_unity_uses_the_service_principal(self, monkeypatch):
        pytest.importorskip("databricks.sqlalchemy")
        core = pytest.importorskip("databricks.sdk.core")
        environ = {"DATABRICKS_HOST": "https://adb-1.azuredatabricks.net/", "DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/1",
                   "DATABRICKS_CLIENT_ID": "app"}
        with pytest.raises(ConfigError, match="cofre"):
            UnityCatalogConfig.from_env(environ, "main")
        asked = {}
        monkeypatch.setattr(core, "Config", lambda **k: asked.update(k) or "config")
        monkeypatch.setattr(core, "oauth_service_principal", lambda config: f"token de {config}")
        from sqlalchemy import event

        engine = UnityCatalogConfig.from_env(environ, "main", DictProvider({"DATABRICKS_CLIENT_SECRET": "segredo-dbx"}))
        UnityCatalogStorageProvider("main", "vendas").validate_client(engine)
        opened = {}

        @event.listens_for(engine, "do_connect")
        def connect(dialect, record, args, params):
            opened.update(params)
            raise RuntimeError("sem rede no teste")

        with pytest.raises(RuntimeError):
            engine.connect()
        assert opened["server_hostname"] == "adb-1.azuredatabricks.net" and opened["catalog"] == "main"
        assert opened["credentials_provider"]() == "token de config" and asked["client_secret"] == "segredo-dbx"
        assert "segredo-dbx" not in repr(engine)

    def test_unity_from_spark(self):
        with pytest.raises(ConfigError, match="sessão do Spark"):
            UnityCatalogConfig.from_spark(None, "main")
        assert repr(UnityCatalogConfig.from_spark(object(), "main")) == "SparkCatalog('main')"

    def test_snowflake_opens_the_database(self, monkeypatch):
        connector = pytest.importorskip("snowflake.connector")
        seen = {}
        monkeypatch.setattr(connector, "connect", lambda **k: seen.update(k))
        environ = {"SNOWFLAKE_ACCOUNT": "org-conta", "SNOWFLAKE_AUTHENTICATOR": "WORKLOAD_IDENTITY",
                   "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "AZURE", "SNOWFLAKE_WAREHOUSE": "WH"}
        SnowflakeDatabaseConfig.from_env(environ, "DW")
        assert seen["database"] == "DW" and seen["warehouse"] == "WH"
        seen.clear()
        SnowflakeConfig.connect(environ)
        assert "database" not in seen

    def test_bigquery(self, monkeypatch):
        bigquery = pytest.importorskip("google.cloud.bigquery")
        monkeypatch.setattr(bigquery, "Client", lambda **k: k)
        assert BigQueryConfig.from_env({"BIGQUERY_LOCATION": "southamerica-east1"}, "corp-dados") == {
            "project": "corp-dados", "location": "southamerica-east1"}

    @pytest.mark.parametrize("variable, service", [("REDSHIFT_WORKGROUP", "redshift-serverless"), ("REDSHIFT_CLUSTER", "redshift")])
    def test_redshift_asks_a_credential_per_connection(self, variable, service, monkeypatch):
        pytest.importorskip("sqlalchemy_redshift")
        psycopg2 = pytest.importorskip("psycopg2")
        boto3 = pytest.importorskip("boto3")
        asked, opened = [], []
        client = SimpleNamespace(
            get_credentials=lambda **k: asked.append(k) or {"dbUser": "IAMR:job", "dbPassword": "senha-temporaria"},
            get_cluster_credentials_with_iam=lambda **k: asked.append(k) or {"DbUser": "IAMR:job", "DbPassword": "senha-temporaria"})
        monkeypatch.setattr(boto3.session, "Session",
                            lambda region_name: SimpleNamespace(client=lambda name: asked.append(name) or client))

        def connect(*args, **params):
            opened.append(params)
            raise psycopg2.OperationalError("sem rede no teste")

        monkeypatch.setattr(psycopg2, "connect", connect)
        engine = RedshiftConfig.from_env({"REDSHIFT_HOST": "h", variable: "corp", "AWS_REGION": "sa-east-1"}, "dw")
        from sqlalchemy.exc import OperationalError

        with pytest.raises(OperationalError):
            engine.connect()
        assert asked[0] == service and "corp" in asked[1].values() and "dw" in asked[1].values()
        assert opened[0]["user"] == "IAMR:job" and opened[0]["password"] == "senha-temporaria" and opened[0]["port"] == 5439
        assert opened[0]["sslmode"].startswith("verify")

    def test_redshift_password_comes_from_the_vault(self):
        pytest.importorskip("sqlalchemy_redshift")
        environ = {"REDSHIFT_HOST": "h", "REDSHIFT_USER": "job", "REDSHIFT_PORT": "5440"}
        with pytest.raises(ConfigError, match="cofre"):
            RedshiftConfig.from_env(environ, "dw")
        engine = RedshiftConfig.from_env(environ, "dw", DictProvider({"REDSHIFT_PASSWORD": "senha-rs"}))
        assert engine.url.port == 5440 and engine.url.password == "senha-rs" and "senha-rs" not in repr(engine)

    @pytest.mark.parametrize("config, prefix", [(SynapseConfig, "SYNAPSE"), (FabricWarehouseConfig, "FABRIC_WAREHOUSE")])
    def test_managed_identity_is_the_default(self, config, prefix):
        pytest.importorskip("pyodbc")
        engine = config.from_env({f"{prefix}_HOST": "h"}, "dw")
        sent = engine.dialect.create_connect_args(engine.url)[0][0]  # o que vai mesmo para o driver
        assert "Authentication=ActiveDirectoryMsi" in sent and "Trusted_Connection" not in sent and engine.url.username is None
        engine = config.from_env({f"{prefix}_HOST": "h", f"{prefix}_USER": "app",
                                  f"{prefix}_AUTHENTICATION": "ActiveDirectoryServicePrincipal"}, "dw",
                                 DictProvider({f"{prefix}_PASSWORD": "segredo-sp"}))
        assert engine.url.password == "segredo-sp" and "segredo-sp" not in repr(engine)

    @pytest.mark.parametrize("config", [UnityCatalogConfig, SnowflakeDatabaseConfig, BigQueryConfig, RedshiftConfig,
                                        SynapseConfig, FabricWarehouseConfig, GlueConfig])
    def test_local(self, config, tmp_path):
        pytest.importorskip("pyiceberg" if config is GlueConfig else "sqlalchemy")
        client = config.from_local({"LAKE_LOCAL_ROOT": str(tmp_path)}, "corp-dados")
        assert client.name == "corp-dados" if config is GlueConfig else Path(client.url.database) == tmp_path / "_sql" / "corp-dados.db"


@pytest.mark.parametrize("folder, uri", [(PureWindowsPath(r"C:\Meus dados\_iceberg\corp"), "file://C:/Meus dados/_iceberg/corp"),
                                         (PurePosixPath("/dados/_iceberg/corp"), "file:///dados/_iceberg/corp")])
def test_local_iceberg_address_is_read_on_every_system(folder, uri):
    """No Windows, ``file:///C:/...`` fazia toda gravação no catálogo local falhar."""
    assert _warehouse_uri(folder) == uri


def test_the_written_instant_is_utc(tmp_path, request):
    """O freshness lê o instante em UTC, também onde a coluna não guarda fuso."""
    store = make_store("fabric_warehouse", tmp_path, request)
    venda = store.entity(columns=columns())(DIA)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        venda.write_data_by_date(frame(), store.client, MASK)
    part = venda.last_partition(store.client)
    assert part.day == date(2026, 12, 18)
    assert abs((datetime.now(part.written_at.tzinfo) - part.written_at).total_seconds()) < 60
