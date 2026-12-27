"""
Tabela Delta pelo Spark, com o pacote delta-spark de verdade: gravar pela sessão (como no Fabric, no Synapse e no
Databricks) e ler pelo engine Spark o que o delta-rs gravou, e o contrário.

Só roda com ``DAEDALUS_TEST_DELTA_SPARK`` (ex.: ``io.delta:delta-spark_4.3_2.13:4.5.0``, da versão do pyspark instalado),
e sozinho: o pacote entra quando a JVM sobe, e a de outro teste de Spark já teria subido sem ele.
"""
import os
import sys
import uuid
from datetime import date, datetime
from decimal import Decimal as PyDecimal
from pathlib import Path

import pandas as pd
import pytest

from daedaluspy.lib_template.config.config import UnityCatalogConfig
from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    Column,
    ContractError,
    DataLayerOptions,
    LocalContainer,
    SparkFileSystem,
    StorageClientError,
    StorageNotFound,
    TableSchemaError,
    UnityCatalogStorageProvider,
)
from daedaluspy.lib_template.governance import Category, Personal
from daedaluspy.pipeline_template.base import Source, SparkEngine, Window
from tests.lib_fixtures import FATURAMENTO, MASK
from tests.table_fixtures import TableStore, make_store
from tests.test_table_formats import CPFS, DIA, OUTRO, sales
from tests.warehouse_fixtures import databricks_engine

PACKAGE = os.environ.get("DAEDALUS_TEST_DELTA_SPARK", "")
pytestmark = [
    pytest.mark.skipif(not PACKAGE, reason="defina DAEDALUS_TEST_DELTA_SPARK com a coordenada do delta-spark"),
    pytest.mark.filterwarnings("ignore::FutureWarning"),
]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    os.environ["PYTHONPATH"] = os.pathsep.join([str(Path(__file__).resolve().parent.parent), os.environ.get("PYTHONPATH", "")])
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]").appName("daedaluspy-delta")
        .config("spark.jars.packages", PACKAGE)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "2").config("spark.default.parallelism", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("catalogo")))
        .config("spark.ui.showConsoleProgress", "false").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def lake(tmp_path):
    client = LocalContainer(tmp_path / "lake", "datalake")
    client.base.mkdir(parents=True)
    return client


@pytest.fixture(params=["delta-spark", "unity-spark", "unity-warehouse"])
def store(request, spark, lake, tmp_path):
    """O lake pelo Spark, como ``AzureConfig.from_spark``, e o Unity Catalog pelo Spark e pelo SQL warehouse."""
    if request.param != "delta-spark":
        return unity_store(request.param, spark, tmp_path)
    return delta_store(spark, lake)


def unity_store(name, spark, tmp_path):
    schema = f"vendas_{uuid.uuid4().hex[:8]}"
    client = (UnityCatalogConfig.from_spark(spark, "spark_catalog") if name == "unity-spark"
              else databricks_engine(spark, tmp_path / "volumes", "spark_catalog"))
    folder = Path(spark.conf.get("spark.sql.warehouse.dir").removeprefix("file:")) / f"{schema}.db"
    return TableStore(name, "sql", lambda: UnityCatalogStorageProvider(catalog="spark_catalog", schema=schema), client,
                      lambda: b"".join(p.read_bytes() for p in folder.rglob("*") if p.is_file()), schema)


def delta_store(spark, lake):
    return TableStore("delta-spark", "delta", lambda: AzureStorageProvider(container="datalake"),
                      SparkFileSystem(spark, lake.base_url),
                      lambda: b"".join(p.read_bytes() for p in lake.base.rglob("*") if p.is_file()))


def test_write_modes_and_types(store):
    Venda = store.entity()
    with pytest.raises(StorageNotFound):
        Venda(DIA).read_data_by_date(store.client, MASK)
    Venda(DIA).write_data_by_date(sales((1, 2)), store.client, MASK)
    Venda(OUTRO).write_data_by_date(sales((3,)), store.client, MASK)
    Venda(DIA).write_data_by_date(sales((7, 8)), store.client, MASK)
    merge = sales((8, 9), value="99.00")
    Venda(DIA)._write(merge, Venda(DIA).path_by_date(), store.client, MASK, table_mode="merge")
    with pytest.raises(ContractError):
        Venda(DIA)._write(merge, Venda(DIA).path_by_date(), store.client, MASK, table_mode="append")
    got = Venda(DIA).read_data_by_date(store.client, MASK).sort_values("id_cliente")
    assert list(got.id_cliente) == [7, 8, 9] and list(got.valor) == [PyDecimal("10.50"), *[PyDecimal("99.00")] * 2]
    assert got.iloc[0].hora == datetime(2026, 12, 18, 23, 59, 58, 123456) and got.iloc[0].data_venda == date(2026, 12, 18)
    assert list(Venda(OUTRO).read_data_by_date(store.client, MASK).id_cliente) == [3]
    assert [p.partition for p in Venda(DIA).table_partitions(store.client)] == ["2026-12-18", "2026-12-19"]


def test_datetime_layout_schema_and_purge(store):
    Venda = store.entity("datetime", tier=DataLayerOptions.RAW)
    Venda(DIA).write_data_by_datetime(sales((1,)), store.client, MASK)
    Venda(DIA).write_data_by_datetime(sales((1,)).assign(cpf=CPFS[2]), store.client, MASK)
    Venda(DIA)._purge_table(store.client)
    assert CPFS[0].encode() not in store.raw_bytes()
    novo = store.entity("datetime", tier=DataLayerOptions.RAW, extra=True)
    novo(OUTRO).write_data_by_datetime(sales((2,)).assign(canal="loja"), store.client, MASK)
    assert list(novo(OUTRO).read_data_by_datetime(store.client, MASK).canal) == ["loja"]
    with pytest.raises(TableSchemaError):
        Venda(DIA).write_data_by_datetime(sales((1,)), store.client, MASK)
    novo(DIA)._delete_table_part(novo(DIA).path_by_datetime(), store.client)
    assert len(novo(DIA).table_partitions(store.client)) == 1


def test_spark_and_delta_rs_read_each_other(spark, lake):
    pytest.importorskip("deltalake")
    store = delta_store(spark, lake)
    Venda = TableStore("delta", "delta", store.provider, lake, store.raw_bytes).entity()  # vai para o executor: sem a sessão
    Venda(DIA).write_data_by_date(sales((1, 2)), store.client, MASK)  # Spark grava
    Venda(OUTRO).write_data_by_date(sales((3,)), lake, MASK)  # delta-rs grava na mesma tabela
    assert len(Venda(DIA).read_data_by_date(lake, MASK)) == 2
    source = Source(Venda, client=lake, window=Window.days(2), columns=["id_cliente", "cpf"])
    frame = SparkEngine(spark).read_source(source, date(2026, 12, 19), lake, MASK)
    rows = sorted((r.id_cliente, r.cpf) for r in frame.collect())
    assert [r[0] for r in rows] == [1, 2, 3] and not {r[1] for r in rows} & set(CPFS)


@pytest.mark.parametrize("backend", ["sqlite", "iceberg", "postgres", "mssql"])
def test_spark_engine_reads_databases_and_catalogs(spark, backend, tmp_path, request):
    other = make_store(backend, tmp_path, request)
    Venda = other.entity(tier=DataLayerOptions.RAW)
    Venda(DIA).write_data_by_date(sales((1, 2)), other.client, MASK)
    frame = SparkEngine(spark).read_source(Source(Venda, client=other.client), date(2026, 12, 18), other.client, MASK)
    rows = frame.collect()
    assert sorted(r.id_cliente for r in rows) == [1, 2] and not {r.cpf for r in rows} & set(CPFS)
    assert rows[0].valor == PyDecimal("10.50")


class Descrita:
    ID_CLIENTE = Column("id_cliente", int, nullable=False, description="Código do cliente: 'único' 100% \\ sem repetir")
    CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]), description="CPF do cliente")
    HORA = Column("hora", datetime)


@pytest.mark.parametrize("name", ["unity-spark", "unity-warehouse"])
def test_unity_catalog(spark, name, tmp_path):
    """A tabela nasce no catálogo com as descrições, e o engine Spark a lê sem passar pelo driver."""
    store = unity_store(name, spark, tmp_path)
    Venda = store.entity(columns=Descrita)
    frame = pd.DataFrame({"id_cliente": [1, 2], "cpf": CPFS[:2], "hora": [datetime(2026, 12, 18, 9)] * 2})
    Venda(DIA).write_data_by_date(frame, store.client, MASK)
    table = f"spark_catalog.{store.schema}.venda_cliente"
    notes = {f.name: f.metadata.get("comment") for f in spark.table(table).schema.fields}
    assert notes["id_cliente"] == "Código do cliente: 'único' 100% / sem repetir"
    assert notes["cpf"] == "CPF do cliente [dado pessoal: identifier]" and notes["hora"] is None
    detail = {r.col_name: r.data_type for r in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()}
    assert detail["Comment"] == "Venda por cliente e dia."
    properties = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    shown = properties["delta.dataSkippingStatsColumns"]
    assert "`cpf`" not in shown and "`_date_reference`" in shown
    versions = spark.sql(f"DESCRIBE HISTORY {table}").count()
    Venda(DIA).write_data_by_date(frame, store.client, MASK)
    assert spark.sql(f"DESCRIBE HISTORY {table}").count() == versions + 1  # descrição igual não é regravada
    client = UnityCatalogConfig.from_spark(spark, "spark_catalog")
    Lida = TableStore(name, "sql", store.provider, None, store.raw_bytes, store.schema).entity(columns=Descrita)
    source = Source(Lida, client=client, columns=["id_cliente", "cpf"])  # a máscara vai para o executor: sem a sessão
    read = SparkEngine(spark).read_source(source, date(2026, 12, 18), client, MASK)
    assert "FileScan" in read._jdf.queryExecution().toString()
    assert sorted(r.id_cliente for r in read.collect()) == [1, 2] and not {r.cpf for r in read.collect()} & set(CPFS)
    assert not [p for p in (tmp_path / "volumes").rglob("*") if p.is_file()]  # o arquivo da carga não fica no volume
    client_errado = UnityCatalogConfig.from_spark(spark, "outro")
    with pytest.raises(StorageClientError, match="outro"):
        Venda(DIA).read_data_by_date(client_errado, MASK)
