"""
Tabela Delta pelo Spark, com o pacote delta-spark de verdade: gravar pela sessão (como no Fabric, no Synapse e no
Databricks) e ler pelo engine Spark o que o delta-rs gravou, e o contrário.

Só roda com ``DAEDALUS_TEST_DELTA_SPARK`` (ex.: ``io.delta:delta-spark_4.3_2.13:4.5.0``, da versão do pyspark instalado),
e sozinho: o pacote entra quando a JVM sobe, e a de outro teste de Spark já teria subido sem ele.
"""
import os
import sys
from datetime import date, datetime
from decimal import Decimal as PyDecimal
from pathlib import Path

import pytest

from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    ContractError,
    DataLayerOptions,
    LocalContainer,
    SparkFileSystem,
    StorageNotFound,
    TableSchemaError,
)
from daedaluspy.pipeline_template.base import Source, SparkEngine, Window
from tests.lib_fixtures import MASK
from tests.table_fixtures import TableStore, make_store
from tests.test_table_formats import CPFS, DIA, OUTRO, sales

PACKAGE = os.environ.get("DAEDALUS_TEST_DELTA_SPARK", "")
pytestmark = [
    pytest.mark.skipif(not PACKAGE, reason="defina DAEDALUS_TEST_DELTA_SPARK com a coordenada do delta-spark"),
    pytest.mark.filterwarnings("ignore::FutureWarning"),
]


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ["PYTHONPATH"] = os.pathsep.join([str(Path(__file__).resolve().parent.parent), os.environ.get("PYTHONPATH", "")])
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]").appName("daedaluspy-delta")
        .config("spark.jars.packages", PACKAGE)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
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


@pytest.fixture
def store(spark, lake):
    """O lake pelo Spark, como ``AzureConfig.from_spark``."""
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


def test_spark_and_delta_rs_read_each_other(spark, store, lake):
    pytest.importorskip("deltalake")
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
