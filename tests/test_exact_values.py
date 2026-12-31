"""O valor gravado é o que chegou: APPEND, MERGE, Excel, CSV e bancos que comparam texto sem ver a maiúscula."""
from datetime import date, datetime
from decimal import Decimal as PyDecimal
from types import SimpleNamespace

import openpyxl
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
import sqlalchemy as sa
from sqlalchemy.dialects.mysql.pymysql import MySQLDialect_pymysql

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
)
from daedaluspy.lib_template.data.base.tables import CatalogWarning, SQLHandler, TablePart, TableRef, _type_kind
from daedaluspy.lib_template.data.base.warehouses import SnowflakeHandler, SynapseHandler, _kind_of
from daedaluspy.lib_template.tools.frames import to_polars
from daedaluspy.pipeline_template.base import Target, WriteMode

DIA = datetime(2026, 12, 18)
BIG = 123456789012345677  # um float arredonda
REWRITES = [WriteMode.APPEND, WriteMode.MERGE]


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path, "lake")


def _entity(lake, extension="parquet", typed=int, layer=DataLayerOptions.RAW):
    class Pedido(BaseEntity):
        """Pedido."""

        class Columns:
            ID = Column("id", int)
            VALOR = Column("valor", typed)

        def __init__(self, date_reference):
            self.data_layer = layer
            self.path_prefix = self.filename = "pedido"
            self.primary_key = (self.Columns.ID,)
            self.file_handler = HandlerFactory.get_file_handler(extension)
            self.storage_provider = lake
            self.save_by = SaveByDate(date_reference)

    return Pedido


def _write(lake, entity, frame, mode=WriteMode.OVERWRITE_PARTITION):
    Target(entity, client=lake.client(), mode=mode).write(to_polars(frame), DIA.date(), lake.client(), None)


def _rows(lake, entity):
    return sorted(entity(DIA).read_data_by_date(lake.client()).to_dicts(), key=lambda row: row["id"])


@pytest.mark.parametrize("mode", REWRITES)
@pytest.mark.parametrize("arrived", [
    pd.DataFrame({"id": [3, 4], "valor": [5, None]}),  # o pandas entrega a coluna em float
    pl.DataFrame({"id": [3, 4], "valor": pl.Series([5, None], dtype=pl.UInt64)}),
    pl.DataFrame({"id": [3, 4], "valor": [PyDecimal("5.00"), None]}),
], ids=["pandas", "uint64", "decimal"])
def test_rewriting_the_partition_keeps_the_old_rows_exact(lake, mode, arrived):
    entity = _entity(lake)
    _write(lake, entity, pl.DataFrame({"id": [1, 2], "valor": [BIG, BIG + 2]}))
    _write(lake, entity, arrived, mode)
    assert [row["valor"] for row in _rows(lake, entity)] == [BIG, BIG + 2, 5, None]


@pytest.mark.parametrize("mode", REWRITES)
def test_extra_raw_column_keeps_its_value(lake, tmp_path, mode):
    entity = _entity(lake)
    _write(lake, entity, pl.DataFrame({"id": [1], "valor": [1], "nsu": [BIG]}))
    _write(lake, entity, pd.DataFrame({"id": [3, 4], "valor": [5, 6], "nsu": [5, None]}), mode)
    saved = pl.read_parquet(tmp_path / "lake" / entity(DIA).path_by_date(), hive_partitioning=False)
    assert int(saved.filter(pl.col("id") == 1)["nsu"][0]) == BIG


def test_decimal_keeps_its_cents_when_a_float_arrives(lake):
    entity, cents = _entity(lake, typed=Decimal(20, 2)), PyDecimal("123456789012345678.91")
    _write(lake, entity, pl.DataFrame({"id": [1], "valor": [cents]}))
    _write(lake, entity, pd.DataFrame({"id": [2], "valor": [1.5]}), WriteMode.APPEND)
    assert [row["valor"] for row in _rows(lake, entity)] == [cents, PyDecimal("1.50")]


@pytest.mark.parametrize("extra", ["35260114200166000187550010000000071000000074", "01001000", "12345678901234567"])
def test_append_to_a_csv_does_not_touch_the_text_already_there(lake, tmp_path, extra):
    entity = _entity(lake, "csv")
    path = tmp_path / "lake" / entity(DIA).path_by_date()
    path.parent.mkdir(parents=True)
    path.write_text(f"id,valor,codigo\n1,2,{extra}\n", encoding="utf-8")
    _write(lake, entity, pl.DataFrame({"id": [3], "valor": [4]}), WriteMode.APPEND)
    assert f"1,2,{extra}" in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("values", [[BIG, BIG + 2], [BIG, None]])
def test_excel_keeps_a_number_with_more_than_15_digits(lake, values):
    entity = _entity(lake, "xlsx")
    _write(lake, entity, pl.DataFrame({"id": [1, 2], "valor": values}))
    assert [row["valor"] for row in _rows(lake, entity)] == values


def test_excel_keeps_text_that_looks_like_a_formula(lake):
    entity = _entity(lake, "xlsx", typed=str)
    _write(lake, entity, pl.DataFrame({"id": [1], "valor": ["=2+3"]}))
    _write(lake, entity, pl.DataFrame({"id": [2], "valor": ["x"]}), WriteMode.APPEND)
    assert [row["valor"] for row in _rows(lake, entity)] == ["=2+3", "x"]


def test_excel_from_the_source_with_an_empty_boolean(lake, tmp_path):
    entity = _entity(lake, "xlsx", typed=bool)
    path = tmp_path / "lake" / entity(DIA).path_by_date()
    path.parent.mkdir(parents=True)
    book = openpyxl.Workbook()
    for row in (["id", "valor"], [1, True], [2, None]):
        book.active.append(row)
    book.save(path)
    assert [row["valor"] for row in _rows(lake, entity)] == [True, None]


# --- bancos ----------------------------------------------------------------------
def test_merge_does_not_reach_a_key_that_differs_only_in_case(tmp_path):
    """No SQL Server e no MySQL a comparação padrão não vê a maiúscula; aqui, o NOCASE do SQLite."""
    from daedaluspy.lib_template.data.base import SQLStorageProvider
    from tests.table_fixtures import TableStore

    class Colunas:
        ID = Column("id_cliente", str, nullable=False)
        NOTA = Column("nota", str)

    engine = sa.create_engine(f"sqlite:///{(tmp_path / 'dw.db').as_posix()}")
    store = TableStore("sqlite", "sql", lambda: SQLStorageProvider("dw", "vendas"), engine, lambda: b"")
    entity = store.entity("date", columns=Colunas, filename="ci")
    with engine.begin() as session:
        session.exec_driver_sql('create table "vendas.ci" (id_cliente VARCHAR COLLATE NOCASE, nota VARCHAR, '
                                "_date_reference DATE, _written_at DATETIME)")
    today = entity(DIA.date())
    today._write(pl.DataFrame({"id_cliente": ["001A", "001a"], "nota": ["antiga"] * 2}), today.path_by_date(), engine, None)
    today._write(pl.DataFrame({"id_cliente": ["001a"], "nota": ["nova"]}), today.path_by_date(), engine, None, "merge")
    with engine.connect() as session:
        found = session.exec_driver_sql('select id_cliente, nota from "vendas.ci"').fetchall()
    assert sorted(map(tuple, found)) == [("001A", "antiga"), ("001a", "nova")]


def test_row_without_partition_value_is_not_a_partition():
    """Era: a retenção tratava a linha solta como uma parte sem filtro e alcançava a tabela inteira."""
    table = TableRef("dw.vendas.v", None, None, pa.schema([]), (), (), "_date_reference")
    known, loose = TablePart(value=date(2026, 12, 18), rows=2, written_at=None), TablePart(value=None, rows=1, written_at=None)
    with pytest.warns(CatalogWarning, match="sem valor em _date_reference"):
        assert SQLHandler._known_parts(table, [known, loose]) == [known]


def test_mysql_merge_drops_the_staging_table_without_committing():
    log = []

    class Session:
        dialect = MySQLDialect_pymysql()

        def execute(self, statement, *_):
            log.append(" ".join(str(statement.compile(dialect=self.dialect)).split()))

    handler = SQLHandler()
    schema = pa.schema([("id", pa.string()), ("_date_reference", pa.date32())])
    table = TableRef("dw.vendas.v", SimpleNamespace(schema="vendas", table=None), Session(), schema, ("id",), (), "_date_reference")
    staging = sa.Table("staging", sa.MetaData(), sa.Column("id", sa.String(10)), prefixes=["TEMPORARY"])
    handler._staging = lambda *_: staging
    handler._insert = lambda session, target, data: log.append("INSERT")
    data = pa.table({"id": ["a"], "_date_reference": [DIA.date()]}, schema=schema)
    handler._write(Session(), table, data, DIA.date(), "merge", ("id",))
    drops = [line for line in log if "DROP" in line]
    assert drops and all(line.startswith("DROP TEMPORARY TABLE") for line in drops)


@pytest.mark.parametrize("declared, accepted", [(pa.decimal128(38, 0), True), (pa.decimal128(38, 2), False)])
def test_snowflake_integer_column_takes_the_whole_decimal(declared, accepted):
    assert SnowflakeHandler._same_kind(_kind_of("NUMBER", 38, 0), _type_kind(declared)) is accepted


def test_synapse_merge_compares_the_bytes_of_a_text_key():
    schema = pa.schema([("id", pa.string()), ("numero", pa.int64())])
    table = TableRef("dw.vendas.v", None, None, schema, ("id", "numero"), (), None)
    assert "VARBINARY" in SynapseHandler()._same_key(table, "s.id", "v.id", "id")
    assert "VARBINARY" not in SynapseHandler()._same_key(table, "s.numero", "v.numero", "numero")
