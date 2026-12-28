"""Leitura pelo Spark: o mesmo arquivo dá o mesmo dado que no Polars, em qualquer fuso de sessão."""
from __future__ import annotations

import io
from datetime import date, datetime, timezone

import polars as pl
import pytest

from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    HandlerFactory,
    LocalContainer,
    SaveByDate,
)
from daedaluspy.lib_template.governance import Category, Personal
from daedaluspy.pipeline_template.base import PolarsEngine, Source, SparkEngine, Window
from daedaluspy.pipeline_template.base.engines import read_source
from tests.lib_fixtures import FATURAMENTO, MASK
from tests.test_cloud_spark import lib, pytestmark  # noqa: F401  (a sessão do Spark e as condições dela)

DIA, OUTRO = datetime(2026, 12, 17), datetime(2026, 12, 18)
CPF, CPF_2 = "529.982.247-25", "111.444.777-35"


class Visita(BaseEntity):
    """Visita por dia, como o sistema de origem manda."""

    class Columns:
        """Colunas"""

        ID = Column("id", int)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
        CIDADE = Column("cidade", str)
        HORA = Column("hora", datetime)
        NOTA = Column("nota", float)
        CANAL = Column("canal", str, default="sem_canal")

    def __init__(self, date_reference: datetime):
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "crm/visita"
        self.filename = "visita"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)


class VisitaParquet(Visita):
    def __init__(self, date_reference: datetime):
        super().__init__(date_reference)
        self.file_handler = HandlerFactory.get_file_handler("parquet")


@pytest.fixture
def lake(tmp_path):
    return LocalContainer(tmp_path / "lake", "datalake")


@pytest.fixture(params=["UTC", "America/Sao_Paulo"])
def session(lib, request):  # noqa: F811
    before = lib.spark.conf.get("spark.sql.session.timeZone")
    lib.spark.conf.set("spark.sql.session.timeZone", request.param)
    yield lib.spark
    lib.spark.conf.set("spark.sql.session.timeZone", before)


def _read(engine, entity, lake):
    source = Source(entity, client=lake, window=Window.days(2))
    frame = engine.to_polars(read_source(engine, source, OUTRO.date(), lake, entity(OUTRO), MASK))
    return frame.sort("id").select(sorted(frame.columns)).to_dicts()


def _both(session, entity, lake):
    polars = _read(PolarsEngine(), entity, lake)
    assert _read(SparkEngine(session), entity, lake) == polars
    return polars


def test_csv_columns_match_by_name_in_every_file(session, lake):
    lake.write_bytes(Visita(DIA).path_by_date(),
                     f"id,cpf,cidade,hora,nota,canal\n1,{CPF},sp,2026-12-17 23:30:00,1.5,web\n".encode())
    lake.write_bytes(Visita(OUTRO).path_by_date(),  # outra ordem, coluna que falta, nulo e campo entre aspas
                     f'canal,cidade,cpf,hora,id\nNA,"rio, centro",{CPF_2},2026-12-18T10:00:00,2.0\n'.encode())
    rows = _both(session, Visita, lake)
    assert [r["cidade"] for r in rows] == ["sp", "rio, centro"] and "111.444" not in str(rows) and "529.982" not in str(rows)
    assert [r["hora"] for r in rows] == [datetime(2026, 12, 17, 23, 30), datetime(2026, 12, 18, 10)]
    assert [r["canal"] for r in rows] == ["web", None] or [r["canal"] for r in rows] == ["web", "sem_canal"]


def test_parquet_new_column_and_zoned_time(session, lake):
    first = pl.DataFrame({"id": [1], "cpf": [CPF], "cidade": ["sp"], "nota": [float("nan")],
                          "hora": [datetime(2026, 12, 17, 0, 0, tzinfo=timezone.utc)]})
    for day, frame in ((DIA, first), (OUTRO, first.with_columns(id=pl.lit(2), canal=pl.lit("web")))):
        buffer = io.BytesIO()
        frame.write_parquet(buffer)
        lake.write_bytes(VisitaParquet(day).path_by_date(), buffer.getvalue())
    rows = _both(session, VisitaParquet, lake)
    assert rows[1]["canal"] == "web" and rows[0]["nota"] is None and rows[0]["hora"] == datetime(2026, 12, 17)


class VisitaExcel(Visita):
    def __init__(self, date_reference: datetime):
        super().__init__(date_reference)
        self.path_prefix = "crm/visita_excel"
        self.file_handler = HandlerFactory.get_file_handler("csv", separator=";", encoding="cp1252")


def test_csv_exported_by_excel_reads_the_same_in_spark(session, lake):
    lake.write_bytes(VisitaExcel(DIA).path_by_date(), "id;cidade\n2;Avaré\n".encode("cp1252"))
    lake.write_bytes(VisitaExcel(OUTRO).path_by_date(),
                     f"id;cpf;cidade;hora;nota;canal\n1;{CPF};São “Zé” €;2026-12-18 10:00:00;1.5;web\n".encode("cp1252"))
    assert [r["cidade"] for r in _both(session, VisitaExcel, lake)] == ["São “Zé” €", "Avaré"]


@pytest.mark.parametrize("line, message", [
    (b"1,x,sp,,1.5,web,sobra\n", "campos a mais"),
    ("1,x,são paulo,,1.5,web\n".encode("latin-1"), "UTF-8"),
    (b"1.5,x,sp,,1.5,web\n", "int"),
    (b"1,x,sp,05/04/2026,1.5,web\n", "date_format"),
])
def test_value_the_contract_refuses_is_refused_by_spark(lib, lake, line, message):  # noqa: F811
    lake.write_bytes(Visita(OUTRO).path_by_date(), b"id,cpf,cidade,hora,nota,canal\n" + line)
    source = Source(Visita, client=lake)
    with pytest.raises(Exception, match=message) as error:
        read_source(SparkEngine(lib.spark), source, OUTRO.date(), lake, Visita(OUTRO), MASK)
    assert "sobra" not in str(error.value) and "paulo" not in str(error.value)


def test_file_without_header_never_shows_the_first_person(lib, lake):  # noqa: F811
    lake.write_bytes(Visita(OUTRO).path_by_date(), f"1,{CPF},Maria\n2,{CPF_2},Bruno\n".encode())
    for engine in (PolarsEngine(), SparkEngine(lib.spark)):
        with pytest.raises(ContractError, match="sem cabeçalho") as error:
            read_source(engine, Source(Visita, client=lake), OUTRO.date(), lake, Visita(OUTRO), MASK)
        assert "Maria" not in str(error.value) and CPF not in str(error.value)


def test_from_polars_keeps_the_hour(session):
    frame = pl.DataFrame({"id": [1], "hora": [datetime(2026, 12, 17, 23, 30)], "dia": [date(2026, 12, 17)]})
    engine = SparkEngine(session)
    sent = engine.from_polars(frame)
    assert sent.selectExpr("hour(hora)").collect()[0][0] == 23
    assert engine.to_polars(sent).to_dicts() == frame.to_dicts()
