"""O valor gravado é o que chegou: APPEND, MERGE, Excel, CSV e bancos que comparam texto sem ver a maiúscula."""
import time
import warnings
from datetime import date, datetime
from decimal import Decimal as PyDecimal
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    Decimal,
    EntityDeclarationError,
    HandlerFactory,
    LocalStorageProvider,
    MaskedComparison,
    Rule,
    SaveByDate,
    check,
    rules,
)
from daedaluspy.lib_template.data.base.tables import CatalogWarning, SQLHandler, TablePart, TableRef, _type_kind
from daedaluspy.lib_template.data.base.warehouses import (
    FabricWarehouseHandler,
    SnowflakeHandler,
    SynapseHandler,
    _kind_of,
)
from daedaluspy.lib_template.governance import LGPD, Category, Mask, Personal, Purpose, Retention
from daedaluspy.lib_template.tools.frames import to_polars
from daedaluspy.pipeline_template.base import Target, WriteMode
from daedaluspy.pipeline_template.base.config import own_error
from tests.lib_fixtures import MASK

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
    pytest.importorskip("openpyxl")
    entity = _entity(lake, "xlsx")
    _write(lake, entity, pl.DataFrame({"id": [1, 2], "valor": values}))
    assert [row["valor"] for row in _rows(lake, entity)] == values


def test_excel_keeps_text_that_looks_like_a_formula(lake):
    pytest.importorskip("openpyxl")
    entity = _entity(lake, "xlsx", typed=str)
    _write(lake, entity, pl.DataFrame({"id": [1], "valor": ["=2+3"]}))
    _write(lake, entity, pl.DataFrame({"id": [2], "valor": ["x"]}), WriteMode.APPEND)
    assert [row["valor"] for row in _rows(lake, entity)] == ["=2+3", "x"]


def test_excel_from_the_source_with_an_empty_boolean(lake, tmp_path):
    openpyxl = pytest.importorskip("openpyxl")
    entity = _entity(lake, "xlsx", typed=bool)
    path = tmp_path / "lake" / entity(DIA).path_by_date()
    path.parent.mkdir(parents=True)
    book = openpyxl.Workbook()
    for row in (["id", "valor"], [1, True], [2, None]):
        book.active.append(row)
    book.save(path)
    assert [row["valor"] for row in _rows(lake, entity)] == [True, None]


def test_append_to_excel_keeps_a_text_that_looks_empty(lake, tmp_path):
    """Era: ``NA`` e ``None`` da coluna que o contrato não declara sumiam da planilha."""
    openpyxl = pytest.importorskip("openpyxl")
    entity = _entity(lake, "xlsx", typed=str)
    path = tmp_path / "lake" / entity(DIA).path_by_date()
    path.parent.mkdir(parents=True)
    book = openpyxl.Workbook()
    for row in (["id", "valor", "sigla"], [1, "a", "NA"], [2, "None", "None"], [3, None, "BR"]):
        book.active.append(row)
    book.save(path)
    _write(lake, entity, pl.DataFrame({"id": [4], "valor": ["x"]}), WriteMode.APPEND)
    rows = [row[:3] for row in openpyxl.load_workbook(path).active.iter_rows(values_only=True)][1:]
    assert rows == [(1, "a", "NA"), (2, None, "None"), (3, None, "BR"), (4, "x", None)]


@pytest.mark.parametrize("mode", REWRITES)
@pytest.mark.parametrize("extension", ["csv", "xlsx"])
def test_a_handler_that_changes_the_reading_is_used_to_rewrite(lake, tmp_path, mode, extension):
    if extension == "xlsx":
        pytest.importorskip("openpyxl")
    parent = type(HandlerFactory.get_file_handler(extension))

    class Dobro(parent):
        def read_data(self, buffer, dtypes=None):
            return super().read_data(buffer, dtypes).with_columns(valor=pl.lit("lido"))

    entity = _entity(lake, extension, typed=str)
    _write(lake, entity, pl.DataFrame({"id": [1], "valor": ["a"]}))
    plain = entity.__init__

    def init(self, date_reference):
        plain(self, date_reference)
        self.file_handler = Dobro()

    entity.__init__ = init
    _write(lake, entity, pl.DataFrame({"id": [2], "valor": ["b"]}), mode)
    entity.__init__ = plain
    assert [row["valor"] for row in _rows(lake, entity)] == ["lido", "b"]


# --- coluna pessoal ---------------------------------------------------------------
@pytest.mark.parametrize("typed, values, extra", [
    (date, ["18/12/2026", "19/12/2026"], {"date_format": "%d/%m/%Y"}), (int, ["1", "2"], {}), (Decimal(10, 2), [1.5, None], {"default": 0}),
    (str, ["52998224725", "11144477735"], {"rules": [rules.cpf()]}), (datetime, ["2026-01-01T10:00:00Z", "2026-01-02T10:00:00Z"], {}),
])
@pytest.mark.parametrize("mode", REWRITES)
def test_personal_column_of_any_type_joins_the_masked_file(lake, mode, typed, values, extra):
    """Era: ``ContractError`` sempre, porque o token do arquivo não converte para data nem número."""
    def personal(name):
        class Pessoa(BaseEntity):
            """Pessoa."""

            class Columns:
                ID = Column("id", int)
                VALOR = Column("valor", typed, personal=Personal(Category.IDENTIFIER, purposes=[
                    Purpose("Emitir nota fiscal ao cliente", legal_basis=LGPD.CONTRATO)]), **extra)

            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.CLEAR
                self.path_prefix = self.filename = name
                self.primary_key = (self.Columns.ID,)
                self.file_handler = HandlerFactory.get_file_handler("parquet")
                self.storage_provider = lake
                self.save_by = SaveByDate(date_reference)

        return Pessoa

    def write(entity, frame, how=WriteMode.OVERWRITE_PARTITION):
        Target(entity, client=lake.client(), mode=how).write(frame, DIA.date(), lake.client(), MASK)

    def read(entity):
        return entity(DIA).read_data_by_date(lake.client(), MASK).sort("id").rows()

    whole, steps = personal("inteira"), personal("em_partes")
    write(whole, pl.DataFrame({"id": [1, 2], "valor": values}))
    write(steps, pl.DataFrame({"id": [1], "valor": values[:1]}))
    write(steps, pl.DataFrame({"id": [2], "valor": pl.Series(values).slice(1)}), mode)
    assert read(steps) == read(whole) and all(token.startswith("h1:") for _, token in read(steps))
    if typed is str:
        with pytest.raises(ContractError, match="cpf"):
            write(steps, pl.DataFrame({"id": [3], "valor": ["123"]}), mode)


def _checked(lake, typed, rule, mask=None, column_rules=(), extra=None):
    class Cliente(BaseEntity):
        """Cliente."""

        class Columns:
            ID = Column("id", int)
            NOME = Column("nome", typed, personal=Personal(Category.IDENTIFIER, purposes=[
                Purpose("Emitir nota fiscal ao cliente", legal_basis=LGPD.CONTRATO)], mask=mask), rules=column_rules)
            OBS = Column("obs", str)

        def __init__(self, date_reference):
            self.data_layer = DataLayerOptions.CLEAR
            self.path_prefix = self.filename = "cliente"
            self.primary_key = (self.Columns.ID,)
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.storage_provider = lake
            self.save_by = SaveByDate(date_reference)

        regra = rule

    for attribute, column in (extra or {}).items():
        setattr(Cliente.Columns, attribute, column)

    def write(frame, mode=WriteMode.OVERWRITE_PARTITION):
        Target(Cliente, client=lake.client(), mode=mode).write(frame, DIA.date(), lake.client(), MASK)

    return write, lambda: Cliente(DIA).read_data_by_date(lake.client(), MASK).sort("id")


@pytest.mark.parametrize("mode", REWRITES)
@pytest.mark.parametrize("options", [{}, {"each_row": True}, {"engine": "pandas"}], ids=["alvo", "linha", "pandas"])
def test_check_sees_the_open_value_of_the_new_rows(lake, mode, options):
    """Era: a regra recebia o token no lugar do nome, e a linha que ela recusa era gravada sem aviso."""
    def sem_teste(self, df):
        """Nome de teste não entra."""
        if "engine" in options:
            return df[df["nome"].str.contains("TESTE")]
        return df.filter(pl.col("nome").str.contains("TESTE"))

    write, read = _checked(lake, str, check(**options)(sem_teste))
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"]}))
    with pytest.raises(ContractError, match="Nome de teste não entra") as failure:
        write(pl.DataFrame({"id": [2], "nome": ["Cliente TESTE"], "obs": ["b"]}), mode)
    assert "Cliente TESTE" not in str(failure.value)
    assert read()["id"].to_list() == [1]
    write(pl.DataFrame({"id": [3], "nome": ["Bia"]}), mode)  # a coluna opcional que não veio entra nula
    assert read()["obs"].to_list() == ["a", None]
    assert all(token.startswith("h1:") for token in read()["nome"])


@pytest.mark.parametrize("mode", REWRITES)
@pytest.mark.parametrize("engine", ["polars", "pandas"])
def test_check_that_compares_rows_finds_the_same_person_in_two_runs(lake, mode, engine):
    """Era: o nome aberto da linha nova nunca era igual ao token da antiga, e o repetido era gravado sem aviso."""
    def sem_repetir(self, df):
        """Pessoa repetida."""
        return df[df["nome"].duplicated(keep=False)] if engine == "pandas" else df.filter(pl.col("nome").is_duplicated())

    write, read = _checked(lake, str, check(engine=engine)(sem_repetir))
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"]}))
    with pytest.raises(ContractError, match="Pessoa repetida"):
        write(pl.DataFrame({"id": [2], "nome": ["Ana"], "obs": ["b"]}), mode)
    write(pl.DataFrame({"id": [3], "nome": ["Bia"], "obs": ["b"]}), mode)
    write(pl.DataFrame({"id": [3], "nome": ["Bia"], "obs": ["c"]}), WriteMode.MERGE)  # a mesma linha trocada não se repete
    assert read()["id"].to_list() == [1, 3]


@pytest.mark.parametrize("mode", REWRITES)
def test_check_on_a_personal_date_runs_by_row_or_is_refused(lake, mode):
    def no_passado(self, df):
        """Nascimento no futuro."""
        return df.filter(pl.col("nome") > date(2026, 12, 18))

    first, future = [pl.DataFrame({"id": [n], "nome": [date(year, 1, 1)], "obs": ["a"]}) for n, year in ((1, 1990), (2, 2030))]
    write, read = _checked(lake, date, check(each_row=True)(no_passado))
    write(first)
    with pytest.raises(ContractError, match="Nascimento no futuro"):
        write(future, mode)
    write, read = _checked(lake, date, check()(no_passado))
    write(first)
    with pytest.raises(TypeError, match=r"não recebe nome.*each_row=True") as failure:
        write(future, mode)
    assert own_error(failure.value)  # a orientação chega à tela e ao controle do arquivo a arquivo
    assert read()["id"].to_list() == [1]


@pytest.mark.parametrize("mode", REWRITES)
def test_check_on_the_whole_target_still_sees_the_old_rows(lake, mode):
    def ate_duas(self, df):
        """Passou de duas linhas."""
        return df if len(df) > 2 else df.clear()

    write, read = _checked(lake, date, check()(ate_duas))
    rows = [pl.DataFrame({"id": [n], "nome": [date(1990, 1, n)], "obs": ["a"]}) for n in (1, 2, 3)]
    write(rows[0])
    write(rows[1], mode)
    with pytest.raises(ContractError, match="Passou de duas linhas"):
        write(rows[2], mode)
    assert len(read()) == 2


# --- bancos ----------------------------------------------------------------------
def test_merge_does_not_reach_a_key_that_differs_only_in_case(tmp_path):
    """No SQL Server e no MySQL a comparação padrão não vê a maiúscula; aqui, o NOCASE do SQLite."""
    sa = pytest.importorskip("sqlalchemy")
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
    engine.dispose()
    assert sorted(map(tuple, found)) == [("001A", "antiga"), ("001a", "nova")]


def test_row_without_partition_value_is_not_a_partition():
    """Era: a retenção tratava a linha solta como uma parte sem filtro e alcançava a tabela inteira."""
    table = TableRef("dw.vendas.v", None, None, pa.schema([]), (), (), "_date_reference")
    known, loose = TablePart(value=date(2026, 12, 18), rows=2, written_at=None), TablePart(value=None, rows=1, written_at=None)
    with pytest.warns(CatalogWarning, match="sem valor em _date_reference"):
        assert SQLHandler._known_parts(table, [known, loose]) == [known]


@pytest.mark.parametrize("kind", ["sqlite", "delta"])
def test_subject_in_a_row_without_partition_value_is_never_not_found(tmp_path, kind):
    """Era: a linha solta ficava fora da busca, e a resposta ao titular saía "não encontrado"."""
    from daedaluspy.governance.cloud_audit import CloudAudit
    from daedaluspy.governance.retention import IMPOSSIBLE, RetentionFailed, run_retention
    from daedaluspy.governance.subject import find_subject
    from daedaluspy.lib_template.data.base import AzureStorageProvider, LocalStorageProvider, SQLStorageProvider
    from tests.table_fixtures import FATURAMENTO, TableStore
    from tests.test_table_formats import TEMPLATE_LIB

    holder = "52998224725"

    class Clientes:
        ID = Column("id_cliente", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))

    if kind == "sqlite":
        sa = pytest.importorskip("sqlalchemy")
        client = sa.create_engine(f"sqlite:///{(tmp_path / 'dw.db').as_posix()}")
        store = TableStore("sqlite", "sql", lambda: SQLStorageProvider("dw", "vendas"), client, lambda: b"")
    else:
        deltalake = pytest.importorskip("deltalake")
        lake = LocalStorageProvider(str(tmp_path / "lake"), "datalake")
        client = lake.client()
        store = TableStore("delta", "delta", lambda: AzureStorageProvider(container="datalake"), client, lambda: b"")
    entity = store.entity("date", columns=Clientes, filename="v", tier=DataLayerOptions.RAW)
    entity.subject_key = Clientes.CPF
    entity(DIA.date()).write_data_by_date(pl.DataFrame({"id_cliente": [1], "cpf": ["11144477735"]}), client, MASK)
    clean = find_subject(holder, [entity], lambda e: client, MASK, TEMPLATE_LIB)
    assert clean.complete and not clean.found
    if kind == "sqlite":
        with client.begin() as session:
            session.exec_driver_sql(f"insert into \"vendas.v\" (id_cliente, cpf) values (2, '{holder}')")
    else:
        folder = next((tmp_path / "lake").rglob("_delta_log")).parent
        table = deltalake.DeltaTable(str(folder))
        row = {"id_cliente": [2], "cpf": [holder]}
        deltalake.write_deltalake(table, pa.table({
            f.name: pa.array(row.get(f.name, [None]), f.type) for f in pa.schema(table.schema().to_arrow())}), mode="append")
    with pytest.warns(CatalogWarning, match="1 linha sem valor em _date_reference"):
        report = find_subject(holder, [entity], lambda e: client, MASK, TEMPLATE_LIB)
    with pytest.warns(CatalogWarning, match="sem valor"):  # a auditoria também não leu a linha: nunca "conforme"
        audit = CloudAudit([("corp", entity(DIA.date()))], lambda e: client, DIA.date()).run()
    entity.retention = Retention(years=5)
    with pytest.warns(CatalogWarning, match="sem valor"):
        late = run_retention([entity], client, DIA.date(), TEMPLATE_LIB, apply=False)
    with pytest.warns(CatalogWarning, match="sem valor"), pytest.raises(RetentionFailed, match="sem valor em _date_reference"):
        run_retention([entity], client, DIA.date(), TEMPLATE_LIB, apply=True)  # nunca "feito" sem ver a linha
    if kind == "sqlite":
        client.dispose()
    assert [i.action for i in late.items if i.fix] == [IMPOSSIBLE]
    assert [v.status for v in audit.verdicts] == ["não verificado"] and "LAKE-14" in {f.code for f in audit.findings}
    assert not report.complete
    assert "sem valor na coluna de partição" in report.incomplete[0][1]


def test_loose_row_does_not_keep_expired_data_in_the_table_history(tmp_path):
    """A retenção falha por causa da linha sem partição, mas o que ela apagou não fica nos arquivos antigos da tabela."""
    import pyarrow.parquet as pq

    from daedaluspy.governance.retention import RetentionFailed, run_retention
    from daedaluspy.lib_template.data.base import AzureStorageProvider, LocalStorageProvider
    from tests.table_fixtures import FATURAMENTO, TableStore
    from tests.test_table_formats import TEMPLATE_LIB

    deltalake = pytest.importorskip("deltalake")

    class Clientes:
        ID = Column("id_cliente", int, nullable=False)
        NOME = Column("nome", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))

    client = LocalStorageProvider(str(tmp_path / "lake"), "datalake").client()
    store = TableStore("delta", "delta", lambda: AzureStorageProvider(container="datalake"), client, lambda: b"")
    entity = store.entity("date", columns=Clientes, filename="v", tier=DataLayerOptions.RAW)
    entity.retention = Retention(years=5)
    for day, name in ((date(2015, 1, 1), "Vencida"), (DIA.date(), "Atual")):
        entity(day).write_data_by_date(pl.DataFrame({"id_cliente": [day.year], "nome": [name]}), client, MASK)
    table = deltalake.DeltaTable(str(next((tmp_path / "lake").rglob("_delta_log")).parent))
    row = {"id_cliente": [3], "nome": ["Solta"]}
    deltalake.write_deltalake(table, pa.table({
        f.name: pa.array(row.get(f.name, [None]), f.type) for f in pa.schema(table.schema().to_arrow())}), mode="append")
    with pytest.warns(CatalogWarning, match="sem valor"), pytest.raises(RetentionFailed, match="sem valor em _date_reference"):
        run_retention([entity], client, DIA.date(), TEMPLATE_LIB, apply=True)
    saved = set()
    for path in (tmp_path / "lake").rglob("*.parquet"):
        with pq.ParquetFile(path) as source:
            saved |= set(source.read().to_pydict().get("nome", []))
    assert saved == {"Atual", "Solta"}


def test_mysql_merge_drops_the_staging_table_without_committing():
    sa = pytest.importorskip("sqlalchemy")
    from sqlalchemy.dialects.mysql.pymysql import MySQLDialect_pymysql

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


@pytest.mark.parametrize("handler, expected", [
    (SynapseHandler, "CAST({} AS NVARCHAR(4000)) COLLATE Latin1_General_100_BIN2"),
    (FabricWarehouseHandler, "{} COLLATE Latin1_General_100_BIN2_UTF8"),
])
def test_text_key_is_compared_exactly_in_a_varchar_or_nvarchar_column(handler, expected):
    """Era pelos bytes: ``001A`` em VARCHAR e em NVARCHAR nunca são iguais, e o MERGE duplicava a linha."""
    schema = pa.schema([("id", pa.string()), ("numero", pa.int64())])
    table = TableRef("dw.vendas.v", None, None, schema, ("id", "numero"), (), None)
    same = handler()._same_key(table, "s.id", "v.id", "id")
    assert same == f"s.id = v.id AND {expected.format('s.id')} = {expected.format('v.id')}" and "VARBINARY" not in same
    assert handler()._same_key(table, "s.numero", "v.numero", "numero") == "s.numero = v.numero"


@pytest.mark.parametrize("dialect, expected", [
    ("mssql+pymssql", "(CAST(v.id AS NVARCHAR(max)) COLLATE Latin1_General_100_BIN2) = "
                      "(CAST(s.id AS NVARCHAR(max)) COLLATE Latin1_General_100_BIN2)"),
    ("mysql+pymysql", "CAST(convert(v.id USING utf8mb4) AS BINARY) = CAST(convert(s.id USING utf8mb4) AS BINARY)"),
])
def test_sql_merge_converts_both_sides_of_a_text_key(dialect, expected):
    sa = pytest.importorskip("sqlalchemy")
    from sqlalchemy.engine.url import make_url

    dialect = make_url(f"{dialect}://").get_dialect()()
    saved = sa.table("v", sa.column("id", sa.String(20)))
    arrived = sa.table("s", sa.column("id", sa.Unicode()))
    dialect.deprecate_large_types = True
    found = SQLHandler._same_value(SimpleNamespace(dialect=dialect), saved.c.id, arrived.c.id)
    assert str(found[1].compile(dialect=dialect)) == expected


@pytest.mark.parametrize("engine", ["polars", "pandas"])
def test_format_check_passes_when_the_day_is_written_again(lake, engine):
    """Era: refazer o dia com MERGE acusava o dado, porque a regra de formato rodava também no token."""
    def curto(self, df):
        """Nome longo demais."""
        return df[df["nome"].str.len() > 20] if engine == "pandas" else df.filter(pl.col("nome").str.len_chars() > 20)

    write, read = _checked(lake, str, check(engine=engine)(curto))
    rows = pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"]})
    write(rows)
    write(rows, WriteMode.MERGE)
    assert read().height == 1
    with pytest.raises(ContractError, match=r"mascarada.*each_row=True"):  # aqui sobra linha em token: a mensagem diz o que fazer
        write(pl.DataFrame({"id": [2], "nome": ["Bia"], "obs": ["b"]}), WriteMode.MERGE)


@pytest.mark.parametrize("old", [None, "Ana"], ids=["antiga nula", "antiga fora do filtro"])
def test_format_check_does_not_judge_the_token_of_a_new_row(lake, old):
    def longo(self, df):
        """Nome longo demais."""
        return df.filter((pl.col("obs") == "nova") & (pl.col("nome").str.len_chars() > 20))

    write, read = _checked(lake, str, check()(longo))
    write(pl.DataFrame({"id": [1], "nome": [old], "obs": ["antiga"]}, schema_overrides={"nome": pl.String}))
    write(pl.DataFrame({"id": [2], "nome": ["Bia"], "obs": ["nova"]}), WriteMode.APPEND)
    assert read()["id"].to_list() == [1, 2]


@pytest.mark.parametrize("mode", REWRITES)
@pytest.mark.parametrize("engine", ["polars", "pandas"])
@pytest.mark.parametrize("names", [["Ana", "Ana ", "Bia"], ["Ana", "Ana "], ["Carla", "Bia "]], ids=["com antiga", "no lote", "uma"])
def test_one_person_written_in_two_ways_does_not_hide_a_repeated_one(lake, mode, engine, names):
    """O token iguala ``Ana`` e ``Ana ``: o par novo não pode desligar a comparação com as linhas já gravadas."""
    def sem_repetir(self, df):
        """Pessoa repetida."""
        return df[df["nome"].duplicated(keep=False)] if engine == "pandas" else df.filter(pl.col("nome").is_duplicated())

    write, read = _checked(lake, str, check(engine=engine)(sem_repetir))
    write(pl.DataFrame({"id": [1], "nome": ["Bia"], "obs": ["a"]}))
    with pytest.raises(ContractError, match="Pessoa repetida"):
        write(pl.DataFrame({"id": range(2, 2 + len(names)), "nome": names, "obs": ["b"] * len(names)}), mode)
    assert read()["id"].to_list() == [1]


@pytest.mark.parametrize("mode", REWRITES)
@pytest.mark.parametrize("engine", ["polars", "pandas"])
@pytest.mark.parametrize("old, new", [(("Ana", "Bia"), ("Davi", "Ana")), (("Davi", "Ana"), ("Ana", "Bia"))], ids=["vende", "compra"])
def test_check_that_crosses_two_personal_columns_sees_both_runs(lake, mode, engine, old, new):
    def dois_papeis(self, df):
        """Comprador que também é vendedor."""
        if engine == "pandas":
            return df[df["nome"].isin(df["vendedor"])]
        return df.filter(pl.col("nome").is_in(df["vendedor"].to_list()))

    purposes = [Purpose("Emitir nota fiscal ao cliente", legal_basis=LGPD.CONTRATO)]
    write, read = _checked(lake, str, check(engine=engine)(dois_papeis), extra={
        "VENDEDOR": Column("vendedor", str, personal=Personal(Category.IDENTIFIER, purposes=purposes))})

    def row(number, pair):
        return pl.DataFrame({"id": [number], "nome": [pair[0]], "obs": ["a"], "vendedor": [pair[1]]})

    write(row(1, old))
    with pytest.raises(ContractError, match="também é vendedor"):
        write(row(2, new), mode)
    write(row(3, ("Ester", "Bia" if old[1] == "Bia" else "Ana")), mode)
    assert read()["id"].to_list() == [1, 3]


@pytest.mark.parametrize("mask", [Mask.PARTIAL, Mask.REDACT])
def test_rule_that_looks_for_different_names_accepts_the_same_weak_mask(lake, mask):
    """Nem igual nem diferente: o texto da máscara fraca não pode virar "outra pessoa" na regra que procura conflito."""
    def outro_nome(self, df):
        """O mesmo CPF com nomes diferentes."""
        return df.filter((pl.col("nome").n_unique().over("cpf") > 1) & pl.col("cpf").is_not_null())

    purposes = [Purpose("Emitir nota fiscal ao cliente", legal_basis=LGPD.CONTRATO)]
    write, read = _checked(lake, str, check()(outro_nome), mask, extra={
        "CPF": Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=purposes))})
    ana, bia = "52998224725", "11144477735"
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"], "cpf": [ana]}))
    for number, name, cpf in ((2, "Ana", ana), (3, "Bia", bia)):
        with pytest.warns(MaskedComparison, match="não diz"):
            write(pl.DataFrame({"id": [number], "nome": [name], "obs": ["b"], "cpf": [cpf]}), WriteMode.APPEND)
    assert read()["id"].to_list() == [1, 2, 3]
    with pytest.raises(ContractError, match="nomes diferentes"):  # no mesmo lote, os nomes estão abertos
        write(pl.DataFrame({"id": [4, 5], "nome": ["Davi", "Ester"], "obs": ["c"] * 2, "cpf": ["39053344705"] * 2}), WriteMode.APPEND)


def test_format_check_accepts_a_person_with_many_rows(lake):
    def com_letras(self, df):
        """Nome com número."""
        return df.filter((pl.col("obs") == "nova") & pl.col("nome").str.contains("[0-9]"))

    write, read = _checked(lake, str, check()(com_letras))
    write(pl.DataFrame({"id": [1, 2], "nome": ["Ana", "Ana"], "obs": ["antiga"] * 2}))
    write(pl.DataFrame({"id": [3, 4], "nome": ["Ana", "Ana"], "obs": ["nova"] * 2}), WriteMode.APPEND)
    assert read()["id"].to_list() == [1, 2, 3, 4]


@pytest.mark.parametrize("mask", [Mask.PARTIAL, Mask.REDACT])
def test_people_with_the_same_weak_mask_are_not_taken_for_one(lake, mask):
    """``***`` é igual para todos: a lib avisa que não sabe, e não recusa outra pessoa nem trava a carga seguinte."""
    def sem_repetir(self, df):
        """Pessoa repetida."""
        return df.filter(pl.col("nome").is_duplicated())

    write, read = _checked(lake, str, check()(sem_repetir), mask)
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"]}))
    for number, name in ((2, "Ari"), (3, "Ada")):
        with pytest.warns(MaskedComparison, match="Mask.HMAC"):
            write(pl.DataFrame({"id": [number], "nome": [name], "obs": ["b"]}), WriteMode.APPEND)
    assert read()["id"].to_list() == [1, 2, 3]
    with pytest.raises(ContractError, match="Pessoa repetida"):  # no mesmo lote, o valor está aberto
        write(pl.DataFrame({"id": [4, 5], "nome": ["Bia", "Bia"], "obs": ["c", "c"]}), WriteMode.APPEND)


@pytest.mark.parametrize("bad", ["TESTE", "Io"])
def test_two_rules_with_the_same_name_both_count(lake, bad):
    same = (Rule("f", "proprio", lambda s: s.str.contains("TESTE")), Rule("f", "proprio", lambda s: s.str.len_chars() < 3))
    write, _ = _checked(lake, str, None, column_rules=same)
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"]}))
    for mode in (WriteMode.OVERWRITE_PARTITION, WriteMode.APPEND):
        with pytest.raises(ContractError, match="f falhou"):
            write(pl.DataFrame({"id": [2], "nome": [bad], "obs": ["b"]}), mode)


def test_check_that_mixes_format_and_repetition_never_stays_silent(lake):
    def mistura(self, df):
        """Repetido ou longo."""
        return df.filter((pl.col("obs") == "nova") & (pl.col("nome").is_duplicated() | (pl.col("nome").str.len_chars() > 40)))

    write, _ = _checked(lake, str, check()(mistura))
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["antiga"]}))
    with pytest.warns(MaskedComparison, match="separe em dois @check"):
        write(pl.DataFrame({"id": [2], "nome": ["Ana"], "obs": ["nova"]}), WriteMode.APPEND)


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
def test_check_sees_the_repeated_person_next_to_another_group(lake, mode):
    """Um titular por pessoa: separar os tokens do grupo correto não pode esconder o titular repetido."""
    def titular(self, df):
        """Um titular por pessoa."""
        return df.filter((pl.col("obs") == "T").sum().over("nome") != 1)

    write, read = _checked(lake, str, check()(titular))
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["T"]}))
    with pytest.raises(ContractError, match="titular"):
        write(pl.DataFrame({"id": [2, 3, 4, 5], "nome": ["Ana", "Bia", "Bia", "Bia"], "obs": ["T", "T", "D", "D"]}), mode)
    write(pl.DataFrame({"id": [3, 4, 5], "nome": ["Bia"] * 3, "obs": ["T", "D", "D"]}), mode)
    assert len(read()) == 4


def test_check_by_group_accepts_valid_rows_after_masked_groups(lake):
    """Com ``REDACT`` as pessoas gravadas ficam iguais: a regra por pessoa não pode recusar o lote por causa delas."""
    def titular(self, df):
        """Um titular por pessoa."""
        return df.filter((pl.col("obs") == "T").sum().over("nome") != 1)

    write, read = _checked(lake, str, check()(titular), mask=Mask.REDACT)
    write(pl.DataFrame({"id": [1, 2, 3], "nome": ["Ana", "Ana", "Bia"], "obs": ["T", "D", "T"]}))
    with pytest.warns(MaskedComparison):
        write(pl.DataFrame({"id": [4, 5], "nome": ["Davi", "Davi"], "obs": ["T", "D"]}), WriteMode.APPEND)
    assert len(read()) == 5
    with pytest.raises(ContractError, match="titular"):
        write(pl.DataFrame({"id": [6, 7], "nome": ["Eva", "Eva"], "obs": ["T", "T"]}), WriteMode.APPEND)


_GROUP = pl.col("nome")
_SHAPES = {
    "linhas": lambda df: df.filter(_GROUP.is_duplicated()),
    "lista": lambda df: df.group_by("obs").agg(_GROUP).filter(pl.col("nome").list.n_unique() < pl.col("nome").list.len()),
    "lista_por_pessoa": lambda df: df.group_by("nome").agg("id").filter(pl.col("id").list.len() > 1),
    "estrutura": lambda df: df.filter(_GROUP.is_duplicated()).select(pl.struct("id", "nome").alias("nome")),
    "objeto": lambda df: df.filter(_GROUP.is_duplicated()).select(pl.Series("nome", [object()] * int(df["nome"].is_duplicated().sum()),
                                                                          dtype=pl.Object)),
    "resumo": lambda df: df.group_by("nome").len("n").filter(pl.col("n") > 1).select("n"),
    "renomeada": lambda df: df.filter(_GROUP.is_duplicated()).select(pl.col("nome").alias("obs")),
    "numero_no_nome": lambda df: df.group_by("nome").len("n").filter(pl.col("n") > 1).select(pl.col("n").alias("nome")),
    "expressao": lambda df: _GROUP.is_duplicated(),
}


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
@pytest.mark.parametrize("mask", [None, Mask.REDACT])
@pytest.mark.parametrize("shape", list(_SHAPES))
def test_check_may_answer_in_any_shape(lake, shape, mask, mode):
    """Linhas, lista, estrutura, objeto ou resumo: a pessoa repetida entre cargas é recusada, e a outra pessoa entra."""
    def regra(self, df):
        """Pessoa repetida."""
        return _SHAPES[shape](df)

    write, read = _checked(lake, str, check()(regra), mask=mask)
    write(pl.DataFrame({"id": [1], "nome": ["Ana"], "obs": ["a"]}))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", MaskedComparison)
        write(pl.DataFrame({"id": [2], "nome": ["Bia"], "obs": ["a"]}), mode)
        again = pl.DataFrame({"id": [3], "nome": ["Ana"], "obs": ["a"]})
        if mask is None:
            with pytest.raises(ContractError, match="Pessoa repetida"):
                write(again, mode)
        else:
            write(again, mode)
    assert len(read()) == (2 if mask is None else 3)


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
@pytest.mark.parametrize("mask", [Mask.REDACT, Mask.PARTIAL])
def test_check_with_two_kinds_of_mask_never_stays_silent(lake, mask, mode):
    """CPF em ``HMAC`` e nome em máscara fraca: a regra que usa os dois não tem como ver o nome trocado nem cruzar as colunas."""
    def nomes(self, df):
        """CPF com dois nomes."""
        return df.group_by("cpf").agg(pl.col("nome").n_unique().alias("n")).filter(pl.col("n") > 1)

    def cruzada(self, df):
        """O nome é o CPF de outra linha."""
        return df.filter(pl.col("cpf").is_in(df["nome"].to_list()))

    personal = Personal(Category.IDENTIFIER, purposes=[Purpose("Emitir nota fiscal ao cliente", legal_basis=LGPD.CONTRATO)])
    extra = {"CPF": Column("cpf", str, personal=personal)}
    write, _ = _checked(lake, str, check()(nomes), mask=mask, extra=extra)
    write(pl.DataFrame({"id": [1], "nome": ["Ana Lima"], "obs": ["a"], "cpf": ["111"]}))
    with pytest.warns(MaskedComparison):
        write(pl.DataFrame({"id": [2, 3], "nome": ["Ana Luz"] * 2, "obs": ["n"] * 2, "cpf": ["111"] * 2}), mode)

    write, _ = _checked(lake, str, check()(cruzada), mask=mask, extra=extra)
    write(pl.DataFrame({"id": [1], "nome": ["222"], "obs": ["a"], "cpf": ["111"]}))
    with pytest.warns(MaskedComparison):
        write(pl.DataFrame({"id": [2], "nome": ["333"], "obs": ["n"], "cpf": ["222"]}), mode)


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
@pytest.mark.parametrize("mask", [Mask.REDACT, Mask.PARTIAL])
def test_check_that_neither_form_of_the_mask_can_answer_keeps_the_doubt(lake, monkeypatch, mask, mode):
    """Juntas, as quatro linhas são uma pessoa; separadas, são quatro. A regra acusa as mesmas nos dois, e o dado é válido."""
    def duas(self, df):
        """Cada pessoa tem duas linhas."""
        return df.filter(pl.len().over("nome") != 2)

    write, read = _checked(lake, str, check()(duas), mask=mask)
    write(pl.DataFrame({"id": [1, 2, 3, 4], "nome": ["Ana", "Ana", "Bia", "Bia"], "obs": ["a"] * 4}))
    checked, original = [], BaseEntity._open_checks
    monkeypatch.setattr(BaseEntity, "_open_checks", lambda self, *args: checked.append(original(self, *args)) or checked[-1])
    with pytest.warns(MaskedComparison):
        write(pl.DataFrame({"id": [5, 6], "nome": ["Eva", "Eva"], "obs": ["n", "n"]}), mode)
    assert len(read()) == 6
    assert (checked[-1]["regra"].failed_rows, checked[-1]["regra"].severity) == (4, "warn")
    with pytest.raises(ContractError, match="duas linhas"):
        write(pl.DataFrame({"id": [7], "nome": ["Davi"], "obs": ["n"]}), mode)


@pytest.mark.parametrize("mask", [Mask.REDACT, Mask.PARTIAL])
@pytest.mark.parametrize("severity", ["warn", "error"])
def test_check_on_a_common_column_still_counts_the_saved_rows(lake, monkeypatch, recwarn, mask, severity):
    """A máscara igual nas linhas gravadas não pode esconder a falha de uma regra que nem usa a coluna pessoal."""
    ruim = {"ligada": False}

    def obs(self, df):
        """Obs ruim."""
        return df.filter(pl.col("obs") == "ruim") if ruim["ligada"] else df.clear()

    write, read = _checked(lake, str, check(severity=severity)(obs), mask=mask)
    write(pl.DataFrame({"id": [1, 2], "nome": ["Ana Lima", "Ana Lins"], "obs": ["ruim", "boa"]}))
    ruim["ligada"] = True
    new = pl.DataFrame({"id": [3], "nome": ["Bia"], "obs": ["boa"]})
    if severity == "error":
        with pytest.raises(ContractError, match="Obs ruim"):
            write(new, WriteMode.APPEND)
        return
    checked, original = [], BaseEntity._open_checks
    monkeypatch.setattr(BaseEntity, "_open_checks", lambda self, *args: checked.append(original(self, *args)) or checked[-1])
    write(new, WriteMode.APPEND)
    assert checked[-1]["regra"].failed_rows == 1
    assert not [w for w in recwarn if issubclass(w.category, MaskedComparison)]
    assert len(read()) == 3


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
def test_check_that_compares_two_redacted_columns_warns(lake, mode):
    """Duas colunas que a máscara iguala escondem uma à outra: a regra passa, e quem lê precisa saber que não deu para conferir."""
    def nomes(self, df):
        """CPF com dois nomes."""
        return df.filter(pl.col("nome").n_unique().over("cpf") > 1)

    personal = Personal(Category.IDENTIFIER, purposes=[Purpose("Emitir nota fiscal ao cliente", legal_basis=LGPD.CONTRATO)],
                        mask=Mask.REDACT)
    write, _ = _checked(lake, str, check()(nomes), mask=Mask.REDACT, extra={"CPF": Column("cpf", str, personal=personal)})
    write(pl.DataFrame({"id": [1, 2], "nome": ["Ana", "Bia"], "obs": ["a", "a"], "cpf": ["1", "2"]}))
    with pytest.warns(MaskedComparison):
        write(pl.DataFrame({"id": [3, 4], "nome": ["Eva", "Eva"], "obs": ["n", "n"], "cpf": ["2", "2"]}), mode)


@pytest.mark.parametrize("mask", [None, Mask.PARTIAL, Mask.REDACT])
def test_check_stays_fast_with_many_people_under_the_same_mask(lake, mask):
    """Era: cada pessoa com a mesma máscara alongava um texto, e 10 mil linhas levavam minutos."""
    def obs(self, df):
        """Obs ruim."""
        return df.filter(pl.col("obs") == "ruim")

    write, read = _checked(lake, str, check()(obs), mask=mask)
    write(pl.DataFrame({"id": [1, 2], "nome": ["Ana Lima", "Ana Lins"], "obs": ["a", "a"]}))
    new = pl.DataFrame({"id": range(10, 20_010), "nome": [f"Ana {n}" for n in range(20_000)], "obs": ["a"] * 20_000})
    start = time.perf_counter()
    write(new, WriteMode.APPEND)
    assert time.perf_counter() - start < 30
    assert len(read()) == 20_002


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
@pytest.mark.parametrize("mask", [None, Mask.REDACT])
@pytest.mark.parametrize("values", [[["a", "b"], ["c"]], [b"\xff\x00", b"\xfe"]], ids=["lista", "bytes"])
def test_check_accepts_a_personal_column_that_is_not_text(lake, values, mask, mode):
    """Lista e bytes não convertem para texto no Polars, e a comparação entre cargas não pode parar por isso."""
    def obs(self, df):
        """Obs ruim."""
        return df.filter(pl.col("obs") == "ruim")

    write, read = _checked(lake, None, check()(obs), mask=mask)
    write(pl.DataFrame({"id": [1], "nome": values[:1], "obs": ["a"]}))
    write(pl.DataFrame({"id": [2, 3], "nome": values, "obs": ["n", "n"]}), mode)
    assert len(read()) == 3


def test_check_without_parentheses_says_so():
    with pytest.raises(EntityDeclarationError, match=r"escreva @check\(\)"):
        check(lambda self, df: df)
