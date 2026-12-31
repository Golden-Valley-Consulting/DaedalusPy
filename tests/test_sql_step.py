"""
O step em SQL: o mesmo ``SELECT`` no Polars, no pandas e dentro do banco, com o contrato conferido antes da troca.

O banco aqui é o Snowflake do ``fakesnow`` (DuckDB por baixo): prova o SQL e o fluxo, não a conta real.
"""
import sys
import types
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal as PyDecimal

import polars as pl
import pytest

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    RedshiftStorageProvider,
    SaveByDate,
    SaveBySufix,
    SaveByTable,
    SnowflakeStorageProvider,
    SqlRelation,
    SqlTextError,
    SqlWriter,
    StorageUnsupported,
    check,
    rules,
)
from daedaluspy.lib_template.data.base.sql import SqlContract
from daedaluspy.lib_template.data.base.sql_guard import SqlQuery, select_only
from daedaluspy.lib_template.data.base.warehouses import RedshiftHandler
from daedaluspy.lib_template.governance import Category, Personal
from daedaluspy.pipeline_template.base import (
    Engine,
    EngineError,
    FlowBuilder,
    PipelineConfig,
    PipelineConfigError,
    PipelineData,
    PipelineFailed,
    ProcessStep,
    Source,
    SqlStep,
    Target,
    Window,
    WriteMode,
)
from tests.lib_fixtures import FATURAMENTO, Domains, recording_logger
from tests.warehouse_fixtures import fake_snowflake

DIA, OUTRO = date(2026, 12, 18), date(2026, 12, 19)
SOMA = """
SELECT tipo, COUNT(*) AS vendas, SUM(valor) AS total
FROM {vendas} v
GROUP BY tipo -- o ; e o {x} de um comentário não contam? só o ;
""".replace("{x}", "x")


def entity(name, columns, tier=DataLayerOptions.MODEL, key=(), **extra):
    def init(self, date_reference=None):
        self.data_layer = tier
        self.path_prefix = "vendas"
        self.filename = name.lower()
        self.file_handler = HandlerFactory.get_file_handler("sql")
        self.storage_provider = SnowflakeStorageProvider(database="dw", schema="vendas")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS
        self.certified_by = Domains.VENDAS.steward

    body = {"__doc__": f"{name} de teste.", "__init__": init, "primary_key": list(key), "Columns": type("Columns", (), columns)}
    return type(name, (BaseEntity,), {**body, **extra})


Venda = entity("Venda", {
    "ID": Column("id", int, nullable=False), "TIPO": Column("tipo", str), "VALOR": Column("valor", Decimal(18, 2)),
}, tier=DataLayerOptions.CLEAR, key=("id",))


def total(tipo_rules=(), vendas_rules=(), **extra):
    return entity("Total", {
        "TIPO": Column("tipo", str, nullable=False, rules=list(tipo_rules)),
        "VENDAS": Column("vendas", int, rules=list(vendas_rules)),
        "TOTAL": Column("total", Decimal(18, 2)),
    }, key=("tipo",), **extra)


class Soma(SqlStep):
    """Uma linha por tipo."""

    sql = SOMA


@pytest.fixture
def dw():
    with fake_snowflake("DW") as client:
        yield client


def rows(ids, tipos, valor="10.50"):
    return pl.DataFrame({"id": ids, "tipo": tipos, "valor": [PyDecimal(valor)] * len(ids)},
                        schema_overrides={"valor": pl.Decimal(18, 2), "tipo": pl.String})


def flow(client, target, *steps, mode=WriteMode.OVERWRITE_PARTITION, engine=Engine.SQL, source=None, target_client=None, **extra):
    class Config(PipelineConfig):
        def __init__(self):
            super().__init__(name="vendas_total_model", tags=("vendas",), engine=engine, logger=recording_logger(),
                             success_message="ok", error_message="erro")
            self.vendas = source or Source(Venda, client=client)
            self.target = Target(target, client=target_client or client, mode=mode, **extra)

    config = Config()
    return FlowBuilder(config, [step(config) if callable(step) and not isinstance(step, type) else step(vendas=config.vendas)
                                for step in steps or (Soma,)])


def saved(target, client, day=DIA):
    return target(day).read_data_by_date(client).sort("tipo").rows()


class TestSameSqlInEveryEngine:
    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.PANDAS])
    def test_step_alone(self, engine):
        vendas = Source(Venda)
        data = PipelineData.for_test(engine=engine).add(vendas, rows([1, 2, 3], ["a", "a", "b"]))
        found = Soma(vendas=vendas).run(data)
        assert found.rows_out == 2
        out = pl.from_pandas(data.target) if engine is Engine.PANDAS else data.target
        assert [tuple(r[:2]) for r in out.sort("tipo").rows()] == [("a", 2), ("b", 1)]

    def test_polars_and_database_agree(self, dw):
        Venda(DIA).write_data_by_date(rows([1, 2, 3], ["a", "a", "b"]), dw)
        in_db, in_polars = total(), total()
        flow(dw, in_db).run(DIA)
        first = saved(in_db, dw)
        flow(dw, in_polars, engine=Engine.POLARS).run(DIA)
        assert first == saved(in_polars, dw) == [("a", 2, PyDecimal("21.00")), ("b", 1, PyDecimal("10.50"))]


class TestInTheDatabase:
    def test_only_the_day_and_no_row_leaves(self, dw):
        Venda(DIA).write_data_by_date(rows([1, 2], ["a", "b"]), dw)
        Venda(OUTRO).write_data_by_date(rows([3], ["c"]), dw)
        dw.statements.clear()
        target = total(vendas_rules=[rules.ge(1)])
        result = flow(dw, target).run(DIA)
        assert result.ok and result.summary.rows_written == 2
        assert [r[0] for r in saved(target, dw)] == ["a", "b"]
        assert not any(s.startswith("PUT") for s in dw.statements)

    def test_rerun_replaces_only_its_day(self, dw):
        target = total()
        for day, ids in ((DIA, [1, 2]), (OUTRO, [3]), (DIA, [4])):
            Venda(day).write_data_by_date(rows(ids, ["a"] * len(ids)), dw)
            flow(dw, target).run(day)
        assert saved(target, dw)[0][:2] == ("a", 1) and saved(target, dw, OUTRO)[0][:2] == ("a", 1)

    @pytest.mark.parametrize("target, expected", [
        (total(vendas_rules=[rules.ge(2)]), "ge(2)"),
        (total(vendas_rules=[rules.le(1)]), "le(1)"),
        (total(vendas_rules=[rules.between(5, 9)]), "between(5, 9)"),
        (total(tipo_rules=[rules.accepted("a", None)]), "accepted"),
        (total(vendas_rules=[rules.unique()]), "unique"),
        (total(min_rows=9), "mínimo 9"),
    ])
    def test_broken_rule_keeps_the_target(self, dw, target, expected):
        Venda(OUTRO).write_data_by_date(rows([1, 2, 3, 4], ["a", "a", "b", "b"]), dw)
        good = total()
        flow(dw, good).run(OUTRO)
        Venda(OUTRO).write_data_by_date(rows([1, 2, 3, 4, 5], ["a", "b", "c", "c", "a"]), dw)
        before = saved(good, dw, OUTRO)
        with pytest.raises(PipelineFailed) as failed:
            flow(dw, target).run(OUTRO)
        assert isinstance(failed.value.cause, ContractError) and expected in str(failed.value.cause)
        assert saved(good, dw, OUTRO) == before

    def test_null_and_repeated_key(self, dw):
        Venda(DIA).write_data_by_date(rows([1, 2, 3], [None, "a", "a"]), dw)

        class SemSoma(SqlStep):
            """Repete a chave."""

            sql = "SELECT tipo, 1 AS vendas, valor AS total FROM {vendas} v"

        with pytest.raises(PipelineFailed) as failed:
            flow(dw, total(), SemSoma).run(DIA)
        report = failed.value.cause.report
        assert {r.rule: r.failed_rows for r in report.errors} == {"not_null": 1, "primary_key not_null": 1, "primary_key unique": 2}
        assert not any("DAEDALUS_" in str(r) for r in dw.cursor().execute("SHOW TABLES").fetchall())  # nada sobrou

    def test_decimals_in_a_whole_number_are_refused(self, dw):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)

        class Quebrado(SqlStep):
            """Põe 1,5 numa coluna inteira."""

            sql = "SELECT tipo, 1.5 AS vendas, valor AS total FROM {vendas} v"

        with pytest.raises(PipelineFailed, match="casas decimais"):
            flow(dw, total(), Quebrado).run(DIA)

    def test_missing_and_extra_columns(self, dw):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)

        class Falta(SqlStep):
            """Esquece o total e traz uma coluna a mais."""

            sql = "SELECT tipo, 1 AS vendas, 2 AS sobra FROM {vendas} v"

        with pytest.raises(PipelineFailed, match="'total' do contrato não veio"):
            flow(dw, total(), Falta).run(DIA)

    def test_steps_chain_and_cte(self, dw):
        Venda(DIA).write_data_by_date(rows([1, 2, 3], ["a", "a", "b"]), dw)

        class SoGrandes(SqlStep):
            """Fica com quem vendeu mais de uma vez."""

            sql = "WITH grandes AS (SELECT * FROM {alvo} WHERE vendas > 1) SELECT * FROM grandes;"

        target = total()
        flow(dw, target, Soma, lambda config: SoGrandes()).run(DIA)
        assert [r[0] for r in saved(target, dw)] == ["a"]

    def test_append_refuses_a_saved_key_and_merge_swaps_it(self, dw):
        target = total()
        Venda(DIA).write_data_by_date(rows([1, 2], ["a", "b"]), dw)
        flow(dw, target).run(DIA)
        Venda(DIA).write_data_by_date(rows([1, 2], ["b", "b"]), dw)
        with pytest.raises(PipelineFailed, match="já está em"):
            flow(dw, target, mode=WriteMode.APPEND).run(DIA)
        flow(dw, target, mode=WriteMode.MERGE).run(DIA)
        assert [r[:2] for r in saved(target, dw)] == [("a", 1), ("b", 2)]

    def test_source_without_data(self, dw):
        with pytest.raises(PipelineFailed, match="não existe"):
            flow(dw, total()).run(DIA)
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        with pytest.raises(PipelineFailed, match="não encontrado"):
            flow(dw, total()).run(OUTRO)

    def test_preview(self, dw):
        Venda(DIA).write_data_by_date(rows([1, 2], ["a", "b"]), dw)
        f = flow(dw, total())
        f.set_date_reference(DIA).collect().process(f.steps[0])
        assert set(f.preview(1).columns) == {"tipo", "vendas", "total"} and len(f.preview(1)) == 1


def one(dtype, **extra):
    return entity("Um", {"X": Column("x", dtype, **extra)})


def step(text):
    return type("Um", (SqlStep,), {"__doc__": "Um step.", "sql": text})


def everything(cls, client):
    handler, table = cls(DIA)._table(client)
    return client.cursor().execute(f"SELECT x FROM {handler._name(table)}").fetchall()


class TestSameAsPython:
    """O banco recusa ou grava o mesmo que a gravação em Python."""

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_missing_day_of_the_window(self, dw, engine):
        for day, ids in ((date(2026, 12, 16), [1]), (DIA, [2, 3])):
            Venda(day).write_data_by_date(rows(ids, ["a"] * len(ids)), dw)
        source = Source(Venda, client=dw, window=Window.days(3))
        with pytest.raises(PipelineFailed, match="2026-12-17") as failed:
            flow(dw, total(), source=source, engine=engine).run(DIA)
        assert "2026-12-16" not in str(failed.value.cause)

    def test_first_write_in_a_new_schema(self, dw):
        class Outro(total()):
            """No schema que ainda não existe."""

            def __init__(self, date_reference=None):
                super().__init__(date_reference)
                self.storage_provider = SnowflakeStorageProvider(database="dw", schema="modelo")

        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        flow(dw, Outro).run(DIA)
        assert saved(Outro, dw)[0][:2] == ("a", 1)

    @pytest.mark.parametrize("dtype, extra, expected", [(float, {}, None), (float, {"default": 0.0}, 0.0), (int, {}, None),
                                                        (Decimal(18, 2), {}, None)])
    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_nan_is_null(self, dw, dtype, extra, expected, engine):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        target = one(dtype, **extra)
        flow(dw, target, step("SELECT CAST('NaN' AS DOUBLE PRECISION) AS x FROM {vendas} v"), engine=engine).run(DIA)
        assert everything(target, dw) == [(expected,)]

    @pytest.mark.parametrize("dtype, value", [
        (int, "'3.5'"), (int, "'3'"), (float, "'1'"), (Decimal(18, 2), "'1'"), (bool, "2"), (bool, "'sim'"), (date, "'05/04/2026'"),
        (datetime, "'2026-04-05'"), (datetime, "CAST('2026-12-18 22:00:00-03:00' AS TIMESTAMP WITH TIME ZONE)"), (str, "1.5"),
    ])
    def test_type_the_database_would_guess(self, dw, dtype, value):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        with pytest.raises(PipelineFailed, match="converta no SELECT"):
            flow(dw, one(dtype), step(f"SELECT {value} AS x FROM {{vendas}} v")).run(DIA)

    @pytest.mark.parametrize("dtype, value, expected", [
        (int, "CAST(3 AS DECIMAL(9, 2))", 3), (float, "2", 2.0), (Decimal(18, 2), "2", PyDecimal("2.00")), (bool, "1 = 1", True),
        (date, "CAST('2026-04-05' AS DATE)", date(2026, 4, 5)), (datetime, "CAST('2026-04-05' AS DATE)", datetime(2026, 4, 5)),
        (str, "7", "7"),
    ])
    def test_safe_type(self, dw, dtype, value, expected):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        target = one(dtype)
        flow(dw, target, step(f"SELECT {value} AS x FROM {{vendas}} v")).run(DIA)
        assert everything(target, dw) == [(expected,)]

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_optional_source_without_a_table(self, dw, engine):
        source = Source(Venda, client=dw, optional=True)
        target = one(int)
        flow(dw, target, step("SELECT COUNT(*) AS x FROM {vendas} v"), source=source, engine=engine).run(DIA)
        assert everything(target, dw) == [(0,)]

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_latest_without_a_day_yet(self, dw, engine):
        """A tabela existe, mas só com data depois do run: a opcional entra vazia, nunca com a tabela inteira."""
        Venda(OUTRO).write_data_by_date(rows([1, 2], ["a", "b"]), dw)
        target = one(int)
        conta = step("SELECT COUNT(*) AS x FROM {vendas} v")
        flow(dw, target, conta, source=Source(Venda, client=dw, window=Window.latest(), optional=True), engine=engine).run(DIA)
        assert everything(target, dw) == [(0,)]
        with pytest.raises(PipelineFailed, match="nenhuma partição até"):
            flow(dw, target, conta, source=Source(Venda, client=dw, window=Window.latest()), engine=engine).run(DIA)

    @pytest.mark.parametrize("sufix", ["norte", None])
    def test_other_layouts(self, dw, sufix):
        class Alvo(one(int)):
            """Por sufixo ou tabela inteira."""

            def __init__(self, date_reference=None, path_sufix=None):
                super().__init__(date_reference or DIA)
                self.save_by = SaveBySufix(path_sufix or "norte") if sufix else SaveByTable()

        for ids in ([1, 2], [3]):
            Venda(DIA).write_data_by_date(rows(ids, ["a"] * len(ids)), dw)
            flow(dw, Alvo, step("SELECT id AS x FROM {vendas} v"), **({"path_sufix": sufix} if sufix else {})).run(DIA)
        assert everything(Alvo, dw) == [(3,)]


class TestPersonal:
    @pytest.mark.parametrize("columns", [("CPF", "tipo", "valor"), ("nome_cliente", "valor")])
    def test_name_that_the_contract_does_not_have(self, dw, columns):
        """O banco ignora maiúsculas: CPF leria cpf aberto. E coluna fora do contrato pode ser pessoal."""
        pessoal = entity("Venda", {"TIPO": Column("tipo", str), "VALOR": Column("valor", Decimal(18, 2)),
                                   "CPF": Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))})
        source = Source(pessoal, client=dw, columns=columns)
        with pytest.raises(PipelineConfigError, match=f"{columns[0]} não está no contrato"):
            flow(dw, total(), source=source)
        with pytest.raises(StorageUnsupported, match="não está no contrato"):
            SqlRelation.of_table(pessoal(DIA), dw, columns, [DIA])

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_value_stays_out_of_the_error(self, dw, engine):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        broken = step("SELECT nao_existe AS x FROM {vendas} WHERE tipo = {nome}")
        f = flow(dw, one(int), lambda c: broken(vendas=c.vendas, nome="Maria Aparecida Souza"), engine=engine)
        with pytest.raises(PipelineFailed) as failed:
            f.run(DIA)
        assert "Maria" not in str(failed.value) and "Maria" not in str(failed.value.run_result.to_dict())


def test_lineage_of_the_sql_engine():
    from daedaluspy.pipeline_template.base.lineage import _engine_version

    assert _engine_version("polars") == pl.__version__ and _engine_version("sql") == "desconhecida"


class TestRefusals:
    """O que o SQL não garante é recusado antes de conectar, nunca pulado."""

    @pytest.mark.parametrize("target, reason", [
        (total(tipo_rules=[rules.regex("a+")]), "regex"),
        (total(tipo_rules=[rules.email()]), "email"),
        (total(confere=check()(lambda self, df: df.head(0))), "@check confere"),
        (entity("Total", {"TIPO": Column("tipo", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))}), "dado pessoal"),
    ])
    def test_target(self, target, reason):
        with pytest.raises(PipelineConfigError, match=reason):
            flow(object(), target)

    def test_other_client_and_python_step(self):
        class EmPython(ProcessStep):
            """Um step comum."""

            def __init__(self, vendas):
                super().__init__(reads=[vendas])

            def execute(self, data):
                return data.target

        with pytest.raises(PipelineConfigError, match="mesmo banco"):
            flow(object(), total(), target_client=object())
        with pytest.raises(PipelineConfigError, match="EmPython não é um SqlStep"):
            flow(object(), total(), EmPython)

    def test_personal_source_column(self, dw):
        columns = {"ID": Column("id", int), "TIPO": Column("tipo", str), "VALOR": Column("valor", Decimal(18, 2)),
                   "CPF": Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))}
        pessoal = entity("Venda", columns, tier=DataLayerOptions.CLEAR)
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
        with pytest.raises(PipelineFailed, match="leria cpf direto"):
            flow(dw, total(), source=Source(pessoal, client=dw)).run(DIA)
        flow(dw, total(), source=Source(pessoal, client=dw, columns=("tipo", "valor"))).run(DIA)

    def test_dataframe_in_a_sql_test(self):
        with pytest.raises(EngineError, match="sem engine"):
            PipelineData.for_test(engine=Engine.SQL).add(Source(Venda), rows([1], ["a"]))


class TestText:
    @pytest.mark.parametrize("wrong", ["DELETE FROM x", "SELECT 1; DROP TABLE x", "", "-- só comentário", "SELECT 1; SELECT 2;"])
    def test_only_one_select(self, wrong):
        with pytest.raises(SqlTextError):
            select_only(wrong)

    @pytest.mark.parametrize("text, expected", [
        ("SELECT ';' AS a; ", "SELECT ';' AS a"), ("select 1 -- fim; ", "select 1 -- fim;"), ("(SELECT 1)", "(SELECT 1)"),
        ("/* ; */ WITH a AS (SELECT 1) SELECT * FROM a;", "/* ; */ WITH a AS (SELECT 1) SELECT * FROM a"),
    ])
    def test_kept(self, text, expected):
        assert select_only(text) == expected

    def test_unknown_source(self):
        class Errado(SqlStep):
            """Cita outra fonte."""

            sql = "SELECT * FROM {clientes}"

        vendas = Source(Venda)
        with pytest.raises(Exception, match=r"\{clientes\}.*\{vendas\}"):
            Errado(vendas=vendas).run(PipelineData.for_test().add(vendas, rows([1], ["a"])))

    def test_file_of_the_pipeline(self, tmp_path, monkeypatch):
        (tmp_path / "vendas_total_model" / "sql").mkdir(parents=True)
        (tmp_path / "vendas_total_model" / "__init__.py").write_text("")
        (tmp_path / "vendas_total_model" / "sql" / "soma.sql").write_bytes(SOMA.encode("utf-8"))
        monkeypatch.syspath_prepend(str(tmp_path))
        module = types.ModuleType("vendas_total_model.steps")
        monkeypatch.setitem(sys.modules, module.__name__, module)
        step = type("DoArquivo", (SqlStep,), {"sql": "soma.sql", "__module__": module.__name__, "__doc__": "Soma."})
        assert step().text() == SOMA
        for wrong, message in (("nada.sql", "não achei"), ("../soma.sql", "sem pasta")):
            with pytest.raises(PipelineConfigError, match=message):
                type("Outro", (step,), {"sql": wrong, "__module__": module.__name__})().text()

    def test_literals(self):
        contract = SqlContract(total()(DIA), SnowflakeStorageProvider("dw", "v").table_handler(None), types.SimpleNamespace(schema=[]))
        assert [contract.literal(v) for v in (True, 3, PyDecimal("1E+2"), 0.5, "d'água", DIA)] == [
            "TRUE", "3", "100", "0.5", "'d''água'", "CAST('2026-12-18' AS DATE)"]


def test_redshift_commands():
    """No Redshift, sem conta: a ordem dos comandos e os nomes em minúsculas."""
    sent = []

    class Fake(RedshiftHandler):
        @contextmanager
        def _session(self, t):
            yield None

        def _run(self, session, sql):
            sent.append(" ".join(sql.split()))
            return [(1, *[0] * sql.count("COALESCE(SUM("))] if sql.startswith("SELECT COUNT(*)") else []

        def _describe(self, session, t):
            return [(f.name, self._sql_type(f), None, None, "") for f in t.schema]

        def _query_columns(self, session, query):
            return [("tipo", "texto"), ("vendas", "inteiro"), ("total", "decimal")]

        def _table_comment(self, session, t):
            return ""

    class Provider(RedshiftStorageProvider):
        def table_handler(self, client):
            return Fake()

    target = total(vendas_rules=[rules.ge(1)])(DIA)
    target.storage_provider = Provider("dw", "vendas")
    handler, table = target._table(None)
    source = SqlRelation('SELECT * FROM "vendas"."venda"', handler, table).query(SqlQuery("SELECT * FROM {v} x"), {
        "v": SqlRelation('SELECT * FROM "vendas"."venda"', handler, table)})
    SqlWriter().write(target, source, target.path_by_date(), None)
    order = [next(n for n, s in enumerate(sent) if s.startswith(word))
             for word in ("CREATE TEMPORARY TABLE", "SELECT COUNT(*)", "BEGIN", "DELETE FROM", "INSERT INTO", "COMMIT", "DROP TABLE")]
    assert order == sorted(order) and 'WITH "daedalus_fonte_v" AS (' in sent[order[0]]
    assert any('CASE WHEN "vendas" < 1 THEN 1' in s for s in sent)


class TestSourceContract:
    """A tabela que outro sistema criou: o resultado é o da leitura em Python, ou uma recusa."""

    @pytest.fixture
    def external(self, dw):
        Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)  # cria o schema
        cursor = dw.cursor()
        cursor.execute("CREATE TABLE DW.VENDAS.EXTERNA (id NUMBER(9,0), valor FLOAT, cod VARCHAR, q NUMBER(9,2), quando TIMESTAMP_TZ)")
        cursor.execute("INSERT INTO DW.VENDAS.EXTERNA SELECT 1, 'NaN'::FLOAT, '9', 1.5, '2026-12-18 22:00:00 -0300'::TIMESTAMP_TZ")
        cursor.execute("INSERT INTO DW.VENDAS.EXTERNA SELECT 2, 10.0, '10', 2, '2026-12-18 10:00:00 -0300'::TIMESTAMP_TZ")
        return dw

    @staticmethod
    def source(name="Externa", **columns):
        base = entity(name, {n.upper(): Column(n, dtype) for n, dtype in columns.items()}, tier=DataLayerOptions.CLEAR)

        class Whole(base):
            """Tabela inteira."""

            def __init__(self, date_reference=None):
                super().__init__(date_reference or DIA)
                self.save_by = SaveByTable()

        return Whole

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    @pytest.mark.parametrize("text, dtype, expected", [
        ("SUM(valor)", float, 10.0), ("COUNT(valor)", int, 1), ("COUNT(CASE WHEN valor > 5 THEN 1 END)", int, 1), ("SUM(id)", int, 3),
        ("SUM(q)", Decimal(18, 2), PyDecimal("3.50")),
    ])
    def test_same_as_python(self, external, engine, text, dtype, expected):
        source = Source(self.source(id=int, valor=float, q=Decimal(18, 2)), client=external)
        target = one(dtype)
        flow(external, target, step(f"SELECT {text} AS x FROM {{vendas}} v"), source=source, engine=engine).run(DIA)
        assert everything(target, external) == [(expected,)]

    @pytest.mark.parametrize("columns, text", [
        ({"cod": int}, "'cod' é texto"), ({"q": int}, "'q' é decimal"), ({"q": Decimal(18, 1)}, "'q' é decimal"),
        ({"quando": datetime}, "com fuso"), ({"nao_ha": int}, "não tem nao_ha"),
    ])
    def test_refused(self, external, columns, text):
        source = Source(self.source(id=int, **columns), client=external)
        with pytest.raises(PipelineFailed, match=text):
            flow(external, one(int), step("SELECT COUNT(*) AS x FROM {vendas} v"), source=source).run(DIA)

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_new_column_and_empty_table(self, external, engine):
        """A coluna nova do contrato vem nula, e a tabela inteira sem linhas entra vazia."""
        newer = entity("Venda", {"ID": Column("id", int), "NOVA": Column("nova", str)}, tier=DataLayerOptions.CLEAR)
        target = one(int)
        flow(external, target, step("SELECT COUNT(*) - COUNT(nova) AS x FROM {vendas} v"), source=Source(newer, client=external),
             engine=engine).run(DIA)
        assert everything(target, external) == [(1,)]
        external.cursor().execute("CREATE TABLE DW.VENDAS.VAZIA (id NUMBER(9,0))")
        flow(external, target, step("SELECT COUNT(*) AS x FROM {vendas} v"), source=Source(self.source("Vazia", id=int), client=external),
             engine=engine).run(DIA)
        assert everything(target, external) == [(0,)]

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_default_in_the_target(self, external, engine):
        target = one(float, default=0.5)
        flow(external, target, step("SELECT CASE WHEN id > 1 THEN id END AS x FROM {vendas} v"),
             source=Source(self.source(id=int), client=external), engine=engine).run(DIA)
        assert sorted(everything(target, external)) == [(0.5,), (2.0,)]


@pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
@pytest.mark.parametrize("dtype, default, expected", [
    (datetime, datetime(2026, 4, 5, 22, tzinfo=timezone(timedelta(hours=-3))), datetime(2026, 4, 6, 1)),
    (Decimal(10, 2), "1.50", PyDecimal("1.50")), (str, True, "True"),
])
def test_default_is_the_same_in_every_engine(dw, engine, dtype, default, expected):
    Venda(DIA).write_data_by_date(rows([1], ["a"]), dw)
    target = one(dtype, default=default)
    flow(dw, target, step("SELECT CASE WHEN id > 5 THEN id END AS x FROM {vendas} v" if dtype is not datetime else
                          "SELECT CASE WHEN id > 5 THEN CAST('2026-01-01 00:00:00' AS TIMESTAMP) END AS x FROM {vendas} v"),
         engine=engine).run(DIA)
    assert everything(target, dw) == [(expected,)]


@pytest.mark.parametrize("dtype, extra, text", [
    (int, {"default": 0.5}, "default de 'x'"),
    (datetime, {"rules": [rules.ge(datetime(2026, 1, 1, tzinfo=timezone.utc))]}, "data com fuso"),
])
def test_contract_value_the_database_would_change_is_refused(dtype, extra, text):
    assert any(text in reason for reason in SqlContract.refusals(one(dtype, **extra).sample()))
