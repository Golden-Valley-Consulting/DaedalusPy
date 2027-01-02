"""A proteção do step em SQL: só lê as fontes do step, só chama função que calcula e o valor entra como literal."""
import enum
import sys
from datetime import date, datetime, timezone
from decimal import Decimal

import polars as pl
import pytest

from daedaluspy.lib_template.data.base import SqlQuery, SqlTextError, StorageUnsupported
from daedaluspy.lib_template.data.base.sql_guard import value_literal
from daedaluspy.pipeline_template.base import Engine, PipelineConfigError, PipelineData, Source, SqlStep
from tests.test_sql_step import DIA, Venda, dw, flow, rows, saved, total  # noqa: F401 - dw é fixture

DIALECTS = ("postgres", "spark", "snowflake", "redshift")
everywhere = pytest.mark.parametrize("dialect", DIALECTS)


def review(text, dialect="postgres", values=None, functions=()):
    SqlQuery(text, values or {}, functions).review(dialect, ["v", "alvo"])


@everywhere
@pytest.mark.parametrize("text", [
    "SELECT * FROM {v}",
    "SELECT v.tipo, SUM(v.valor) AS s FROM {v} v JOIN {alvo} a ON a.tipo = v.tipo WHERE v.valor > 1 GROUP BY v.tipo HAVING COUNT(*) > 1",
    "WITH a AS (SELECT * FROM {v}), b AS (SELECT * FROM a) SELECT * FROM b UNION ALL SELECT * FROM a",
    "SELECT tipo, ROW_NUMBER() OVER (PARTITION BY tipo ORDER BY valor DESC) AS n FROM {v} -- FROM {v}",
    "SELECT CASE WHEN valor IS NULL THEN 0 ELSE ROUND(CAST(valor AS DECIMAL(18, 2)), 1) END AS x FROM {v} ORDER BY 1 LIMIT 5",
    "SELECT UPPER(TRIM(tipo)) || '-' || SUBSTRING(tipo, 1, 2) AS t, COALESCE(valor, 0) AS c FROM {v} WHERE tipo LIKE 'a%'",
    "SELECT DATE_TRUNC('month', dia) AS m, EXTRACT(year FROM dia) AS a FROM {v} WHERE dia BETWEEN {de} AND {ate} AND tipo IN {tipos}",
    "SELECT * FROM {v} v WHERE EXISTS (SELECT 1 FROM {alvo} a WHERE a.tipo = v.tipo) AND tipo NOT IN (SELECT tipo FROM {alvo})",
    "SELECT 'DROP TABLE x; read_csv' AS texto FROM {v}",
])
def test_allowed(text, dialect):
    values = {"de": DIA, "ate": DIA, "tipos": ["a"]} if "{de}" in text else {}
    review(text, dialect, values)


@everywhere
@pytest.mark.parametrize("text, reason", [
    ("SELECT * FROM clientes", "clientes não é fonte"),
    ("SELECT * FROM rh.clientes", "rh.clientes não é fonte"),
    ("SELECT * FROM {v} v JOIN clientes c ON c.id = v.id", "não é fonte"),
    ("SELECT * FROM {v}, clientes", "não é fonte"),
    ("SELECT (SELECT MAX(cpf) FROM clientes) AS x FROM {v}", "não é fonte"),
    ("SELECT * FROM {v} UNION ALL SELECT * FROM clientes", "não é fonte"),
    ("WITH clientes AS (SELECT * FROM clientes) SELECT * FROM clientes", "não é fonte"),
    ("WITH a AS (SELECT * FROM b), b AS (SELECT 1 AS x) SELECT * FROM a", "não é fonte"),
    ("SELECT * FROM (WITH c AS (SELECT 1 AS x) SELECT * FROM c) y, c", "não é fonte"),
    ('WITH "c" AS (SELECT 1 AS x) SELECT * FROM c' , "não é fonte|recusado|ler o SQL"),
    ("SELECT * FROM daedalus_fonte_outra", "não é fonte"),
    ("WITH RECURSIVE a AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM a) SELECT * FROM a", "RECURSIVE"),
    ("SELECT * FROM read_csv('x.csv')", "."),
    ("SELECT java_method('java.lang.Runtime', 'x') FROM {v}", "outro programa"),
    ("SELECT pg_read_file('x') FROM {v}", "lê arquivo"),
    ("SELECT CURRENT_USER FROM {v}", "."),
    ("SELECT minha(valor) FROM {v}", "declare functions"),
    ("SELECT corp.minha(valor) FROM {v}", "caminho|não está na lista|não é conhecida"),
    ("SELECT seq.nextval FROM {v}", "sequência"),
    ("SELECT 1 FROM {v}; DROP TABLE x", "um comando só"),
    ("DELETE FROM {v}", "é um SELECT"),
    ("SELECT ((1 FROM {v}", "ler o SQL"),
    ("SELECT a\u202eb FROM {v}", "invisível"),
    ("SELECT '" + "a" * 100_001 + "'", "caracteres"),
])
def test_refused(text, reason, dialect):
    with pytest.raises(SqlTextError, match=reason):
        review(text, dialect)


@pytest.mark.parametrize("dialect, text", [
    ("redshift", "SELECT * INTO copia FROM {v}"), ("postgres", "SELECT * INTO copia FROM {v}"),
    ("postgres", "SELECT * FROM {v} FOR UPDATE"), ("postgres", "WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x"),
    ("snowflake", "SELECT $1 FROM @area/arquivo"), ("snowflake", "SELECT * FROM TABLE(f('a'))"),
    ("snowflake", "SELECT * FROM IDENTIFIER('rh.clientes')"), ("snowflake", "SELECT * FROM 'rh.clientes'"),
    ("snowflake", "SELECT SYSTEM$WAIT(9) FROM {v}"), ("snowflake", "SELECT SNOWFLAKE.CORTEX.COMPLETE('m', tipo) FROM {v}"),
    ("snowflake", "SELECT $variavel FROM {v}"),
    ("spark", "SELECT * FROM parquet.`/dados/rh`"), ("spark", "SELECT TRANSFORM(tipo) USING 'sh' AS x FROM {v}"),
    ("spark", "SELECT ai_query('m', tipo) FROM {v}"), ("spark", "SELECT reflect('a', 'b') FROM {v}"),
    ("spark", "SELECT * FROM read_files('/x')"), ("postgres", "SELECT * FROM {v} UNION ALL TABLE clientes"),
])
def test_refused_in_one_dialect(dialect, text):
    with pytest.raises(SqlTextError):
        review(text, dialect)


def test_no_file_is_read_in_polars(tmp_path):
    segredo = tmp_path / "segredo.csv"
    segredo.write_text("nome\nA\n")
    step = type("Le", (SqlStep,), {"__doc__": "Lê um arquivo.", "sql": f"SELECT * FROM read_csv('{segredo.as_posix()}')"})
    vendas = Source(Venda)
    with pytest.raises(Exception, match="FROM lê só as fontes"):
        step(vendas=vendas).run(PipelineData.for_test().add(vendas, rows([1], ["a"])))


class TestFunctions:
    def test_declared(self):
        review("SELECT minha(valor) FROM {v}", "snowflake", functions=("MINHA",))

    @everywhere
    @pytest.mark.parametrize("call", ["PARSE_JSON(b)", "GET_JSON_OBJECT(b, '$.x')", "GETDATE()", "HASH(b)", "CURRENT_TIMESTAMP"])
    def test_common(self, call, dialect):
        review(f"SELECT {call} AS x FROM {{v}}", dialect)

    @everywhere
    def test_known_but_not_allowed_can_be_declared(self, dialect):
        with pytest.raises(SqlTextError, match="declare functions"):
            review("SELECT RANDOM() AS x FROM {v}", dialect)
        review("SELECT RANDOM() AS x FROM {v}", dialect, functions=("random",))

    @pytest.mark.parametrize("name", ["java_method", "system$x", "read_files", "pg_sleep", "a.b", "x y", ""])
    def test_never(self, name):
        with pytest.raises(SqlTextError, match="não pode ser declarada"):
            review("SELECT 1 FROM {v}", functions=(name,))


ATTACKS = ["x' OR '1'='1", "'; DROP TABLE t; --", "d'água", "''", "*/ x /*", "--", "{v}", '"', "`"]


class TestValues:
    @pytest.mark.parametrize("text", [
        "SELECT * FROM {v} WHERE tipo = '{x}'", "SELECT * FROM {v} -- {x}", "SELECT * FROM {v} /* {x} */",
        "SELECT {x}.valor FROM {v}", "SELECT * FROM {x}", "SELECT valor AS {x} FROM {v}", "SELECT 'a'{x} FROM {v}", "SELECT f{x} FROM {v}",
    ])
    @everywhere
    def test_only_where_a_value_goes(self, text, dialect):
        if text.startswith("SELECT 'a'"):
            return review(text, dialect, {"x": "segredo"})  # vira a junção de dois textos: continua sendo valor
        with pytest.raises(SqlTextError) as refused:
            review(text, dialect, {"x": "segredo"})
        assert "segredo" not in str(refused.value)

    @everywhere
    @pytest.mark.parametrize("value", ATTACKS)
    def test_text_stays_one_literal(self, dialect, value):
        import sqlglot

        final = SqlQuery("SELECT * FROM {v} WHERE tipo = {x}", {"x": value}).render(dialect, {"v": "fonte", "alvo": "alvo"})
        tree = sqlglot.parse_one(final, read=dialect)
        assert [n.this for n in tree.find_all(sqlglot.exp.Literal)] == [value]

    @pytest.mark.parametrize("value", ATTACKS)
    def test_polars_compares_the_text_itself(self, value):
        step = type("Filtra", (SqlStep,), {"__doc__": "Um tipo.", "sql": "SELECT * FROM {vendas} v WHERE tipo = {tipo}"})
        vendas = Source(Venda)
        data = PipelineData.for_test().add(vendas, rows([1, 2], ["outro", value]))
        step(vendas=vendas, tipo=value).run(data)
        assert data.target["tipo"].to_list() == [value]

    @pytest.mark.parametrize("value, expected", [
        (True, "TRUE"), (-3, "-3"), (Decimal("1E+2"), "100"), (1.5, "1.5"), (DIA, "CAST('2026-12-18' AS DATE)"),
        (datetime(2026, 1, 2, 3), "CAST('2026-01-02 03:00:00' AS TIMESTAMP)"), (["a", "b"], "('a', 'b')"), ({2, 1}, "(1, 2)"),
    ])
    def test_literal(self, value, expected):
        assert value_literal(value, "redshift") == expected

    @pytest.mark.parametrize("value", [None, float("nan"), float("inf"), Decimal("NaN"), "a\\", "a\nb", "a\x00", "a\u202e", [], [[1]],
                                       {"a": 1}, b"x", object(), datetime(2026, 1, 1, tzinfo=timezone.utc)])
    def test_no_safe_literal(self, value):
        with pytest.raises(SqlTextError):
            value_literal(value, "snowflake")

    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.SQL])
    def test_in_the_run(self, dw, engine):  # noqa: F811
        class Acima(SqlStep):
            """Só as vendas acima do mínimo, nos tipos pedidos."""

            sql = """SELECT tipo, COUNT(*) AS vendas, SUM(valor) AS total FROM {vendas} v
                     WHERE valor > -{minimo} AND tipo IN {tipos} AND {data_run} = {dia} GROUP BY tipo"""

        Venda(DIA).write_data_by_date(rows([1, 2, 3], ["a", "d'água", "c"]), dw)
        target = total()
        flow(dw, target, lambda c: Acima(vendas=c.vendas, minimo=-5, tipos=["a", "d'água"], dia=DIA), engine=engine).run(DIA)
        assert [r[0] for r in saved(target, dw)] == ["a", "d'água"]


class TestBeforeTheRun:
    @pytest.mark.parametrize("engine", [Engine.POLARS, Engine.PANDAS, Engine.SQL])
    def test_pipeline_does_not_open(self, engine):
        client = object()  # conectar daria outro erro
        step = type("Fora", (SqlStep,), {"__doc__": "Lê outra tabela.", "sql": "SELECT * FROM {vendas} v, rh.clientes"})
        with pytest.raises(PipelineConfigError, match="Fora: .*rh.clientes não é fonte"):
            flow(client, total(), step, engine=engine)

    def test_reserved_names(self):
        for name in ("alvo", "data_run"):
            with pytest.raises(PipelineConfigError, match="já é do pipeline"):
                SqlStep(**{name: 1})

    def test_without_the_parser_nothing_runs(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "sqlglot", None)
        with pytest.raises(StorageUnsupported, match="step-sql"):
            review("SELECT * FROM {v}")
        with pytest.raises(PipelineConfigError, match="step-sql"):
            flow(object(), total())


def test_every_problem_at_once():
    with pytest.raises(SqlTextError) as refused:
        review("SELECT minha(a) FROM {v}, x.y")
    assert "minha" in str(refused.value) and "x.y" in str(refused.value)


def test_frame_untouched():
    frame = pl.DataFrame({"dia": [date(2026, 1, 1)], "h": [datetime(2026, 1, 1, 5)]})
    text = SqlQuery("SELECT * FROM {v} WHERE dia = {d} AND h = {h}", {"d": date(2026, 1, 1), "h": datetime(2026, 1, 1, 5)}
                    ).render("postgres", {"v": "v"})
    assert pl.SQLContext(v=frame, eager=True).execute(text).equals(frame)


class Tipo(str, enum.Enum):
    """Um Enum de texto, como o usuário costuma passar."""

    A = "a"


def in_polars(text, frame, **values):
    step = type("Um", (SqlStep,), {"__doc__": "Um step.", "sql": text})
    vendas = Source(Venda)
    data = PipelineData.for_test().add(vendas, frame)
    step(vendas=vendas, **values).run(data)
    return data.target


class TestWhatTheEngineRuns:
    """Roda no motor: o leitor e o motor podem discordar sobre o que o texto diz."""

    @pytest.mark.parametrize("hidden", [
        "/*! UNION ALL SELECT nome FROM read_csv('{f}') */", "-- \r/*\nUNION ALL SELECT nome FROM read_csv('{f}') --*/",
        "-- \\\n/*\nUNION ALL SELECT nome FROM read_csv('{f}') --*/", "/* /* */ UNION ALL SELECT nome FROM read_csv('{f}') -- */ */",
    ])
    def test_comment_never_reaches_it(self, tmp_path, hidden):
        secret = tmp_path / "segredo.csv"
        secret.write_text("nome\nVAZOU\n")
        try:
            found = in_polars("SELECT tipo FROM {vendas} " + hidden.replace("{f}", secret.as_posix()), rows([1], ["a"]))
        except Exception as exc:
            assert "recusado" in str(exc) or "ler o SQL" in str(exc)
        else:
            assert found["tipo"].to_list() == ["a"]

    @everywhere
    def test_no_comment_in_the_text(self, dialect):
        final = SqlQuery("SELECT 'a--b' AS x -- um\n, 1 /* dois */ AS y FROM {v} -- três").render(dialect, {"v": "f"})
        assert final == "SELECT 'a--b' AS x\n, 1 AS y FROM f"

    def test_with_named_as_the_source(self, dw):  # noqa: F811
        text = ("WITH vendas AS (SELECT * FROM {vendas} WHERE tipo = 'a'), t AS (SELECT SUM(id) AS id FROM {vendas}) "
                "SELECT 'a' AS tipo, id AS vendas, 1 AS total FROM t")
        assert in_polars(text, rows([1, 5], ["a", "b"]))["vendas"].to_list() == [6]
        Venda(DIA).write_data_by_date(rows([1, 5], ["a", "b"]), dw)
        target = total()
        flow(dw, target, type("Um", (SqlStep,), {"__doc__": "Um step.", "sql": text})).run(DIA)
        assert saved(target, dw)[0][1] == 6

    @everywhere
    def test_reserved_name(self, dialect):
        with pytest.raises(SqlTextError, match="é da lib"):
            review("WITH daedalus_fonte_v AS (SELECT 1 AS x) SELECT * FROM daedalus_fonte_v", dialect)

    @pytest.mark.parametrize("value", [Tipo.A, [Tipo.A]])
    def test_text_enum(self, value):
        where = "tipo IN {t}" if isinstance(value, list) else "tipo = {t}"
        assert in_polars("SELECT * FROM {vendas} WHERE " + where, rows([1, 2], ["a", "b"]), t=value)["tipo"].to_list() == ["a"]

    @everywhere
    def test_no_variable_of_the_engine(self, dialect):
        with pytest.raises(SqlTextError, match="variável de ambiente"):
            review("SELECT '${env:SENHA}' AS x FROM {v}", dialect)
        with pytest.raises(SqlTextError, match="não entra no SQL"):
            review("SELECT {x} AS x FROM {v}", dialect, {"x": "${env:SENHA}"})


@everywhere
@pytest.mark.parametrize("text", [
    "WITH c AS (TABLE clientes) SELECT * FROM c", "SELECT (TABLE clientes) AS x FROM {v}", "SELECT ((table clientes)) AS x FROM {v}",
    "SELECT COALESCE((TABLE clientes), '') AS x FROM {v}", "SELECT * FROM {v} WHERE nome IN ((TABLE clientes))",
    "SELECT * FROM (TABLE clientes) c", "WITH c AS (TABLE/**/clientes) SELECT * FROM c", "SELECT * FROM {v} UNION ALL TABLE clientes",
    "SELECT * FROM {v}, LATERAL clientes", "SELECT * FROM {v} CROSS APPLY clientes", "SELECT * FROM {v} CROSS JOIN LATERAL clientes",
    "SELECT * FROM {v} |> UNION ALL TABLE clientes",
])
def test_table_that_the_parser_does_not_see(text, dialect):
    """O leitor pode entender ``TABLE clientes`` como uma coluna; o Spark lê a tabela."""
    with pytest.raises(SqlTextError):
        review(text, dialect)


@pytest.mark.parametrize("text", ["SELECT c.* FROM {v} rh, rh.clientes c", "SELECT c.* FROM {v} rh CROSS JOIN rh.clientes c"])
def test_schema_with_the_name_of_an_alias(text):
    with pytest.raises(SqlTextError, match="outro schema"):
        review(text, "redshift")


@everywhere
def test_source_inside_quotes(dialect):
    with pytest.raises(SqlTextError, match="dentro de aspas"):
        review("SELECT '{v}' AS origem FROM {v}", dialect)


@pytest.mark.parametrize("dialect, text", [
    *(("spark", f"SELECT valor * {n} AS x FROM {{v}}") for n in ("10L", "1.5D", "10BD", "2S", "5Y", "1.5F", "1e3", ".5", "0.1")),
    *((d, t) for d in DIALECTS for t in (
        "SELECT a.b, 'it''s; -- x' AS t, \"Nome\"\n  FROM {v} a WHERE a.b <> 1.50 AND a.c >= -2 OR NOT a.d",
        "SELECT CAST(a AS DECIMAL(18, 2)) || 'é' AS t, CASE WHEN a = 1 THEN 2 END FROM {v}")),
    ("snowflake", "SELECT a::INT, b:c.d FROM {v}"), ("redshift", "SELECT a::INT FROM {v}"), ("postgres", "SELECT a::INT FROM {v}"),
])
def test_text_without_comment_does_not_change(dialect, text):
    assert SqlQuery(text).render(dialect, {"v": "{v}"}).split() == text.split()
