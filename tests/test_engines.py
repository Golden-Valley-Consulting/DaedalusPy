"""Polars é o motor padrão, o pandas é opção, e a partição gravada em partes pelo Spark vale para a lib e o CLI."""
from __future__ import annotations

import io
import re
from datetime import date, datetime
from decimal import Decimal as PyDecimal

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from daedaluspy.generators.render import content_digest
from daedaluspy.generators.upgrade import (
    add_extras,
    add_polars,
    keep_pandas_checks,
    keep_pandas_engine,
    keep_pandas_in_spark_tests,
    keep_pandas_tests,
    pandas_left,
    plan_edit,
)
from daedaluspy.governance.audit import LakeAudit
from daedaluspy.governance.retention import run_retention
from daedaluspy.governance.subject import find_subject
from daedaluspy.lib_template import TEMPLATE_VERSION
from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    Decimal,
    EntityDeclarationError,
    HandlerFactory,
    LocalContainer,
    Retention,
    SaveByDate,
    check,
    rules,
)
from daedaluspy.lib_template.data.base.handlers import ParquetParts
from daedaluspy.lib_template.governance import Category, Personal
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.tools.frames import concat_frames, frame_attrs, to_pandas, to_polars, with_attrs
from daedaluspy.pipeline_template.base import (
    Engine,
    FlowBuilder,
    PipelineConfig,
    PipelineData,
    PipelineFailed,
    ProcessStep,
    Source,
    StepFailed,
    Target,
)
from tests.cli_fixtures import _json, _ok, _seed_lake
from tests.governance_helpers import TEMPLATE_LIB, cpf, govern_shop
from tests.lib_fixtures import FATURAMENTO, MASK, Domains, recording_logger

DAY = datetime(2026, 12, 18)
CPF_A, CPF_B = cpf("271828182"), cpf("314159265")


class Conta(BaseEntity):
    """Conta por dia, com uma regra em cada biblioteca."""

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
        VALOR = Column("valor", Decimal(12, 2), rules=[rules.ge(0)])
        DIA = Column("dia", date)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "conta"
        self.filename = "conta"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.primary_key = (self.Columns.ID,)
        self.subject_key = self.Columns.CPF
        self.domain = Domains.VENDAS
        self.retention = Retention(days=30)

    @check(severity="error")
    def em_polars(self, df):
        """Valor abaixo de 1000."""
        return df.filter(pl.col("valor") >= 1000)

    @check(severity="error", engine="pandas")
    def em_pandas(self, df):
        """Valor diferente de 13."""
        assert isinstance(df, pd.DataFrame)
        return df[df["valor"] == PyDecimal("13.00")]


@pytest.fixture
def lake(tmp_path):
    return LocalContainer(tmp_path / "lake", "datalake")


def _frame(*ids, value="10.50"):
    return pl.DataFrame({"id": list(ids), "cpf": [CPF_A, CPF_B, None][:len(ids)], "valor": [PyDecimal(value)] * len(ids),
                         "dia": [date(2026, 12, 18)] * len(ids)})


# ---------------------------------------------------------------------------
# Lib: Polars por dentro, os dois na entrada
# ---------------------------------------------------------------------------
class TestLib:
    def test_reads_polars_and_accepts_both(self, lake):
        Conta(DAY).write_data_by_date(_frame(1, 2), lake, MASK)
        from_polars = Conta(DAY).read_data_by_date(lake, MASK)
        Conta(DAY).write_data_by_date(to_pandas(_frame(1, 2)), lake, MASK)
        from_pandas = Conta(DAY).read_data_by_date(lake, MASK)
        assert isinstance(from_polars, pl.DataFrame) and from_polars["valor"].dtype == pl.Decimal(12, 2)
        assert_frame_equal(from_polars, from_pandas)
        assert isinstance(Conta.fake(rows=2), pl.DataFrame) and isinstance(Conta.fake(rows=2, engine="pandas"), pd.DataFrame)

    @pytest.mark.parametrize("value, rule", [("1000.00", "em_polars"), ("13.00", "em_pandas")])
    def test_checks_in_both_libraries(self, lake, value, rule):
        with pytest.raises(ContractError, match=rule):
            Conta(DAY).write_data_by_date(_frame(1, value=value), lake, MASK)

    def test_pandas_filter_in_a_polars_check_says_what_to_do(self):
        class Antiga(Conta):
            """Regra escrita no estilo do pandas."""

            @check(severity="error")
            def estilo_pandas(self, df):
                """Filtro por máscara."""
                return df[df["valor"] > 5]

        # Com 4 linhas e 4 colunas, o Polars toma a máscara por uma escolha de colunas e não reclama
        for values in (["10.50"] * 3, ["10.50", "1.00", "10.50", "1.00"], ["1.00"] * 4):
            frame = pl.concat([_frame(1, value=value) for value in values])
            with pytest.raises(TypeError, match='engine="pandas"'):
                Antiga(DAY).validate(frame)
        with pytest.raises(EntityDeclarationError, match="engine"):
            check(severity="error", engine="duckdb")(lambda self, df: df)

    def test_pandas_types_survive_the_conversion(self):
        frame = pd.DataFrame({
            "inteiro": pd.array([1, None], dtype="Int64"), "real": [1.5, float("nan")], "texto": ["a", None],
            "decimal": [PyDecimal("1.20"), None], "dia": [date(2026, 1, 2), None], "logico": pd.array([True, None], dtype="boolean"),
            "hora": pd.to_datetime(["2026-01-02 03:04:05.123456", None]),
        })
        frame.attrs = {"marca": 1}
        got = to_polars(frame)
        assert got.row(0) == (1, 1.5, "a", PyDecimal("1.20"), date(2026, 1, 2), True, datetime(2026, 1, 2, 3, 4, 5, 123456))
        assert got.row(1) == (None,) * 7 and frame_attrs(got) == {"marca": 1}
        assert to_polars(to_pandas(got)).equals(got) and to_pandas(got).attrs == {"marca": 1}
        with pytest.raises(ValueError, match="repetido: a"):
            to_polars(pd.DataFrame([[1, 2]], columns=["a", "a"]))
        with pytest.raises(TypeError, match="recebeu list"):
            to_polars([1])

    def test_marker_and_concat(self):
        one = with_attrs(pl.DataFrame({"a": [1], "b": ["x"]}), {"m": 1})
        two = pl.DataFrame({"a": ["y"], "c": [2]})
        assert frame_attrs(one.with_columns(z=1)) == {}  # uma operação devolve outro objeto, sem marcador
        both = concat_frames([one, two])
        assert both["a"].to_list() == ["1", "y"] and both["c"].to_list() == [None, 2] and frame_attrs(both) == {"m": 1}


# ---------------------------------------------------------------------------
# Pipeline: o DataFrame que o step recebe é o do motor
# ---------------------------------------------------------------------------
class _Dobra(ProcessStep):
    """Dobra o valor na biblioteca do motor."""

    def __init__(self, contas):
        super().__init__(reads=[contas])
        self.contas = contas

    def execute(self, data):
        contas = data.read(self.contas)
        if isinstance(contas, pl.DataFrame):
            return contas.with_columns(valor=pl.col("valor") * 2)
        return contas.assign(valor=contas["valor"] * 2)


class _Preguicoso(_Dobra):
    def execute(self, data):
        return data.read(self.contas).lazy()


class _Trocado(_Dobra):
    def execute(self, data):
        frame = data.read(self.contas)
        return to_pandas(frame) if isinstance(frame, pl.DataFrame) else to_polars(frame)


def _flow(lake, step=_Dobra, **engine):
    class ContaRaw(Conta):
        """A fonte."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.path_prefix = "origem"

    ContaRaw(DAY).write_data_by_date(_frame(1, 2), lake, MASK)
    config = PipelineConfig(name="contas_conta_clear", logger=recording_logger(), success_message="ok", error_message="erro",
                            mask_key=MASK, **engine)
    config.contas = Source(ContaRaw, client=lake)
    config.target = Target(Conta, client=lake)
    return FlowBuilder(config, steps=[step(config.contas)])


class TestPipeline:
    def test_polars_is_the_default_and_pandas_gives_the_same_result(self, lake):
        flow = _flow(lake)
        assert flow.config.engine is Engine.POLARS
        flow.run(DAY.date())
        assert isinstance(flow.data.target, pl.DataFrame)
        default = Conta(DAY).read_data_by_date(lake, MASK)
        flow = _flow(lake, engine=Engine.PANDAS)
        flow.run(DAY.date())
        assert isinstance(flow.data.target, pd.DataFrame)
        assert_frame_equal(default, Conta(DAY).read_data_by_date(lake, MASK))
        assert default["valor"].to_list() == [PyDecimal("21.00")] * 2 and all(v.startswith("h1:") for v in default["cpf"])

    @pytest.mark.parametrize("step, engine, message", [
        (_Preguicoso, Engine.POLARS, r"LazyFrame \(faltou o \.collect\(\)\?\)"),
        (_Trocado, Engine.POLARS, "do pandas, e o motor do config é polars"),
        (_Trocado, Engine.PANDAS, "do polars, e o motor do config é pandas"),
    ])
    def test_wrong_frame_says_what_to_do(self, lake, step, engine, message):
        with pytest.raises(PipelineFailed) as caught:
            _flow(lake, step, engine=engine).run(DAY.date())
        assert re.search(message, str(caught.value.cause) + str(caught.value))

    def test_step_test_uses_the_engine_of_the_config(self, lake):
        contas = Source(Conta, client=lake)
        for engine, kind in ((Engine.POLARS, pl.DataFrame), (Engine.PANDAS, pd.DataFrame)):
            data = PipelineData.for_test(engine=engine).add(contas, _frame(1))
            assert isinstance(_Dobra(contas).run(data).output, kind)
        with pytest.raises(StepFailed):
            _Preguicoso(contas).run(PipelineData.for_test().add(contas, _frame(1)))


# ---------------------------------------------------------------------------
# Partição em partes: o que o Spark grava, lido e tratado sem Spark
# ---------------------------------------------------------------------------
def _as_parts(lake, day=DAY, frames=None):
    """A partição do dia em partes, como o Spark grava: cada nó, um arquivo; a lista por último."""
    entity = Conta(day)
    path = entity.path_by_date()
    parts = ParquetParts(entity.storage_provider, lake, path)
    folder = parts.new_folder()
    for n, frame in enumerate(frames or [_frame(1), _frame(2, 3)]):
        buffer = io.BytesIO()
        entity.file_handler.write_data(entity.mask(entity.conform(frame), MASK), buffer)
        lake.write_bytes(f"{folder}/part-{n:05d}.snappy.parquet", buffer.getvalue())
    parts.publish(folder)
    return parts


class TestParts:
    def test_read_exists_and_latest_partition(self, lake):
        parts = _as_parts(lake)
        entity = Conta(DAY)
        assert len(parts.paths()) == 2 and entity.path_exists(parts.path, lake) and not lake.exists(parts.path)
        got = entity.read_data_by_date(lake, MASK)
        assert got["id"].to_list() == [1, 2, 3] and frame_attrs(got)[M.MASKED_ATTR] == {"cpf": "hmac"}
        assert all(ParquetParts.owner(p) == parts.path for p in [*parts.paths(), parts.manifest, parts.path])
        entity.write_data_by_date(_frame(9), lake, MASK)  # volta a ser um arquivo só
        assert lake.list_paths("clear") == [parts.path]
        assert entity.read_data_by_date(lake, MASK)["id"].to_list() == [9]

    def test_unpublished_folder_is_not_data(self, lake):
        parts = _as_parts(lake)
        folder = parts.new_folder()
        lake.write_bytes(f"{folder}/part-00000.parquet", b"gravacao interrompida")
        assert Conta(DAY).read_data_by_date(lake, MASK)["id"].to_list() == [1, 2, 3]
        parts.drop(folder)
        assert not lake.list_paths(folder)
        with pytest.raises(Exception, match="nenhuma parte"):
            parts.publish(parts.new_folder())

    def test_audit_retention_and_subject(self, lake):
        old = _as_parts(lake, datetime(2026, 10, 1))
        new = _as_parts(lake)
        report = LakeAudit([("corp", Conta(DAY))], lambda _e: lake, date(2026, 12, 18)).run()
        assert not {f.code for f in report.findings} & {"LAKE-02", "LAKE-10", "LAKE-11"}, report.findings
        found = find_subject(CPF_A, [Conta], lambda _e: lake, MASK, TEMPLATE_LIB)
        assert found.found and found.complete
        assert run_retention([Conta], lake, date(2026, 12, 20), TEMPLATE_LIB, apply=True).ok
        assert old.paths() == [] and not lake.list_paths("clear/conta/2026/10")
        assert len(new.paths()) == 2 and len(Conta(DAY).read_data_by_date(lake, MASK)) == 3


# ---------------------------------------------------------------------------
# Upgrade: o código em pandas de quem já usa a lib continua em pandas
# ---------------------------------------------------------------------------
CONFIG = '''from .base import PipelineConfig, Source, Target


class C(PipelineConfig):
    def __init__(self, lake):
        super().__init__(
            name="a_b_clear",
        )
'''


class TestUpgradeText:
    def test_engine(self):
        got = keep_pandas_engine(CONFIG)
        assert "from .base import Engine, PipelineConfig, Source, Target\n" in got
        assert '        super().__init__(\n            name="a_b_clear",\n            engine=Engine.PANDAS,\n        )' in got
        assert keep_pandas_engine(got) == got
        spark = CONFIG.replace('name="a_b_clear",', 'name="a_b_clear", engine=Engine.SPARK,')
        assert keep_pandas_engine(spark) == spark

    def test_checks(self):
        text = ('from lib.data.base import Rule, check as regra\n\n\nclass A:\n    @regra("warn")  # sem engine=\n'
                '    def a(self, df):\n        ...\n\n    @regra()\n    def b(self, df):\n        ...\n\n'
                '    X = Rule(\n        "x",\n        "custom",\n        lambda s: s.notna(),  # nulo, não\n    )\n')
        got = keep_pandas_checks(text)
        assert '@regra("warn", engine="pandas")  # sem' in got and '@regra(engine="pandas")' in got
        assert '        lambda s: s.notna(),  # nulo, não\n        engine="pandas",\n    )' in got
        assert keep_pandas_checks(got) == got

    def test_tests(self):
        text = ('from ..base import PipelineData, Source\n\n\ndef test_x():\n    data = PipelineData.for_test()\n'
                '    data = PipelineData.for_test(target=V.fake(rows=3)).add(f, C.fake())\n')
        got = keep_pandas_tests(text)
        assert "from ..base import Engine, PipelineData, Source" in got and "for_test(engine=Engine.PANDAS)\n" in got
        assert 'for_test(target=V.fake(rows=3, engine="pandas"), engine=Engine.PANDAS).add(f, C.fake(engine="pandas"))' in got
        assert keep_pandas_tests(got) == got

    def test_engine_goes_last_and_the_import_may_span_lines(self):
        text = ('from vendas.base import (\n    PipelineData,\n    Source,\n)\n\n\ndef test_x():\n'
                '    pedidos = Pedido.fake(20, seed=1)\n    PipelineData.for_test(pedidos)\n')
        got = keep_pandas_tests(text)
        assert 'fake(20, seed=1, engine="pandas")' in got and "for_test(pedidos, engine=Engine.PANDAS)" in got
        assert "from vendas.base import Engine\n" in got
        config = 'from .base import PipelineConfig\n\n\nclass C(PipelineConfig):\n    def __init__(self):\n        # engine= é o padrão\n        super().__init__(name="a_b_raw", tags=("a",))\n'
        assert 'tags=("a",), engine=Engine.PANDAS)' in keep_pandas_engine(config)
        spark = 'df = spark.createDataFrame(V.fake(rows=2))\nother = V.fake()\n'
        assert keep_pandas_in_spark_tests(spark) == 'df = spark.createDataFrame(V.fake(rows=2, engine="pandas"))\nother = V.fake()\n'

    def test_broken_edit_is_refused_and_leftovers_are_shown(self):
        assert plan_edit("a.py", "x = 1\n", lambda text: "x = = 1\n", "").action == "recusado"
        assert plan_edit("a.py", "x = = 1\n", keep_pandas_checks, "").action == "aviso"
        assert pandas_left("a = V().read_data_by_date(lake)\nb = V.fake(engine='pandas')\nc = V.fake()\n") == [1, 3]

    def test_extras(self):
        old = 'EXTRAS = {\n    "azure": ["x"],\n}\n'
        got = add_extras(old)
        assert '"azure": ["x"],' in got and '"unity": [' in got and add_extras(got) == got

    def test_requirements(self):
        got = add_polars("# base\npandas>=1.5\npyarrow>=14\n")
        assert re.search(r"^polars\S*\npandas>=1\.5$", got, re.M) and add_polars(got) == got
        assert add_polars("pyarrow>=14\n").splitlines()[-1].startswith("polars")


def _age(path):
    """O arquivo base como a 2.1.1 o teria gravado: intacto, com o carimbo dela."""
    first, body = path.read_text(encoding="utf-8").split("\n", 1)
    relative = first.split("daedaluspy-template: ", 1)[1].split(" ", 1)[0]
    path.write_text(f"# daedaluspy-template: {relative} v2.1.1 sha256:{content_digest(body)}\n{body}", encoding="utf-8")


@pytest.mark.usefixtures("cli_env")
def test_upgrade_keeps_a_pandas_project_running(shop, cli_runner):
    """Um projeto da 2.1.1, com step, teste e @check em pandas: o upgrade ajusta, e tudo roda igual."""
    govern_shop(shop)
    pipeline = shop / "jobs" / "loja_vendas_clear"
    entity = shop / "shop" / "data" / "clear" / "vendas.py"
    text = entity.read_text(encoding="utf-8").replace("    SaveByDate,\n", "    SaveByDate,\n    check,\n")
    entity.write_text(text + '\n    @check(severity="error")\n    def positivo(self, df):\n        """Valor positivo."""\n'
                      '        return df[df["valor"] < 0]\n', encoding="utf-8")
    steps = pipeline / "steps.py"
    source = steps.read_text(encoding="utf-8").replace("import polars as pl", "import pandas as pd").replace("pl.", "pd.")
    source = source.replace('.rename({"id_cliente"', '.rename(columns={"id_cliente"').replace(".join(clientes", ".merge(clientes")
    steps.write_text(source, encoding="utf-8")
    test = pipeline / "tests" / "test_adiciona_cliente.py"
    test.write_text(test.read_text(encoding="utf-8").replace(".with_columns(cliente_id=1)", ".assign(cliente_id=1)"), encoding="utf-8")
    config = pipeline / "config.py"
    config.write_text(config.read_text(encoding="utf-8").replace("Engine.POLARS", "Engine.PANDAS"), encoding="utf-8")
    for requirements in (shop / "shop" / "requirements.txt", pipeline / "requirements.txt"):
        requirements.write_text(re.sub(r"^polars.*\n", "", requirements.read_text(encoding="utf-8"), flags=re.M), encoding="utf-8")
    _age(shop / "shop" / "data" / "base" / "__init__.py")
    _age(pipeline / "base" / "__init__.py")

    plan = _ok(cli_runner(["upgrade", "--dry-run"]))["stdout"]
    assert "ajustar    data/clear/vendas.py" in plan and "ajustar    tests/test_adiciona_cliente.py" in plan
    assert '@check(severity="error")' in entity.read_text(encoding="utf-8")
    _ok(cli_runner(["upgrade"]))
    assert '@check(severity="error", engine="pandas")' in entity.read_text(encoding="utf-8")
    assert "engine=Engine.PANDAS" in test.read_text(encoding="utf-8")
    assert "polars" in (pipeline / "requirements.txt").read_text(encoding="utf-8")
    assert f"v{TEMPLATE_VERSION}" in (pipeline / "base" / "__init__.py").read_text(encoding="utf-8")
    assert "nada a fazer" in _ok(cli_runner(["upgrade"]))["stdout"]

    unit = _ok(cli_runner(["test", "--unit", "loja_vendas_clear"]))
    assert "passed" in unit["stdout"] + unit["stderr"]
    _seed_lake(shop)
    run = _json(_ok(cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18", "--json"])))
    assert run["exit_code"] == 0
    _ok(cli_runner(["create-step", "loja_vendas_clear", "OutroPasso"]))  # step novo nasce no motor do config
    assert "class OutroPasso" in steps.read_text(encoding="utf-8") and "pl.DataFrame" not in steps.read_text(encoding="utf-8")


@pytest.mark.usefixtures("cli_env")
def test_upgrade_leaves_a_polars_pipeline_alone(shop, cli_runner):
    """Base com carimbo antigo, mas o config já diz Polars: nenhum teste vira pandas."""
    pipeline = shop / "jobs" / "loja_vendas_clear"
    _age(pipeline / "base" / "__init__.py")
    plan = _ok(cli_runner(["upgrade"]))["stdout"]
    assert "atualizar  base/__init__.py" in plan and "ajustar" not in plan
    assert "pandas" not in (pipeline / "tests" / "test_adiciona_cliente.py").read_text(encoding="utf-8")
