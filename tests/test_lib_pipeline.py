"""Base do pipeline da lib gerada (``pipeline_template/base/``), testada importando direto."""
import importlib.util
import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime

import polars as pl
import pytest

from daedaluspy.lib_template.data.base import LocalStorageProvider
from daedaluspy.lib_template.governance import Category, Personal
from daedaluspy.lib_template.tools.logger import Logger, ResultStatus
from daedaluspy.pipeline_template.base import (
    DataCheckFailed,
    Engine,
    FlowBuilder,
    LogNotDelivered,
    OwnershipMissing,
    PipelineConfig,
    PipelineConfigError,
    PipelineData,
    PipelineError,
    PipelineFailed,
    ProcessStep,
    RunSummary,
    Source,
    SourceNotFound,
    StepFailed,
    StepMetric,
    StepStatus,
    Target,
    UnknownSource,
    Window,
    WriteMode,
)
from tests.frame_helpers import put
from tests.lib_fixtures import (
    MASK,
    AdicionaCliente,
    BrokenDestination,
    CalculaValorLiquido,
    Cliente,
    CriaVendaPorItem,
    Domains,
    FechamentoMensal,
    NotaFiscalCsv,
    PedidoVenda,
    PosicaoEstoque,
    RecordingDestination,
    VendaCliente,
    VendaClienteConfig,
    VendaClienteFlow,
    recording_logger,
    venda_config,
    venda_flow,
)

V, C = VendaCliente.Columns, Cliente.Columns
DIA = date(2026, 12, 18)
SAIDA = "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet"


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path / "lake", "datalake").client()


@pytest.fixture
def results_dir(tmp_path):
    return tmp_path / ".daedaluspy"


def _seed(lake, extra_pedido=False):
    Cliente(date_reference=datetime(2026, 12, 17)).write_data_by_date(Cliente.fake(rows=3, seed=1), lake, MASK)
    pedidos = pl.DataFrame({
        "id_pedido": [1, 1, 2, 3], "item": [1, 2, 1, 1], "cliente_id": [1, 1, 2, 3],
        "valor": ["10.00", "20.50", "5", "7"], "desconto": [1, None, 0, 0],
        "status": ["faturado", "aberto", "cancelado", "faturado"], "data_pedido": ["2026-12-18"] * 4,
    })
    if extra_pedido:
        pedidos = pl.concat([pedidos, pl.DataFrame([[9, 1, 99, "1", 0, "aberto", "2026-12-18"]], schema=pedidos.schema,
                                                  orient="row")])
    PedidoVenda(date_reference=datetime(2026, 12, 18)).write_data_by_date(pedidos, lake, MASK)


def _records(flow):
    """Os registros que o logger do config recebeu."""
    return flow.config.logger.destinations[0].records


def _config(name="vendas_venda_cliente_clear", target=None, logger=None, **sources):
    """Um PipelineConfig montado em objeto, como o __init__ de um config gerado, e já validado."""
    config = PipelineConfig(name=name, logger=logger or recording_logger(),
                            success_message="Success: teste.", error_message="Error: teste.", mask_key=MASK)
    for attribute, source in (sources or {"pedidos": Source(PedidoVenda)}).items():
        setattr(config, attribute, source)
    config.target = target if target is not None else Target(VendaCliente)
    config.validate()
    return config


class TestPipelineConfig:
    def test_describe(self):
        info = venda_config(None).describe()
        assert info["target"]["entity"] == "VendaCliente" and info["target"]["tier"] == "clear"
        assert info["sources"]["clientes"]["window"] == "latest()"
        assert info["sources"]["clientes"]["columns"] == ["id_cliente", "nome", "uf"]
        assert list(info["sources"]) == ["pedidos", "clientes"]  # a ordem dos atributos do __init__

    def test_valid(self):
        assert _config().name == "vendas_venda_cliente_clear"

    @pytest.mark.parametrize("name", ["VendasClear", "vendas_clear", "vendas_venda_cliente_model", "Vendas_x_clear"])
    def test_name_pattern_and_tier(self, name):
        with pytest.raises(PipelineConfigError):
            _config(name=name)

    def test_target_required(self):
        with pytest.raises(PipelineConfigError, match="exatamente um alvo"):
            _config(target=[Target(VendaCliente)])

    def test_medallion_direction(self):
        with pytest.raises(PipelineConfigError, match="não lê model"):
            _config(f=Source(FechamentoMensal, path_sufix="x"))

    def test_model_cannot_read_raw(self):
        with pytest.raises(PipelineConfigError, match="não lê raw"):
            _config(name="fin_fechamento_model", target=Target(FechamentoMensal, path_sufix="x"))

    def test_sufix_source_needs_path_sufix(self):
        with pytest.raises(PipelineConfigError, match="path_sufix"):
            _config(name="fin_fechamento_model", target=Target(FechamentoMensal, path_sufix="x"),
                    f=Source(FechamentoMensal))
        with pytest.raises(PipelineConfigError, match="window"):
            _config(name="fin_fechamento_model", target=Target(FechamentoMensal, path_sufix="x"),
                    f=Source(FechamentoMensal, path_sufix="x", window=Window.day()))

    def test_source_rejects_non_entity(self):
        with pytest.raises(PipelineConfigError):
            Source(dict)

    def test_each_file_only_for_save_by_file(self):
        with pytest.raises(PipelineConfigError, match="SaveByFile"):
            _config(p=Source.each_file(PedidoVenda))

    def test_same_source_in_two_attributes(self):
        pedidos = Source(PedidoVenda)
        with pytest.raises(PipelineConfigError, match="dois atributos"):
            _config(pedidos=pedidos, outra=pedidos)

    def test_logger_and_messages_are_required(self):
        """O config recebe o logger e as mensagens do log; nada tem valor padrão escondido."""
        with pytest.raises(PipelineConfigError, match="logger=None"):
            config = PipelineConfig(name="vendas_venda_cliente_clear", logger=None,
                                    success_message="ok", error_message="erro")
            config.target = Target(VendaCliente)
            config.validate()
        for attribute in ("success_message", "error_message"):
            config = PipelineConfig(name="vendas_venda_cliente_clear", logger=recording_logger(),
                                    success_message="ok", error_message="erro")
            setattr(config, attribute, "  ")
            config.target = Target(VendaCliente)
            with pytest.raises(PipelineConfigError, match=f"{attribute} vazio"):
                config.validate()

    def test_spark_needs_the_session_it_receives(self):
        config = PipelineConfig(name="vendas_venda_cliente_clear", logger=recording_logger(),
                                success_message="ok", error_message="erro", engine=Engine.SPARK)
        config.target = Target(VendaCliente)
        with pytest.raises(PipelineConfigError, match="spark_session=spark"):
            config.validate()


class TestPipelineData:
    def test_unknown_and_undeclared_source(self):
        pedidos, clientes = Source(PedidoVenda), Source(Cliente)
        data = PipelineData.for_test().add(pedidos, pl.DataFrame({"a": [1]})).add(clientes, pl.DataFrame())
        with pytest.raises(UnknownSource, match="Fonte PosicaoEstoque não foi coletada. Fontes: PedidoVenda, Cliente."):
            data.read(Source(PosicaoEstoque))
        with pytest.raises(UnknownSource, match="read espera o Source"):
            data.read("pedidos")
        view = data.for_step(CriaVendaPorItem(pedidos=pedidos))
        assert view.read(pedidos)["a"].to_list() == [1]
        with pytest.raises(UnknownSource, match="não recebeu a fonte Cliente"):
            view.read(clientes)
        with pytest.raises(PipelineError, match="não na visão do step"):
            view.add(clientes, pl.DataFrame())

    def test_sources_are_read_only(self):
        df = pl.DataFrame({"a": [1]})
        pedidos = Source(PedidoVenda)
        data = PipelineData.for_test().add(pedidos, df)
        copy = data.read(pedidos)
        copy.insert_column(1, pl.Series("b", [2]))
        assert "b" not in df.columns
        with pytest.raises(TypeError):
            data._sources["x"] = df

    def test_target_starts_empty(self):
        assert PipelineData.for_test().target.is_empty()


class TestProcessStep:
    def test_run_records_result(self):
        data = PipelineData.for_test(target=VendaCliente.fake(rows=20, seed=1))
        result = CalculaValorLiquido().run(data)
        target = result.output
        assert (target[V.VALOR_LIQUIDO] == target[V.VALOR] - target[V.DESCONTO]).all()
        assert result.status is StepStatus.SUCCESS and result.rows_in == result.rows_out == 20
        assert data.target is target and result.metrics == ()

    def test_adiciona_cliente_nao_duplica(self):
        clientes = Source(Cliente)
        data = PipelineData.for_test(
            target=VendaCliente.fake(rows=20, seed=1)[[V.ID_PEDIDO, V.ITEM, V.CLIENTE_ID]],
        ).add(clientes, Cliente.fake(rows=5, seed=1))
        result = AdicionaCliente(clientes=clientes).run(data)
        assert len(result.output) == 20
        assert "nome_cliente" in result.columns_added and result.reads == ("Cliente",)

    def test_step_must_return_dataframe(self):
        class Ruim(ProcessStep):
            def execute(self, data):
                return None

        with pytest.raises(StepFailed, match="devolveu NoneType") as info:
            Ruim().run(PipelineData.for_test(), number=2, total=3)
        assert info.value.number == 2 and info.value.result.status is StepStatus.FAILED

    def test_reads_must_be_a_list_of_sources(self):
        class Le(ProcessStep):
            def __init__(self, fontes):
                super().__init__(reads=fontes)

            def execute(self, data):
                return data.target

        with pytest.raises(PipelineConfigError, match="lista de Source"):
            Le(Source(PedidoVenda))
        with pytest.raises(PipelineConfigError, match="recebe os Source do config"):
            Le(["pedidos"])
        assert Le([Source(PedidoVenda)]).reads == ("PedidoVenda",)

    def test_step_cannot_assign_target(self):
        class Ruim(ProcessStep):
            def execute(self, data):
                data.target = pl.DataFrame()
                return data.target

        with pytest.raises(StepFailed, match="não atribua"):
            Ruim().run(PipelineData.for_test())


class TestStepMetrics:
    """``add_metric``: o step registra número no resumo do run (o metadata do StepResult da 1.x)."""

    class ContaCancelados(ProcessStep):
        """Tira os cancelados e conta quantos saíram."""

        def execute(self, data):
            cancelados = int((data.target["status"] == "cancelado").sum())
            self.add_metric("itens_cancelados", cancelados)
            self.add_metric("taxa_cancelados", cancelados / len(data.target))
            return data.target.filter(data.target["status"] != "cancelado")

    def test_metric_goes_to_the_step_result(self):
        frame = pl.DataFrame({"status": ["aberto", "cancelado", "cancelado", "faturado"]})
        step = self.ContaCancelados()
        result = step.run(PipelineData.for_test(target=frame))
        assert result.metrics == (StepMetric("ContaCancelados", "itens_cancelados", 2),
                                  StepMetric("ContaCancelados", "taxa_cancelados", 0.5))
        assert result.to_dict()["metrics"] == [
            {"step": "ContaCancelados", "name": "itens_cancelados", "value": 2},
            {"step": "ContaCancelados", "name": "taxa_cancelados", "value": 0.5},
        ]
        assert "itens_cancelados = 2" in result.format()
        again = step.run(PipelineData.for_test(target=frame.head(1)))  # cada run começa sem métricas
        assert [m.value for m in again.metrics] == [0, 0.0]

    @pytest.mark.parametrize(("name", "value", "message"), [
        ("Itens Cancelados", 1, "nome de métrica inválido"),
        ("itens", True, "recebeu bool"),
        ("itens", "2", "recebeu str"),
        ("itens", None, "recebeu NoneType"),
    ])
    def test_metric_is_a_named_number(self, name, value, message):
        class Mede(ProcessStep):
            def execute(self, data):
                self.add_metric(name, value)
                return data.target

        with pytest.raises(StepFailed, match=message):
            Mede().run(PipelineData.for_test())

    def test_metric_name_once_per_run(self):
        class Repete(ProcessStep):
            def execute(self, data):
                self.add_metric("linhas", 1)
                self.add_metric("linhas", 2)
                return data.target

        with pytest.raises(StepFailed, match="já foi registrada") as info:
            Repete().run(PipelineData.for_test())
        assert [m.value for m in info.value.result.metrics] == [1]  # a que entrou fica no resultado da falha


class TestFlowBuilderValidation:
    def test_reads_must_exist(self):
        config = venda_config(None)

        class Le(ProcessStep):
            def __init__(self, fonte):
                super().__init__(reads=[fonte])

            def execute(self, data):
                return data.target

        with pytest.raises(PipelineConfigError, match="lê PosicaoEstoque, que não é fonte de VendaClienteConfig"):
            FlowBuilder(config, [CriaVendaPorItem(config.pedidos), AdicionaCliente(config.clientes),
                                 Le(Source(PosicaoEstoque))])

    def test_unused_source(self):
        config = venda_config(None)
        with pytest.raises(PipelineConfigError, match="não lidas.*clientes"):
            FlowBuilder(config, [CriaVendaPorItem(config.pedidos)])

    def test_duplicate_step(self):
        config = venda_config(None)
        with pytest.raises(PipelineConfigError, match="duas vezes"):
            FlowBuilder(config, [CriaVendaPorItem(config.pedidos), AdicionaCliente(config.clientes),
                                 CriaVendaPorItem(config.pedidos)])

    def test_steps_must_be_instances(self):
        config = venda_config(None)
        with pytest.raises(PipelineConfigError, match="instanciado"):
            FlowBuilder(config, [CriaVendaPorItem, AdicionaCliente(config.clientes)])
        with pytest.raises(PipelineConfigError, match="na ordem de execução"):
            FlowBuilder(config, [])

    def test_step_must_call_super_init(self):
        config = venda_config(None)

        class SemSuper(ProcessStep):
            def __init__(self, pedidos):
                self.pedidos = pedidos

            def execute(self, data):
                return data.target

        with pytest.raises(PipelineConfigError, match="não chamou super"):
            FlowBuilder(config, [SemSuper(config.pedidos), AdicionaCliente(config.clientes)])

    def test_config_is_the_object(self):
        with pytest.raises(PipelineConfigError, match="o objeto, não a classe"):
            FlowBuilder(VendaClienteConfig, [CalculaValorLiquido()])

    def test_plan(self):
        flow = venda_flow(None)
        plan = flow.plan()
        assert plan.splitlines()[0] == "vendas_venda_cliente_clear → VendaCliente (clear)"
        assert "1  CriaVendaPorItem" in plan and "lê pedidos" in plan
        assert [s["name"] for s in flow.describe()["steps"]][-1] == "PedidoSemCliente"


class TestFlowRun:
    def test_run_end_to_end(self, lake, results_dir):
        _seed(lake)
        flow = venda_flow(lake, run_results_dir=results_dir)
        result = flow.run(DIA)
        assert result.ok and result.rows_written == 3
        assert result.target_path == SAIDA
        saved = VendaCliente(date_reference=datetime(2026, 12, 18)).read_data_by_date(lake, MASK)
        assert list(saved.columns) == VendaCliente.column_names()  # uf (coluna de trabalho) descartada
        assert saved["status"].to_list() == ["faturado", "aberto", "faturado"]
        assert saved["nome_cliente"].str.contains("^h1:[0-9a-f]{80}$").all()
        payload = json.loads((results_dir / "run_results.json").read_text())
        assert payload["status"] == "success" and payload["target"]["rows"] == 3
        kinds = [r["kind"] for r in payload["results"]]
        assert kinds == ["collect", "collect", "step", "step", "step", "step", "step", "validate", "save"]
        assert payload["summary"]["total_steps"] == 5 and payload["summary"]["rows_written"] == 3
        assert "OK em" in result.format()

    def test_run_without_results_dir_writes_no_file(self, lake, tmp_path):
        """Sem run_results_dir o resultado só volta no RunResult (a lib não procura pasta sozinha)."""
        _seed(lake)
        result = venda_flow(lake).run(DIA)
        assert result.ok and result.run_results_path is None
        assert not list(tmp_path.rglob("run_results.json"))

    def test_summary_and_results(self, lake):
        """O get_summary() e o get_results() da 1.x: contagem de steps, linhas lidas e gravadas."""
        _seed(lake)
        flow = venda_flow(lake)
        with pytest.raises(PipelineError, match="rode o flow antes"):
            flow.get_summary()
        result = flow.run(DIA)
        summary = flow.get_summary()
        assert isinstance(summary, RunSummary) and summary == result.summary
        assert (summary.total_steps, summary.successful_steps, summary.failed_steps) == (5, 5, 0)
        assert (summary.rows_read, summary.rows_written) == (7, 3)  # 4 pedidos + 3 clientes; 3 gravadas
        assert summary.status == "success" and summary.pipeline == "vendas_venda_cliente_clear"
        assert summary.format() == "5 steps (5 ok, 0 falhou) · 7 linhas lidas · 3 linhas gravadas"
        assert f"resumo: {summary.format()}" in result.format()
        assert [r.step for r in flow.get_results() if r.kind == "step"] == [s.name for s in flow.steps]

    def test_failed_step_writes_nothing(self, lake, results_dir):
        _seed(lake, extra_pedido=True)
        with pytest.raises(PipelineFailed) as info:
            venda_flow(lake, run_results_dir=results_dir).run(DIA)
        exc = info.value
        assert exc.exit_code == 3
        assert "FALHOU no step 5/5 PedidoSemCliente: 1 itens sem cliente" in str(exc)
        assert "nome_cliente=***" in str(exc)
        assert isinstance(exc.cause, StepFailed) and isinstance(exc.cause.cause, DataCheckFailed)
        assert not lake.exists(SAIDA)
        payload = json.loads((results_dir / "run_results.json").read_text())
        assert payload["status"] == "failed" and payload["results"][-1]["status"] == "failed"
        assert "Nada foi gravado em VendaCliente." in exc.run_result.format()
        summary = exc.run_result.summary
        assert (summary.total_steps, summary.successful_steps, summary.failed_steps) == (5, 4, 1)

    def test_missing_source_shows_path(self, lake):
        with pytest.raises(PipelineFailed, match="raw/vendas/pedido_venda/2026/12/2026.12.18/pedido_venda.csv") as info:
            venda_flow(lake).run(DIA)
        assert isinstance(info.value.cause, SourceNotFound) and info.value.exit_code == 1

    def test_source_without_client_stops_before_reading(self):
        """O cliente vem de quem monta o config; sem ele, o run para antes de ler e diz onde passar."""
        with pytest.raises(PipelineFailed, match="a fonte pedidos está sem client") as info:
            venda_flow(None).run(DIA)
        assert isinstance(info.value.cause, PipelineConfigError)
        assert "Como corrigir: passe o cliente que o config recebeu (client=lake)" in str(info.value)

    def test_run_until_returns_data_without_saving(self, lake):
        _seed(lake)
        flow = venda_flow(lake)
        data = flow.run_until(AdicionaCliente, DIA)
        assert "nome_cliente" in data.target.columns
        assert not lake.exists(SAIDA)
        assert _records(flow) == []  # depurar não loga
        with pytest.raises(PipelineError, match="não está"):
            venda_flow(lake).run_until("Inexistente", DIA)

    def test_debug_paths_check_the_data_without_assert(self):
        """
        run_until, run_file e o fluxo arquivo a arquivo (``EachFileRun.run``, ``EachFileRun.collect``) leem o
        PipelineData por ``_collected()``, verificação explícita: assert some com python -O. O módulo
        inteiro do pipeline fica sem ``assert``.
        """
        import ast
        import inspect
        import textwrap

        from daedaluspy.pipeline_template import base as pipeline_base

        for method in (FlowBuilder.run_until, FlowBuilder.run_file, pipeline_base.EachFileRun.run,
                       pipeline_base.EachFileRun.collect):
            source = textwrap.dedent(inspect.getsource(method))
            tree = ast.parse(source)
            assert not [node for node in ast.walk(tree) if isinstance(node, ast.Assert)], method.__name__
            assert "._collected()" in source, method.__name__
        module = ast.parse(inspect.getsource(pipeline_base))
        asserts = [node.lineno for node in ast.walk(module) if isinstance(node, ast.Assert)]
        assert asserts == [], f"assert em pipeline/base.py, linhas {asserts}"
        with pytest.raises(PipelineError, match="nada foi coletado; chame set_date_reference"):
            venda_flow(None)._collected()

    def test_fluent_api(self, lake):
        _seed(lake)
        flow = venda_flow(lake).set_date_reference("2026-12-18")
        preview = flow.collect().process(flow.steps[0]).preview(2)
        assert len(preview) == 2
        fresh = venda_flow(lake)
        with pytest.raises(PipelineError, match="collect"):
            fresh.process(fresh.steps[0])

    def test_contract_error_on_save_exit_3(self, lake):
        _seed(lake)

        class Quebra(ProcessStep):
            def execute(self, data):
                return data.target.with_columns(valor_liquido=pl.col("valor") + 100)

        config = venda_config(lake)
        flow = FlowBuilder(config, [CriaVendaPorItem(config.pedidos), AdicionaCliente(config.clientes), Quebra()])
        with pytest.raises(PipelineFailed, match="liquido_nao_passa_bruto") as info:
            flow.run(DIA)
        assert info.value.exit_code == 3

    def test_cli(self, lake, capsys):
        _seed(lake)
        assert venda_flow(lake).cli(["--date", "2026-12-18"]) == 0
        out = capsys.readouterr().out
        assert "OK em" in out and "resumo: 5 steps (5 ok, 0 falhou)" in out
        assert venda_flow(lake).cli(["--date", "2026-12-18", "--until", "AdicionaCliente"]) == 0
        assert "nada gravado" in capsys.readouterr().out
        assert venda_flow(lake).cli(["--date", "2026-12-19"]) == 1

    def test_cli_usage_in_portuguese(self, capsys):
        """O main gerado fala português: uso, opções, ajuda e erro de --date ausente (exit 2)."""
        with pytest.raises(SystemExit) as info:
            venda_flow(None).cli([])
        assert info.value.code == 2
        err = capsys.readouterr().err
        assert "uso: vendas_venda_cliente_clear" in err and "faltam os argumentos obrigatórios: --date" in err
        assert "Nada foi executado." in err and "the following arguments" not in err and "usage:" not in err
        with pytest.raises(SystemExit) as info:
            venda_flow(None).cli(["--help"])
        assert info.value.code == 0
        out = capsys.readouterr().out
        assert "opções:" in out and "mostra esta ajuda e sai" in out
        assert "options:" not in out and "show this help" not in out

    def test_source_and_target_share_entity_for(self):
        """Fonte e alvo montam a entidade pela mesma regra (um só entity_for, AUD-18)."""
        config = venda_config(None)
        source, target = config.pedidos, config.target
        assert type(source).entity_for is type(target).entity_for
        assert source.entity_for(DIA).path_by_date() == source.entity(DIA).path_by_date()
        assert source._entity_for(DIA).path_by_date() == source.entity_for(DIA).path_by_date()  # nome antigo


class TestRunLog:
    """O run entrega o resultado ao logger do config (o logger da 1.x): sucesso, erro e log que não chegou."""

    def test_success_is_logged_with_summary(self, lake):
        _seed(lake)
        flow = venda_flow(lake)
        result = flow.run(DIA)
        [record] = _records(flow)
        assert record.status is ResultStatus.SUCCESS
        assert record.message == "Success: Processamento de VendaCliente no vendas."
        assert record.correlation_id == result.invocation_id == flow.invocation_id
        assert record.context == {"pipeline": "vendas_venda_cliente_clear", "date_reference": "2026-12-18",
                                  "engine": "polars", "status": "success", "exit_code": 0}
        assert record.data["summary"] == result.summary.to_dict()
        assert record.data["target"]["path"] == SAIDA

    def test_failure_is_logged_with_error_type_only(self, lake):
        _seed(lake, extra_pedido=True)
        flow = venda_flow(lake)
        with pytest.raises(PipelineFailed):
            flow.run(DIA)
        [record] = _records(flow)
        assert record.status is ResultStatus.ERROR
        assert record.message == "Error: Processamento de VendaCliente no vendas."
        assert record.error_type == "DataCheckFailed" and record.context["exit_code"] == 3
        assert record.data["summary"]["failed_steps"] == 1
        assert "nome_cliente=***" in record.data["error"]  # a mensagem vai limpa, sem valor pessoal

    def test_log_not_delivered_fails_the_run(self, lake, results_dir):
        """Nada falha em silêncio: o alvo foi gravado, mas sem o log o run sai 1 e diz onde não chegou."""
        _seed(lake)
        logger = Logger([RecordingDestination(), BrokenDestination()])
        flow = venda_flow(lake, run_results_dir=results_dir, logger=logger)
        with pytest.raises(LogNotDelivered) as info:
            flow.run(DIA)
        exc = info.value
        assert exc.exit_code == 1 and not exc.run_result.ok
        assert exc.run_result.log_error == "log não entregue em: BrokenDestination (ConnectionError)"
        assert lake.exists(SAIDA)  # o dado foi gravado; o que faltou foi o log
        assert len(logger.destinations[0].records) == 1  # os outros destinos recebem
        payload = json.loads((results_dir / "run_results.json").read_text())
        assert payload["log_error"] and payload["exit_code"] == 1 and payload["status"] == "success"
        assert "LOG NÃO ENTREGUE" in exc.run_result.format()

    def test_log_not_delivered_on_failure_keeps_the_original_error(self, lake):
        _seed(lake, extra_pedido=True)
        flow = venda_flow(lake, logger=Logger([BrokenDestination()]))
        with pytest.raises(PipelineFailed) as info:
            flow.run(DIA)
        assert info.value.exit_code == 3 and isinstance(info.value.cause, StepFailed)
        assert info.value.run_result.log_error.startswith("log não entregue em: BrokenDestination")

    def test_cli_exit_1_when_log_not_delivered(self, lake, capsys):
        _seed(lake)
        assert venda_flow(lake, logger=Logger([BrokenDestination()])).cli(["--date", "2026-12-18"]) == 1
        err = capsys.readouterr().err
        assert "LOG NÃO ENTREGUE" in err and "Erro:" in err

    def test_logger_must_be_the_lib_logger(self, lake):
        _seed(lake)

        class Qualquer:
            def log(self, record):
                pass

        flow = venda_flow(lake, logger=Qualquer())
        with pytest.raises(PipelineConfigError, match="logger deve ser o Logger da lib"):
            flow.run(DIA)
        assert not lake.exists(SAIDA)


class TestOwnerGate:
    """
    Entidade alvo sem dono (GOV-01, GOV-02): o FlowBuilder.run da lib gerada, que roda em produção
    sem o daedaluspy, para com saída 3 antes de ler qualquer dado. run_until, run_file e
    PipelineData.for_test não cobram, para os testes gerados de um pipeline novo passarem (CRT-05).
    """

    @staticmethod
    def _orphan_flow(lake, run_results_dir=None, **entity_attrs):
        class VendaSemDono(VendaCliente):
            def __init__(self, date_reference):
                super().__init__(date_reference)
                self.domain = None
                for name, value in entity_attrs.items():
                    setattr(self, name, value)

        config = venda_config(lake)
        config.name = "vendas_venda_sem_dono_clear"
        config.target = Target(VendaSemDono, client=lake)
        return VendaClienteFlow(config, run_results_dir=run_results_dir)

    def test_run_stops_before_reading_with_exit_3(self, lake, results_dir):
        _seed(lake)
        flow = self._orphan_flow(lake, run_results_dir=results_dir)
        with pytest.raises(PipelineFailed) as info:
            flow.run(DIA)
        exc = info.value
        assert exc.exit_code == 3 and isinstance(exc.cause, OwnershipMissing)
        text = str(exc)
        assert "FALHOU na governança: VendaSemDono (alvo) sem dono: GOV-01 sem domínio (dono e steward)" in text
        assert "Onde:" in text and "(self.domain)" in text and "Como corrigir: declare o domínio" in text
        assert "Nada foi lido nem gravado." in text
        assert exc.run_result.results == ()  # parou antes do collect: nenhuma fonte foi lida
        assert not lake.exists(SAIDA)
        payload = json.loads((results_dir / "run_results.json").read_text())
        assert payload["status"] == "failed" and payload["exit_code"] == 3
        assert _records(flow)[0].error_type == "OwnershipMissing"

    def test_main_exits_3(self, lake, capsys):
        assert self._orphan_flow(lake).cli(["--date", "2026-12-18"]) == 3
        assert "FALHOU na governança" in capsys.readouterr().err

    def test_domain_without_owner_and_model_without_certification(self):
        from daedaluspy.lib_template.governance.types import Domain, ownership_gaps

        class Registro:
            SEM_DONO = Domain("sem_dono", steward=Domains.VENDAS.steward)

        gaps = ownership_gaps(self._orphan_flow(None, domain=Registro.SEM_DONO).config.target.entity.sample())
        assert [(g.code, g.attr, g.message) for g in gaps] == [
            ("GOV-01", "domain", "domínio 'sem_dono' sem owner"),
            ("GOV-01", "domain", "domínio 'sem_dono' declarado fora de governance/domains.py"),
        ]
        assert [g.code for g in ownership_gaps(FechamentoMensal.sample())] == []
        orphan_model = FechamentoMensal.sample()
        orphan_model.certified_by = None
        assert [(g.code, g.attr) for g in ownership_gaps(orphan_model)] == [("GOV-02", "certified_by")]
        assert ownership_gaps(VendaCliente.sample()) == ()

    def test_fluent_save_also_refuses(self, lake):
        _seed(lake)
        flow = self._orphan_flow(lake).set_date_reference(DIA).collect()
        for step in flow.steps:
            flow.process(step)
        with pytest.raises(OwnershipMissing):
            flow.save()
        assert not lake.exists(SAIDA)

    @staticmethod
    def _config_with_orphan_source(lake):
        """Alvo com dono (VendaCliente) e a fonte 'clientes' sem dono (AUD-31)."""
        class ClienteSemDono(Cliente):
            def __init__(self, date_reference):
                super().__init__(date_reference)
                self.domain = None

        config = venda_config(lake)
        config.clientes = Source(ClienteSemDono, client=lake, window=Window.latest(), columns=(C.ID_CLIENTE, C.NOME, C.UF))
        return config

    def _flow_with_orphan_source(self, lake):
        return VendaClienteFlow(self._config_with_orphan_source(lake))

    def test_source_without_owner_stops_run_with_exit_3(self, lake):
        """AUD-31: o main (FlowBuilder.run) cobra o dono das fontes de entidade, como o daedaluspy run."""
        _seed(lake)
        with pytest.raises(PipelineFailed) as info:
            self._flow_with_orphan_source(lake).run(DIA)
        exc = info.value
        assert exc.exit_code == 3 and isinstance(exc.cause, OwnershipMissing)
        assert [(m.role, m.entity.__name__) for m in exc.cause.missing] == [("fonte 'clientes'", "ClienteSemDono")]
        assert "ClienteSemDono (fonte 'clientes') sem dono: GOV-01 sem domínio (dono e steward)" in str(exc)
        assert exc.run_result.results == ()
        assert not lake.exists(SAIDA)

    def test_fluent_save_refuses_source_without_owner(self, lake):
        _seed(lake)
        flow = self._flow_with_orphan_source(lake).set_date_reference(DIA).collect()
        for step in flow.steps:
            flow.process(step)
        with pytest.raises(OwnershipMissing, match="fonte 'clientes'"):
            flow.save()
        assert not lake.exists(SAIDA)

    def test_owner_scope_is_target_and_entity_sources_only(self):
        """Fonte de serviço não é entidade e não tem dono a cobrar; a mesma classe não é cobrada duas vezes."""
        from daedaluspy.lib_template.governance.types import owner_scope, pipeline_ownership_gaps

        @dataclass
        class Regiao:
            uf: str

        class ErpService:
            def listar_regioes(self, date_reference):
                return [Regiao("SP")]

        config = self._config_with_orphan_source(None)
        config.regioes = Source.service(ErpService().listar_regioes, model=Regiao)
        config.pedidos_semana = Source(PedidoVenda, window=Window.days(7))
        scope = owner_scope(config)
        assert [(role, cls.__name__) for role, cls in scope] == [
            ("alvo", "VendaCliente"), ("fonte 'pedidos'", "PedidoVenda"), ("fonte 'clientes'", "ClienteSemDono")]
        assert [m.entity.__name__ for m in pipeline_ownership_gaps(config)] == ["ClienteSemDono"]
        assert pipeline_ownership_gaps(venda_config(None)) == ()

    def test_run_until_for_test_and_run_file_do_not_charge(self, lake):
        """O que não grava não cobra: os testes gerados de um pipeline novo passam (CRT-05)."""
        _seed(lake)
        data = self._orphan_flow(lake).run_until(AdicionaCliente, DIA)
        assert "nome_cliente" in data.target.columns
        data = self._flow_with_orphan_source(lake).run_until(AdicionaCliente, DIA)
        assert "nome_cliente" in data.target.columns
        pedidos = Source(PedidoVenda)
        test_data = PipelineData.for_test().add(pedidos, pl.DataFrame({"id_pedido": [1]}))
        assert CriaVendaPorItem(pedidos=pedidos).run(test_data).success


class TestSourcesAndModes:
    def test_window_days_and_optional(self, lake):
        for day in (17, 18):
            pedidos = put(PedidoVenda.fake(rows=2, seed=day), id_pedido=[day * 10, day * 10 + 1], status="aberto")
            PedidoVenda(date_reference=datetime(2026, 12, day)).write_data_by_date(pedidos, lake, MASK)
        source = Source(PedidoVenda, window=Window.days(2))
        assert len(source.read(DIA, lake, MASK)) == 4
        with pytest.raises(SourceNotFound, match="2026.12.16"):
            Source(PedidoVenda, window=Window.days(3)).read(DIA, lake, MASK)
        assert len(Source(PedidoVenda, window=Window.days(3), optional=True).read(DIA, lake, MASK)) == 4
        empty = Source(PedidoVenda, optional=True).read(date(2026, 1, 1), lake, MASK)
        assert empty.is_empty() and list(empty.columns) == PedidoVenda.column_names()
        latest = Source(PedidoVenda, window=Window.latest(), optional=True).read(date(2020, 1, 1), lake, MASK)
        assert latest.is_empty() and list(latest.columns) == PedidoVenda.column_names()

    def test_window_latest_and_columns(self, lake):
        Cliente(date_reference=datetime(2026, 12, 10)).write_data_by_date(Cliente.fake(rows=2, seed=1), lake, MASK)
        Cliente(date_reference=datetime(2026, 12, 20)).write_data_by_date(Cliente.fake(rows=4, seed=1), lake, MASK)
        df = Source(Cliente, window=Window.latest(), columns=(C.ID_CLIENTE, C.CPF)).read(DIA, lake, MASK)
        assert len(df) == 2 and list(df.columns) == ["id_cliente", "cpf"]
        with pytest.raises(SourceNotFound, match="nenhuma partição"):
            Source(Cliente, window=Window.latest()).read(date(2026, 1, 1), lake, MASK)
        with pytest.raises(PipelineError, match="não existem"):
            Source(Cliente, window=Window.latest(), columns=("xx",)).read(DIA, lake, MASK)

    def test_datetime_source_reads_whole_day(self, lake):
        for hour in (9, 14):
            PosicaoEstoque(date_reference=datetime(2026, 12, 18, hour, 5)).write_data_by_datetime(
                pl.DataFrame({"sku": [f"s{hour}"], "quantidade": [hour]}), lake, MASK)
        df = Source(PosicaoEstoque).read(DIA, lake, MASK)
        assert sorted(df["sku"]) == ["s14", "s9"]

    def test_file_source_adds_arquivo(self, lake):
        nota = NotaFiscalCsv(date_reference=datetime(2026, 12, 18))
        nota.write_data_by_file(pl.DataFrame({"chave": ["a"], "valor": [1.0]}), "n1.csv", lake, MASK)
        nota.write_data_by_file(pl.DataFrame({"chave": ["b"], "valor": [2.0]}), "n2.csv", lake, MASK)
        given = {"raw/fiscal/nota_fiscal/2026/12/2026.12.18/n1.csv": "nota_20261218T101500123456Z.parquet",
                 "raw/fiscal/nota_fiscal/2026/12/2026.12.18/n2.csv": "nota_20261218T101500123457Z.parquet"}
        df = Source(NotaFiscalCsv).read(DIA, lake, MASK, names=lambda entity, path: given[path])  # o FlowBuilder dá os nomes
        assert df["_arquivo"].to_list() == list(given.values())

    def test_service_source_masks_model(self):
        @dataclass
        class Regiao:
            uf: str
            regiao: str
            gerente_email: str = field(default="", metadata={"personal": Personal(Category.CONTACT)})

        class ErpService:
            def listar_regioes(self, date_reference):
                assert date_reference == DIA
                return [Regiao("SP", "Sudeste", "a@b.com"), Regiao("BA", "Nordeste", "c@d.com")]

        erp = ErpService()
        source = Source.service(erp.listar_regioes, model=Regiao)
        assert source.client is erp and source.label == "ErpService.listar_regioes"
        df = source.read(DIA, erp, MASK)
        assert df["regiao"].to_list() == ["Sudeste", "Nordeste"]
        assert df["gerente_email"].str.contains("^h1:[0-9a-f]{80}$").all()
        with pytest.raises(PipelineConfigError, match="espera o método do serviço"):
            Source.service(ErpService, model=Regiao)
        with pytest.raises(PipelineConfigError, match="sem model"):
            Source.service(erp.listar_regioes)

    def test_append_and_merge(self, lake):
        def write(mode, rows):
            target = Target(PedidoVenda, client=lake, mode=mode)
            df = put(PedidoVenda.fake(rows=len(rows), seed=1), id_pedido=rows, item=1, status="aberto")
            target.write(df, DIA, lake, MASK)

        write(WriteMode.OVERWRITE_PARTITION, [1, 2])
        write(WriteMode.APPEND, [3])
        current = PedidoVenda(date_reference=datetime(2026, 12, 18)).read_data_by_date(lake, MASK)
        assert sorted(current["id_pedido"]) == [1, 2, 3]
        write(WriteMode.MERGE, [2, 4])
        current = PedidoVenda(date_reference=datetime(2026, 12, 18)).read_data_by_date(lake, MASK)
        assert sorted(current["id_pedido"]) == [1, 2, 3, 4]
        with pytest.raises(Exception, match="duplicada"):
            write(WriteMode.APPEND, [1])

    def test_each_file_basic(self, lake):
        class NotaClear(NotaFiscalCsv.__base__):
            """Notas em clear, um parquet por nota."""

            class Columns:
                CHAVE = NotaFiscalCsv.Columns.CHAVE
                VALOR = NotaFiscalCsv.Columns.VALOR

            def __init__(self, date_reference):
                from daedaluspy.lib_template.data.base import (
                    AzureStorageProvider,
                    DataLayerOptions,
                    HandlerFactory,
                    SaveByFile,
                )

                self.data_layer = DataLayerOptions.CLEAR
                self.path_prefix = "fiscal/nota_clear"
                self.filename = "nota_clear"
                self.file_handler = HandlerFactory.get_file_handler("parquet")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByFile(date_reference)
                self.domain = Domains.VENDAS

        class NotaConfig(PipelineConfig):
            """Uma nota do raw vira um parquet no clear."""

            def __init__(self, lake, mask_key, logger):
                super().__init__(name="fiscal_nota_clear", logger=logger, mask_key=mask_key,
                                 success_message="Success: notas.", error_message="Error: notas.")
                self.nfe = Source.each_file(NotaFiscalCsv, client=lake)
                self.target = Target(NotaClear, client=lake)

        class Copia(ProcessStep):
            def __init__(self, nfe):
                super().__init__(reads=[nfe])
                self.nfe = nfe

            def execute(self, data):
                nfe = data.read(self.nfe)
                if (nfe["valor"] < 0).any():
                    raise DataCheckFailed("valor negativo")
                return nfe

        def flow(stop_on_file_error):
            config = NotaConfig(lake, MASK, recording_logger())
            return FlowBuilder(config, [Copia(config.nfe)], stop_on_file_error=stop_on_file_error,
                               reprocess_changed_files=True)

        with pytest.raises(PipelineConfigError, match="stop_on_file_error=True ou False"):
            flow(None)
        nota = NotaFiscalCsv(date_reference=datetime(2026, 12, 18))
        nota.write_data_by_file(pl.DataFrame({"chave": ["a"], "valor": [1.0]}), "n1.csv", lake, MASK)
        nota.write_data_by_file(pl.DataFrame({"chave": ["b"], "valor": [2.0]}), "n2.csv", lake, MASK)
        result = flow(True).run(DIA)
        names = [f["file"] for f in result.files]
        assert len(names) == 2 and all(re.fullmatch(r"nota_clear_\d{8}T\d{12}Z\.parquet", n) for n in names)
        text = result.format()  # plural() na lista de arquivos e no resumo da janela (AUD-32)
        assert "2 na janela · 0 já processados · 2 novos · 0 alterados" in text
        assert re.search(rf"\] {re.escape(names[0])}\s+1 linha\s+→ ", text) and "1 linhas" not in text
        assert (result.summary.files_ok, result.summary.files_failed) == (2, 0)
        assert lake.exists(f"clear/fiscal/nota_clear/2026/12/2026.12.18/{names[1]}")
        assert lake.exists("_control/fiscal_nota_clear/arquivos.parquet")
        data = flow(True).run_file("n1.csv", DIA)  # pelo nome no raw
        assert data.target["chave"].to_list() == ["a"]
        assert flow(True).run_file(names[1], DIA).target["chave"].to_list() == ["b"]  # pela saída
        nota.write_data_by_file(pl.DataFrame({"chave": ["c"], "valor": [-1.0]}), "n3.csv", lake, MASK)
        with pytest.raises(PipelineFailed, match="1 arquivo\\(s\\) falharam: nota_clear_") as info:
            flow(False).run(DIA)
        # n1 e n2 já passaram com o mesmo etag: só o n3 roda
        assert [f["status"] for f in info.value.run_result.files] == ["failed"]
        assert "3 na janela · 2 já processados · 1 novo · 0 alterados" in info.value.run_result.format()
        assert info.value.exit_code == 3
        assert info.value.run_result.summary.files_failed == 1


def test_window_dates():
    assert Window.days(3).dates(DIA) == [date(2026, 12, 16), date(2026, 12, 17), DIA]
    assert str(Window.days(2)) == "days(2)"
    with pytest.raises(PipelineConfigError):
        Window.days(0)


def test_spark_engine_without_pyspark():
    if importlib.util.find_spec("pyspark") is not None:
        pytest.skip("pyspark instalado; o teste cobre a mensagem de quando ele falta")
    from daedaluspy.pipeline_template.base import engine_adapter

    with pytest.raises(PipelineError, match="pyspark"):
        engine_adapter(Engine.SPARK, spark_session=object())
