"""Linhagem do run em eventos OpenLineage: o conteúdo, o padrão oficial, a entrega e o CLI."""
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib import import_module
from types import SimpleNamespace

import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.lib_template.data.base import (
    AWSStorageProvider,
    AzureStorageProvider,
    BigQueryStorageProvider,
    DatabricksStorageProvider,
    DatabricksVolume,
    FabricWarehouseStorageProvider,
    GlueStorageProvider,
    GoogleStorageProvider,
    IcebergStorageProvider,
    LocalStorageProvider,
    OneLakeStorageProvider,
    RedshiftStorageProvider,
    SnowflakeStorageProvider,
    SparkFileSystem,
    SQLStorageProvider,
    SynapseStorageProvider,
    TSQLStorageProvider,
    UnityCatalogStorageProvider,
)
from daedaluspy.lib_template.data.base.warehouses import SparkCatalog
from daedaluspy.lib_template.tools.lineage import (
    Lineage,
    LineageDestination,
    LineageEndpoint,
    LineageStorage,
)
from daedaluspy.pipeline_template.base import PipelineConfigError, PipelineFailed
from daedaluspy.project.runtime import Runtime
from tests.cli_fixtures import _ok, _seed_lake, cli_env, shop, shop_model  # noqa: F401  (fixtures)
from tests.lib_fixtures import VendaClienteFlow, venda_config
from tests.test_lib_pipeline import _seed

DIA = "2026-12-18"


class Recorder(LineageDestination):
    def __init__(self):
        self.events = []

    def send(self, event):
        self.events.append(event.to_dict())


class Broken(LineageDestination):
    def send(self, event):
        raise ConnectionError("https://usuario:senha@catalogo")


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path / "lake", "datalake").client()


def _flow(lake, *destinations, run_results_dir=None):
    config = venda_config(lake)
    config.lineage = Lineage("corp_teste", destinations)
    return VendaClienteFlow(config, run_results_dir=run_results_dir)


def _official(event):
    """Monta o evento com as classes do cliente oficial: campo que o padrão não tem é TypeError."""
    pytest.importorskip("openlineage.client")
    from openlineage.client import event_v2

    generated = {
        "SchemaDatasetFacet": "schema_dataset", "DocumentationDatasetFacet": "documentation_dataset",
        "OwnershipDatasetFacet": "ownership_dataset", "TagsDatasetFacet": "tags_dataset",
        "InputStatisticsInputDatasetFacet": "input_statistics_input_dataset",
        "OutputStatisticsOutputDatasetFacet": "output_statistics_output_dataset", "JobTypeJobFacet": "job_type_job",
        "DocumentationJobFacet": "documentation_job", "OwnershipJobFacet": "ownership_job",
        "NominalTimeRunFacet": "nominal_time_run", "ProcessingEngineRunFacet": "processing_engine_run",
        "ErrorMessageRunFacet": "error_message_run",
    }
    items = {"SchemaDatasetFacet": ("fields", "SchemaDatasetFacetFields"), "TagsDatasetFacet": ("tags", "TagsDatasetFacetFields"),
             "OwnershipDatasetFacet": ("owners", "Owner"), "OwnershipJobFacet": ("owners", "Owner")}

    def facets(found):
        built = {}
        for key, facet in found.items():
            name = facet["_schemaURL"].rsplit("/", 1)[-1]
            module = import_module(f"openlineage.client.generated.{generated[name]}")
            values = {k: v for k, v in facet.items() if not k.startswith("_")}
            if name in items:
                attribute, cls = items[name]
                values[attribute] = [getattr(module, cls)(**item) for item in values[attribute]]
            built[key] = getattr(module, name)(**values)
        return built

    def dataset(cls, item, extra):
        return cls(item["namespace"], item["name"], facets=facets(item["facets"]), **{extra: facets(item[extra])})

    return event_v2.RunEvent(
        eventType=event_v2.RunState[event["eventType"]], eventTime=event["eventTime"], producer=event["producer"],
        run=event_v2.Run(event["run"]["runId"], facets(event["run"]["facets"])),
        job=event_v2.Job(event["job"]["namespace"], event["job"]["name"], facets(event["job"]["facets"])),
        inputs=[dataset(event_v2.InputDataset, item, "inputFacets") for item in event["inputs"]],
        outputs=[dataset(event_v2.OutputDataset, item, "outputFacets") for item in event["outputs"]],
    )


class TestEvents:
    def test_success(self, lake):
        _seed(lake)
        recorder = Recorder()
        result = _flow(lake, recorder).run(DIA)
        start, end = recorder.events
        assert result.ok and result.lineage_error is None
        assert (start["eventType"], end["eventType"]) == ("START", "COMPLETE")
        assert start["run"]["runId"] == end["run"]["runId"]
        assert end["job"]["namespace"] == "corp_teste" and end["job"]["name"] == "vendas_venda_cliente_clear"
        assert end["run"]["facets"]["nominalTime"]["nominalStartTime"] == "2026-12-18T00:00:00Z"
        base = lake.base.as_posix()
        # sem a data no nome: todo run fala do mesmo dataset
        assert [item["name"].endswith(name) for item, name in zip(end["inputs"], ("vendas/pedido_venda", "cliente"), strict=True)]
        assert end["outputs"][0]["namespace"] == "file" and end["outputs"][0]["name"].endswith("/clear/vendas/venda_cliente")
        assert base.lstrip("/") in end["outputs"][0]["name"]
        assert end["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"] == result.rows_written == 3
        assert [i["inputFacets"]["inputStatistics"]["rowCount"] for i in end["inputs"]] == [4, 3]
        # o DataHub troca as fontes do run a cada evento: o início já traz todas
        assert [i["name"] for i in start["inputs"]] == [i["name"] for i in end["inputs"]]
        assert start["outputs"][0]["outputFacets"] == {}
        for event in recorder.events:
            _official(event)

    def test_columns_carry_the_personal_mark(self, lake):
        _seed(lake)
        recorder = Recorder()
        _flow(lake, recorder).run(DIA)
        cliente = recorder.events[-1]["inputs"][1]["facets"]
        assert {"nome"} <= {tag["field"] for tag in cliente["tags"]["tags"]}
        assert {"id_cliente", "nome"} <= {field["name"] for field in cliente["schema"]["fields"]}

    def test_each_run_has_its_own_id(self, lake):
        _seed(lake)
        recorder = Recorder()
        flow = _flow(lake, recorder)
        flow.invocation_id = "chamada-do-cli"
        flow.run(DIA)
        flow.run(DIA)
        assert len({event["run"]["runId"] for event in recorder.events}) == 2

    def test_failed_step_sends_type_and_never_the_text(self, lake):
        _seed(lake, extra_pedido=True)
        recorder = Recorder()
        with pytest.raises(PipelineFailed):
            _flow(lake, recorder).run(DIA)
        end = recorder.events[-1]
        message = end["run"]["facets"]["errorMessage"]["message"]
        assert end["eventType"] == "FAIL" and message.startswith("DataCheckFailed no step PedidoSemCliente.")
        assert "itens sem cliente" not in json.dumps(end)
        assert end["outputs"][0]["outputFacets"] == {}
        _official(end)

    def test_interrupted(self, lake, monkeypatch):
        recorder = Recorder()
        flow = _flow(lake, recorder)

        def stop(*args, **kwargs):
            raise KeyboardInterrupt

        monkeypatch.setattr(flow, "collect", stop)
        with pytest.raises(KeyboardInterrupt):
            flow.run(DIA)
        assert [event["eventType"] for event in recorder.events] == ["START", "ABORT"]

    def test_nothing_is_sent_without_lineage_or_without_saving(self, lake):
        _seed(lake)
        recorder = Recorder()
        _flow(lake, recorder).run_until("AdicionaCliente", DIA)
        assert recorder.events == []
        assert VendaClienteFlow(venda_config(lake)).run(DIA).lineage_error is None


class TestDelivery:
    def test_broken_catalog_only_warns(self, lake, tmp_path):
        _seed(lake)
        recorder = Recorder()
        result = _flow(lake, Broken(), recorder, run_results_dir=tmp_path / "r").run(DIA)
        assert result.ok and result.exit_code == 0 and result.rows_written == 3
        assert result.lineage_error == "linhagem não entregue em: Broken (ConnectionError)"
        assert "AVISO: linhagem não entregue" in result.format() and "senha" not in result.format()
        assert len(recorder.events) == 2  # os outros destinos recebem
        saved = json.loads((tmp_path / "r" / "run_results.json").read_text(encoding="utf-8"))
        assert saved["lineage_error"] == result.lineage_error

    def test_storage_keeps_each_event(self, lake, tmp_path):
        _seed(lake)
        provider = LocalStorageProvider(tmp_path / "lake", "datalake")
        _flow(lake, LineageStorage(provider, lake)).run(DIA)
        paths = lake.list_paths("logs/lineage/vendas_venda_cliente_clear")
        assert {json.loads(lake.read_bytes(p))["eventType"] for p in paths} == {"START", "COMPLETE"}

    def test_wrong_object(self, lake):
        config = venda_config(lake)
        config.lineage = "https://catalogo"
        with pytest.raises(PipelineConfigError, match="lineage deve ser o Lineage da lib"):
            VendaClienteFlow(config).run(DIA)

    @pytest.mark.parametrize("url", ["catalogo.com/api", "ftp://catalogo.com", "https://u:s@catalogo.com/api"])
    def test_bad_url(self, url):
        with pytest.raises(ValueError, match="endereço completo"):
            LineageEndpoint(url)

    def test_token_only_by_https(self):
        with pytest.raises(ValueError, match="só vai por https"):
            LineageEndpoint("http://catalogo.com/api", token="segredo-do-catalogo")

    def test_lineage_arguments(self):
        with pytest.raises(ValueError, match="namespace"):
            Lineage(" ", [Recorder()])
        with pytest.raises(ValueError, match="destino"):
            Lineage("corp", [])
        with pytest.raises(TypeError, match="LineageDestination"):
            Lineage("corp", [object()])


@pytest.fixture
def catalog():
    """Um catálogo de mentira: guarda o que recebe e responde com ``status``."""
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append(SimpleNamespace(path=self.path, token=self.headers.get("Authorization"), event=body))
            self.send_response(server.status)
            if server.status == 302:
                self.send_header("Location", "/outro")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.status, server.received = 200, received
    server.address = f"http://127.0.0.1:{server.server_port}"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


class TestEndpoint:
    def test_post(self, lake, catalog):
        _seed(lake)
        endpoint = LineageEndpoint(f"{catalog.address}/api/v1/lineage", token="segredo-do-catalogo", allow_http=True)
        assert _flow(lake, endpoint).run(DIA).lineage_error is None
        assert [r.event["eventType"] for r in catalog.received] == ["START", "COMPLETE"]
        assert {(r.path, r.token) for r in catalog.received} == {("/api/v1/lineage", "Bearer segredo-do-catalogo")}

    @pytest.mark.parametrize("status", [302, 401, 500])
    def test_refused(self, lake, catalog, status):
        _seed(lake)
        catalog.status = status
        result = _flow(lake, LineageEndpoint(f"{catalog.address}/api/v1/lineage")).run(DIA)
        assert result.lineage_error == f"linhagem não entregue em: LineageEndpoint (HTTP {status})"
        assert "/outro" not in {r.path for r in catalog.received}


def _engine(dialect, host, database, port=None, **query):
    url = SimpleNamespace(host=host, port=port, database=database, query=query)
    return SimpleNamespace(dialect=SimpleNamespace(name=dialect), url=url, connect=None)


def _azure(name):
    return SimpleNamespace(container_name=name, url=f"https://conta.blob.core.windows.net/{name}?sig=x",
                           primary_hostname="conta.blob.core.windows.net", list_blobs=None, get_blob_client=None,
                           account_name="conta")


SPARK = SimpleNamespace(conf=SimpleNamespace(get=lambda name, default: "adb-1.azuredatabricks.net"))
FABRIC = "abfss://corp@onelake.dfs.fabric.microsoft.com"


class TestAddress:
    """O nome de cada plataforma, como em https://openlineage.io/docs/spec/naming."""

    @pytest.mark.parametrize(("provider", "client", "path", "expected"), [
        (AzureStorageProvider("lake"), _azure("lake"), "clear/venda",
         ("abfss://lake@conta.dfs.core.windows.net", "clear/venda")),
        (AzureStorageProvider("lake"), SparkFileSystem(None, "abfss://lake@conta.dfs.core.windows.net"), "clear/venda",
         ("abfss://lake@conta.dfs.core.windows.net", "clear/venda")),
        (OneLakeStorageProvider("corp", "vendas", schema="dbo"), SparkFileSystem(None, f"{FABRIC}/vendas.Lakehouse/Files"),
         "Tables/dbo/venda", (FABRIC, "vendas.Lakehouse/Tables/dbo/venda")),
        (AWSStorageProvider("lake"), SparkFileSystem(None, "s3a://lake"), "clear/venda", ("s3://lake", "clear/venda")),
        (GoogleStorageProvider("lake"), SparkFileSystem(None, "gs://lake"), "clear/venda", ("gs://lake", "clear/venda")),
        (DatabricksStorageProvider("main.dados.lake"), DatabricksVolume("main.dados.lake"), "clear/venda",
         ("databricks://main.dados.lake", "clear/venda")),
        (SQLStorageProvider("dw", "vendas"), _engine("postgresql", "db.empresa.com", "dw"), "dw.vendas.venda",
         ("postgres://db.empresa.com:5432", "dw.vendas.venda")),
        (TSQLStorageProvider("dw", "dbo"), _engine("mssql", "sql.empresa.com", "dw", 1444), "dw.dbo.venda",
         ("mssql://sql.empresa.com:1444", "dw.dbo.venda")),
        (SQLStorageProvider("dw", "vendas"), _engine("sqlite", None, "/tmp/dw.db"), "dw.vendas.venda",
         ("file", "/tmp/dw.db/dw.vendas.venda")),
        (UnityCatalogStorageProvider("main", "vendas"), SparkCatalog(SPARK, "main"), "main.vendas.venda",
         ("unitycatalog://adb-1.azuredatabricks.net", "main.vendas.venda")),
        (UnityCatalogStorageProvider("main", "vendas"), _engine("databricks", "adb-1.azuredatabricks.net", None, catalog="main"),
         "main.vendas.venda", ("unitycatalog://adb-1.azuredatabricks.net", "main.vendas.venda")),
        (SnowflakeStorageProvider("dw", "vendas"), SimpleNamespace(cursor=None, database="DW", account="org-conta"),
         "dw.vendas.venda", ("snowflake://org-conta", "DW.VENDAS.VENDA")),
        (BigQueryStorageProvider("projeto-x", "vendas"), SimpleNamespace(load_table_from_file=None, project="projeto-x"),
         "projeto-x.vendas.venda", ("bigquery", "projeto-x.vendas.venda")),
        (RedshiftStorageProvider("dw", "vendas"), _engine("redshift", "corp.abc.us-east-1.redshift.amazonaws.com", "dw"),
         "dw.vendas.venda", ("redshift://corp.us-east-1:5439", "dw.vendas.venda")),
        (SynapseStorageProvider("dw", "dbo"), _engine("mssql", "ws.sql.azuresynapse.net", "dw"), "dw.dbo.venda",
         ("sqlserver://ws.sql.azuresynapse.net:1433", "dbo.venda")),
        (FabricWarehouseStorageProvider("dw", "dbo"), _engine("mssql", "ABC.z12.datawarehouse.fabric.microsoft.com", "dw"),
         "dw.dbo.venda", ("fabric-warehouse://abc.datawarehouse.fabric.microsoft.com", "dw.dbo.venda")),
        (IcebergStorageProvider("dw", "vendas"),
         SimpleNamespace(load_table=None, create_table_transaction=None, name="dw"), "dw.vendas.venda",
         ("iceberg://dw", "dw.vendas.venda")),
        (GlueStorageProvider("lake", "vendas"),
         SimpleNamespace(load_table=None, create_table_transaction=None, name="lake", properties={"glue.id": "123"},
                         glue=SimpleNamespace(meta=SimpleNamespace(region_name="us-east-1"))), "lake.vendas.venda",
         ("arn:aws:glue:us-east-1:123", "table/vendas/venda")),
    ], ids=lambda value: type(value).__name__ if hasattr(value, "provider_name") else "")
    def test_name(self, provider, client, path, expected):
        found = provider.address(path, client)
        assert (found.namespace, found.name) == expected


class TestCli:
    pytestmark = pytest.mark.usefixtures("cli_env")

    def _runtime(self, **environ):
        return Runtime(lambda lib: None, environ)

    def test_run_sends_to_the_catalog(self, shop_model, cli_runner, monkeypatch, catalog):  # noqa: F811
        """O config anterior ao parâmetro ``lineage`` também envia, sem mudar o código do pipeline."""
        config = shop_model / "jobs" / "loja_receita_model" / "config.py"
        text = config.read_text(encoding="utf-8")
        old = text.replace("        lineage: Optional[Lineage] = None,\n", "").replace("            lineage=lineage,\n", "")
        assert old != text
        config.write_text(old, encoding="utf-8")
        monkeypatch.setenv("OPENLINEAGE_URL", catalog.address)
        monkeypatch.setenv("OPENLINEAGE_NAMESPACE", "shop_dev")
        monkeypatch.setenv("OPENLINEAGE_API_KEY", "segredo-do-catalogo")
        _seed_lake(shop_model)
        _ok(cli_runner(["run", "--select", "+Receita", "--date", DIA]))
        ends = {r.event["job"]["name"]: r.event for r in catalog.received if r.event["eventType"] == "COMPLETE"}
        assert set(ends) == {"loja_vendas_clear", "loja_receita_model"}
        # o elo entre os pipelines: o alvo de um é a fonte do outro, com o mesmo nome
        vendas, receita = ends["loja_vendas_clear"], ends["loja_receita_model"]
        assert vendas["outputs"][0]["name"] == receita["inputs"][0]["name"]
        assert vendas["run"]["runId"] != receita["run"]["runId"]
        assert {(r.path, r.token) for r in catalog.received} == {("/api/v1/lineage", "Bearer segredo-do-catalogo")}

    def test_off_by_default_and_when_disabled(self):
        assert self._runtime().lineage("daedaluspy.lib_template") is None
        runtime = self._runtime(OPENLINEAGE_URL="https://catalogo.com", OPENLINEAGE_DISABLED="true")
        assert runtime.lineage("daedaluspy.lib_template") is None

    def test_other_endpoint(self):
        runtime = self._runtime(OPENLINEAGE_URL="https://catalogo.com/", OPENLINEAGE_NAMESPACE="corp",
                                OPENLINEAGE_ENDPOINT="/openapi/openlineage/api/v1/lineage")
        destination = runtime.lineage("daedaluspy.lib_template").destinations[0]
        assert destination.url == "https://catalogo.com/openapi/openlineage/api/v1/lineage"

    @pytest.mark.parametrize(("environ", "message"), [
        ({}, "sem OPENLINEAGE_NAMESPACE"),
        ({"OPENLINEAGE_NAMESPACE": "corp", "OPENLINEAGE_API_KEY": "segredo-do-catalogo"}, "só vale em dev e CI"),
        ({"OPENLINEAGE_NAMESPACE": "corp", "OPENLINEAGE_URL": "catalogo"}, "endereço completo"),
    ])
    def test_wrong_configuration_stops_before_reading(self, environ, message):
        runtime = self._runtime(**{"OPENLINEAGE_URL": "https://catalogo.com", **environ})
        with pytest.raises(DaedalusError, match=message):
            runtime.lineage("daedaluspy.lib_template")
