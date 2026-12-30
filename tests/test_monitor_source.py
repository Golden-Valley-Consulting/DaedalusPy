"""O cadastro da fonte do monitor (``monitor_source.json``) e o caminho de cada nuvem, pelo cliente do SDK dela."""
import json
import threading
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.commands import monitor as command
from daedaluspy.governance.artifacts import write_json
from daedaluspy.governance.collect import Collector
from daedaluspy.governance.environments import FolderPlace, fetch, open_place, open_source, publish
from daedaluspy.governance.monitor import Monitor
from daedaluspy.governance.source import CLOUDS, SOURCE_FILE, load_source, parse_source, save_source
from daedaluspy.project.project import Project
from tests.cli_fixtures import _ok
from tests.cloud_fixtures import FakeFilesAPI, FakeSnowflakeConnection, azurite_container

pytest_plugins = ["tests.cloud_fixtures"]
pytestmark = pytest.mark.usefixtures("cli_env")

GIVEN = {
    "azure": {"account": "corplake", "container": "datalake"},
    "onelake": {"workspace": "Dados", "lakehouse": "governanca"},
    "aws": {"region": "us-east-1", "bucket": "datalake"},
    "google": {"project": "corp-dados", "bucket": "datalake"},
    "databricks": {"host": "https://adb-1.2.azuredatabricks.net", "volume": "main.lake.datalake"},
    "snowflake": {"account": "corp-dados", "stage": "CORP_DB.LAKE.DATALAKE"},
}


@pytest.fixture
def art(shop_model, monkeypatch, tmp_path):
    folder = tmp_path / "art"
    monkeypatch.setenv("DAEDALUSPY_ARTIFACTS_DIR", str(folder))
    for name in ("DAEDALUSPY_RUN_RESULTS_DIR", "LAKE_LOCAL_ROOT", "AZURE_STORAGE_ACCOUNT_URL", "DATABRICKS_CLIENT_ID", "DATABRICKS_RUNTIME_VERSION"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "casa")
    write_json(folder / "freshness.json", {"generated_at": "2026-12-20T10:00:00Z", "entities": []})
    return folder


class Missing(Exception):
    status_code = 404


class Blobs:
    """O ContainerClient do azure-storage-blob em memória, com o 404 do serviço."""

    def __init__(self, url, container_name, credential):
        self.url, self.container_name, self.credential = f"{url}/{container_name}", container_name, credential
        self.primary_hostname = url.split("//")[1]
        self.account_name = self.primary_hostname.split(".")[0]
        self.blobs = {}

    def _get(self, name):
        if name not in self.blobs:
            raise Missing(name)
        return SimpleNamespace(readall=lambda: self.blobs[name])

    def get_blob_client(self, name):
        return SimpleNamespace(upload_blob=lambda data, overwrite: self.blobs.__setitem__(name, data), download_blob=lambda: self._get(name))

    def list_blobs(self, name_starts_with=None, include=None):
        return [SimpleNamespace(name=n, metadata=None) for n in sorted(self.blobs) if n.startswith(name_starts_with or "")]


@pytest.fixture
def cloud(request, monkeypatch, art, aws_env):
    """A nuvem pronta para receber, com o que o SDK foi chamado para abrir em ``opened``."""
    name, opened = request.param, {}
    if name in ("azure", "onelake"):
        blob = pytest.importorskip("azure.storage.blob")
        shared = {}

        def client(url, container_name, credential):
            opened["at"] = url
            return shared.setdefault(url, Blobs(url, container_name, credential))

        monkeypatch.setattr(blob, "ContainerClient", client)
        yield name, opened
    elif name == "aws":
        boto3, moto = pytest.importorskip("boto3"), pytest.importorskip("moto")
        with moto.mock_aws():
            boto3.client("s3").create_bucket(Bucket="datalake")
            yield name, opened
    elif name == "google":
        request.getfixturevalue("gcs_bucket")
        yield name, opened
    elif name == "databricks":
        sdk, files = pytest.importorskip("databricks.sdk"), FakeFilesAPI()
        monkeypatch.setattr(sdk, "WorkspaceClient", lambda **given: opened.update(at=given["host"]) or SimpleNamespace(files=files))
        yield name, opened
    else:
        connector, connection = pytest.importorskip("snowflake.connector"), FakeSnowflakeConnection()
        monkeypatch.setenv("SNOWFLAKE_AUTHENTICATOR", "WORKLOAD_IDENTITY")
        monkeypatch.setenv("SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER", "AZURE")
        monkeypatch.setattr(connector, "connect", lambda **given: opened.update(at=given["account"]) or connection)
        yield name, opened


@pytest.mark.parametrize("cloud", [c.id for c in CLOUDS], indirect=True)
def test_every_cloud_receives_and_gives_back_the_environments(cloud, shop_model, tmp_path):
    name, opened = cloud
    source = parse_source({"cloud": name, **GIVEN[name], "folder": "governanca/monitor"})
    project = Project.load(shop_model)
    with project.importable():
        place = open_source(project.manifest, source)
    assert place.list() == [] and place.read("prod/environment.json") is None
    publish(shop_model, place, "prod")
    assert publish(shop_model, place, "dev")["medições"] == 1
    assert place.list("prod") == ["prod/environment.json", "prod/freshness.json"]
    assert fetch(place, tmp_path / "copia") == ["dev", "prod"]
    assert json.loads((tmp_path / "copia" / "prod" / "freshness.json").read_text(encoding="utf-8"))["entities"] == []
    expected = {"azure": "https://corplake.blob.core.windows.net", "onelake": "https://onelake.blob.fabric.microsoft.com",
                "databricks": GIVEN["databricks"]["host"], "snowflake": "corp-dados"}
    assert opened.get("at") == expected.get(name)  # a conta do cadastro, e não a do ambiente que roda


@pytest.mark.integration
def test_azurite_receives_and_gives_back_the_environments(azurite, shop_model, art, tmp_path, monkeypatch):
    azurite_container(azurite, "governanca")
    monkeypatch.setenv("SECRETS_PROVIDER", "env")
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", azurite)
    project = Project.load(shop_model)
    with project.importable():
        place = open_place(project.manifest, "azure:governanca/monitor")
    publish(shop_model, place, "prod")
    assert fetch(place, tmp_path / "copia") == ["prod"] and place.read("prod/nada.json") is None


# --- o arquivo ------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("cloud_id", GIVEN)
def test_what_is_saved_is_what_is_read(cloud_id, tmp_path):
    source = parse_source({"cloud": cloud_id, **GIVEN[cloud_id], "folder": "/monitor/", "every": 15})
    save_source(tmp_path, source)
    assert load_source(tmp_path) == source and source.folder == "monitor" and source.name.startswith(f"{cloud_id}:")
    assert load_source(tmp_path / "outro") is None


@pytest.mark.parametrize("change, message", [
    ({"cloud": "marte"}, "escolha a nuvem"), ({"account": ""}, "falta o campo Conta de storage"),
    ({"account": "https://corplake.exemplo.com"}, "não tem o formato"), ({"account": "http://corplake.blob.core.windows.net"}, "não tem o formato"),
    ({"container": "Tem Espaco"}, "não tem o formato"), ({"folder": "a/../b"}, "pasta inválida"), ({"every": 7}, "intervalo inválido"),
    ({"account_key": "x"}, "segredo|campo desconhecido"),
])
def test_a_wrong_registration_says_which_field(change, message):
    with pytest.raises(DaedalusError, match=message):
        parse_source({"cloud": "azure", **GIVEN["azure"], **change})


def test_a_broken_file_stops_instead_of_showing_this_computer(shop_model, art, cli_runner):
    (shop_model / SOURCE_FILE).write_text("{", encoding="utf-8")
    result = cli_runner(["monitor", "--check"])
    assert result["returncode"] == 2 and SOURCE_FILE in result["stderr"]


# --- o comando e a página -----------------------------------------------------------------------------------------
@pytest.fixture
def folder_cloud(monkeypatch, tmp_path):
    """O cadastro abre uma pasta: aqui interessa quem usa o lugar, não a nuvem."""
    place = FolderPlace(tmp_path / "lugar")
    opened = []

    def opener(manifest, source):
        opened.append(source)
        if source.values.get("container") == "fechado":
            raise PermissionError("Sem permissão para listar")
        place.name = source.name
        return place

    monkeypatch.setattr(command, "open_source", opener)
    return place, opened


def test_the_registered_place_is_the_default(shop_model, art, cli_runner, folder_cloud, monkeypatch):
    place, opened = folder_cloud
    missing = cli_runner(["monitor", "--publish", "--env", "prod"])
    assert missing["returncode"] == 2 and SOURCE_FILE in missing["stderr"]
    save_source(shop_model, parse_source({"cloud": "azure", **GIVEN["azure"]}))
    empty = cli_runner(["monitor", "--check"])  # nada publicado: não cai nos dados deste computador
    assert empty["returncode"] == 1 and "nenhum ambiente publicado" in empty["stderr"]
    _ok(cli_runner(["monitor", "--publish", "--env", "prod"]))
    assert place.list("prod") and opened[-1].registered
    assert cli_runner(["monitor", "--check"])["returncode"] in (0, 3)
    monkeypatch.setenv("LAKE_LOCAL_ROOT", "./lake")
    simulated = cli_runner(["monitor", "--publish", "--env", "prod"])
    assert simulated["returncode"] == 2 and "simulado" in simulated["stderr"]


def test_the_page_tests_and_saves_the_place(shop_model, art, folder_cloud):
    place, _ = folder_cloud
    publish(shop_model, place, "prod")
    project, monitor = Project.load(shop_model), Monitor(shop_model, live=True)
    collector = Collector(lambda everything, progress: [], "medir")
    server = command.make_server(monitor, port=0, collector=collector, desk=command.SourceDesk(project, monitor, collector, None, None))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"

    def ask(given, save):
        body = json.dumps({"source": {"cloud": "azure", **GIVEN["azure"], **given}, "save": save}).encode()
        with urllib.request.urlopen(urllib.request.Request(base + "/source", data=body, headers={command.TOKEN_HEADER: server.token})) as answer:  # noqa: S310
            return json.loads(answer.read())

    def state():
        with urllib.request.urlopen(base + "/data.json") as answer:  # noqa: S310
            return json.loads(answer.read())["source"]

    try:
        assert state()["name"] is None and [c["id"] for c in state()["clouds"]] == [c.id for c in CLOUDS]
        for wrong in ({"container": "fechado"}, {"account": ""}):
            refused = ask(wrong, True)
            assert not refused["ok"] and refused["message"] and not (shop_model / SOURCE_FILE).exists()
        tested = ask({}, False)
        assert tested["ok"] and tested["environments"] == ["prod"] and not (shop_model / SOURCE_FILE).exists() and state()["name"] is None
        assert ask({"every": 60}, True)["saved"] and load_source(shop_model).every == 60
        assert state()["name"] == "azure:corplake/datalake" and state()["registered"] and collector.kind == "buscar"
        assert collector.state()["minutes"] == 60
    finally:
        collector.every(0)
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_a_missing_sdk_says_what_to_install(shop_model, art, monkeypatch):
    from daedaluspy.governance import environments

    monkeypatch.setattr(environments, "_installed", lambda package: False)
    project = Project.load(shop_model)
    with project.importable(), pytest.raises(DaedalusError, match="falta instalar") as error:
        open_source(project.manifest, parse_source({"cloud": "aws", **GIVEN["aws"]}))
    assert "pip install boto3" in str(error.value.fix)
