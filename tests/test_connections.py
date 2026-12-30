"""
Costura 8: um só mapa provedor → fábrica de config (``CONFIG_BY_PROVIDER`` da lib).

O CLI (run, show, freshness, lgpd, retention, audit lake, governance export, doctor) abre
o cliente pelo mapa da própria lib, nunca por uma cópia.
"""
import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.generators.pipeline import CONNECTIONS
from daedaluspy.lib_template.config.config import CONFIG_BY_PROVIDER
from daedaluspy.project.connections import config_factories, config_for, open_client
from daedaluspy.project.discovery import purge_modules

pytestmark = pytest.mark.usefixtures("cli_env")

SECRET = "c2VncmVkby1kby10ZXN0ZS1kZS1jb25leGFv"


@pytest.fixture
def rot(temp_workspace, cli_runner):
    assert cli_runner(["create-lib", "rot"])["success"]
    yield temp_workspace
    purge_modules("rot")


class Provider:
    def __init__(self, provider_name, container=None):
        self.provider_name = provider_name
        self.container = container


def test_generator_uses_the_same_map():
    assert CONNECTIONS == {name: factory.__name__ for name, factory in CONFIG_BY_PROVIDER.items()}
    assert {"local", "azure", "onelake", "aws", "google", "databricks", "snowflake"} <= set(CONNECTIONS)


def test_lib_map_is_the_template_map(rot):
    table = config_factories("rot", rot)
    assert {name: cls.__name__ for name, cls in table.items()} == CONNECTIONS
    assert config_for("rot", "snowflake", rot).__name__ == "SnowflakeConfig"


def test_unknown_provider_lists_known(rot):
    with pytest.raises(DaedalusError) as info:
        config_for("rot", "ftp", rot)
    assert info.value.code == "CONNECTION_MISSING" and "azure" in str(info.value) and "snowflake" in str(info.value)


def test_lib_without_map_asks_for_upgrade(rot):
    config = rot / "rot" / "config" / "config.py"
    config.write_text(config.read_text(encoding="utf-8").replace("CONFIG_BY_PROVIDER", "OUTRO_NOME"), encoding="utf-8")
    with pytest.raises(DaedalusError) as info:
        config_factories("rot", rot)
    assert info.value.code == "CONFIG_MISSING" and info.value.fix == "daedaluspy upgrade --lib rot"


def test_missing_lib_config(temp_workspace):
    (temp_workspace / "semcfg").mkdir()
    (temp_workspace / "semcfg" / "__init__.py").write_text("", encoding="utf-8")
    try:
        with pytest.raises(DaedalusError) as info:
            config_factories("semcfg", temp_workspace)
        assert info.value.code == "CONFIG_MISSING"
    finally:
        purge_modules("semcfg")


def test_open_client_local_root_and_failure_without_secret(rot, monkeypatch, tmp_path):
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    client = open_client("rot", Provider("azure", "datalake"), rot)
    assert str(tmp_path / "lake") in str(getattr(client, "root", client))

    monkeypatch.delenv("LAKE_LOCAL_ROOT")
    for name in ("AZURE_STORAGE_ACCOUNT_URL", "AZURE_STORAGE_ACCOUNT", "AZURE_STORAGE_ACCOUNT_NAME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", f"AccountName=x;AccountKey={SECRET};malformada")
    with pytest.raises(DaedalusError) as info:
        open_client("rot", Provider("azure", "datalake"), rot)
    assert info.value.code == "CONNECTION_FAILED"
    assert SECRET not in str(info.value) and SECRET not in str(info.value.fix)


@pytest.mark.parametrize("path, expected", [(None, "spark"), ("/sql/1.0/warehouses/x", "env")])
def test_unity_table_inside_databricks_uses_the_job_spark(monkeypatch, path, expected):
    from daedaluspy.project import connections
    from daedaluspy.project.runtime import Runtime

    class Factory:
        from_spark = staticmethod(lambda spark, catalog: ("spark", spark, catalog))
        from_env = staticmethod(lambda environ, catalog, secrets=None: ("env", None, catalog))

    monkeypatch.setattr(connections, "config_for", lambda *_: Factory)
    monkeypatch.setattr(Runtime, "spark_session", lambda self: "session")
    monkeypatch.setattr(Runtime, "secrets", lambda self, lib: None)
    environ = {"DATABRICKS_RUNTIME_VERSION": "client.4", **({"DATABRICKS_HTTP_PATH": path} if path else {})}
    client = open_client("rot", Provider("unity", "main"), None, environ)
    assert client[0] == expected and client[2] == "main"
