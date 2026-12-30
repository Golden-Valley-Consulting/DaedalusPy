"""
Segredos (SEC-07) e fábricas de conexão por nuvem da lib gerada.

O valor de um segredo nunca aparece em log, ``repr``, ``describe`` nem mensagem de erro:
todo teste usa o mesmo canário e confere a saída inteira.
"""
from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy.generators.setup_file import render_setup_py
from daedaluspy.lib_template.config import config as config_module
from daedaluspy.lib_template.config.config import (
    CONFIG_BY_PROVIDER,
    AWSConfig,
    AzureConfig,
    ConfigError,
    DatabricksConfig,
    GoogleConfig,
    LocalConfig,
    OneLakeConfig,
    SnowflakeConfig,
)
from daedaluspy.lib_template.config.secrets import (
    AwsSecretsManagerProvider,
    DatabricksSecretsProvider,
    EnvSecretProvider,
    EnvSecretWarning,
    GcpSecretManagerProvider,
    KeyVaultSecretProvider,
    NotebookKeyVaultProvider,
    SecretAccessError,
    SecretConfigError,
    SecretError,
    SecretMissing,
    SecretProvider,
    is_dev_environment,
    secret_provider_from_env,
)
from daedaluspy.lib_template.data.base import (
    PROVIDERS,
    AzureStorageProvider,
    DatabricksVolume,
    LocalContainer,
    SnowflakeStage,
    SparkFileSystem,
)
from tests.cloud_fixtures import AZURITE_KEY

pytest_plugins = ["tests.cloud_fixtures"]

CANARY = "S3GR3D0-canario-0123456789abcdef"
LIB_LOGGER = SecretProvider.__module__
CLOUD_VARIABLES = (
    "LAKE_LOCAL_ROOT", "LAKE_CONTAINER", "DAEDALUS_ENV", "SECRETS_PROVIDER", "SECRETS_PREFIX", "AZURE_KEY_VAULT_URL",
    "AZURE_STORAGE_ACCOUNT_URL", "AZURE_STORAGE_ACCOUNT_NAME", "AZURE_STORAGE_CONNECTION_STRING",
    "SYNAPSE_KEY_VAULT_LINKED_SERVICE", "ONELAKE_WORKSPACE", "ONELAKE_LAKEHOUSE", "GOOGLE_CLOUD_PROJECT",
    "DATABRICKS_VOLUME", "DATABRICKS_HOST", "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET",
    "DATABRICKS_RUNTIME_VERSION", "DATABRICKS_SECRET_SCOPE", "SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_ROLE",
    "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_STAGE", "SNOWFLAKE_AUTHENTICATOR", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER",
    "SNOWFLAKE_PRIVATE_KEY", "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "AWS_REGION", "AWS_DEFAULT_REGION",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in CLOUD_VARIABLES:
        monkeypatch.delenv(name, raising=False)


class DictProvider(SecretProvider):
    """Cofre em memória para os testes das fábricas."""

    source = "cofre de teste"

    def __init__(self, values):
        self.values = values
        self.asked = []

    def _fetch(self, name):
        self.asked.append(name)
        return self.values.get(name)


def _no_canary(*texts):
    for text in texts:
        assert CANARY not in str(text), text


# ---------------------------------------------------------------------------
# Escolha da origem
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "env, expected",
    [
        ({}, False),
        ({"DAEDALUS_ENV": "dev"}, True),
        ({"DAEDALUS_ENV": "CI"}, True),
        ({"DAEDALUS_ENV": "prod"}, False),
        ({"LAKE_LOCAL_ROOT": "/tmp/lake"}, True),
        ({"LAKE_LOCAL_ROOT": "/tmp/lake", "DAEDALUS_ENV": "prod"}, False),
    ],
)
def test_is_dev_environment(env, expected):
    assert is_dev_environment(env) is expected


@pytest.mark.parametrize(
    "env, kind, described",
    [
        ({"SECRETS_PROVIDER": "keyvault", "AZURE_KEY_VAULT_URL": "https://cofre.vault.azure.net/"}, KeyVaultSecretProvider, {"vault": "https://cofre.vault.azure.net"}),
        ({"SECRETS_PROVIDER": "synapse", "AZURE_KEY_VAULT_URL": "https://cofre.vault.azure.net", "SYNAPSE_KEY_VAULT_LINKED_SERVICE": "ls_kv"}, NotebookKeyVaultProvider, {"linked_service": "ls_kv", "platform": "synapse"}),
        ({"SECRETS_PROVIDER": "fabric", "AZURE_KEY_VAULT_URL": "https://cofre.vault.azure.net"}, NotebookKeyVaultProvider, {"linked_service": "", "platform": "fabric"}),
        ({"SECRETS_PROVIDER": "AWS", "AWS_REGION": "sa-east-1", "SECRETS_PREFIX": "corp/"}, AwsSecretsManagerProvider, {"region": "sa-east-1", "prefix": "corp/"}),
        ({"SECRETS_PROVIDER": "gcp", "GOOGLE_CLOUD_PROJECT": "corp-dados"}, GcpSecretManagerProvider, {"project": "corp-dados"}),
        ({"SECRETS_PROVIDER": "databricks", "DATABRICKS_SECRET_SCOPE": "lake"}, DatabricksSecretsProvider, {"scope": "lake"}),
        ({"SECRETS_PROVIDER": "env"}, EnvSecretProvider, {}),
        ({"DAEDALUS_ENV": "dev"}, EnvSecretProvider, {}),
    ],
)
def test_secret_provider_from_env_picks_the_declared_vault(env, kind, described):
    provider = secret_provider_from_env(env)
    assert type(provider) is kind
    for key, value in described.items():
        assert provider.describe()[key] == value


@pytest.mark.parametrize(
    "env, message",
    [
        ({}, "Nenhum cofre configurado"),
        ({"DAEDALUS_ENV": "prod", "LAKE_LOCAL_ROOT": "/tmp"}, "Nenhum cofre configurado"),
        ({"SECRETS_PROVIDER": "keyvault"}, "AZURE_KEY_VAULT_URL"),
        ({"SECRETS_PROVIDER": "gcp"}, "GOOGLE_CLOUD_PROJECT"),
        ({"SECRETS_PROVIDER": "databricks"}, "DATABRICKS_SECRET_SCOPE"),
        ({"SECRETS_PROVIDER": "vault9"}, "inválido"),
        ({"SECRETS_PROVIDER": "keyvault", "AZURE_KEY_VAULT_URL": "http://cofre"}, "URL do Key Vault inválida"),
    ],
)
def test_secret_provider_from_env_fails_loud_without_a_vault(env, message):
    with pytest.raises(SecretConfigError, match=message):
        secret_provider_from_env(env)


# ---------------------------------------------------------------------------
# Cada cofre: valor, ausência, falha de acesso, nada de segredo na saída
# ---------------------------------------------------------------------------
class ResourceNotFoundError(Exception):
    status_code = 404


class NotFound(Exception):
    code = 404


class ClientError(Exception):
    def __init__(self, code):
        super().__init__(f"An error occurred ({code}) when calling GetSecretValue: {CANARY}")
        self.response = {"Error": {"Code": code}}


class FakeKeyVaultClient:
    def __init__(self, values):
        self.values = values

    def get_secret(self, name):
        if name == "explode":
            raise RuntimeError(f"HTTP 403 Forbidden token={CANARY}")
        if name not in self.values:
            raise ResourceNotFoundError(f"(SecretNotFound) A secret with (name/id) {name} was not found")
        return SimpleNamespace(value=self.values[name])


class FakeGcpClient:
    def __init__(self, values):
        self.values = values

    def access_secret_version(self, request):
        name = request["name"].split("/")[3]
        if name == "explode":
            raise RuntimeError(f"PermissionDenied {CANARY}")
        if name not in self.values:
            raise NotFound(f"Secret [{request['name']}] not found")
        return SimpleNamespace(payload=SimpleNamespace(data=self.values[name].encode()))


class FakeDbutils:
    def __init__(self, values):
        self.calls = []
        outer = self

        class Secrets:
            def get(self, scope, key):
                outer.calls.append((scope, key))
                if key == "explode":
                    raise RuntimeError(f"PERMISSION_DENIED {CANARY}")
                if key not in values:
                    raise RuntimeError(f"Secret does not exist with scope: {scope} and key: {key}")
                return values[key]

        self.secrets = Secrets()


class FakeNotebookUtils:
    def __init__(self, values):
        self.calls = []
        outer = self

        class Credentials:
            def getSecret(self, vault, name, linked_service=None):  # noqa: N802 - API do notebookutils
                outer.calls.append((vault, name, linked_service))
                if name == "explode":
                    raise RuntimeError(f"Forbidden {CANARY}")
                if name not in values:
                    raise RuntimeError(f"SecretNotFound: {name} was not found")
                return values[name]

        self.credentials = Credentials()


def _vaults():
    kv_values = {"azure-storage-connection-string": CANARY}
    return [
        KeyVaultSecretProvider("https://cofre.vault.azure.net", client=FakeKeyVaultClient(kv_values)),
        NotebookKeyVaultProvider("https://cofre.vault.azure.net", utils=FakeNotebookUtils(kv_values)),
        GcpSecretManagerProvider("corp", client=FakeGcpClient({"AZURE_STORAGE_CONNECTION_STRING": CANARY})),
        DatabricksSecretsProvider("lake", dbutils=FakeDbutils({"AZURE_STORAGE_CONNECTION_STRING": CANARY})),
        EnvSecretProvider(environ={"AZURE_STORAGE_CONNECTION_STRING": CANARY, "DAEDALUS_ENV": "dev"}),
    ]


@pytest.mark.parametrize("vault", _vaults(), ids=lambda v: type(v).__name__)
def test_vault_contract_and_no_secret_in_any_output(vault, caplog):
    caplog.set_level(logging.DEBUG, logger=LIB_LOGGER)
    assert vault.get_secret("AZURE_STORAGE_CONNECTION_STRING") == CANARY
    assert vault.get("AZURE_STORAGE_CONNECTION_STRING") == CANARY
    with pytest.raises(SecretMissing) as missing:
        vault.get_secret("NAO_EXISTE")
    assert isinstance(missing.value, KeyError)
    assert vault.get_optional("NAO_EXISTE") is None
    outputs = [repr(vault), vault.label, vault.describe(), str(missing.value), caplog.text]
    if not isinstance(vault, EnvSecretProvider):
        with pytest.raises(SecretAccessError) as denied:
            vault.get_secret("explode")
        with pytest.raises(SecretAccessError):
            vault.get_optional("explode")  # falha de acesso não vira "não existe"
        outputs.append(str(denied.value))
        assert "explode" in str(denied.value)
    _no_canary(*outputs)


def test_key_vault_maps_logical_names():
    client = FakeKeyVaultClient({"snowflake-private-key": "x"})
    assert KeyVaultSecretProvider("https://cofre.vault.azure.net", client=client).get_secret("SNOWFLAKE_PRIVATE_KEY") == "x"


def test_notebook_utils_passes_what_each_platform_expects():
    utils = FakeNotebookUtils({"azure-storage-connection-string": "x"})
    vault = "https://cofre.vault.azure.net/"
    NotebookKeyVaultProvider(vault, linked_service="ls_kv", utils=utils, platform="synapse").get_secret("AZURE_STORAGE_CONNECTION_STRING")
    NotebookKeyVaultProvider(vault, utils=utils, platform="fabric").get_secret("AZURE_STORAGE_CONNECTION_STRING")
    NotebookKeyVaultProvider("cofre", utils=utils).get_secret("AZURE_STORAGE_CONNECTION_STRING")
    assert utils.calls == [
        ("cofre", "azure-storage-connection-string", "ls_kv"),  # Synapse: nome do cofre e linked service
        (vault, "azure-storage-connection-string", None),  # Fabric: URL do cofre
        (vault, "azure-storage-connection-string", None),
    ]
    with pytest.raises(SecretConfigError, match="fabric ou synapse"):
        NotebookKeyVaultProvider(vault, platform="databricks")


def test_old_synapse_runtime_uses_mssparkutils(monkeypatch):
    utils = FakeNotebookUtils({"x": "1"})
    monkeypatch.setitem(sys.modules, "notebookutils", SimpleNamespace(mssparkutils=utils))
    assert NotebookKeyVaultProvider("cofre", platform="synapse").get_secret("X") == "1"


def test_synapse_with_the_fabric_notebookutils_reads_through_mssparkutils(monkeypatch):
    """Synapse Spark 3.5: ``notebookutils.credentials.getSecret`` aceita só (cofre, segredo) e falha com linked service."""
    calls = []
    fabric = SimpleNamespace(getSecret=lambda vault, name: calls.append(("fabric", vault, name)) or "fabric")
    synapse = SimpleNamespace(getSecret=lambda *args: calls.append(("synapse", *args)) or "synapse")
    both = SimpleNamespace(credentials=fabric, mssparkutils=SimpleNamespace(credentials=synapse))
    monkeypatch.setitem(sys.modules, "notebookutils", both)
    vault = "https://cofre.vault.azure.net/"
    assert NotebookKeyVaultProvider(vault, linked_service="ls_kv", platform="synapse").get_secret("X") == "synapse"
    assert NotebookKeyVaultProvider(vault, platform="fabric").get_secret("X") == "fabric"
    assert calls == [("synapse", "cofre", "x", "ls_kv"), ("fabric", vault, "x")]


def test_notebook_utils_outside_synapse_says_where_it_runs(monkeypatch):
    monkeypatch.setitem(sys.modules, "notebookutils", None)
    with pytest.raises(SecretConfigError, match="Synapse ou no Fabric"):
        NotebookKeyVaultProvider("cofre").get_secret("X")


def test_aws_secrets_manager_with_moto(aws_env, caplog):
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")
    caplog.set_level(logging.DEBUG, logger=LIB_LOGGER)  # o DEBUG do botocore loga o corpo da resposta: ver docs/clouds.md
    with moto.mock_aws():
        client = boto3.client("secretsmanager", region_name="us-east-1")
        client.create_secret(Name="corp/AZURE_STORAGE_CONNECTION_STRING", SecretString=CANARY)
        client.create_secret(Name="corp/BINARIO", SecretBinary=b"bytes-do-cofre")
        vault = AwsSecretsManagerProvider(region_name="us-east-1", prefix="corp/")
        assert vault.get_secret("AZURE_STORAGE_CONNECTION_STRING") == CANARY
        assert vault.get_secret("BINARIO") == "bytes-do-cofre"
        with pytest.raises(SecretMissing, match="NAO_EXISTE"):
            vault.get_secret("NAO_EXISTE")
        _no_canary(repr(vault), vault.describe(), caplog.text)


def test_aws_access_denied_is_access_error_without_detail():
    class Denied:
        def get_secret_value(self, SecretId):  # noqa: N803 - API do boto3
            raise ClientError("AccessDeniedException")

    vault = AwsSecretsManagerProvider(client=Denied())
    with pytest.raises(SecretAccessError) as denied:
        vault.get_secret("X")
    _no_canary(denied.value)


@pytest.mark.parametrize("name", ["", "1abc", "a b", "a/b", "x" * 200, None])
def test_secret_names_are_validated(name):
    with pytest.raises(SecretError, match="inválido"):
        EnvSecretProvider(environ={"DAEDALUS_ENV": "dev"}).get_secret(name)


def test_empty_secret_is_missing():
    with pytest.raises(SecretMissing, match="vazio"):
        EnvSecretProvider(environ={"X": "", "DAEDALUS_ENV": "dev"}).get_secret("X")


def test_env_secrets_warn_once_outside_dev(caplog):
    vault = EnvSecretProvider(environ={"X": CANARY, "DAEDALUS_ENV": "prod"})
    with pytest.warns(EnvSecretWarning, match="SECRETS_PROVIDER"):
        assert vault.get_secret("X") == CANARY
    assert "fora de desenvolvimento" in caplog.text
    _no_canary(caplog.text)
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("error", EnvSecretWarning)
        vault.get_secret("X")  # uma vez por processo


def test_env_secrets_are_silent_in_dev():
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("error", EnvSecretWarning)
        assert EnvSecretProvider(prefix="APP_", environ={"APP_X": "1", "DAEDALUS_ENV": "dev"}).get_secret("X") == "1"


# ---------------------------------------------------------------------------
# Fábricas de conexão (config.py)
# ---------------------------------------------------------------------------
def test_config_reads_spark_environment_only_with_env_source_spark_and_never_starts_spark_on_import():
    source = Path(config_module.__file__).read_text(encoding="utf-8") + Path(sys.modules[SecretProvider.__module__].__file__).read_text(encoding="utf-8")
    # só o BaseConfig com EnvSource.SPARK (modelo da 1.x) lê as variáveis do Spark; as fábricas do lake nunca
    base, factories = source.split("class CloudConfig:", 1)
    assert "            environment = self.spark_session.sparkContext.environment\n" in base
    assert ".environment" not in factories
    code = (
        "import sys; import daedaluspy.lib_template.config.config, daedaluspy.lib_template.config.secrets; "
        "print(sorted(m for m in ('pyspark', 'azure.storage.blob', 'boto3', 'google.cloud.storage', 'snowflake.connector', 'databricks.sdk') if m in sys.modules))"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"


def test_every_provider_has_a_default_factory():
    assert set(CONFIG_BY_PROVIDER) == set(PROVIDERS)
    req = AzureConfig.requirements()
    assert req["extra"] == "azure" and "AZURE_STORAGE_CONNECTION_STRING" in req["secrets"]
    assert SnowflakeConfig.requirements()["secrets"].keys() == {
        "SNOWFLAKE_PRIVATE_KEY", "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "SNOWFLAKE_OAUTH_CLIENT_SECRET"}


def test_local_lake_comes_from_the_environment_it_receives(tmp_path):
    client = LocalConfig.from_env({"LAKE_LOCAL_ROOT": str(tmp_path)}, "bronze")
    assert isinstance(client, LocalContainer) and client.container_name == "bronze"
    with pytest.raises(ConfigError, match="LAKE_LOCAL_ROOT"):
        LocalConfig.from_env({}, "bronze")


@pytest.mark.parametrize("config", [AzureConfig, AWSConfig, GoogleConfig, LocalConfig, OneLakeConfig, DatabricksConfig])
def test_factories_have_no_default_container_nor_read_os_environ(config, monkeypatch, tmp_path):
    sdk = {AzureConfig: "azure.storage.blob", AWSConfig: "boto3", GoogleConfig: "google.cloud.storage"}.get(config)
    if sdk:
        pytest.importorskip(sdk)
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path))  # no os.environ: a fábrica não olha
    with pytest.raises(TypeError):
        config.from_env()  # sem ambiente nem container: nada é adivinhado
    with pytest.raises(ConfigError, match="container|workspace|volume"):
        config.from_env({"LAKE_LOCAL_ROOT": str(tmp_path)}, "")
    with pytest.raises(ConfigError, match="ambiente"):
        config.from_env(None, "bronze")


def test_azure_managed_identity_builds_a_client_offline(monkeypatch):
    pytest.importorskip("azure.identity")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_URL", "https://corplake.blob.core.windows.net")
    client = AzureConfig.from_env({"AZURE_STORAGE_ACCOUNT_URL": "https://corplake.blob.core.windows.net"}, "datalake")
    assert type(client).__name__ == "ContainerClient" and client.container_name == "datalake"
    assert type(client.credential).__name__ == "DefaultAzureCredential"
    provider = AzureStorageProvider(container="datalake")
    assert provider.url("raw/a.csv", client) == "abfss://datalake@corplake.dfs.core.windows.net/raw/a.csv"


def test_azure_connection_string_comes_from_the_vault(monkeypatch):
    pytest.importorskip("azure.storage.blob")
    connection = f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={AZURITE_KEY};BlobEndpoint=http://127.0.0.1:1/devstoreaccount1;"
    vault = DictProvider({"AZURE_STORAGE_CONNECTION_STRING": connection})
    client = AzureConfig.from_env({}, "datalake", secrets=vault)
    assert vault.asked == ["AZURE_STORAGE_CONNECTION_STRING"]
    assert client.container_name == "datalake" and client.url.startswith("http://127.0.0.1:1/")
    dev = {"DAEDALUS_ENV": "dev", "AZURE_STORAGE_CONNECTION_STRING": connection}  # dev: cofre das variáveis recebidas
    assert AzureConfig.from_env(dev, "datalake", secrets=EnvSecretProvider(dev)).container_name == "datalake"


def test_azure_in_production_without_vault_fails_loud(monkeypatch):
    pytest.importorskip("azure.storage.blob")
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", f"AccountKey={CANARY}")
    with pytest.raises(ConfigError, match="cofre") as error:
        AzureConfig.from_env({"AZURE_STORAGE_CONNECTION_STRING": f"AccountKey={CANARY}"}, "datalake")
    _no_canary(error.value)


def test_azure_invalid_connection_string_hides_the_value():
    pytest.importorskip("azure.storage.blob")
    with pytest.raises(ConfigError, match="não é mostrado") as error:
        AzureConfig.from_env({}, "datalake", secrets=DictProvider({"AZURE_STORAGE_CONNECTION_STRING": f"lixo{CANARY}"}))
    _no_canary(error.value)


def test_azure_without_any_source_says_what_to_set():
    pytest.importorskip("azure.storage.blob")
    with pytest.raises(ConfigError, match="AZURE_STORAGE_ACCOUNT_URL"):
        AzureConfig.from_env({}, "datalake", secrets=DictProvider({}))


def test_onelake_client_points_to_the_workspace():
    pytest.importorskip("azure.identity")
    client = OneLakeConfig.from_env({}, "Vendas")
    assert client.container_name == "Vendas" and client.url.startswith("https://onelake.blob.fabric.microsoft.com/")
    with pytest.raises(ConfigError, match="workspace"):
        OneLakeConfig.from_env({}, "")


def test_aws_bucket_from_the_default_chain(aws_env):
    pytest.importorskip("boto3")
    bucket = AWSConfig.from_env(dict(os.environ), "corp-lake")
    assert type(bucket).__name__ == "s3.Bucket" and bucket.name == "corp-lake"


def test_gcs_bucket_against_the_emulator(gcs_bucket, monkeypatch):
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "test")
    bucket = GoogleConfig.from_env({"GOOGLE_CLOUD_PROJECT": "test"}, "datalake")
    assert bucket.name == "datalake"
    from daedaluspy.lib_template.data.base import GoogleStorageProvider

    GoogleStorageProvider(container="datalake").save_data_buffer(b"1", "raw/a.csv", bucket)
    assert gcs_bucket.blob("raw/a.csv").download_as_bytes() == b"1"


def test_databricks_on_the_cluster_uses_the_mounted_volume(monkeypatch):
    client = DatabricksConfig.from_env({"DATABRICKS_RUNTIME_VERSION": "16.4"}, "main.lake.datalake")
    assert isinstance(client, DatabricksVolume) and not client.uses_files_api
    with pytest.raises(ConfigError, match="volume"):
        DatabricksConfig.from_env({"DATABRICKS_RUNTIME_VERSION": "16.4"}, "")


def test_databricks_outside_the_cluster_takes_the_client_secret_from_the_vault(monkeypatch):
    sdk = pytest.importorskip("databricks.sdk")
    created = {}

    class FakeWorkspaceClient:
        def __init__(self, **kwargs):
            created.update(kwargs)
            self.files = SimpleNamespace()

    monkeypatch.setattr(sdk, "WorkspaceClient", FakeWorkspaceClient)
    environ = {"DATABRICKS_HOST": "https://adb-1.azuredatabricks.net", "DATABRICKS_CLIENT_ID": "sp-id"}
    vault = DictProvider({"DATABRICKS_CLIENT_SECRET": CANARY})
    client = DatabricksConfig.from_env(environ, "main.lake.datalake", secrets=vault)
    assert client.uses_files_api and created == {"host": "https://adb-1.azuredatabricks.net", "client_id": "sp-id", "client_secret": CANARY}
    _no_canary(repr(client))
    created.clear()
    DatabricksConfig.from_env({}, "main.lake.datalake")  # autenticação unificada do SDK, sem segredo da lib
    assert created == {}


@pytest.fixture
def snowflake_connect(monkeypatch):
    connector = pytest.importorskip("snowflake.connector")
    calls = []

    def connect(**params):
        calls.append(params)
        return SimpleNamespace(cursor=lambda: None)

    monkeypatch.setattr(connector, "connect", connect)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "corp-conta")
    monkeypatch.setenv("SNOWFLAKE_ROLE", "LAKE_RW")
    return calls


def _pem(passphrase=None):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    encryption = serialization.BestAvailableEncryption(passphrase.encode()) if passphrase else serialization.NoEncryption()
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, encryption).decode()


def test_snowflake_key_pair_from_the_vault(snowflake_connect, monkeypatch):
    environ = {"SNOWFLAKE_ACCOUNT": "corp-conta", "SNOWFLAKE_ROLE": "LAKE_RW", "SNOWFLAKE_USER": "SVC_LAKE"}
    vault = DictProvider({"SNOWFLAKE_PRIVATE_KEY": _pem("frase"), "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "frase"})
    stage = SnowflakeConfig.from_env(environ, "corp_db.lake.datalake", secrets=vault)
    assert isinstance(stage, SnowflakeStage) and stage.container_name == "CORP_DB.LAKE.DATALAKE"
    (params,) = snowflake_connect
    assert params["authenticator"] == "SNOWFLAKE_JWT" and params["user"] == "SVC_LAKE" and params["role"] == "LAKE_RW"
    assert isinstance(params["private_key"], bytes) and params["private_key"][:1] == b"0"  # DER (SEQUENCE)
    assert "password" not in params


def test_snowflake_workload_identity_needs_no_secret(snowflake_connect, monkeypatch):
    environ = {"SNOWFLAKE_ACCOUNT": "corp-conta", "SNOWFLAKE_ROLE": "LAKE_RW",
               "SNOWFLAKE_AUTHENTICATOR": "workload_identity", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "AZURE"}
    SnowflakeConfig.from_env(environ, "CORP_DB.LAKE.DATALAKE", secrets=DictProvider({}))
    assert snowflake_connect == [{"account": "corp-conta", "role": "LAKE_RW", "authenticator": "WORKLOAD_IDENTITY", "workload_identity_provider": "AZURE"}]


@pytest.mark.parametrize(
    "env, vault, message",
    [
        ({"SNOWFLAKE_AUTHENTICATOR": "SNOWFLAKE"}, {}, "senha não é aceita"),
        ({"SNOWFLAKE_AUTHENTICATOR": "WORKLOAD_IDENTITY", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "X"}, {}, "AWS, AZURE ou GCP"),
        ({}, {}, "SNOWFLAKE_USER"),
        ({"SNOWFLAKE_USER": "SVC"}, {"SNOWFLAKE_PRIVATE_KEY": f"-----BEGIN PRIVATE KEY-----\n{CANARY}\n-----END PRIVATE KEY-----"}, "não é mostrado"),
    ],
)
def test_snowflake_refuses_password_and_hides_bad_keys(snowflake_connect, env, vault, message):
    environ = {"SNOWFLAKE_ACCOUNT": "corp-conta", "SNOWFLAKE_ROLE": "LAKE_RW", **env}
    with pytest.raises(ConfigError, match=message) as error:
        SnowflakeConfig.connect(environ, secrets=DictProvider(vault))
    _no_canary(error.value)
    assert snowflake_connect == []


def test_snowflake_missing_key_in_vault_is_missing(snowflake_connect):
    with pytest.raises(SecretMissing, match="SNOWFLAKE_PRIVATE_KEY"):
        SnowflakeConfig.connect({"SNOWFLAKE_ACCOUNT": "corp-conta", "SNOWFLAKE_USER": "SVC"}, secrets=DictProvider({}))


class FakeSpark:
    """Só o suficiente para as fábricas: from_spark não toca no Spark ao montar o cliente."""


@pytest.mark.parametrize(
    "factory, kwargs, uri",
    [
        (AzureConfig, {"container": "datalake", "account": "corplake"}, "abfss://datalake@corplake.dfs.core.windows.net"),
        (AzureConfig, {"container": "bronze", "account": AzureConfig.account_name(
            {"AZURE_STORAGE_ACCOUNT_URL": "https://corplake.blob.core.windows.net"})}, "abfss://bronze@corplake.dfs.core.windows.net"),
        (OneLakeConfig, {"workspace": "Vendas", "lakehouse": "corp"}, "abfss://Vendas@onelake.dfs.fabric.microsoft.com/corp.Lakehouse/Files"),
        (AWSConfig, {"container": "corp-lake", "scheme": "s3a"}, "s3a://corp-lake"),
        (AWSConfig, {"container": "corp-lake", "scheme": "s3"}, "s3://corp-lake"),
        (GoogleConfig, {"container": "corp-lake"}, "gs://corp-lake"),
        (DatabricksConfig, {"volume": "main.lake.datalake"}, "/Volumes/main/lake/datalake"),
    ],
)
def test_from_spark_uris(factory, kwargs, uri):
    client = factory.from_spark(spark=FakeSpark(), **kwargs)
    assert isinstance(client, SparkFileSystem) and client.base_uri == uri


def test_from_spark_errors_and_local(tmp_path):
    with pytest.raises(ConfigError, match="conta"):
        AzureConfig.from_spark(spark=FakeSpark(), container="datalake", account="")
    with pytest.raises(ConfigError, match="AZURE_STORAGE_ACCOUNT_NAME"):
        AzureConfig.account_name({})
    with pytest.raises(ConfigError, match="s3a"):
        AWSConfig.from_spark(container="x", spark=FakeSpark(), scheme="s3n")
    with pytest.raises(ConfigError, match="lakehouse"):
        OneLakeConfig.from_spark(workspace="Vendas", spark=FakeSpark(), lakehouse="")
    with pytest.raises(ConfigError, match="sessão do Spark"):
        GoogleConfig.from_spark(spark=None, container="corp-lake")
    client = LocalConfig.from_spark(spark=FakeSpark(), root=str(tmp_path), container="datalake")
    assert client.scheme == "file" and client.container_name == "datalake" and (tmp_path / "datalake").is_dir()
    AzureStorageProvider(container="datalake").validate_client(client)


def test_generated_setup_declares_cloud_extras():
    import ast

    setup = render_setup_py("corp_data")
    tree = ast.parse(setup)
    (extras_node,) = [n.value for n in tree.body if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "EXTRAS"]
    extras = ast.literal_eval(extras_node)
    assert set(extras) == {"azure", "aws", "gcp", "databricks", "snowflake", "spark", "dotenv",
                           "delta", "iceberg", "sql", "tsql", "unity", "bigquery", "redshift", "glue"}
    assert any(r.startswith("azure-keyvault-secrets") for r in extras["azure"])
    assert any(r.startswith("snowflake-connector-python>=4.8.1") for r in extras["snowflake"])
    assert "extras_require=EXTRAS" in setup
