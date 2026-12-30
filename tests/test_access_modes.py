"""O pipeline age com o app registration (ou equivalente) ou com o OAuth da pessoa, em cada plataforma."""
import json
import struct
import sys
from types import SimpleNamespace

import pytest

from daedaluspy.commands import doctor_cloud
from daedaluspy.lib_template.config.config import (
    Access,
    AWSConfig,
    AzureConfig,
    BigQueryConfig,
    ConfigError,
    DatabricksConfig,
    FabricWarehouseConfig,
    GlueConfig,
    GoogleConfig,
    OneLakeConfig,
    RedshiftConfig,
    SnowflakeConfig,
    SnowflakeDatabaseConfig,
    SynapseConfig,
    TSQLConfig,
    UnityCatalogConfig,
)
from daedaluspy.lib_template.config.secrets import SecretProvider

APP = {"AZURE_APP_TENANT": "tenant", "AZURE_APP_CLIENT_ID": "app"}
KEY = json.dumps({"type": "service_account"})


class Vault(SecretProvider):
    """Cofre que devolve ``segredo-<nome>`` e guarda o que foi pedido."""

    def __init__(self, **values):
        self.values, self.asked = values, []

    @property
    def label(self):
        return "cofre de teste"

    def _fetch(self, name):
        self.asked.append(name)
        return self.values.get(name, f"segredo-{name}")


class Recorder(SimpleNamespace):
    """Guarda os argumentos com que foi criado."""

    def __init__(self, *args, **options):
        super().__init__(args=args, options=options)

    def bucket(self, name):
        return SimpleNamespace(name=name, client=self)


class Browser(Recorder):
    """O InteractiveBrowserCredential: conta os logins."""

    logins = 0

    def authenticate(self, scopes):
        print("abra o navegador")
        type(self).logins += 1
        self.scopes = scopes

    def get_token(self, scope):
        return SimpleNamespace(token="tok")


class Session(Recorder):
    """A sessão do boto3 com a credencial do perfil ``sso`` ou de uma access key."""

    def get_credentials(self):
        profile = self.options.get("profile_name")
        if profile == "vencido":
            raise RuntimeError("token abc")
        frozen = SimpleNamespace(access_key="AK", secret_key="segredo-longo", token="sessao-longa" if profile else None)
        method = {"sso": "sso", "fixo": "shared-credentials-file", None: "explicit"}[profile]
        return SimpleNamespace(method=method, get_frozen_credentials=lambda: frozen)

    def client(self, service):
        return SimpleNamespace(get_credentials=lambda **_: {"dbUser": "u", "dbPassword": "temporaria"})


@pytest.fixture
def sdk(monkeypatch):
    """Um módulo de mentira no lugar de cada SDK."""
    calls = SimpleNamespace(url=None, options=None, listener=None)
    Browser.logins = 0

    def create(driver, **parts):
        calls.url = {"driver": driver, **parts}
        return calls.url

    def engine(url, **options):
        calls.options = options
        return SimpleNamespace(url=url)

    def local_server(**options):
        return {"login": options}

    flow = SimpleNamespace(from_client_config=lambda config, scopes: SimpleNamespace(
        config=config, run_local_server=lambda **options: {**config["installed"], **options}))
    config = lambda **options: SimpleNamespace(options=options, authenticate=lambda: {"Authorization": "x"})  # noqa: E731
    modules = {
        "sqlalchemy": SimpleNamespace(create_engine=engine, URL=SimpleNamespace(create=create)),
        "sqlalchemy.event": SimpleNamespace(listen=lambda target, name, call: setattr(calls, "listener", call)),
        "sqlalchemy_redshift": SimpleNamespace(), "pyodbc": SimpleNamespace(), "databricks.sqlalchemy": SimpleNamespace(),
        "databricks.sdk": SimpleNamespace(WorkspaceClient=lambda **o: SimpleNamespace(options=o, files=None)),
        "databricks.sdk.core": SimpleNamespace(Config=config, oauth_service_principal=lambda c: c),
        "boto3": SimpleNamespace(session=SimpleNamespace(Session=Session)),
        "pyiceberg.catalog": SimpleNamespace(load_catalog=lambda name, **properties: properties),
        "google.cloud.storage": SimpleNamespace(Client=Recorder), "google.cloud.bigquery": SimpleNamespace(Client=Recorder),
        "google.oauth2.service_account": SimpleNamespace(Credentials=SimpleNamespace(
            from_service_account_info=lambda info, scopes: ("service account", info["type"]))),
        "google_auth_oauthlib.flow": SimpleNamespace(InstalledAppFlow=flow),
        "azure.storage.blob": SimpleNamespace(ContainerClient=Recorder),
        "azure.identity": SimpleNamespace(InteractiveBrowserCredential=Browser, ClientSecretCredential=Recorder),
        "snowflake.connector": SimpleNamespace(connect=lambda **params: params),
    }
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    # a sessão do boto3 de verdade tem resource(); aqui basta o nome do bucket
    monkeypatch.setattr(Session, "resource", lambda self, _: SimpleNamespace(Bucket=lambda name: (name, self.options)), raising=False)
    return calls


AZURE = {"AZURE_STORAGE_ACCOUNT_URL": "https://c.blob.core.windows.net", **APP}


@pytest.mark.parametrize("config", [AzureConfig, OneLakeConfig])
def test_azure_lake_with_the_app_registration_or_the_person(sdk, config, capsys):
    vault = Vault()
    app = config.from_env(AZURE, "lake", vault, access=Access.APP).options["credential"]
    assert app.options == {"tenant_id": "tenant", "client_id": "app", "client_secret": "segredo-AZURE_APP_CLIENT_SECRET"}
    person = config.from_env({**AZURE, "AZURE_ACCESS": "user"}, "lake").options["credential"]
    assert person.options == {"tenant_id": "tenant", "client_id": "app"} and Browser.logins == 1
    out = capsys.readouterr()
    assert out.out == "" and "navegador" in out.err  # o stdout é do --json


def test_the_parameter_wins_and_nothing_is_guessed(sdk):
    got = AzureConfig.from_env({**AZURE, "AZURE_ACCESS": "user"}, "lake", Vault(), access=Access.APP)
    assert "client_secret" in got.options["credential"].options
    with pytest.raises(ConfigError, match="AZURE_ACCESS deve ser app"):
        AzureConfig.from_env({**AZURE, "AZURE_ACCESS": "pessoa"}, "lake")
    with pytest.raises(ConfigError, match="Access.APP"):
        AzureConfig.from_env(AZURE, "lake", access="app")
    with pytest.raises(ConfigError, match="AZURE_APP_TENANT, AZURE_APP_CLIENT_ID"):
        OneLakeConfig.from_env({}, "Vendas", access=Access.USER)
    with pytest.raises(ConfigError, match="cofre"):
        AzureConfig.from_env(AZURE, "lake", access=Access.APP)


def test_a_failed_login_hides_the_sdk_text(sdk, monkeypatch):
    def fail(self, scopes):
        raise RuntimeError("code=segredo-do-login")

    monkeypatch.setattr(Browser, "authenticate", fail)
    with pytest.raises(ConfigError, match="RuntimeError") as caught:
        AzureConfig.from_env(AZURE, "lake", access=Access.USER)
    assert "segredo" not in str(caught.value) and "Access.APP" in str(caught.value)


@pytest.mark.parametrize("config, prefix", [(TSQLConfig, "MSSQL"), (SynapseConfig, "SYNAPSE"), (FabricWarehouseConfig, "FABRIC_WAREHOUSE")])
def test_sql_server_family(sdk, config, prefix):
    host = {f"{prefix}_HOST": "h"}
    config.from_env({**host, f"{prefix}_USER": "app", f"{prefix}_ACCESS": "app"}, "dw", Vault())
    assert sdk.url["query"]["Authentication"] == "ActiveDirectoryServicePrincipal"
    assert (sdk.url["username"], sdk.url["password"]) == ("app", f"segredo-{prefix}_PASSWORD") and sdk.listener is None
    config.from_env({**host, **APP, f"{prefix}_USER": "ignorado"}, "dw", access=Access.USER)
    assert "Authentication" not in sdk.url["query"] and sdk.url["username"] is None and sdk.url["password"] is None
    args, params = ["Driver=x;Trusted_Connection=Yes"], {}
    sdk.listener(None, None, args, params)
    token = "tok".encode("utf-16-le")
    assert args == ["Driver=x"] and params["attrs_before"] == {1256: struct.pack("<I", len(token)) + token}
    with pytest.raises(ConfigError, match=f"{prefix}_USER"):
        config.from_env(host, "dw", Vault(), access=Access.APP)


def test_fabric_warehouse_takes_the_name_the_readme_shows(sdk):
    FabricWarehouseConfig.from_env({"FABRIC_WAREHOUSE_HOST": "h"}, warehouse="dw")
    assert sdk.url["database"] == "dw"


def test_aws_with_the_access_key_or_the_person(sdk):
    app = {"AWS_REGION": "sa-east-1", "AWS_ACCESS_KEY_ID": "AK"}
    _, options = AWSConfig.from_env(app, "lake", Vault(), access=Access.APP)
    assert options == {"aws_access_key_id": "AK", "aws_secret_access_key": "segredo-AWS_SECRET_ACCESS_KEY", "region_name": "sa-east-1"}
    person = {"AWS_REGION": "sa-east-1", "AWS_PROFILE": "sso", "AWS_ACCESS": "user"}
    assert AWSConfig.from_env(person, "lake")[1] == {"profile_name": "sso", "region_name": "sa-east-1"}
    properties = GlueConfig.from_env(person, "tabelas")
    assert properties["client.access-key-id"] == "AK" and properties["client.session-token"] == "sessao-longa"
    assert "client.session-token" not in GlueConfig.from_env(app, "tabelas", Vault(), access=Access.APP)
    RedshiftConfig.from_env({**person, "REDSHIFT_HOST": "h", "REDSHIFT_WORKGROUP": "w", "REDSHIFT_USER": "ignorado"}, "dw")
    params = {}
    sdk.listener(None, None, None, params)
    assert params == {"user": "u", "password": "temporaria"} and sdk.url["username"] is None


@pytest.mark.parametrize("profile, text", [("vencido", "aws sso login --profile vencido"), ("fixo", "aws configure sso")])
def test_aws_profile_without_a_person(sdk, profile, text):
    with pytest.raises(ConfigError, match=text) as caught:
        AWSConfig.from_env({"AWS_PROFILE": profile}, "lake", access=Access.USER)
    assert "abc" not in str(caught.value)


@pytest.mark.parametrize("config", [GoogleConfig, BigQueryConfig])
def test_google_with_the_service_account_or_the_person(sdk, config):
    def credentials(environ, vault, access):
        got = config.from_env({"GOOGLE_CLOUD_PROJECT": "p", **environ}, "p", vault, access=access)
        return getattr(got, "client", got).options["credentials"]

    assert credentials({}, Vault(GOOGLE_SERVICE_ACCOUNT_KEY=KEY), Access.APP) == ("service account", "service_account")
    person = credentials({"GOOGLE_APP_CLIENT_ID": "app"}, Vault(), Access.USER)
    assert person["client_id"] == "app" and person["timeout_seconds"] == 300 and person["port"] == 0
    with pytest.raises(ConfigError, match="não é mostrado") as caught:
        credentials({}, Vault(GOOGLE_SERVICE_ACCOUNT_KEY="segredo-quebrado"), Access.APP)
    assert "segredo-quebrado" not in str(caught.value)


def test_databricks_uses_the_credential_even_on_the_cluster(sdk):
    env = {"DATABRICKS_RUNTIME_VERSION": "16.4", "DATABRICKS_HOST": "https://adb", "DATABRICKS_CLIENT_ID": "sp"}
    app = DatabricksConfig.from_env(env, "main.lake.v", Vault(), access=Access.APP)
    assert app.uses_files_api and not DatabricksConfig.from_env(env, "main.lake.v").uses_files_api
    assert DatabricksConfig.from_env(env, "main.lake.v", access=Access.USER).uses_files_api
    with pytest.raises(ConfigError, match="DATABRICKS_HOST"):
        DatabricksConfig.from_env({}, "main.lake.v", access=Access.USER)


def test_unity_catalog_with_the_person_needs_no_client_id(sdk):
    env = {"DATABRICKS_HOST": "https://adb", "DATABRICKS_HTTP_PATH": "/sql/1"}
    UnityCatalogConfig.from_env(env, "main", access=Access.USER)
    assert sdk.options["connect_args"]["credentials_provider"]()() == {"Authorization": "x"}
    with pytest.raises(ConfigError, match="DATABRICKS_CLIENT_ID"):
        UnityCatalogConfig.from_env(env, "main", Vault(), access=Access.APP)


def test_snowflake_with_oauth(sdk):
    env = {"SNOWFLAKE_ACCOUNT": "c", "SNOWFLAKE_WAREHOUSE": "wh"}
    got = SnowflakeDatabaseConfig.from_env({**env, "SNOWFLAKE_ACCESS": "user"}, "DW")
    assert got == {"account": "c", "warehouse": "wh", "database": "DW", "authenticator": "OAUTH_AUTHORIZATION_CODE"}
    app = {**env, "SNOWFLAKE_OAUTH_CLIENT_ID": "app", "SNOWFLAKE_OAUTH_TOKEN_URL": "https://login", "SNOWFLAKE_OAUTH_SCOPE": "s"}
    got = SnowflakeDatabaseConfig.from_env(app, "DW", Vault(), access=Access.APP)
    assert got["authenticator"] == "OAUTH_CLIENT_CREDENTIALS" and got["oauth_client_secret"] == "segredo-SNOWFLAKE_OAUTH_CLIENT_SECRET"
    with pytest.raises(ConfigError, match="https"):
        SnowflakeConfig.connect({**app, "SNOWFLAKE_OAUTH_TOKEN_URL": "http://login"}, Vault(), access=Access.APP)


def test_spark_reads_the_lake_with_the_app_registration():
    class Hadoop(dict):
        set = dict.__setitem__

    hadoop = Hadoop()
    spark = SimpleNamespace(sparkContext=SimpleNamespace(
        environment={**APP, "AZURE_APP_CLIENT_SECRET": "segredo-longo"}, _jsc=SimpleNamespace(hadoopConfiguration=lambda: hadoop)))
    from daedaluspy.lib_template.config.config import EnvSource

    lake = AzureConfig(env_source=EnvSource.SPARK, spark_session=spark).spark_file_system(spark, "lake", "conta")
    assert lake.base_uri == "abfss://lake@conta.dfs.core.windows.net"
    assert hadoop["fs.azure.account.auth.type.conta.dfs.core.windows.net"] == "OAuth"
    assert hadoop["fs.azure.account.oauth2.client.secret.conta.dfs.core.windows.net"] == "segredo-longo"


@pytest.mark.parametrize("env, status, text", [
    ({"AZURE_ACCESS": "app", **AZURE, "SECRETS_PROVIDER": "keyvault"}, "ok", "app registration"),
    ({"AZURE_ACCESS": "user", **AZURE}, "ok", "navegador"),
    ({"AZURE_ACCESS": "app", **AZURE}, "fail", "AZURE_APP_CLIENT_SECRET"),
    ({"AZURE_ACCESS": "user"}, "fail", "AZURE_APP_TENANT"),
    ({"AZURE_ACCESS": "x"}, "fail", "AZURE_ACCESS=user"),
])
def test_doctor_says_what_the_chosen_access_needs(monkeypatch, env, status, text):
    for name in (*AZURE, "AZURE_ACCESS", "SECRETS_PROVIDER", "LAKE_LOCAL_ROOT", "DAEDALUS_ENV", "AZURE_APP_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    check = doctor_cloud._identity_check("azure", doctor_cloud.CLOUDS["azure"])
    assert check.status == status and text in check.detail + check.fix


def test_doctor_and_lib_ask_for_the_same_names():
    from daedaluspy.lib_template.config.config import CONFIG_BY_PROVIDER

    for cloud, needs in doctor_cloud.ACCESS.items():
        asked = CONFIG_BY_PROVIDER[cloud].requirements()
        names = {needs.variable, *needs.app, *needs.user} - {"GOOGLE_CLOUD_PROJECT"}
        assert names <= set(asked["variables"]), cloud
        assert {needs.app_secret, needs.user_secret} - {None} <= set(asked["secrets"]), cloud
