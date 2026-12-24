"""
O mesmo contrato de storage em cada SDK, sem instalar nenhum: gravar, ler, ler um pedaço, listar, conferir e apagar.

Os dublês falam só a parte do SDK que o provider usa, e guardam em memória (ou em disco, no Hadoop do Spark). Os SDKs de
verdade, contra emuladores, estão em tests/test_cloud_storage.py; lá eles são pulados quando o SDK não está instalado.
"""
from __future__ import annotations

import io
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy.lib_template.config.config import (
    AzureConfig,
    BigQueryConfig,
    ConfigError,
    DatabaseConfig,
    GlueConfig,
    IcebergConfig,
    RedshiftConfig,
    SnowflakeDatabaseConfig,
    TSQLConfig,
    UnityCatalogConfig,
)
from daedaluspy.lib_template.data.base import (
    AWSStorageProvider,
    AzureStorageProvider,
    DatabricksStorageProvider,
    GoogleStorageProvider,
    SparkFileSystem,
    StorageClientError,
    StorageError,
    StorageNotFound,
    StoragePermissionError,
    StorageUnsupported,
)

NOW = datetime(2026, 12, 18, 9, tzinfo=timezone.utc)


# --- dublês ---------------------------------------------------------------------------------------------------------
class SdkError(Exception):
    """Erro de SDK com os campos que cada nuvem usa para dizer o motivo."""

    def __init__(self, text="", **fields):
        super().__init__(text)
        self.__dict__.update(fields)


class ContainerClient:
    """azure-storage-blob."""

    def __init__(self, credential=None, url="https://conta.blob.core.windows.net/lake"):
        self.files, self.container_name, self.url = {}, "lake", url
        self.account_name, self.credential, self.failure = "conta", credential, None

    def _get(self, key):
        if self.failure:
            raise self.failure
        if key not in self.files:
            raise SdkError(error_code="BlobNotFound", status_code=404)
        return self.files[key]

    def get_blob_client(self, key):
        def download(offset=None, length=None):
            data = self._get(key)
            if offset is not None and offset >= len(data):
                raise SdkError(status_code=416)
            return SimpleNamespace(readall=lambda: data if offset is None else data[offset:offset + length])

        return SimpleNamespace(
            download_blob=download, exists=lambda: key in self.files, delete_blob=lambda: (self._get(key), self.files.pop(key)),
            upload_blob=lambda data, overwrite: self.files.__setitem__(key, data),
            get_blob_properties=lambda: SimpleNamespace(size=len(self._get(key)), last_modified=NOW, etag="e1"))

    def list_blobs(self, name_starts_with=None, **_):
        folder = SimpleNamespace(name="raw/pasta", metadata={"hdi_isfolder": "true"})  # ADLS lista a pasta como blob vazio
        return [folder, *(SimpleNamespace(name=k, metadata=None) for k in self.files if k.startswith(name_starts_with or ""))]


def s3_bucket():
    """boto3: o nome da classe faz parte do que o provider confere."""
    files = {}

    def missing(code):
        return SdkError(response={"Error": {"Code": code}})

    def obj(key):
        def get(Range=None):
            if key not in files:
                raise missing("NoSuchKey")
            data = files[key]
            if Range:
                start, end = (int(n) for n in Range.removeprefix("bytes=").split("-"))
                if start >= len(data):
                    raise missing("InvalidRange")
                data = data[start:end + 1]
            return {"Body": io.BytesIO(data)}

        return SimpleNamespace(get=get, delete=lambda: files.pop(key))

    def head_object(Bucket, Key):
        if Key not in files:
            raise missing("404")
        return {"ContentLength": len(files[Key]), "LastModified": NOW, "ETag": "e1"}

    frozen = SimpleNamespace(access_key="id", secret_key="chave", token="sessao")
    api = SimpleNamespace(
        head_object=head_object, head_bucket=lambda Bucket: None,
        meta=SimpleNamespace(region_name="sa-east-1", endpoint_url="http://localhost:9000"),
        _request_signer=SimpleNamespace(_credentials=SimpleNamespace(get_frozen_credentials=lambda: frozen)))
    bucket = type("s3.Bucket", (), {})()
    bucket.name, bucket.files, bucket.Object = "lake", files, obj
    bucket.meta = SimpleNamespace(service_name="s3", client=api)
    bucket.put_object = lambda Key, Body: files.__setitem__(Key, Body)
    bucket.objects = SimpleNamespace(filter=lambda Prefix: [SimpleNamespace(key=k) for k in files if k.startswith(Prefix)])
    return bucket


class GoogleBucket:
    """google-cloud-storage."""

    name, client = "lake", None

    def __init__(self):
        self.files = {}

    def _get(self, key):
        if key not in self.files:
            raise SdkError(code=404)
        return self.files[key]

    def blob(self, key):
        def download(start=None, end=None):
            data = self._get(key)
            if start is not None and start >= len(data):
                raise SdkError(code=416)
            return data if start is None else data[start:end + 1]

        return SimpleNamespace(
            download_as_bytes=download, exists=lambda: key in self.files, delete=lambda: (self._get(key), self.files.pop(key)),
            upload_from_string=lambda data, content_type: self.files.__setitem__(key, data))

    def get_blob(self, key):
        return SimpleNamespace(size=len(self.files[key]), updated=NOW, etag="e1") if key in self.files else None

    def list_blobs(self, prefix=None, max_results=None):
        return [SimpleNamespace(name=k) for k in self.files if k.startswith(prefix or "")]


class HadoopPath:
    def __init__(self, uri):
        self.uri = uri

    def toUri(self):
        return SimpleNamespace(getPath=lambda: self.uri)

    def getFileSystem(self, conf):
        return conf


class Hadoop:
    """O ``FileSystem`` do Hadoop, sobre uma pasta. ``refuse`` é o destino cujo rename falha."""

    def __init__(self, root):
        self.root, self.refuse = Path(root), None

    def _local(self, path):
        return self.root / path.uri.lstrip("/")

    def _found(self, path):
        local = self._local(path)
        if not local.exists():
            raise SdkError("java.io.FileNotFoundException: nada aqui")
        return local

    def open(self, path):
        data = io.BytesIO(self._found(path).read_bytes())
        return SimpleNamespace(seek=data.seek, read=data.read, close=data.close)

    def create(self, path, overwrite):
        self._local(path).parent.mkdir(parents=True, exist_ok=True)
        return self._local(path).open("wb")

    def exists(self, path):
        return self._local(path).exists()

    def rename(self, source, target):
        if self.refuse and target.uri.endswith(self.refuse) and source.uri.endswith(".tmp"):
            return False
        self._local(source).rename(self._local(target))
        return True

    def delete(self, path, recursive):
        self._local(path).unlink()

    def getFileStatus(self, path):
        local = self._found(path)
        return SimpleNamespace(getLen=lambda: local.stat().st_size, isFile=local.is_file,
                               getModificationTime=lambda: int(NOW.timestamp() * 1000))

    def listFiles(self, path, recursive):
        found = [HadoopPath("/" + p.relative_to(self.root).as_posix()) for p in self._local(path).rglob("*") if p.is_file()]
        return SimpleNamespace(hasNext=lambda: bool(found), next=lambda: SimpleNamespace(getPath=found.pop))


def spark_volume(root):
    hadoop = Hadoop(root)
    read = SimpleNamespace(toByteArray=lambda stream, size=-1: stream.read(size))
    jvm = SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(
        hadoop=SimpleNamespace(fs=SimpleNamespace(Path=HadoopPath)), commons=SimpleNamespace(io=SimpleNamespace(IOUtils=read)))))
    context = SimpleNamespace(_jvm=jvm, _jsc=SimpleNamespace(hadoopConfiguration=lambda: hadoop))
    return SparkFileSystem(SimpleNamespace(sparkContext=context), "/Volumes/corp/vendas/lake"), hadoop


# --- o contrato -----------------------------------------------------------------------------------------------------
@pytest.fixture(params=["azure", "aws", "google", "spark"])
def store(request, tmp_path):
    if request.param == "azure":
        return AzureStorageProvider("lake"), ContainerClient()
    if request.param == "aws":
        return AWSStorageProvider("lake"), s3_bucket()
    if request.param == "google":
        return GoogleStorageProvider("lake"), GoogleBucket()
    return DatabricksStorageProvider("corp.vendas.lake"), spark_volume(tmp_path)[0]


def test_every_sdk_keeps_the_same_contract(store):
    provider, client = store
    path = "raw/vendas/2026/venda.csv"
    provider.check_access(client)
    assert provider.list_paths("raw", client) == [] and not provider.exists(path, client)
    provider.save_data_buffer(b"0123456789", path, client)
    provider.save_data_buffer(b"abcdefghij", path, client)  # gravar de novo troca o arquivo
    assert provider.get_data_buffer(path, client).read() == b"abcdefghij"
    assert provider.read_range(path, 2, 3, client) == b"cde"
    assert provider.read_range(path, 50, 3, client) == b""  # depois do fim: vazio, não erro
    assert provider.list_paths("raw", client) == [path]
    info = provider.stat(path, client)
    assert (info.size, provider.last_modified(path, client)) == (10, NOW)
    assert path in provider.url(path, client) and path in provider.spark_uri(path, client)
    provider.delete(path, client)
    assert not provider.exists(path, client)
    for missing in (provider.get_data_buffer, provider.stat, provider.delete):
        with pytest.raises(StorageNotFound):
            missing(path, client)


def test_a_failed_rename_on_spark_keeps_the_previous_file(tmp_path):
    lake, hadoop = spark_volume(tmp_path)
    lake.write_bytes("raw/a.csv", b"antes")
    hadoop.refuse = "raw/a.csv"
    with pytest.raises(StorageError, match="renomear"):
        lake.write_bytes("raw/a.csv", b"depois")
    assert lake.read_bytes("raw/a.csv") == b"antes" and lake.list_paths("raw") == ["raw/a.csv"]
    assert len([p for p in tmp_path.rglob("*") if p.is_file()]) == 1  # sem temporário esquecido


def test_spark_errors_say_what_to_do(tmp_path):
    lake, hadoop = spark_volume(tmp_path)

    def denied(path):
        raise SdkError("org.apache.hadoop.security.AccessControlException: negado")

    hadoop.exists = denied
    with pytest.raises(StoragePermissionError, match="identidade do cluster"):
        lake.exists("raw/a.csv")
    with pytest.raises(StorageUnsupported, match="Connect"):
        SparkFileSystem(SimpleNamespace(sparkContext=SimpleNamespace(_jvm=None)), "/Volumes/a/b/c").exists("raw/a.csv")
    shutil.rmtree(tmp_path / "Volumes", ignore_errors=True)


@pytest.mark.parametrize("failure, error, text", [
    (SdkError(status_code=403), StoragePermissionError, "Storage Blob Data"),
    (type("ServiceRequestError", (SdkError,), {})("sem rede"), StorageError, ""),
    (SdkError(error_code="ContainerNotFound"), StorageError, "lake"),
])
def test_azure_errors_are_classified(failure, error, text):
    client = ContainerClient()
    client.failure = failure
    with pytest.raises(error, match=text):
        AzureStorageProvider("lake").get_data_buffer("raw/a.csv", client)


@pytest.mark.parametrize("provider, failure, expected", [
    (AWSStorageProvider("lake"), SdkError(response={"Error": {"Code": "NoSuchBucket"}}), "missing_container"),
    (AWSStorageProvider("lake"), SdkError(response={"Error": {"Code": "AccessDenied"}}), "permission"),
    (AWSStorageProvider("lake"), type("NoCredentialsError", (Exception,), {})(), "permission"),
    (AWSStorageProvider("lake"), type("ReadTimeoutError", (Exception,), {})(), "network"),
    (AWSStorageProvider("lake"), ValueError(), "other"),
    (GoogleStorageProvider("lake"), SdkError(code=403), "permission"),
    (GoogleStorageProvider("lake"), type("RetryError", (Exception,), {})(), "network"),
    (GoogleStorageProvider("lake"), ValueError(), "other"),
])
def test_each_cloud_names_its_errors(provider, failure, expected):
    assert provider._classify(failure) == expected
    assert provider._permission_hint()


def test_the_wrong_client_is_refused():
    for provider in (AzureStorageProvider("lake"), AWSStorageProvider("lake"), GoogleStorageProvider("lake")):
        with pytest.raises(StorageClientError):
            provider.exists("raw/a.csv", SimpleNamespace(name="lake"))


@pytest.mark.parametrize("credential, option", [
    (SimpleNamespace(account_key="k"), "azure_storage_account_key"),
    (SimpleNamespace(signature="s"), "azure_storage_sas_key"),
    (SimpleNamespace(get_token=lambda scope: SimpleNamespace(token="t")), "azure_storage_token"),
])
def test_delta_on_azure_uses_the_credential_of_the_client(credential, option):
    where, options = AzureStorageProvider("lake")._table_location_native(ContainerClient(credential), "clear/venda")
    assert where == "abfss://lake@conta.dfs.core.windows.net/clear/venda" and option in options


def test_delta_location_on_emulators_and_other_clouds():
    azurite = ContainerClient(SimpleNamespace(account_key="k"), url="http://127.0.0.1:10000/conta/lake")
    where, options = AzureStorageProvider("lake")._table_location_native(azurite, "clear/venda")
    assert where == "az://lake/clear/venda" and options["allow_http"] == "true"
    with pytest.raises(StorageUnsupported, match="credencial"):
        AzureStorageProvider("lake")._table_location_native(ContainerClient(), "clear/venda")
    where, options = AWSStorageProvider("lake")._table_location_native(s3_bucket(), "clear/venda")
    assert where == "s3://lake/clear/venda" and options["aws_session_token"] == "sessao" and options["allow_http"] == "true"
    assert GoogleStorageProvider("lake")._table_location_native(GoogleBucket(), "clear/venda") == ("gs://lake/clear/venda", {})


# --- as conexões, com o que cada SDK recebe ---------------------------------------------------------------------------
class Vault:
    """Cofre que devolve sempre um valor fácil de achar."""

    def get_secret(self, name):
        return f"segredo-{name}"

    get_optional = get_secret


@pytest.fixture
def sdk(monkeypatch):
    """Põe no lugar de cada SDK um módulo que devolve o que recebeu."""
    calls = SimpleNamespace(url=None, options=None, listener=None)

    def create(driver, **parts):
        calls.url = {"driver": driver, **parts}
        return calls.url

    def engine(url, **options):
        calls.options = options
        return SimpleNamespace(url=url, options=options)

    class Client:
        def __init__(self, *args, **options):
            self.args, self.options = args, options

        @classmethod
        def from_connection_string(cls, text, **options):
            if "=" not in text:
                raise ValueError(text)
            return cls(text, **options)

    session = SimpleNamespace(client=lambda service: SimpleNamespace(
        get_credentials=lambda **_: {"dbUser": "papel", "dbPassword": "temporaria-1"},
        get_cluster_credentials_with_iam=lambda **_: {"DbUser": "papel", "DbPassword": "temporaria-2"}))
    modules = {
        "sqlalchemy": SimpleNamespace(create_engine=engine, URL=SimpleNamespace(create=create)),
        "sqlalchemy.event": SimpleNamespace(listen=lambda target, name, call: setattr(calls, "listener", call)),
        "sqlalchemy_redshift": SimpleNamespace(), "pyodbc": SimpleNamespace(), "databricks.sqlalchemy": SimpleNamespace(),
        "databricks.sdk.core": SimpleNamespace(Config=lambda **k: k, oauth_service_principal=lambda config: config),
        "boto3": SimpleNamespace(session=SimpleNamespace(Session=lambda region_name: session)),
        "pyiceberg.catalog": SimpleNamespace(load_catalog=lambda name, **properties: (name, properties)),
        "google.cloud.bigquery": SimpleNamespace(Client=Client), "azure.storage.blob": SimpleNamespace(ContainerClient=Client),
        "azure.identity": SimpleNamespace(DefaultAzureCredential=lambda **_: "identidade"),
        "snowflake.connector": SimpleNamespace(connect=lambda **params: params),
    }
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    return calls


def test_database_connections_hide_values_and_require_tls(sdk):
    DatabaseConfig.from_env({"DB_HOST": "h", "DB_USER": "u", "DB_PORT": "5433"}, "dw", Vault())
    assert sdk.url["query"] == {"sslmode": "require"} and sdk.url["port"] == 5433
    assert sdk.url["password"] == "segredo-DB_PASSWORD" and sdk.options["hide_parameters"] is True
    for extra, text in (({"DB_PORT": "x"}, "DB_PORT"), ({"DB_SSLMODE": "x"}, "DB_SSLMODE"), ({"DB_DRIVER": "mssql"}, "TSQLConfig")):
        with pytest.raises(ConfigError, match=text):
            DatabaseConfig.from_env({"DB_HOST": "h", "DB_USER": "u", **extra}, "dw", Vault())
    with pytest.raises(ConfigError, match="DB_HOST"):
        DatabaseConfig.from_env({}, "dw", Vault())


def test_sql_server_uses_managed_identity_without_a_password(sdk):
    TSQLConfig.from_env({"MSSQL_HOST": "h"}, "dw")
    assert sdk.url["query"]["Authentication"] == "ActiveDirectoryMsi" and sdk.url["password"] is None
    TSQLConfig.from_env({"MSSQL_HOST": "h", "MSSQL_USER": "id", "MSSQL_AUTHENTICATION": "ActiveDirectoryMsi"}, "dw")
    assert sdk.url["username"] == "id" and sdk.url["password"] is None
    TSQLConfig.from_env({"MSSQL_HOST": "h", "MSSQL_USER": "u", "MSSQL_TRUST_SERVER_CERTIFICATE": "yes"}, "dw", Vault())
    assert sdk.url["password"] == "segredo-MSSQL_PASSWORD" and sdk.url["query"]["TrustServerCertificate"] == "yes"
    with pytest.raises(ConfigError, match="MSSQL_HOST"):
        TSQLConfig.from_env({}, "dw")


@pytest.mark.parametrize("where, password", [("REDSHIFT_WORKGROUP", "temporaria-1"), ("REDSHIFT_CLUSTER", "temporaria-2")])
def test_redshift_asks_a_credential_for_each_connection(sdk, where, password):
    RedshiftConfig.from_env({"REDSHIFT_HOST": "h", where: "w"}, "dw")
    params = {}
    sdk.listener(None, None, None, params)
    assert params == {"user": "papel", "password": password} and sdk.url["port"] == 5439


def test_redshift_needs_a_way_in(sdk):
    with pytest.raises(ConfigError, match="REDSHIFT_WORKGROUP"):
        RedshiftConfig.from_env({"REDSHIFT_HOST": "h"}, "dw")


def test_unity_catalog_through_a_warehouse(sdk):
    env = {"DATABRICKS_HOST": "https://adb.example.com/", "DATABRICKS_HTTP_PATH": "/sql/1", "DATABRICKS_CLIENT_ID": "id"}
    UnityCatalogConfig.from_env(env, "corp", Vault())
    assert sdk.url["host"] == "adb.example.com" and sdk.url["query"]["catalog"] == "corp"
    got = sdk.options["connect_args"]["credentials_provider"]()
    assert got["client_secret"] == "segredo-DATABRICKS_CLIENT_SECRET"
    with pytest.raises(ConfigError, match="DATABRICKS_HTTP_PATH"):
        UnityCatalogConfig.from_env({"DATABRICKS_HOST": "h"}, "corp", Vault())


def test_iceberg_and_glue_catalogs(sdk):
    name, properties = IcebergConfig.from_env({"ICEBERG_URI": "https://c", "ICEBERG_SCOPE": "s"}, "corp", Vault())
    assert (name, properties["type"], properties["credential"]) == ("corp", "rest", "segredo-ICEBERG_CREDENTIAL")
    with pytest.raises(ConfigError, match="ICEBERG_URI"):
        IcebergConfig.from_env({}, "corp")
    _, properties = GlueConfig.from_env({"AWS_REGION": "sa-east-1", "GLUE_CATALOG_ID": "1"}, "tabelas")
    assert properties == {"type": "glue", "warehouse": "s3://tabelas", "glue.region": "sa-east-1", "s3.region": "sa-east-1",
                          "glue.id": "1"}


def test_bigquery_and_snowflake(sdk):
    assert BigQueryConfig.from_env({"BIGQUERY_LOCATION": "southamerica-east1"}, "corp").options["location"] == "southamerica-east1"
    base = {"SNOWFLAKE_ACCOUNT": "org-conta", "SNOWFLAKE_WAREHOUSE": "wh"}
    identity = {**base, "SNOWFLAKE_AUTHENTICATOR": "WORKLOAD_IDENTITY", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "AZURE"}
    got = SnowflakeDatabaseConfig.from_env(identity, "DW")
    assert got["database"] == "DW" and got["workload_identity_provider"] == "AZURE" and "password" not in got
    for env, text in (({"SNOWFLAKE_ACCOUNT": "c"}, "SNOWFLAKE_WAREHOUSE"), (base, "SNOWFLAKE_USER"),
                      ({"SNOWFLAKE_WAREHOUSE": "wh"}, "SNOWFLAKE_ACCOUNT"),
                      ({**identity, "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "OIDC"}, "AWS, AZURE ou GCP"),
                      ({**base, "SNOWFLAKE_AUTHENTICATOR": "PASSWORD"}, "senha não é aceita")):
        with pytest.raises(ConfigError, match=text):
            SnowflakeDatabaseConfig.from_env(env, "DW", Vault())


def test_azure_container_from_identity_or_vault(sdk):
    got = AzureConfig.from_env({"AZURE_STORAGE_ACCOUNT_URL": "https://conta.blob.core.windows.net"}, "lake")
    assert got.options == {"container_name": "lake", "credential": "identidade"}
    vault = SimpleNamespace(get_optional=lambda name: "AccountName=x")
    assert AzureConfig.from_env({}, "lake", vault).args == ("AccountName=x",)
    with pytest.raises(ConfigError, match="inválida") as refused:
        AzureConfig.from_env({}, "lake", SimpleNamespace(label="cofre", get_optional=lambda name: "valor-secreto"))
    assert "valor-secreto" not in str(refused.value)
    for vault in (None, SimpleNamespace(label="cofre", get_optional=lambda name: None)):
        with pytest.raises(ConfigError, match="AZURE_STORAGE_ACCOUNT_URL"):
            AzureConfig.from_env({}, "lake", vault)
