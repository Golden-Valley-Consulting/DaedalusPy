"""
Storage multi-cloud da lib gerada: um contrato só, testado em cada provedor.

De verdade: disco local, Azure Blob no Azurite, S3 no moto, GCS no gcp-storage-emulator
(SDKs reais falando HTTP), Volume do Databricks montado (pasta). Com dublê fiel:
Files API do Databricks e stage do Snowflake (ver tests/cloud_fixtures.py).
"""
from __future__ import annotations

import uuid
from types import SimpleNamespace

import pytest

from daedaluspy.lib_template.data.base import (
    PROVIDERS,
    AWSStorageProvider,
    AzureStorageProvider,
    DatabricksStorageProvider,
    DatabricksVolume,
    GoogleStorageProvider,
    LocalContainer,
    LocalStorageProvider,
    ObjectInfo,
    OneLakeStorageProvider,
    SnowflakeStage,
    SnowflakeStageProvider,
    SparkFileSystem,
    StorageClientError,
    StorageError,
    StorageNotFound,
    StoragePermissionError,
    StorageUnsupported,
    redact_secrets,
)
from tests.cloud_fixtures import (
    AZURITE_KEY,
    FakeFilesAPI,
    FakeSnowflakeConnection,
    azurite_container,
)

pytest_plugins = ["tests.cloud_fixtures"]

CANARY = "S3GR3D0-canario-0123456789abcdef"


# ---------------------------------------------------------------------------
# Um backend por provedor: (provedor, cliente, começo da URL)
# ---------------------------------------------------------------------------
@pytest.fixture
def local_backend(tmp_path):
    provider = LocalStorageProvider(tmp_path, container="datalake")
    return SimpleNamespace(provider=provider, client=provider.client(), url=(tmp_path / "datalake").resolve().as_uri() + "/")


@pytest.fixture
def azurite_backend(azurite):
    name = f"lake{uuid.uuid4().hex[:12]}"
    client = azurite_container(azurite, name)
    yield SimpleNamespace(provider=AzureStorageProvider(container=name), client=client, url=f"{client.url}/", connection=azurite)
    client.delete_container()


@pytest.fixture
def s3_backend(aws_env):
    boto3 = pytest.importorskip("boto3", reason="boto3 não instalado")
    moto = pytest.importorskip("moto", reason="moto não instalado")
    with moto.mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="corp-lake")
        bucket = boto3.session.Session(region_name="us-east-1").resource("s3").Bucket("corp-lake")
        yield SimpleNamespace(provider=AWSStorageProvider(container="corp-lake"), client=bucket, url="s3://corp-lake/")


@pytest.fixture
def gcs_backend(gcs_bucket):
    return SimpleNamespace(provider=GoogleStorageProvider(container="datalake"), client=gcs_bucket, url="gs://datalake/")


@pytest.fixture
def volume_mounted_backend(tmp_path):
    (tmp_path / "main" / "lake" / "datalake").mkdir(parents=True)
    client = DatabricksVolume("main.lake.datalake", mount_root=tmp_path)
    return SimpleNamespace(provider=DatabricksStorageProvider("main.lake.datalake"), client=client, url="/Volumes/main/lake/datalake/")


@pytest.fixture
def volume_files_api_backend():
    files = FakeFilesAPI()
    client = DatabricksVolume("main.lake.datalake", workspace=SimpleNamespace(files=files))
    return SimpleNamespace(provider=DatabricksStorageProvider("main.lake.datalake"), client=client, url="/Volumes/main/lake/datalake/", files=files)


@pytest.fixture
def snowflake_backend():
    connection = FakeSnowflakeConnection()
    client = SnowflakeStage(connection, "corp_db.lake.datalake")
    return SimpleNamespace(provider=SnowflakeStageProvider("CORP_DB.LAKE.DATALAKE"), client=client, url="@CORP_DB.LAKE.DATALAKE/", connection=connection)


BACKENDS = [
    "local_backend",
    pytest.param("azurite_backend", marks=pytest.mark.integration),
    "s3_backend",
    "gcs_backend",
    "volume_mounted_backend",
    "volume_files_api_backend",
    "snowflake_backend",
]


@pytest.fixture(params=BACKENDS)
def backend(request):
    return request.getfixturevalue(request.param)


def test_contract_is_the_same_on_every_provider(backend):
    provider, client = backend.provider, backend.client
    provider.check_access(client)
    assert provider.list_paths("raw/", client) == []

    provider.save_data_buffer(b"x;y\n1;2\n", "raw/vendas/2026/a.csv", client)
    provider.save_data_buffer(b"abc", "raw/vendas/2026/b.csv", client)
    provider.save_data_buffer(b"zz", "raw/outra/c.csv", client)

    assert provider.get_data_buffer("raw/vendas/2026/a.csv", client).getvalue() == b"x;y\n1;2\n"
    assert provider.list_paths("raw/vendas", client) == ["raw/vendas/2026/a.csv", "raw/vendas/2026/b.csv"]
    assert provider.list_paths("raw/vend", client) == []  # prefixo é pasta, não começo de nome
    assert provider.list_paths("", client) == ["raw/outra/c.csv", "raw/vendas/2026/a.csv", "raw/vendas/2026/b.csv"]
    assert provider.exists("raw/vendas/2026/b.csv", client)
    assert not provider.exists("raw/vendas/2026/z.csv", client)

    info = provider.stat("raw/vendas/2026/b.csv", client)
    assert isinstance(info, ObjectInfo)
    assert (info.path, info.size) == ("raw/vendas/2026/b.csv", 3)
    assert info.last_modified.utcoffset().total_seconds() == 0
    assert info.etag
    provider.save_data_buffer(b"abcd", "raw/vendas/2026/b.csv", client)  # sobrescreve
    changed = provider.stat("raw/vendas/2026/b.csv", client)
    assert changed.size == 4 and changed.etag != info.etag
    assert provider.get_data_buffer("raw/vendas/2026/b.csv", client).getvalue() == b"abcd"
    # só a data de gravação (o que o freshness lê): a mesma do stat, sem o etag
    assert provider.last_modified("raw/vendas/2026/b.csv", client) == changed.last_modified

    url = provider.url("raw/vendas/2026/a.csv", client)
    assert url == backend.url + "raw/vendas/2026/a.csv"

    with pytest.raises(StorageNotFound):
        provider.get_data_buffer("raw/nao/existe.csv", client).getvalue()
    with pytest.raises(StorageNotFound):
        provider.stat("raw/nao/existe.csv", client)
    with pytest.raises(StorageNotFound):
        provider.last_modified("raw/nao/existe.csv", client)
    # leitura por faixa: só os bytes pedidos; além do fim devolve menos, ou nada
    assert provider.read_range("raw/vendas/2026/a.csv", 2, 3, client) == b"y\n1"
    assert provider.read_range("raw/vendas/2026/a.csv", 0, 1, client) == b"x"
    assert provider.read_range("raw/vendas/2026/a.csv", 6, 100, client) == b"2\n"
    assert provider.read_range("raw/vendas/2026/a.csv", 50, 10, client) == b""
    assert provider.read_range("raw/vendas/2026/a.csv", 3, 0, client) == b""
    with pytest.raises(StorageNotFound):
        provider.read_range("raw/nao/existe.csv", 0, 4, client)
    with pytest.raises(StorageError, match="offset"):
        provider.read_range("raw/vendas/2026/a.csv", -1, 4, client)

    provider.delete("raw/outra/c.csv", client)
    assert not provider.exists("raw/outra/c.csv", client)
    assert provider.list_paths("raw/outra", client) == []  # apagado some da listagem
    with pytest.raises(StorageNotFound):  # apagar o que não existe é erro, não silêncio
        provider.delete("raw/outra/c.csv", client)


@pytest.mark.parametrize("path", ["../fora.csv", "/abs/x.csv", "raw/../../x", "raw/a\nb.csv", "raw\\x.csv", "", "/"])
def test_unsafe_paths_are_refused_before_touching_storage(backend, path):
    with pytest.raises(StorageError, match="Caminho"):
        backend.provider.save_data_buffer(b"x", path, backend.client)


def test_write_requires_bytes(local_backend):
    with pytest.raises(StorageError, match="espera BytesIO ou bytes"):
        local_backend.provider.save_data_buffer("texto", "raw/a.csv", local_backend.client)


# ---------------------------------------------------------------------------
# Cliente errado = erro (nada lido, nada gravado)
# ---------------------------------------------------------------------------
class FakeContainerClient:
    """Mesmos atributos do ContainerClient do azure-storage-blob, sem rede."""

    def __init__(self, container_name="datalake", url="https://conta.blob.core.windows.net/datalake", fail=None):
        self.container_name = container_name
        self.account_name = url.split("//")[1].split(".")[0]
        self.url = url
        self.primary_hostname = url.split("//")[1].split("/")[0]
        self.blobs = {}
        self.fail = fail

    def get_blob_client(self, name):
        if self.fail:
            raise self.fail
        return SimpleNamespace(
            upload_blob=lambda data, overwrite: self.blobs.__setitem__(name, data),
            download_blob=lambda: SimpleNamespace(readall=lambda: self.blobs[name]),
            exists=lambda: name in self.blobs,
        )

    def list_blobs(self, name_starts_with=None, results_per_page=None, include=None):
        if self.fail:
            raise self.fail
        return [SimpleNamespace(name=n) for n in sorted(self.blobs) if n.startswith(name_starts_with or "")]


def _clients(tmp_path, aws_env):
    boto3 = pytest.importorskip("boto3")
    storage = pytest.importorskip("google.cloud.storage")
    from google.auth.credentials import AnonymousCredentials

    (tmp_path / "main" / "lake" / "datalake").mkdir(parents=True)
    return {
        "local": LocalContainer(tmp_path, "datalake"),
        "azure": FakeContainerClient(),
        "aws": boto3.session.Session(region_name="us-east-1").resource("s3").Bucket("datalake"),
        "google": storage.Client(project="t", credentials=AnonymousCredentials()).bucket("datalake"),
        "databricks": DatabricksVolume("main.lake.datalake", mount_root=tmp_path),
        "snowflake": SnowflakeStage(FakeSnowflakeConnection(), "CORP_DB.LAKE.DATALAKE"),
        "spark_s3": SparkFileSystem(None, "s3a://datalake"),
        "spark_azure": SparkFileSystem(None, "abfss://datalake@conta.dfs.core.windows.net"),
    }


PROVIDER_FOR = {
    "local": lambda tmp: LocalStorageProvider(tmp, container="datalake"),
    "azure": lambda tmp: AzureStorageProvider(container="datalake"),
    "aws": lambda tmp: AWSStorageProvider(container="datalake"),
    "google": lambda tmp: GoogleStorageProvider(container="datalake"),
    "databricks": lambda tmp: DatabricksStorageProvider("main.lake.datalake"),
    "snowflake": lambda tmp: SnowflakeStageProvider("CORP_DB.LAKE.DATALAKE"),
}
ACCEPTS = {
    "local": {"local"},
    "azure": {"azure", "spark_azure"},
    "aws": {"aws", "spark_s3"},
    "google": {"google"},
    "databricks": {"databricks"},
    "snowflake": {"snowflake"},
}


@pytest.mark.parametrize("provider_name", sorted(PROVIDER_FOR))
def test_each_provider_refuses_clients_of_other_clouds(provider_name, tmp_path, aws_env):
    clients = _clients(tmp_path, aws_env)
    provider = PROVIDER_FOR[provider_name](tmp_path)
    for client_name, client in clients.items():
        if client_name in ACCEPTS[provider_name] or client_name == "local":
            if client_name == "local" and provider_name in ("databricks", "snowflake"):
                continue  # LocalContainer 'datalake' não é o container destes provedores (outro teste)
            provider.validate_client(client)
            continue
        with pytest.raises(StorageClientError):
            provider.validate_client(client)


def test_wrong_container_is_an_error(tmp_path, aws_env):
    boto3 = pytest.importorskip("boto3")
    with pytest.raises(StorageClientError, match="'outro'.*'datalake'"):
        AzureStorageProvider(container="datalake").validate_client(FakeContainerClient("outro"))
    with pytest.raises(StorageClientError, match="container"):
        AWSStorageProvider(container="datalake").validate_client(boto3.session.Session(region_name="us-east-1").resource("s3").Bucket("outro"))
    with pytest.raises(StorageClientError):
        DatabricksStorageProvider("main.lake.datalake").validate_client(DatabricksVolume("main.lake.outro", mount_root=tmp_path))
    with pytest.raises(StorageClientError):
        SnowflakeStageProvider("CORP_DB.LAKE.DATALAKE").validate_client(SnowflakeStage(FakeSnowflakeConnection(), "CORP_DB.LAKE.OUTRO"))
    with pytest.raises(StorageClientError):
        AzureStorageProvider(container="datalake").validate_client(SparkFileSystem(None, "abfss://outro@conta.dfs.core.windows.net"))
    with pytest.raises(StorageClientError, match="nenhum cliente"):
        AzureStorageProvider(container="datalake").get_data_buffer("raw/a.csv", None).getvalue()
    with pytest.raises(StorageClientError, match="só LocalContainer"):
        LocalStorageProvider(tmp_path, container="datalake").validate_client(FakeContainerClient())


def test_s3_client_instead_of_bucket_is_refused(aws_env):
    boto3 = pytest.importorskip("boto3")
    with pytest.raises(StorageClientError, match="Bucket do boto3"):
        AWSStorageProvider(container="datalake").validate_client(boto3.client("s3", region_name="us-east-1"))


def test_async_azure_client_is_refused():
    async_client = type("ContainerClient", (FakeContainerClient,), {"__module__": "azure.storage.blob.aio._container_client_async"})()
    with pytest.raises(StorageClientError, match="aio"):
        AzureStorageProvider(container="datalake").validate_client(async_client)


def test_snowflake_stage_comparison_ignores_case():
    provider = SnowflakeStageProvider("corp_db.lake.datalake")
    provider.validate_client(SnowflakeStage(FakeSnowflakeConnection(), "CORP_DB.LAKE.DATALAKE"))
    provider.validate_client(LocalContainer("/tmp", "CORP_DB.LAKE.DATALAKE"))


@pytest.mark.parametrize("bad", ["", "datalake", "a.b", "a.b.c.d", "main.lake.data lake", "main.lake.x'"])
def test_databricks_volume_name_is_validated(bad):
    with pytest.raises(StorageError, match="catalogo.schema.volume|container inválido"):
        DatabricksStorageProvider(bad)


@pytest.mark.parametrize("bad", ["", "a.b.c.d", "DB.S.ST'AGE", "1DB.S.STAGE", "db.s.st age"])
def test_snowflake_stage_name_is_validated(bad):
    with pytest.raises(StorageError):
        SnowflakeStageProvider(bad)


def test_providers_table_and_describe(tmp_path):
    assert set(PROVIDERS) == {"local", "azure", "onelake", "aws", "google", "databricks", "snowflake",
                              "sql", "tsql", "iceberg", "unity", "snowflake_db", "bigquery", "redshift", "glue", "synapse_sql",
                              "fabric_warehouse"}
    assert AzureStorageProvider(container="datalake").describe() == {"provider": "azure", "container": "datalake", "extra": "azure"}
    one = OneLakeStorageProvider(workspace="Vendas", lakehouse="corp")
    assert one.describe()["root"] == "corp.Lakehouse/Files"
    assert repr(one) == "OneLakeStorageProvider(workspace='Vendas', lakehouse='corp')"
    with pytest.raises(StorageError):
        AzureStorageProvider(container="  ")
    with pytest.raises(StorageError, match="Lakehouse inválido"):
        OneLakeStorageProvider(workspace="Vendas", lakehouse="corp.Lakehouse")


# ---------------------------------------------------------------------------
# URLs nativas e URI do Spark
# ---------------------------------------------------------------------------
def test_azure_url_is_abfss_and_spark_uri_matches():
    provider, client = AzureStorageProvider(container="datalake"), FakeContainerClient()
    assert provider.url("raw/x/a.csv", client) == "abfss://datalake@conta.dfs.core.windows.net/raw/x/a.csv"
    assert provider.spark_uri("raw/x/a.csv", client) == "abfss://datalake@conta.dfs.core.windows.net/raw/x/a.csv"


def test_azure_emulator_url_never_carries_the_sas_and_spark_is_unsupported():
    client = FakeContainerClient(url=f"http://127.0.0.1:10000/devstoreaccount1/datalake?sv=2024&sig={CANARY}")
    provider = AzureStorageProvider(container="datalake")
    url = provider.url("raw/a b.csv", client)
    assert url == "http://127.0.0.1:10000/devstoreaccount1/datalake/raw/a%20b.csv"
    with pytest.raises(StorageUnsupported, match="emulador"):
        provider.spark_uri("raw/a.csv", client)


def test_onelake_puts_the_lake_under_lakehouse_files():
    client = FakeContainerClient("Vendas", url="https://onelake.blob.fabric.microsoft.com/Vendas")
    provider = OneLakeStorageProvider(workspace="Vendas", lakehouse="corp")
    provider.save_data_buffer(b"1", "raw/a.csv", client)
    assert list(client.blobs) == ["corp.Lakehouse/Files/raw/a.csv"]
    assert provider.list_paths("raw", client) == ["raw/a.csv"]
    assert provider.get_data_buffer("raw/a.csv", client).getvalue() == b"1"
    assert provider.url("raw/a.csv", client) == "abfss://Vendas@onelake.dfs.fabric.microsoft.com/corp.Lakehouse/Files/raw/a.csv"
    spark = SparkFileSystem(None, "abfss://Vendas@onelake.dfs.fabric.microsoft.com/corp.Lakehouse/Files")
    provider.validate_client(spark)
    with pytest.raises(StorageClientError, match="começa em"):
        provider.validate_client(SparkFileSystem(None, "abfss://Vendas@onelake.dfs.fabric.microsoft.com/outro.Lakehouse/Files"))


def test_s3_spark_uri_is_s3a(s3_backend):
    assert s3_backend.provider.spark_uri("raw/a.csv", s3_backend.client) == "s3a://corp-lake/raw/a.csv"


def test_snowflake_has_no_spark_uri(snowflake_backend):
    with pytest.raises(StorageUnsupported, match="Spark"):
        snowflake_backend.provider.spark_uri("raw/a.csv", snowflake_backend.client)


@pytest.mark.parametrize(
    "uri, expected",
    [
        ("abfss://datalake@conta.dfs.core.windows.net", ("abfss", "datalake", "")),
        ("abfss://ws@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Files", ("abfss", "ws", "lh.Lakehouse/Files")),
        ("s3a://corp-lake", ("s3a", "corp-lake", "")),
        ("gs://corp-lake/", ("gs", "corp-lake", "")),
        ("/Volumes/main/lake/datalake", ("", "main.lake.datalake", "")),
        ("dbfs:/Volumes/main/lake/datalake/sub", ("dbfs", "main.lake.datalake", "sub")),
        ("file:///tmp/lake/datalake", ("file", "datalake", "")),
    ],
)
def test_spark_filesystem_reads_container_from_uri(uri, expected):
    client = SparkFileSystem(None, uri)
    assert (client.scheme, client.container_name, client.root) == expected


@pytest.mark.parametrize("uri", ["abfss://conta.dfs.core.windows.net", "s3a://", "/tmp/lake", "hdfs://nn/lake", ""])
def test_spark_filesystem_refuses_uri_without_container(uri):
    with pytest.raises(StorageClientError):
        SparkFileSystem(None, uri)


def test_spark_filesystem_without_py4j_is_unsupported():
    client = SparkFileSystem(SimpleNamespace(), "s3a://datalake")  # Spark Connect: sem sparkContext._jvm
    with pytest.raises(StorageUnsupported, match="Spark Connect"):
        client.read_bytes("raw/a.csv")


# ---------------------------------------------------------------------------
# Erros do SDK viram erros claros, sem segredo
# ---------------------------------------------------------------------------
class ResourceNotFoundError(Exception):
    status_code = 404
    error_code = "BlobNotFound"


class ClientAuthenticationError(Exception):
    status_code = 403
    error_code = "AuthorizationPermissionMismatch"


class ContainerMissing(Exception):
    status_code = 404
    error_code = "ContainerNotFound"


class ServiceRequestError(Exception):
    pass


def test_azure_errors_are_translated_without_secrets():
    provider = AzureStorageProvider(container="datalake")
    with pytest.raises(StorageNotFound):
        provider.get_data_buffer("raw/a.csv", FakeContainerClient(fail=ResourceNotFoundError("blob"))).getvalue()
    with pytest.raises(StoragePermissionError, match="Storage Blob Data") as denied:
        provider.get_data_buffer("raw/a.csv", FakeContainerClient(fail=ClientAuthenticationError(f"Signature fail sig={CANARY}"))).getvalue()
    assert CANARY not in str(denied.value)
    with pytest.raises(StorageError, match="não existe ou não é visível"):
        provider.list_paths("raw", FakeContainerClient(fail=ContainerMissing("x")))
    with pytest.raises(StorageError, match="Sem conexão") as offline:
        provider.get_data_buffer("raw/a.csv", FakeContainerClient(fail=ServiceRequestError(f"AccountKey={CANARY};EndpointSuffix=x"))).getvalue()
    assert CANARY not in str(offline.value)


def test_redact_secrets_covers_common_credentials():
    samples = [
        f"DefaultEndpointsProtocol=https;AccountName=x;AccountKey={CANARY};",
        f"https://conta.blob.core.windows.net/c/a.csv?sv=2024-01-01&sig={CANARY}&se=2027",
        f"Authorization: Bearer {CANARY}",
        f"password={CANARY}",
        f"token={CANARY}",
        "AKIA" + "ABCDEFGHIJKLMNOP",  # idem
        "dapi" + "0123456789abcdef" * 2,  # falso; partido para a busca de segredos não acusar
        f"-----BEGIN PRIVATE KEY-----\n{CANARY}\n-----END PRIVATE KEY-----",
        f"https://s3/x?X-Amz-Signature={CANARY}&X-Amz-Credential={CANARY}",
    ]
    for sample in samples:
        cleaned = redact_secrets(sample)
        assert CANARY not in cleaned and "ABCDEFGHIJKLMNOP" not in cleaned and "dapi0123" not in cleaned, cleaned
        assert "***" in cleaned


def test_files_api_errors_and_listing(volume_files_api_backend):
    backend = volume_files_api_backend
    backend.provider.save_data_buffer(b"1", "raw/a/1.csv", backend.client)
    assert backend.files.calls[-1] == "upload /Volumes/main/lake/datalake/raw/a/1.csv"
    assert backend.provider.list_paths("raw/inexistente", backend.client) == []
    denied = DatabricksVolume("main.lake.datalake", workspace=SimpleNamespace(files=FakeFilesAPI(denied=True)))
    with pytest.raises(StoragePermissionError, match="READ VOLUME"):
        backend.provider.get_data_buffer("raw/a/1.csv", denied).getvalue()
    missing = DatabricksVolume("main.lake.outro", workspace=SimpleNamespace(files=FakeFilesAPI()))
    with pytest.raises(StorageNotFound):
        DatabricksStorageProvider("main.lake.outro").check_access(missing)
    assert repr(backend.client) == "DatabricksVolume('main.lake.datalake', modo=files_api)"


def test_mounted_volume_must_exist(tmp_path):
    client = DatabricksVolume("main.lake.datalake", mount_root=tmp_path)
    with pytest.raises(StorageNotFound, match="não montado"):
        DatabricksStorageProvider("main.lake.datalake").check_access(client)


def test_mounted_path_on_a_files_api_volume_is_an_explicit_error(volume_files_api_backend):
    """O assert do _mounted virou verificação explícita: com python -O ele sumiria (auditoria r4, seção 8)."""
    with pytest.raises(StorageError, match="Files API") as caught:
        volume_files_api_backend.client._mounted("raw/x.csv")
    assert "Como corrigir:" in str(caught.value) and "Nada foi lido nem gravado." in str(caught.value)


def test_snowflake_sql_never_carries_quotes_and_remove_is_exact(snowflake_backend):
    backend = snowflake_backend
    with pytest.raises(StorageError, match="stage"):
        backend.provider.save_data_buffer(b"x", "raw/o'brien.csv", backend.client)
    with pytest.raises(StorageError, match="stage"):
        backend.provider.save_data_buffer(b"x", "raw/a b.csv", backend.client)
    assert backend.connection.statements == []  # recusado antes de montar o SQL
    backend.provider.save_data_buffer(b"1", "raw/a.csv", backend.client)
    backend.provider.save_data_buffer(b"2", "raw/a.csv.bak", backend.client)
    with pytest.raises(StorageError, match="Nada foi apagado"):  # REMOVE apaga por prefixo: a lib recusa
        backend.provider.delete("raw/a.csv", backend.client)
    assert backend.provider.exists("raw/a.csv.bak", backend.client)
    put = [s for s in backend.connection.statements if s.startswith("PUT")][-1]
    assert put == "PUT 'file:///a.csv.bak' '@CORP_DB.LAKE.DATALAKE/raw/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE"


def test_snowflake_permission_error_names_the_privilege():
    client = SnowflakeStage(FakeSnowflakeConnection(denied=True), "CORP_DB.LAKE.DATALAKE")
    with pytest.raises(StoragePermissionError, match="READ"):
        SnowflakeStageProvider("CORP_DB.LAKE.DATALAKE").check_access(client)


# ---------------------------------------------------------------------------
# Emuladores: erros reais do SDK
# ---------------------------------------------------------------------------
@pytest.mark.integration
def test_azurite_missing_container_and_bad_key(azurite):
    from azure.storage.blob import ContainerClient

    provider = AzureStorageProvider(container="naoexiste")
    client = ContainerClient.from_connection_string(azurite, container_name="naoexiste")
    with pytest.raises(StorageError, match="não existe ou não é visível"):
        provider.check_access(client)
    with pytest.raises(StorageError, match="não existe ou não é visível"):
        provider.list_paths("", client)

    wrong_key = azurite.replace(AZURITE_KEY, "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE9PQ==")
    container = azurite_container(azurite, "chaveerrada")
    bad = ContainerClient.from_connection_string(wrong_key, container_name="chaveerrada")
    with pytest.raises(StoragePermissionError, match="Storage Blob Data") as denied:
        AzureStorageProvider(container="chaveerrada").get_data_buffer("raw/a.csv", bad).getvalue()
    assert "QUFBQUFB" not in str(denied.value) and AZURITE_KEY not in str(denied.value)
    container.delete_container()


def test_s3_missing_bucket_and_access(aws_env):
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")
    with moto.mock_aws():
        bucket = boto3.session.Session(region_name="us-east-1").resource("s3").Bucket("naoexiste")
        provider = AWSStorageProvider(container="naoexiste")
        with pytest.raises(StorageError, match="não existe ou não é visível"):
            provider.check_access(bucket)
        with pytest.raises(StorageError):
            provider.get_data_buffer("raw/a.csv", bucket).getvalue()


def test_gcs_missing_object_is_not_found(gcs_backend):
    with pytest.raises(StorageNotFound):
        gcs_backend.provider.get_data_buffer("raw/nada.csv", gcs_backend.client).getvalue()
    assert gcs_backend.provider.list_paths("raw", gcs_backend.client) == []


# ---------------------------------------------------------------------------
# Escrita atômica: falha ou Ctrl-C no meio deixa o arquivo anterior inteiro
# ---------------------------------------------------------------------------
OLD, NEW = b"versao-1;" * 3, b"versao-2;" * 4096  # 36 KiB: no Azure e no GCS vira upload em partes


def _interrupt_local(backend, monkeypatch):
    import os

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt  # Ctrl-C depois de gravar o temporário, antes da troca

    monkeypatch.setattr(os, "replace", interrupted)
    return backend.client


def _interrupt_azure(backend, monkeypatch):
    from azure.core.pipeline.transport import RequestsTransport
    from azure.storage.blob import ContainerClient

    # blocos de 4 KiB: o SDK manda Put Block e só o Put Block List publica o blob
    client = ContainerClient.from_connection_string(
        backend.connection, backend.client.container_name, max_single_put_size=4096, max_block_size=4096,
    )
    send = RequestsTransport.send
    staged = []

    def interrupted(self, request, **kwargs):
        if "comp=block&" in request.url or request.url.endswith("comp=block"):
            staged.append(request.url)
        if "comp=blocklist" in request.url:
            raise KeyboardInterrupt  # Ctrl-C com todos os blocos enviados, antes de publicar
        return send(self, request, **kwargs)

    monkeypatch.setattr(RequestsTransport, "send", interrupted)
    backend.staged = staged
    return client


def _interrupt_s3(backend, monkeypatch):
    events = backend.client.meta.client.meta.events
    sent = []

    def interrupted(**kwargs):
        if not sent:  # só a primeira: as gravações seguintes do teste passam
            sent.append(kwargs["request"].url)
            raise KeyboardInterrupt  # Ctrl-C com o PutObject em voo

    events.register_first("before-send.s3.PutObject", interrupted)
    return backend.client


def _interrupt_gcs(backend, monkeypatch):
    import google.cloud.storage.blob as gcs_blob
    from google.auth.transport.requests import AuthorizedSession

    monkeypatch.setattr(gcs_blob, "_MAX_MULTIPART_SIZE", 1024)  # força o upload resumable
    monkeypatch.setattr(gcs_blob, "_DEFAULT_CHUNKSIZE", 256 * 1024)
    request = AuthorizedSession.request

    def interrupted(self, method, url, *args, **kwargs):
        if method == "PUT" and "upload_id=" in url:
            raise KeyboardInterrupt  # Ctrl-C no envio do conteúdo, com a sessão de upload aberta
        return request(self, method, url, *args, **kwargs)

    monkeypatch.setattr(AuthorizedSession, "request", interrupted)
    return backend.client


INTERRUPTIONS = {
    "local_backend": _interrupt_local,
    "volume_mounted_backend": _interrupt_local,
    "azurite_backend": _interrupt_azure,
    "s3_backend": _interrupt_s3,
    "gcs_backend": _interrupt_gcs,
}


@pytest.mark.parametrize("name", [
    "local_backend",
    "volume_mounted_backend",
    pytest.param("azurite_backend", marks=pytest.mark.integration),
    "s3_backend",
    "gcs_backend",
])
def test_interrupted_write_leaves_the_previous_file_whole(name, request, monkeypatch):
    backend = request.getfixturevalue(name)
    provider, client = backend.provider, backend.client
    path = "clear/vendas/2026/12/2026.12.18/venda.parquet"
    provider.save_data_buffer(OLD, path, client)
    before = provider.stat(path, client)

    with monkeypatch.context() as patch:
        interrupted_client = INTERRUPTIONS[name](backend, patch)
        with pytest.raises(KeyboardInterrupt):
            provider.save_data_buffer(NEW, path, interrupted_client)

    assert provider.get_data_buffer(path, client).getvalue() == OLD  # nem o novo pela metade, nem vazio
    assert provider.stat(path, client).etag == before.etag
    assert provider.list_paths("clear", client) == [path]  # nenhum temporário ou pedaço visível
    if name == "azurite_backend":
        assert len(backend.staged) >= 2  # o conteúdo novo chegou em blocos e não foi publicado
    provider.save_data_buffer(NEW, path, client)  # e a próxima gravação funciona
    assert provider.get_data_buffer(path, client).getvalue() == NEW
    assert provider.list_paths("clear", client) == [path]


def test_local_write_interrupted_while_writing_removes_the_temporary(local_backend, monkeypatch):
    import os

    provider, client = local_backend.provider, local_backend.client
    provider.save_data_buffer(OLD, "raw/a.csv", client)
    real_fdopen = os.fdopen

    class Broken:
        def __init__(self, stream):
            self.stream = stream

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.stream.close()

        def write(self, data):
            self.stream.write(data[:10])
            raise KeyboardInterrupt

    monkeypatch.setattr(os, "fdopen", lambda fd, mode: Broken(real_fdopen(fd, mode)))
    with pytest.raises(KeyboardInterrupt):
        provider.save_data_buffer(NEW, "raw/a.csv", client)
    monkeypatch.undo()
    assert provider.get_data_buffer("raw/a.csv", client).getvalue() == OLD
    assert sorted(p.name for p in client.base.rglob("*")) == ["a.csv", "raw"]


# ---------------------------------------------------------------------------
# ADLS Gen2 (namespace hierárquico): pasta listada como blob não é arquivo
# ---------------------------------------------------------------------------
def test_adls_folder_markers_are_not_files():
    client = FakeContainerClient()
    client.blobs = {"raw/vendas": b"", "raw/vendas/a.csv": b"x"}
    folders = {"raw/vendas"}

    def list_blobs(name_starts_with=None, results_per_page=None, include=None):
        assert include == ["metadata"]
        return [
            SimpleNamespace(name=n, metadata={"hdi_isfolder": "true"} if n in folders else {})
            for n in sorted(client.blobs) if n.startswith(name_starts_with or "")
        ]

    client.list_blobs = list_blobs
    assert AzureStorageProvider(container="datalake").list_paths("raw", client) == ["raw/vendas/a.csv"]


@pytest.mark.integration
def test_adls_folder_markers_on_azurite(azurite_backend):
    provider, client = azurite_backend.provider, azurite_backend.client
    client.upload_blob("raw/vendas", b"", metadata={"hdi_isfolder": "true"})  # como o ADLS Gen2 lista uma pasta
    provider.save_data_buffer(b"x", "raw/vendas/a.csv", client)
    assert provider.list_paths("raw", client) == ["raw/vendas/a.csv"]


# ---------------------------------------------------------------------------
# audit lake na nuvem: rodapé do Parquet e cabeçalho do CSV por faixa, sem baixar o arquivo
# ---------------------------------------------------------------------------
def _spy(provider):
    """O mesmo provedor, contando as faixas lidas e proibindo baixar o arquivo inteiro."""

    class Spy(type(provider)):
        ranges: list = []

        def get_data_buffer(self, path, storage_client):
            raise AssertionError(f"audit leu o arquivo inteiro: {path}")

        def read_range(self, path, offset, length, storage_client):
            data = super().read_range(path, offset, length, storage_client)
            self.ranges.append((offset, len(data)))
            return data

    spy = Spy.__new__(Spy)
    spy.__dict__.update(provider.__dict__)
    spy.ranges = []
    return spy


@pytest.mark.parametrize("name", [
    pytest.param("azurite_backend", marks=pytest.mark.integration),
    "s3_backend",
    "gcs_backend",
])
def test_audit_reads_only_the_parquet_footer_and_csv_header(name, request):
    import io

    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    from daedaluspy.governance.audit import csv_header, parquet_footer, parquet_min

    backend = request.getfixturevalue(name)
    rows = 120_000
    frame = pd.DataFrame({"id": np.arange(rows), "texto": [f"linha-{i:08d}" for i in range(rows)],
                          "dia": pd.to_datetime("2026-12-01") + pd.to_timedelta(np.arange(rows) % 30, unit="D")})
    table = pa.Table.from_pandas(frame, preserve_index=False).replace_schema_metadata({b"daedalus.masked": b'{"texto": "hmac"}'})
    buffer = io.BytesIO()
    pq.write_table(table, buffer, row_group_size=20_000)
    parquet = buffer.getvalue()
    csv = ("id;texto\n" + "".join(f"{i};linha-{i:08d}\n" for i in range(rows))).encode()
    assert len(parquet) > 1_000_000 and len(csv) > 1_000_000
    backend.provider.save_data_buffer(parquet, "clear/x/2026/12/x.parquet", backend.client)
    backend.provider.save_data_buffer(csv, "raw/x/2026/12/x.csv", backend.client)

    spy = _spy(backend.provider)
    entity = SimpleNamespace(storage_provider=spy, file_handler=SimpleNamespace(sep=";"))
    schema, metadata = parquet_footer(entity, backend.client, "clear/x/2026/12/x.parquet")
    assert schema.names == ["id", "texto", "dia"] and metadata[b"daedalus.masked"] == b'{"texto": "hmac"}'
    assert str(parquet_min(entity, backend.client, "clear/x/2026/12/x.parquet", "dia"))[:10] == "2026-12-01"
    assert csv_header(entity, backend.client, "raw/x/2026/12/x.csv") == ["id", "texto"]
    fetched = sum(size for _, size in spy.ranges)
    assert fetched <= 3 * 64 * 1024, f"{fetched} bytes lidos de {len(parquet) + len(csv)}"  # 2 rodapés + 1 cabeçalho
    assert all(offset >= len(parquet) - 64 * 1024 for offset, _ in spy.ranges[:2])  # o fim do Parquet


def test_audit_reads_the_mounted_volume_in_place(volume_mounted_backend, monkeypatch):
    """Volume montado: o pyarrow lê o rodapé pelo caminho em /Volumes, sem stat (que leria o arquivo todo)."""
    import io
    from pathlib import Path

    import pyarrow as pa
    import pyarrow.parquet as pq

    from daedaluspy.governance.audit import csv_header, parquet_footer, parquet_min

    backend = volume_mounted_backend
    table = pa.table({"id": list(range(1000)), "dia": ["2026-12-01"] * 1000})
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    backend.provider.save_data_buffer(buffer, "clear/x/2026/12/x.parquet", backend.client)
    backend.provider.save_data_buffer(b"id;dia\n1;2026-12-01\n", "raw/x/2026/12/x.csv", backend.client)

    spy = _spy(backend.provider)

    def full_read(*args, **kwargs):
        raise AssertionError("audit leu o arquivo inteiro pelo FUSE do Volume")

    monkeypatch.setattr(LocalContainer, "stat", full_read)
    monkeypatch.setattr(Path, "read_bytes", full_read)
    entity = SimpleNamespace(storage_provider=spy, file_handler=SimpleNamespace(sep=";"))
    schema, _ = parquet_footer(entity, backend.client, "clear/x/2026/12/x.parquet")
    assert schema.names == ["id", "dia"]
    assert parquet_min(entity, backend.client, "clear/x/2026/12/x.parquet", "id") == 0
    assert csv_header(entity, backend.client, "raw/x/2026/12/x.csv") == ["id", "dia"]
    assert spy.ranges == []  # nada passou pelo provedor: leitura com seek no próprio arquivo
