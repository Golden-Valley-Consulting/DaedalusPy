# daedaluspy-template: config/config.py v2.1.0 sha256:8ca0284739d78696
"""
Conexões da biblioteca com os sistemas.

Como na 1.x, cada config é uma dataclass cujo atributo tem o MESMO nome da
variável, lida da fonte que você escolhe em ``EnvSource``::

    AzureConfig(env_source=EnvSource.SPARK, spark_session=spark)      # variáveis do Spark (Synapse)
    AzureConfig(env_source=EnvSource.DOTENV, env_file_path=".env")    # arquivo .env (dev)
    DatabaseConfig(env_source=EnvSource.VAULT, secret_provider=cofre) # cofre (Key Vault, Secrets Manager...)

Variável que falta estoura ``ConfigError`` (um ``ValueError``) na hora, e
nenhum valor de segredo aparece em ``repr``, log ou mensagem de erro.

Configs da 1.x: ``AzureConfig`` (AZURE_APP_CLIENT_ID, AZURE_APP_CLIENT_SECRET,
AZURE_APP_TENANT), ``GoogleConfig`` (GOOGLE_APP_*), ``AWSConfig``
(AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION) e ``DatabaseConfig``
(DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, DB_DRIVER). A chave da máscara do
dado pessoal segue o mesmo padrão, em ``MaskConfig`` (DATA_MASK_KEY): quem monta
escolhe só a fonte, e o mesmo código vai do dev (DOTENV) à produção (SPARK ou VAULT)::

    mask_key = MaskConfig(env_source=EnvSource.SPARK, spark_session=spark).mask_key()

As mesmas classes montam o cliente do lake que o config do pipeline recebe. Nada
aqui lê ``os.environ`` sozinho nem tem container padrão: quem monta (o notebook, o
job ou o CLI) passa o ambiente, o container e o cofre::

    azure = AzureConfig(env_source=EnvSource.SPARK, spark_session=spark)
    lake = azure.container_client(account_url="https://<conta>.blob.core.windows.net", container="datalake")

    lake = AzureConfig.from_spark(spark, container="datalake", account="<conta>")   # identidade do cluster
    lake = AzureConfig.from_env(os.environ, container="datalake", secrets=cofre)     # o que o CLI faz

Ordem de cada ``from_env`` (a primeira que se aplica), no ambiente recebido:

1. Identidade da nuvem, sem segredo: managed identity (Azure/Fabric), papel IAM (AWS),
   ADC/Workload Identity (GCP), autenticação unificada do Databricks, workload
   identity federation (Snowflake). É o padrão de produção.
2. Segredo do cofre recebido (``secrets``, ver ``config/secrets.py``): connection
   string, chave privada ou client secret (Key Vault, Secrets Manager, Secret
   Manager, Databricks secrets).

Tabela em banco ou em catálogo Iceberg recebe o ``Engine`` do SQLAlchemy ou o ``Catalog`` do pyiceberg::

    banco = TSQLConfig.from_env(os.environ, database="dw", secrets=cofre)
    catalogo = IcebergConfig.from_env(os.environ, catalog="corp", secrets=cofre)

Tabela Delta usa o cliente do lake, como o Parquet.

Lake em disco (dev e CI) é ``LocalConfig.from_env(environ, container)``, com
``LAKE_LOCAL_ROOT`` no ambiente recebido, ou ``LocalContainer(root, container)``.

Nada aqui cria SparkSession, abre conexão ou lê segredo no import, e nenhuma
mensagem de erro traz valor de segredo.

Variáveis (só nomes ficam no código; ``daedaluspy doctor`` diz quais estão definidas):

=================================== ===================================================
LAKE_LOCAL_ROOT                     pasta do lake local (dev/CI), lida por LocalConfig.from_env
AZURE_STORAGE_ACCOUNT_URL           https://<conta>.blob.core.windows.net (managed identity)
AZURE_STORAGE_ACCOUNT_NAME          conta, para o Spark montar abfss://
AZURE_CLIENT_ID                     managed identity atribuída pelo usuário (opcional)
AWS_REGION, AWS_ENDPOINT_URL_S3     região e endpoint (MinIO/LocalStack em dev)
GOOGLE_CLOUD_PROJECT                projeto do GCP
DATABRICKS_HOST, DATABRICKS_CLIENT_ID  fora do cluster (OAuth M2M; secret no cofre)
SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE
SNOWFLAKE_AUTHENTICATOR             WORKLOAD_IDENTITY (sem segredo) ou SNOWFLAKE_JWT (chave no cofre)
DB_HOST, DB_PORT, DB_USER, DB_DRIVER  banco do SQLStorageProvider (DB_PASSWORD no cofre)
DB_SSLMODE                          TLS do PostgreSQL: require (padrão), verify-full ou disable (só dev)
MSSQL_HOST, MSSQL_PORT, MSSQL_USER  SQL Server/Azure SQL (sem usuário: Entra ID; MSSQL_PASSWORD no cofre)
ICEBERG_TYPE, ICEBERG_URI, ICEBERG_WAREHOUSE  catálogo Iceberg (ICEBERG_CREDENTIAL ou ICEBERG_TOKEN no cofre)
SECRETS_PROVIDER                    keyvault | synapse | fabric | aws | gcp | databricks | env (dev),
                                    lida por secret_provider_from_env(environ)
=================================== ===================================================
"""
from __future__ import annotations

import os
from dataclasses import MISSING, Field, dataclass, field, fields
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, ClassVar, Dict, Mapping, Optional, Tuple
from urllib.parse import urlsplit

from ..data.base import (
    DatabricksVolume,
    LocalContainer,
    SnowflakeStage,
    SparkFileSystem,
    StorageError,
)
from ..tools.logger.redact import register_secret
from .secrets import SecretConfigError, SecretError, SecretProvider

if TYPE_CHECKING:  # masks importa config.secrets: em tempo de execução o import é tardio (MaskConfig.mask_key)
    from ..governance.masks import MaskKey

LOCAL_ROOT_ENV = "LAKE_LOCAL_ROOT"
DB_SSLMODE_DEFAULT = "require"  # o padrão do driver (prefer) cai para texto aberto sem avisar
DB_SSLMODES = ("verify-full", "verify-ca", "require", "disable")


class ConfigError(ValueError):
    """Configuração de conexão ausente ou inválida."""


def _get(environ: Mapping[str, str], name: str) -> Optional[str]:
    """A variável ``name`` do ambiente recebido (vazia vira ``None``)."""
    if environ is None or not hasattr(environ, "get"):
        raise ConfigError("Passe o ambiente (environ=os.environ ou um dicionário): a lib não lê os.environ sozinha.")
    value = str(environ.get(name) or "").strip()
    return value or None


def _container(container: str, what: str = "container") -> str:
    if not isinstance(container, str) or not container.strip():
        raise ConfigError(f"Passe o {what} do lake: o mesmo que a entidade declara no storage_provider.")
    return container


def _vault(secrets: Optional[SecretProvider], what: str) -> SecretProvider:
    if secrets is None:
        raise ConfigError(f"{what} vem do cofre: passe secrets=<SecretProvider> (ex.: secret_provider_from_env(os.environ)).")
    return secrets


def _spark_session(spark: Any) -> Any:
    if spark is None:
        raise ConfigError("Passe a sessão do Spark (a do notebook ou do job): a lib não cria nem procura sessão.")
    return spark


def _import(module: str, extra: str, package: str) -> Any:
    try:
        return __import__(module, fromlist=["_"])
    except ImportError as exc:
        raise ConfigError(f"Instale {package} para esta conexão: pip install <sua_lib>[{extra}].") from exc


# --- configs lidas de variáveis (modelo da 1.x) -------------------------------------


class EnvSource(Enum):
    """De onde as configs leem as variáveis. O nome do atributo é o nome da variável."""

    SPARK = "spark"    # spark_session.sparkContext.environment (Synapse, Databricks)
    DOTENV = "dotenv"  # arquivo .env, com python-dotenv
    VAULT = "vault"    # cofre de SECRETS_PROVIDER (Key Vault, Secrets Manager...), com os mesmos nomes


_SOURCE_FIELDS = ("env_source", "spark_session", "env_file_path", "secret_provider")
_WHERE = {EnvSource.SPARK: "no Spark", EnvSource.DOTENV: "no .env"}


@dataclass
class BaseConfig:
    """Classe base das configs lidas de variáveis."""

    env_source: EnvSource = EnvSource.DOTENV
    spark_session: Optional[Any] = field(default=None, repr=False)
    env_file_path: Optional[str] = None
    secret_provider: Optional[SecretProvider] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Valida a fonte e carrega as variáveis na hora: config incompleta não chega a existir."""
        if not isinstance(self.env_source, EnvSource):
            raise ConfigError(f"Fonte de ambiente inválida: {self.env_source!r}. Use EnvSource.SPARK, DOTENV ou VAULT.")
        if self.env_source is EnvSource.SPARK and self.spark_session is None:
            raise ConfigError("Para usar a fonte 'SPARK', é necessário fornecer uma SparkSession.")
        if self.env_source is EnvSource.DOTENV and self.env_file_path is None:
            raise ConfigError("Para usar a fonte 'DOTENV', é necessário fornecer o caminho do arquivo .env.")
        if self.env_source is EnvSource.VAULT and self.secret_provider is None:
            raise ConfigError("Para usar a fonte 'VAULT', é necessário fornecer o cofre: secret_provider=<SecretProvider> "
                              "(ex.: KeyVaultSecretProvider(\"https://<cofre>.vault.azure.net\")).")
        self._load_env_vars()

    @classmethod
    def variable_names(cls) -> Tuple[str, ...]:
        """Os nomes das variáveis que esta config lê, na ordem dos atributos."""
        return tuple(item.name for item in fields(cls) if item.name not in _SOURCE_FIELDS)

    def _load_env_vars(self) -> None:
        """Carrega as variáveis conforme a fonte escolhida."""
        read, where = self._reader()
        self._where = where  # de onde as variáveis vieram (sem valor), para mensagens e origem da chave
        for item in fields(self):
            if item.name in _SOURCE_FIELDS:
                continue
            try:
                value = read(item.name.upper())
            except ConfigError:
                raise
            except SecretConfigError as exc:  # configuração do cofre (variável, pacote): o texto é a correção
                raise ConfigError(str(exc)) from None
            except Exception as exc:  # acesso negado, SDK: a mensagem pode trazer URL ou nome interno; só os tipos
                kinds = type(exc).__name__
                if isinstance(exc, SecretError) and exc.__cause__ is not None:
                    kinds += f": {type(exc.__cause__).__name__}"
                raise ConfigError(
                    f"Não consegui ler a variável '{item.name.upper()}' {where} ({kinds}). "
                    "Confira a identidade em uso e a permissão de leitura; rode 'daedaluspy doctor'."
                ) from None
            if value is None or value == "":
                if item.default is MISSING:
                    raise ConfigError(f"Variável de ambiente obrigatória '{item.name.upper()}' não está definida {where}.")
                value = item.default
            elif not item.repr:
                register_secret(str(value))
            setattr(self, item.name, _coerce(item, value))

    def _reader(self) -> Tuple[Callable[[str], Optional[str]], str]:
        if self.env_source is EnvSource.SPARK:
            if self.spark_session is None:  # o __post_init__ já barra; aqui é para o tipo
                raise ConfigError("Para usar a fonte 'SPARK', é necessário fornecer uma SparkSession.")
            environment = self.spark_session.sparkContext.environment
            return environment.get, _WHERE[EnvSource.SPARK]
        if self.env_source is EnvSource.DOTENV:
            path = Path(str(self.env_file_path))
            if not path.is_file():
                raise ConfigError(f"Arquivo .env não encontrado: {path}.")
            try:
                from dotenv import load_dotenv
            except ImportError as exc:
                raise ConfigError("python-dotenv não está instalado: pip install <sua_lib>[dotenv].") from exc
            load_dotenv(path)
            return os.getenv, _WHERE[EnvSource.DOTENV]
        if self.secret_provider is None:
            raise ConfigError("Para usar a fonte 'VAULT', é necessário fornecer o cofre: secret_provider=<SecretProvider> "
                              "(ex.: KeyVaultSecretProvider(\"https://<cofre>.vault.azure.net\")).")
        provider = self.secret_provider
        return provider.get_optional, f"no cofre ({provider.label})"


def _coerce(item: "Field[Any]", value: Any) -> Any:
    """Variável chega como texto; atributo ``int`` vira número (sem mostrar o valor no erro)."""
    if item.type in ("int", int) and not isinstance(value, int):
        try:
            return int(str(value).strip())
        except ValueError:
            raise ConfigError(f"A variável '{item.name.upper()}' deve ser um número inteiro.") from None
    return value


@dataclass
class MaskConfig(BaseConfig):
    """A chave da máscara do dado pessoal (HMAC), no mesmo padrão das outras configs."""

    DATA_MASK_KEY: str = field(init=False, repr=False)

    def mask_key(self) -> "MaskKey":
        """A ``MaskKey`` que o config do pipeline recebe (``mask_key=``), com a origem para as mensagens."""
        from ..governance.masks import MaskKey  # tardio: masks importa config.secrets

        return MaskKey(self.DATA_MASK_KEY, origin=f"DATA_MASK_KEY {self._where}")


class CloudConfig:
    """Base das fábricas: diz, sem conectar, o que cada nuvem precisa (para o ``doctor``)."""

    cloud: ClassVar[str] = ""
    extra: ClassVar[str] = ""
    packages: ClassVar[Tuple[str, ...]] = ()
    variables: ClassVar[Dict[str, str]] = {}
    secrets: ClassVar[Dict[str, str]] = {}

    @classmethod
    def requirements(cls) -> Dict[str, Any]:
        """Pacotes, variáveis e segredos (só nomes) que esta conexão usa."""
        return {
            "cloud": cls.cloud,
            "extra": cls.extra,
            "packages": list(cls.packages),
            "variables": dict(cls.variables),
            "secrets": dict(cls.secrets),
        }


@dataclass
class AzureConfig(BaseConfig, CloudConfig):
    """Azure."""

    AZURE_APP_CLIENT_ID: str = field(init=False)
    AZURE_APP_CLIENT_SECRET: str = field(init=False, repr=False)
    AZURE_APP_TENANT: str = field(init=False)

    def credential(self) -> Any:
        """``ClientSecretCredential`` do service principal (AZURE_APP_TENANT, _CLIENT_ID e _CLIENT_SECRET)."""
        identity = _import("azure.identity", "azure", "azure-identity")
        return identity.ClientSecretCredential(
            tenant_id=self.AZURE_APP_TENANT, client_id=self.AZURE_APP_CLIENT_ID, client_secret=self.AZURE_APP_CLIENT_SECRET
        )

    cloud = "azure"
    extra = "azure"
    packages = ("azure-storage-blob", "azure-identity")
    variables = {
        "AZURE_STORAGE_ACCOUNT_URL": "conta (https://<conta>.blob.core.windows.net), com managed identity",
        "AZURE_STORAGE_ACCOUNT_NAME": "conta, para o Spark (abfss://)",
        "AZURE_CLIENT_ID": "managed identity atribuída pelo usuário (opcional)",
    }
    secrets = {"AZURE_STORAGE_CONNECTION_STRING": "connection string (Azurite ou chave de conta), do cofre"}

    def container_client(self, account_url: str, container: str) -> Any:
        """``ContainerClient`` do container, com o service principal desta config (``credential()``)."""
        blob = _import("azure.storage.blob", "azure", "azure-storage-blob")
        if not isinstance(account_url, str) or not account_url.startswith("https://"):
            raise ConfigError("account_url do Azure: https://<conta>.blob.core.windows.net.")
        return blob.ContainerClient(account_url, container_name=_container(container), credential=self.credential())

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``ContainerClient`` do container pelo ambiente recebido."""
        name = _container(container)
        blob = _import("azure.storage.blob", "azure", "azure-storage-blob")
        account_url = _get(environ, "AZURE_STORAGE_ACCOUNT_URL")
        if account_url:
            identity = _import("azure.identity", "azure", "azure-identity")
            credential = identity.DefaultAzureCredential(exclude_interactive_browser_credential=True)
            return blob.ContainerClient(account_url, container_name=name, credential=credential)
        if secrets is None:
            raise ConfigError(
                "Lake do Azure não configurado: defina AZURE_STORAGE_ACCOUNT_URL (managed identity, produção) "
                "ou passe o cofre (secrets=) com o segredo AZURE_STORAGE_CONNECTION_STRING."
            )
        connection_string = secrets.get_optional("AZURE_STORAGE_CONNECTION_STRING")
        if connection_string:
            try:
                return blob.ContainerClient.from_connection_string(connection_string, container_name=name)
            except ValueError as exc:
                raise ConfigError("AZURE_STORAGE_CONNECTION_STRING inválida (o valor não é mostrado).") from exc
        raise ConfigError(
            "Lake do Azure não configurado: defina AZURE_STORAGE_ACCOUNT_URL (managed identity, produção) "
            f"ou o segredo AZURE_STORAGE_CONNECTION_STRING no cofre ({secrets.label})."
        )

    @classmethod
    def account_name(cls, environ: Mapping[str, str]) -> str:
        """A conta do storage no ambiente recebido (AZURE_STORAGE_ACCOUNT_NAME ou AZURE_STORAGE_ACCOUNT_URL)."""
        name = _get(environ, "AZURE_STORAGE_ACCOUNT_NAME")
        if name:
            return name
        url = _get(environ, "AZURE_STORAGE_ACCOUNT_URL")
        if url:
            return urlsplit(url).netloc.split(".")[0]
        raise ConfigError("Defina AZURE_STORAGE_ACCOUNT_NAME (ou AZURE_STORAGE_ACCOUNT_URL) para o Spark montar abfss://.")

    @classmethod
    def from_spark(cls, spark: Any, container: str, account: str) -> SparkFileSystem:
        """Lake pelo Spark em ``abfss://<container>@<conta>.dfs.core.windows.net``, com a identidade do cluster."""
        if not isinstance(account, str) or not account.strip():
            raise ConfigError("Passe a conta do storage (account=...) para o Spark montar abfss://.")
        return SparkFileSystem(_spark_session(spark), f"abfss://{_container(container)}@{account}.dfs.core.windows.net")


class OneLakeConfig(CloudConfig):
    """Lake no OneLake do Microsoft Fabric (Blob/ADLS API, container = workspace)."""

    cloud = "onelake"
    extra = "azure"
    packages = ("azure-storage-blob", "azure-identity")
    variables = {
        "ONELAKE_WORKSPACE": "workspace do Fabric (nome ou GUID)",
        "ONELAKE_LAKEHOUSE": "lakehouse, para o Spark (abfss://)",
    }
    BLOB_ENDPOINT: ClassVar[str] = "https://onelake.blob.fabric.microsoft.com"
    DFS_HOST: ClassVar[str] = "onelake.dfs.fabric.microsoft.com"

    @classmethod
    def from_env(cls, environ: Mapping[str, str], workspace: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``ContainerClient`` do workspace no OneLake, com a identidade do Fabric (o ambiente não muda nada)."""
        _get(environ, "ONELAKE_WORKSPACE")  # confere que o ambiente veio, como nas outras fábricas
        name = _container(workspace, "workspace")
        blob = _import("azure.storage.blob", "azure", "azure-storage-blob")
        identity = _import("azure.identity", "azure", "azure-identity")
        credential = identity.DefaultAzureCredential(exclude_interactive_browser_credential=True)
        return blob.ContainerClient(cls.BLOB_ENDPOINT, container_name=name, credential=credential)

    @classmethod
    def from_spark(cls, spark: Any, workspace: str, lakehouse: str) -> SparkFileSystem:
        """Lake pelo Spark do Fabric (``abfss://<workspace>@onelake.dfs.fabric.microsoft.com/...``)."""
        name = _container(workspace, "workspace")
        item = _container(lakehouse, "lakehouse")
        return SparkFileSystem(_spark_session(spark), f"abfss://{name}@{cls.DFS_HOST}/{item}.Lakehouse/Files")


@dataclass
class AWSConfig(BaseConfig, CloudConfig):
    """AWS."""

    AWS_ACCESS_KEY_ID: str = field(init=False, repr=False)
    AWS_SECRET_ACCESS_KEY: str = field(init=False, repr=False)
    AWS_REGION: str = field(init=False)

    cloud = "aws"
    extra = "aws"
    packages = ("boto3",)
    variables = {
        "AWS_REGION": "região do bucket",
        "AWS_PROFILE": "perfil local (só dev; no job vale o papel IAM)",
        "AWS_ENDPOINT_URL_S3": "endpoint alternativo (MinIO/LocalStack em dev)",
    }

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``Bucket`` do boto3, na região do ambiente recebido (AWS_REGION ou AWS_DEFAULT_REGION)."""
        name = _container(container)
        boto3 = _import("boto3", "aws", "boto3")
        session = boto3.session.Session(region_name=_get(environ, "AWS_REGION") or _get(environ, "AWS_DEFAULT_REGION"))
        return session.resource("s3").Bucket(name)

    @classmethod
    def from_spark(cls, spark: Any, container: str, scheme: str) -> SparkFileSystem:
        """Lake pelo Spark em ``<scheme>://<bucket>``: ``s3a`` (Hadoop) ou ``s3`` (EMRFS, no EMR/Glue)."""
        if scheme not in ("s3a", "s3"):
            raise ConfigError("scheme do S3 no Spark: s3a (Hadoop) ou s3 (EMRFS).")
        return SparkFileSystem(_spark_session(spark), f"{scheme}://{_container(container)}")


@dataclass
class GoogleConfig(BaseConfig, CloudConfig):
    """Google."""

    GOOGLE_APP_CLIENT_ID: str = field(init=False)
    GOOGLE_APP_CLIENT_SECRET: str = field(init=False, repr=False)
    GOOGLE_APP_TENANT: str = field(init=False)

    cloud = "google"
    extra = "gcp"
    packages = ("google-cloud-storage",)
    variables = {
        "GOOGLE_CLOUD_PROJECT": "projeto do GCP",
        "GOOGLE_APPLICATION_CREDENTIALS": "arquivo de credencial (só dev; no job vale a service account)",
    }

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``Bucket`` do google-cloud-storage, no projeto do ambiente recebido (GOOGLE_CLOUD_PROJECT)."""
        name = _container(container)
        storage = _import("google.cloud.storage", "gcp", "google-cloud-storage")
        return storage.Client(project=_get(environ, "GOOGLE_CLOUD_PROJECT")).bucket(name)

    @classmethod
    def from_spark(cls, spark: Any, container: str) -> SparkFileSystem:
        """Lake pelo Spark em ``gs://<bucket>`` (Dataproc já traz o conector)."""
        return SparkFileSystem(_spark_session(spark), f"gs://{_container(container)}")


class DatabricksConfig(CloudConfig):
    """Lake num Volume do Unity Catalog. No cluster usa o caminho montado; fora, o Files API."""

    cloud = "databricks"
    extra = "databricks"
    packages = ("databricks-sdk",)
    variables = {
        "DATABRICKS_RUNTIME_VERSION": "presente no cluster (lê o volume montado)",
        "DATABRICKS_HOST": "workspace (fora do cluster)",
        "DATABRICKS_CLIENT_ID": "service principal OAuth M2M (fora do cluster)",
    }
    secrets = {"DATABRICKS_CLIENT_SECRET": "secret do service principal, do cofre (fora do cluster)"}

    @classmethod
    def from_env(cls, environ: Mapping[str, str], volume: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``DatabricksVolume`` do volume (``catalogo.schema.volume``), pelo ambiente recebido."""
        name = _container(volume, "volume (catalogo.schema.volume)")
        if _get(environ, "DATABRICKS_RUNTIME_VERSION"):
            return DatabricksVolume(name)
        sdk = _import("databricks.sdk", "databricks", "databricks-sdk")
        client_id = _get(environ, "DATABRICKS_CLIENT_ID")
        if client_id and not _get(environ, "DATABRICKS_CLIENT_SECRET"):
            secret = _vault(secrets, "DATABRICKS_CLIENT_SECRET").get_secret("DATABRICKS_CLIENT_SECRET")
            return DatabricksVolume(name, workspace=sdk.WorkspaceClient(
                host=_get(environ, "DATABRICKS_HOST"), client_id=client_id, client_secret=secret))
        return DatabricksVolume(name, workspace=sdk.WorkspaceClient())

    @classmethod
    def from_spark(cls, spark: Any, volume: str) -> SparkFileSystem:
        """Lake pelo Spark do Databricks em ``/Volumes/<catálogo>/<schema>/<volume>``."""
        name = _container(volume, "volume (catalogo.schema.volume)")
        return SparkFileSystem(_spark_session(spark), "/Volumes/" + "/".join(name.split(".")))


class SnowflakeConfig(CloudConfig):
    """Stage interno do Snowflake. Sem senha: workload identity ou chave privada do cofre."""

    cloud = "snowflake"
    extra = "snowflake"
    packages = ("snowflake-connector-python",)
    variables = {
        "SNOWFLAKE_ACCOUNT": "conta (<org>-<conta>)",
        "SNOWFLAKE_USER": "usuário de serviço (chave privada)",
        "SNOWFLAKE_ROLE": "papel com READ/WRITE no stage",
        "SNOWFLAKE_WAREHOUSE": "warehouse (opcional para PUT/GET)",
        "SNOWFLAKE_AUTHENTICATOR": "WORKLOAD_IDENTITY (sem segredo) ou SNOWFLAKE_JWT (padrão)",
        "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "AWS, AZURE, GCP ou OIDC (com WORKLOAD_IDENTITY)",
    }
    secrets = {
        "SNOWFLAKE_PRIVATE_KEY": "chave privada PEM do usuário de serviço, do cofre (SNOWFLAKE_JWT)",
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "senha da chave privada, se houver",
    }

    @classmethod
    def connect(cls, environ: Mapping[str, str], secrets: Optional[SecretProvider] = None) -> Any:
        """Conexão do snowflake-connector-python pelo ambiente recebido, sem senha."""
        connector = _import("snowflake.connector", "snowflake", "snowflake-connector-python")
        account = _get(environ, "SNOWFLAKE_ACCOUNT")
        if not account:
            raise ConfigError("Defina SNOWFLAKE_ACCOUNT.")
        params: Dict[str, Any] = {"account": account}
        for key, var in (("role", "SNOWFLAKE_ROLE"), ("warehouse", "SNOWFLAKE_WAREHOUSE")):
            if _get(environ, var):
                params[key] = _get(environ, var)
        authenticator = (_get(environ, "SNOWFLAKE_AUTHENTICATOR") or "SNOWFLAKE_JWT").upper()
        if authenticator == "WORKLOAD_IDENTITY":
            provider = _get(environ, "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER")
            if provider not in ("AWS", "AZURE", "GCP", "OIDC"):
                raise ConfigError("SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER deve ser AWS, AZURE, GCP ou OIDC.")
            params.update(authenticator="WORKLOAD_IDENTITY", workload_identity_provider=provider)
        elif authenticator == "SNOWFLAKE_JWT":
            user = _get(environ, "SNOWFLAKE_USER")
            if not user:
                raise ConfigError("Defina SNOWFLAKE_USER (usuário de serviço com chave pública cadastrada).")
            vault = _vault(secrets, "SNOWFLAKE_PRIVATE_KEY")
            params.update(
                user=user, authenticator="SNOWFLAKE_JWT",
                private_key=cls._private_key(vault.get_secret("SNOWFLAKE_PRIVATE_KEY"), vault.get_optional("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")),
            )
        else:
            raise ConfigError("SNOWFLAKE_AUTHENTICATOR deve ser WORKLOAD_IDENTITY ou SNOWFLAKE_JWT; senha não é aceita.")
        return connector.connect(**params)

    @staticmethod
    def _private_key(pem: str, passphrase: Optional[str]) -> bytes:
        """PEM do cofre → DER PKCS#8, o formato que o conector aceita. O valor nunca vai para a mensagem."""
        serialization = _import("cryptography.hazmat.primitives.serialization", "snowflake", "cryptography")
        try:
            key = serialization.load_pem_private_key(pem.encode("utf-8"), password=passphrase.encode("utf-8") if passphrase else None)
        except (ValueError, TypeError) as exc:
            raise ConfigError("SNOWFLAKE_PRIVATE_KEY inválida ou senha errada (o valor não é mostrado).") from exc
        der: bytes = key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        return der

    @classmethod
    def from_env(cls, environ: Mapping[str, str], stage: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``SnowflakeStage`` do stage (``banco.schema.stage``), pela conexão do ambiente recebido."""
        name = _container(stage, "stage (banco.schema.stage)")
        return SnowflakeStage(cls.connect(environ, secrets), name)


def _engine(url: Any, extra: str, **options: Any) -> Any:
    """``Engine`` do SQLAlchemy que não põe valor de linha em mensagem de erro."""
    return _import("sqlalchemy", extra, "sqlalchemy").create_engine(url, hide_parameters=True, pool_pre_ping=True, **options)


def _local_engine(environ: Mapping[str, str], database: str, extra: str) -> Any:
    """O banco local do dev e do CI: ``<LAKE_LOCAL_ROOT>/_sql/<banco>.db`` (sqlite)."""
    folder = _local_root(environ) / "_sql"
    folder.mkdir(parents=True, exist_ok=True)
    return _sqlite(folder / f"{_container(database, 'banco')}.db", extra)


def _sqlite(file: Path, extra: str) -> Any:
    """``Engine`` de um arquivo sqlite que não deixa o arquivo aberto entre um uso e outro."""
    return _engine(f"sqlite:///{file}", extra, poolclass=_import("sqlalchemy.pool", extra, "sqlalchemy").NullPool)


def _local_root(environ: Mapping[str, str]) -> Path:
    root = _get(environ, LOCAL_ROOT_ENV)
    if not root:
        raise ConfigError(f"Defina {LOCAL_ROOT_ENV} com a pasta do lake local.")
    return Path(root)


def _port(environ: Mapping[str, str], name: str) -> Optional[int]:
    text = _get(environ, name)
    if text is not None and not text.isdigit():
        raise ConfigError(f"A variável '{name}' deve ser um número inteiro.")
    return int(text) if text else None


@dataclass
class DatabaseConfig(BaseConfig, CloudConfig):
    """Banco de dados."""

    DB_HOST: str = field(init=False)
    DB_PORT: int = field(init=False)
    DB_NAME: str = field(init=False)
    DB_USER: str = field(init=False)
    DB_PASSWORD: str = field(init=False, repr=False)
    DB_DRIVER: str = field(init=False, default="postgresql")
    DB_SSLMODE: str = field(init=False, default=DB_SSLMODE_DEFAULT)

    cloud = "sql"
    extra = "sql"
    packages = ("sqlalchemy", "psycopg")
    variables = {
        "DB_HOST": "servidor do banco",
        "DB_PORT": "porta (opcional)",
        "DB_USER": "usuário de serviço",
        "DB_DRIVER": "dialeto do SQLAlchemy (padrão postgresql; ex.: mysql+pymysql, oracle+oracledb)",
        "DB_SSLMODE": "TLS do PostgreSQL: require (padrão), verify-full (confere o certificado) ou disable (só dev)",
    }
    secrets = {"DB_PASSWORD": "senha do usuário de serviço, do cofre"}

    def engine(self) -> Any:
        """O ``Engine`` do banco DB_NAME, com as variáveis desta config."""
        return self._connect(self.DB_DRIVER, self.DB_HOST, self.DB_PORT, self.DB_USER, self.DB_PASSWORD, self.DB_NAME,
                             self.DB_SSLMODE)

    @staticmethod
    def _connect(driver: str, host: str, port: Optional[int], user: str, password: str, database: str,
                 sslmode: str) -> Any:
        if driver.startswith("mssql"):
            raise ConfigError("SQL Server e Azure SQL usam TSQLConfig (variáveis MSSQL_*), não DB_DRIVER.")
        if sslmode not in DB_SSLMODES:
            raise ConfigError(f"DB_SSLMODE deve ser {', '.join(DB_SSLMODES)}.")
        name = "postgresql+psycopg" if driver == "postgresql" else driver
        query = {"sslmode": sslmode} if name in ("postgresql+psycopg", "postgresql+psycopg2") else {}
        url = _import("sqlalchemy", "sql", "sqlalchemy").URL.create(
            name, username=user, password=password, host=host, port=port, database=database, query=query)
        return _engine(url, "sql")

    @classmethod
    def from_env(cls, environ: Mapping[str, str], database: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``Engine`` do banco ``database`` pelo ambiente recebido, com a senha do cofre."""
        name = _container(database, "banco")
        host, user = _get(environ, "DB_HOST"), _get(environ, "DB_USER")
        if not host or not user:
            raise ConfigError("Banco não configurado: defina DB_HOST e DB_USER, com o segredo DB_PASSWORD no cofre.")
        password = _vault(secrets, "DB_PASSWORD").get_secret("DB_PASSWORD")
        return cls._connect(_get(environ, "DB_DRIVER") or "postgresql", host, _port(environ, "DB_PORT"), user, password, name,
                            _get(environ, "DB_SSLMODE") or DB_SSLMODE_DEFAULT)

    @classmethod
    def from_local(cls, environ: Mapping[str, str], database: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, database, cls.extra)


@dataclass
class TSQLConfig(BaseConfig, CloudConfig):
    """SQL Server e Azure SQL."""

    MSSQL_HOST: str = field(init=False)
    MSSQL_NAME: str = field(init=False)
    MSSQL_USER: str = field(init=False)
    MSSQL_PASSWORD: str = field(init=False, repr=False)
    MSSQL_PORT: int = field(init=False, default=1433)
    MSSQL_DRIVER: str = field(init=False, default="ODBC Driver 18 for SQL Server")

    cloud = "tsql"
    extra = "tsql"
    packages = ("sqlalchemy", "pyodbc")
    variables = {
        "MSSQL_HOST": "servidor (<servidor>.database.windows.net no Azure SQL)",
        "MSSQL_PORT": "porta (padrão 1433)",
        "MSSQL_USER": "usuário, ou client id do service principal; sem ele vale a managed identity",
        "MSSQL_AUTHENTICATION": "modo do Entra ID (padrão ActiveDirectoryMsi sem usuário; ActiveDirectoryServicePrincipal)",
        "MSSQL_DRIVER": "driver ODBC instalado (padrão ODBC Driver 18 for SQL Server)",
        "MSSQL_TRUST_SERVER_CERTIFICATE": "yes aceita certificado próprio (só dev)",
    }
    secrets = {"MSSQL_PASSWORD": "senha do usuário ou secret do service principal, do cofre"}

    def engine(self) -> Any:
        """O ``Engine`` do banco MSSQL_NAME, com o usuário e a senha desta config."""
        return self._connect(self.MSSQL_HOST, self.MSSQL_PORT, self.MSSQL_NAME, {"driver": self.MSSQL_DRIVER},
                             self.MSSQL_USER, self.MSSQL_PASSWORD)

    @staticmethod
    def _connect(host: str, port: int, database: str, query: Dict[str, str], user: Optional[str],
                 password: Optional[str]) -> Any:
        _import("pyodbc", "tsql", "pyodbc e o driver ODBC do SQL Server")
        url = _import("sqlalchemy", "tsql", "sqlalchemy").URL.create(
            "mssql+pyodbc", username=user, password=password, host=host, port=port, database=database, query=query)
        return _engine(url, "tsql", fast_executemany=True)

    @classmethod
    def from_env(cls, environ: Mapping[str, str], database: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``Engine`` do SQL Server pelo ambiente recebido: managed identity, ou usuário com a senha do cofre."""
        name = _container(database, "banco")
        host = _get(environ, "MSSQL_HOST")
        if not host:
            raise ConfigError("SQL Server não configurado: defina MSSQL_HOST (e MSSQL_USER, se não usar managed identity).")
        user, authentication = _get(environ, "MSSQL_USER"), _get(environ, "MSSQL_AUTHENTICATION")
        password = _vault(secrets, "MSSQL_PASSWORD").get_secret("MSSQL_PASSWORD") if user else None
        query = {"driver": _get(environ, "MSSQL_DRIVER") or "ODBC Driver 18 for SQL Server"}
        if authentication or not user:
            query["Authentication"] = authentication or "ActiveDirectoryMsi"
        trust = _get(environ, "MSSQL_TRUST_SERVER_CERTIFICATE")
        if trust:
            query["TrustServerCertificate"] = trust
        return cls._connect(host, _port(environ, "MSSQL_PORT") or 1433, name, query, user, password)

    @classmethod
    def from_local(cls, environ: Mapping[str, str], database: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, database, cls.extra)


class IcebergConfig(CloudConfig):
    """Catálogo Iceberg: REST (Polaris, Unity, OneLake, Nessie...), Glue, Hive ou SQL."""

    cloud = "iceberg"
    extra = "iceberg"
    packages = ("pyiceberg",)
    variables = {
        "ICEBERG_TYPE": "rest (padrão), glue, hive ou sql",
        "ICEBERG_URI": "endereço do catálogo (o glue não precisa)",
        "ICEBERG_WAREHOUSE": "warehouse do catálogo (opcional)",
        "ICEBERG_SCOPE": "escopo do OAuth2 (opcional)",
    }
    secrets = {
        "ICEBERG_CREDENTIAL": "client_id:client_secret do OAuth2 do catálogo REST, do cofre",
        "ICEBERG_TOKEN": "token do catálogo REST, no lugar de ICEBERG_CREDENTIAL",
    }

    @classmethod
    def from_env(cls, environ: Mapping[str, str], catalog: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``Catalog`` do pyiceberg chamado ``catalog``, pelo ambiente recebido."""
        name = _container(catalog, "catálogo")
        kind = (_get(environ, "ICEBERG_TYPE") or "rest").lower()
        properties = {"type": kind}
        for key in ("uri", "warehouse", "scope"):
            value = _get(environ, f"ICEBERG_{key.upper()}")
            if value:
                properties[key] = value
        if kind != "glue" and "uri" not in properties:
            raise ConfigError("Catálogo Iceberg não configurado: defina ICEBERG_URI (e ICEBERG_TYPE, se não for rest).")
        if kind == "rest" and secrets is not None:
            for key in ("credential", "token"):
                secret = secrets.get_optional(f"ICEBERG_{key.upper()}")
                if secret:
                    properties[key] = secret
                    break
        return _import("pyiceberg.catalog", "iceberg", "pyiceberg[pyarrow]").load_catalog(name, **properties)

    @classmethod
    def from_local(cls, environ: Mapping[str, str], catalog: str) -> Any:
        """Catálogo local (sqlite e arquivos em disco) do dev e do CI, em ``LAKE_LOCAL_ROOT/_iceberg``."""
        name = _container(catalog, "catálogo")
        folder = _local_root(environ).resolve() / "_iceberg" / name
        folder.mkdir(parents=True, exist_ok=True)
        local = _import("pyiceberg.catalog", "iceberg", "pyiceberg[pyarrow,sql-sqlite]").load_catalog(
            name, type="sql", uri=f"sqlite:///{folder / 'catalogo.db'}", warehouse=folder.as_uri())
        local.engine.dispose()
        local.engine = _sqlite(folder / "catalogo.db", cls.extra)
        return local


class LocalConfig(CloudConfig):
    """Lake em disco local, para dev e CI: ``<LAKE_LOCAL_ROOT>/<container>``."""

    cloud = "local"
    variables = {LOCAL_ROOT_ENV: "pasta do lake local"}

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None) -> Any:
        """``LocalContainer`` em ``<LAKE_LOCAL_ROOT>/<container>``, com a pasta do ambiente recebido."""
        return LocalContainer(_local_root(environ), _container(container))

    @classmethod
    def from_spark(cls, spark: Any, root: str, container: str) -> SparkFileSystem:
        """Lake local pelo Spark (``file://<root>/<container>``), para testar o engine Spark em dev."""
        client = LocalContainer(root, _container(container))
        client.base.mkdir(parents=True, exist_ok=True)
        return SparkFileSystem(_spark_session(spark), client.base_url)


# Config de cada provedor de storage (o CLI e o doctor montam o cliente do lake por aqui).
CONFIG_BY_PROVIDER: Dict[str, type] = {
    "local": LocalConfig,
    "azure": AzureConfig,
    "onelake": OneLakeConfig,
    "aws": AWSConfig,
    "google": GoogleConfig,
    "databricks": DatabricksConfig,
    "snowflake": SnowflakeConfig,
    "sql": DatabaseConfig,
    "tsql": TSQLConfig,
    "iceberg": IcebergConfig,
}

__all__ = [
    "AWSConfig",
    "AzureConfig",
    "BaseConfig",
    "CONFIG_BY_PROVIDER",
    "CloudConfig",
    "ConfigError",
    "DatabaseConfig",
    "DatabricksConfig",
    "EnvSource",
    "GoogleConfig",
    "IcebergConfig",
    "LocalConfig",
    "MaskConfig",
    "OneLakeConfig",
    "SnowflakeConfig",
    "StorageError",
    "TSQLConfig",
]
