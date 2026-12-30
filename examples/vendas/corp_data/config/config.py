# daedaluspy-template: config/config.py v2.3.0 sha256:120187d5d6f9bbd1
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

Quem quer dizer a credencial do pipeline passa ``access`` (ou define a variável ``*_ACCESS`` da plataforma, que é
o que o CLI lê). Com ela, a ordem acima não vale: só a credencial pedida é usada, e a falta dela é erro::

    lake = AzureConfig.from_env(os.environ, container="datalake", secrets=cofre, access=Access.APP)  # app registration
    lake = AzureConfig.from_env(os.environ, container="datalake", access=Access.USER)                # login da pessoa

Tabela em banco ou em catálogo Iceberg recebe o ``Engine`` do SQLAlchemy ou o ``Catalog`` do pyiceberg::

    banco = TSQLConfig.from_env(os.environ, database="dw", secrets=cofre)
    catalogo = IcebergConfig.from_env(os.environ, catalog="corp", secrets=cofre)

Tabela no catálogo de uma plataforma recebe o cliente dela, com o nome que a entidade declara::

    catalogo = UnityCatalogConfig.from_spark(spark, catalog="main")               # notebook ou job do Databricks
    catalogo = UnityCatalogConfig.from_env(os.environ, catalog="main", secrets=cofre)  # SQL warehouse, sem Spark
    banco = SnowflakeDatabaseConfig.from_env(os.environ, database="DW", secrets=cofre)

BigQuery, Redshift, Glue, Synapse e Fabric seguem o mesmo molde (``BigQueryConfig``, ``RedshiftConfig``,
``GlueConfig``, ``SynapseConfig``, ``FabricWarehouseConfig``). Tabela Delta usa o cliente do lake, como o Parquet.

Lake em disco (dev e CI) é ``LocalConfig.from_env(environ, container)``, com
``LAKE_LOCAL_ROOT`` no ambiente recebido, ou ``LocalContainer(root, container)``.

Nada aqui cria SparkSession, abre conexão ou lê segredo no import, e nenhuma
mensagem de erro traz valor de segredo.

Variáveis (só nomes ficam no código; ``daedaluspy doctor`` diz quais estão definidas):

=================================== ===================================================
LAKE_LOCAL_ROOT                     pasta do lake local (dev/CI), lida por LocalConfig.from_env
AZURE_ACCESS, AWS_ACCESS, GOOGLE_ACCESS, DATABRICKS_ACCESS, SNOWFLAKE_ACCESS, MSSQL_ACCESS, SYNAPSE_ACCESS,
FABRIC_WAREHOUSE_ACCESS             app (app registration ou equivalente) ou user (OAuth da pessoa); as variáveis
                                    de cada modo estão em docs/clouds.md do DaedalusPy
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
DATABRICKS_HTTP_PATH                SQL warehouse das tabelas do Unity Catalog, com DATABRICKS_HOST e DATABRICKS_CLIENT_ID
BIGQUERY_LOCATION                   região dos datasets do BigQuery (ex.: southamerica-east1)
REDSHIFT_HOST, REDSHIFT_PORT        Redshift, com REDSHIFT_USER (REDSHIFT_PASSWORD no cofre) ou o papel IAM
REDSHIFT_WORKGROUP, REDSHIFT_CLUSTER  de onde o papel IAM tira a credencial temporária (serverless ou cluster)
SYNAPSE_HOST, SYNAPSE_USER          SQL pool dedicado (sem usuário: managed identity; SYNAPSE_PASSWORD no cofre)
FABRIC_WAREHOUSE_HOST               endpoint SQL do Warehouse do Fabric (sem usuário: managed identity)
SECRETS_PROVIDER                    keyvault | synapse | fabric | aws | gcp | databricks | env (dev),
                                    lida por secret_provider_from_env(environ)
=================================== ===================================================
"""
from __future__ import annotations

import contextlib
import json
import os
import struct
import sys
from dataclasses import MISSING, Field, dataclass, field, fields
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, ClassVar, Dict, Mapping, Optional, Tuple
from urllib.parse import urlsplit

from ..data.base import (
    DatabricksVolume,
    LocalContainer,
    SnowflakeStage,
    SparkCatalog,
    SparkFileSystem,
    StorageError,
)
from ..data.base.clouds import onelake_item, require_plain_workspace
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


# --- a credencial do pipeline -------------------------------------------------------


class Access(Enum):
    """Com que credencial o pipeline age na plataforma. Sem ``access``, vale a identidade do ambiente ou o cofre."""

    APP = "app"    # app registration, ou o equivalente: service principal, service account, access key, client OAuth
    USER = "user"  # OAuth com a própria pessoa, pelo navegador da máquina dela; não serve para job agendado


def _access(environ: Mapping[str, str], variable: str, access: Optional[Access]) -> Optional[Access]:
    """O ``access`` recebido; sem ele, o da variável da plataforma; sem os dois, ``None`` (a ordem do ``from_env``)."""
    if access is not None:
        if not isinstance(access, Access):
            raise ConfigError(f"access inválido: {access!r}. Use Access.APP ou Access.USER.")
        return access
    text = _get(environ, variable)
    if text is None:
        return None
    try:
        return Access(text.lower())
    except ValueError:
        raise ConfigError(f"{variable} deve ser app (app registration) ou user (OAuth da pessoa).") from None


def _needed(environ: Mapping[str, str], access: Access, *names: str) -> Tuple[str, ...]:
    """As variáveis que o ``access`` pede; a mensagem diz todas as que faltam de uma vez."""
    values = {name: _get(environ, name) for name in names}
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ConfigError(f"Acesso '{access.value}' incompleto: defina {', '.join(missing)}.")
    return tuple(str(value) for value in values.values())


def _login(what: str, sign_in: Callable[[], Any]) -> Any:
    """O login da pessoa. O que o SDK escreve vai para o stderr (o stdout é do ``--json``); no erro sai só o tipo."""
    try:
        with contextlib.redirect_stdout(sys.stderr):
            return sign_in()
    except Exception as exc:  # o texto do SDK pode trazer código ou token do login
        raise ConfigError(f"O login {what} não terminou ({type(exc).__name__}). Ele abre o navegador da máquina que roda o "
                          "pipeline: em servidor ou job agendado, use Access.APP.") from None


_STORAGE_SCOPE = "https://storage.azure.com/.default"


def _entra_credential(environ: Mapping[str, str], access: Access, secrets: Optional[SecretProvider], extra: str,
                      scope: str) -> Any:
    """A credencial do Entra ID: o app registration com o secret do cofre, ou a pessoa pelo navegador."""
    tenant, client_id = _needed(environ, access, "AZURE_APP_TENANT", "AZURE_APP_CLIENT_ID")
    identity = _import("azure.identity", extra, "azure-identity")
    if access is Access.USER:
        person = identity.InteractiveBrowserCredential(tenant_id=tenant, client_id=client_id)
        _login("do Entra ID", lambda: person.authenticate(scopes=[scope]))  # um login só, na abertura; depois o SDK renova
        return person
    secret = _vault(secrets, "AZURE_APP_CLIENT_SECRET").get_secret("AZURE_APP_CLIENT_SECRET")
    return identity.ClientSecretCredential(tenant_id=tenant, client_id=client_id, client_secret=secret)


def _aws_session(environ: Mapping[str, str], access: Optional[Access], secrets: Optional[SecretProvider], extra: str,
                 region: Optional[str]) -> Any:
    """A sessão do boto3: a cadeia padrão, a access key da aplicação ou o login do IAM Identity Center."""
    session = _import("boto3", extra, "boto3").session.Session
    if access is None:
        return session(region_name=region)
    if access is Access.APP:
        (key,) = _needed(environ, access, "AWS_ACCESS_KEY_ID")
        secret = _vault(secrets, "AWS_SECRET_ACCESS_KEY").get_secret("AWS_SECRET_ACCESS_KEY")
        return session(aws_access_key_id=key, aws_secret_access_key=secret, region_name=region)
    (profile,) = _needed(environ, access, "AWS_PROFILE")
    try:
        opened = session(profile_name=profile, region_name=region)
        credentials = opened.get_credentials()
        if credentials is not None:
            credentials.get_frozen_credentials()
    except Exception as exc:  # perfil que não existe, login vencido: o tipo basta
        raise ConfigError(f"O perfil de AWS_PROFILE não tem login válido ({type(exc).__name__}): rode "
                          f"'aws sso login --profile {profile}'.") from None
    if credentials is None or credentials.method in ("shared-credentials-file", "config-file", "env"):
        raise ConfigError("O perfil de AWS_PROFILE não usa o login da pessoa: configure com 'aws configure sso', ou use "
                          "Access.APP para access key.")
    return opened


_GOOGLE_SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)
_LOGIN_SECONDS = 300  # o mesmo limite do azure-identity: login abandonado não prende o processo


def _google_credentials(environ: Mapping[str, str], access: Access, secrets: Optional[SecretProvider], extra: str) -> Any:
    """A service account com a chave do cofre, ou a pessoa pelo client OAuth do tipo desktop."""
    if access is Access.APP:
        text = _vault(secrets, "GOOGLE_SERVICE_ACCOUNT_KEY").get_secret("GOOGLE_SERVICE_ACCOUNT_KEY")
        module = _import("google.oauth2.service_account", extra, "google-auth")
        try:
            return module.Credentials.from_service_account_info(json.loads(text), scopes=list(_GOOGLE_SCOPES))
        except (ValueError, TypeError, AttributeError):  # sem "from exc": o texto do parser pode citar a chave
            raise ConfigError("GOOGLE_SERVICE_ACCOUNT_KEY não é o JSON de uma chave de service account (o valor não é "
                              "mostrado).") from None
    (client_id,) = _needed(environ, access, "GOOGLE_APP_CLIENT_ID")
    secret = _vault(secrets, "GOOGLE_APP_CLIENT_SECRET").get_secret("GOOGLE_APP_CLIENT_SECRET")
    flow = _import("google_auth_oauthlib.flow", extra, "google-auth-oauthlib").InstalledAppFlow.from_client_config(
        {"installed": {"client_id": client_id, "client_secret": secret, "redirect_uris": ["http://localhost"],
                       "auth_uri": "https://accounts.google.com/o/oauth2/auth",
                       "token_uri": "https://oauth2.googleapis.com/token"}}, scopes=list(_GOOGLE_SCOPES))
    return _login("do Google", lambda: flow.run_local_server(port=0, timeout_seconds=_LOGIN_SECONDS))


_DATABRICKS_LOGIN = "databricks-cli"  # o client público do SDK: sem ele, o SDK usaria o service principal do ambiente


def _databricks_workspace(environ: Mapping[str, str], access: Access, secrets: Optional[SecretProvider], extra: str) -> Any:
    """``WorkspaceClient`` com o service principal (OAuth M2M) ou com a pessoa (OAuth U2M, pelo navegador)."""
    if access is Access.APP:
        host, client_id = _needed(environ, access, "DATABRICKS_HOST", "DATABRICKS_CLIENT_ID")
        settings = {"client_id": client_id, "auth_type": "oauth-m2m",
                    "client_secret": _vault(secrets, "DATABRICKS_CLIENT_SECRET").get_secret("DATABRICKS_CLIENT_SECRET")}
    else:
        (host,) = _needed(environ, access, "DATABRICKS_HOST")
        settings = {"auth_type": "external-browser", "client_id": _DATABRICKS_LOGIN}
    client = _import("databricks.sdk", extra, "databricks-sdk").WorkspaceClient
    if access is Access.USER:
        return _login("do Databricks", lambda: client(host=host, **settings))
    return client(host=host, **settings)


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
        "AZURE_ACCESS": "app (app registration) ou user (OAuth da pessoa); sem ela, a identidade do ambiente",
        "AZURE_APP_TENANT": "tenant do app registration (com AZURE_ACCESS)",
        "AZURE_APP_CLIENT_ID": "client id do app registration (com AZURE_ACCESS)",
    }
    secrets = {
        "AZURE_STORAGE_CONNECTION_STRING": "connection string (Azurite ou chave de conta), do cofre",
        "AZURE_APP_CLIENT_SECRET": "secret do app registration, do cofre (AZURE_ACCESS=app)",
    }

    def container_client(self, account_url: str, container: str) -> Any:
        """``ContainerClient`` do container, com o service principal desta config (``credential()``)."""
        blob = _import("azure.storage.blob", "azure", "azure-storage-blob")
        if not isinstance(account_url, str) or not account_url.startswith("https://"):
            raise ConfigError("account_url do Azure: https://<conta>.blob.core.windows.net.")
        return blob.ContainerClient(account_url, container_name=_container(container), credential=self.credential())

    def spark_file_system(self, spark: Any, container: str, account: str) -> SparkFileSystem:
        """Lake pelo Spark em ``abfss://``, com o app registration desta config no lugar da identidade do cluster.

        Chame antes de o Spark abrir a conta: o Hadoop guarda o acesso já aberto. Só no Spark clássico.
        """
        lake = self.from_spark(spark, container, account)
        host = f"{account}.dfs.core.windows.net"
        hadoop = spark.sparkContext._jsc.hadoopConfiguration()  # vale nos nós e não aparece em spark.conf
        for key, value in (
            ("account.auth.type", "OAuth"),
            ("account.oauth.provider.type", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"),
            ("account.oauth2.client.endpoint", f"https://login.microsoftonline.com/{self.AZURE_APP_TENANT}/oauth2/token"),
            ("account.oauth2.client.id", self.AZURE_APP_CLIENT_ID),
            ("account.oauth2.client.secret", self.AZURE_APP_CLIENT_SECRET),
        ):
            hadoop.set(f"fs.azure.{key}.{host}", value)
        return lake

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``ContainerClient`` do container pelo ambiente recebido, com a credencial de ``access`` se vier."""
        name = _container(container)
        chosen = _access(environ, "AZURE_ACCESS", access)
        blob = _import("azure.storage.blob", "azure", "azure-storage-blob")
        account_url = _get(environ, "AZURE_STORAGE_ACCOUNT_URL")
        if chosen is not None:
            (account_url,) = _needed(environ, chosen, "AZURE_STORAGE_ACCOUNT_URL")
            return blob.ContainerClient(account_url, container_name=name,
                                        credential=_entra_credential(environ, chosen, secrets, cls.extra, _STORAGE_SCOPE))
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
        "AZURE_ACCESS": "app (app registration) ou user (OAuth da pessoa); sem ela, a identidade do ambiente",
        "AZURE_APP_TENANT": "tenant do app registration (com AZURE_ACCESS)",
        "AZURE_APP_CLIENT_ID": "client id do app registration (com AZURE_ACCESS)",
    }
    secrets = {"AZURE_APP_CLIENT_SECRET": "secret do app registration, do cofre (AZURE_ACCESS=app)"}
    BLOB_ENDPOINT: ClassVar[str] = "https://onelake.blob.fabric.microsoft.com"
    DFS_HOST: ClassVar[str] = "onelake.dfs.fabric.microsoft.com"

    @classmethod
    def from_env(cls, environ: Mapping[str, str], workspace: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``ContainerClient`` do workspace no OneLake, com a identidade do Fabric ou a credencial de ``access``."""
        chosen = _access(environ, "AZURE_ACCESS", access)
        name = _container(workspace, "workspace")
        blob = _import("azure.storage.blob", "azure", "azure-storage-blob")
        if chosen is not None:
            return blob.ContainerClient(cls.BLOB_ENDPOINT, container_name=name,
                                        credential=_entra_credential(environ, chosen, secrets, cls.extra, _STORAGE_SCOPE))
        identity = _import("azure.identity", "azure", "azure-identity")
        credential = identity.DefaultAzureCredential(exclude_interactive_browser_credential=True)
        return blob.ContainerClient(cls.BLOB_ENDPOINT, container_name=name, credential=credential)

    @classmethod
    def from_spark(cls, spark: Any, workspace: str, lakehouse: str) -> SparkFileSystem:
        """Lake pelo Spark do Fabric (``abfss://<workspace>@onelake.dfs.fabric.microsoft.com/...``)."""
        name = _container(workspace, "workspace")
        item = _container(lakehouse, "lakehouse")
        return SparkFileSystem(_spark_session(spark), f"abfss://{require_plain_workspace(name)}@{cls.DFS_HOST}/"
                                                      f"{onelake_item(name, item)}/Files")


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
        "AWS_ACCESS": "app (access key da aplicação) ou user (login do IAM Identity Center); sem ela, o papel IAM",
        "AWS_ACCESS_KEY_ID": "access key da aplicação (AWS_ACCESS=app)",
    }
    secrets = {"AWS_SECRET_ACCESS_KEY": "secret da access key, do cofre (AWS_ACCESS=app)"}

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Bucket`` do boto3, na região do ambiente recebido (AWS_REGION ou AWS_DEFAULT_REGION)."""
        name = _container(container)
        session = _aws_session(environ, _access(environ, "AWS_ACCESS", access), secrets, cls.extra,
                               _get(environ, "AWS_REGION") or _get(environ, "AWS_DEFAULT_REGION"))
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
        "GOOGLE_ACCESS": "app (chave da service account) ou user (OAuth da pessoa); sem ela, a service account do job",
        "GOOGLE_APP_CLIENT_ID": "client OAuth do tipo desktop (GOOGLE_ACCESS=user)",
    }
    secrets = {
        "GOOGLE_SERVICE_ACCOUNT_KEY": "JSON da chave da service account, do cofre (GOOGLE_ACCESS=app)",
        "GOOGLE_APP_CLIENT_SECRET": "secret do client OAuth, do cofre (GOOGLE_ACCESS=user)",
    }

    @classmethod
    def from_env(cls, environ: Mapping[str, str], container: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Bucket`` do google-cloud-storage, no projeto do ambiente recebido (GOOGLE_CLOUD_PROJECT)."""
        name = _container(container)
        storage = _import("google.cloud.storage", "gcp", "google-cloud-storage")
        project = _get(environ, "GOOGLE_CLOUD_PROJECT")
        chosen = _access(environ, "GOOGLE_ACCESS", access)
        if chosen is not None:
            (project,) = _needed(environ, chosen, "GOOGLE_CLOUD_PROJECT")
            return storage.Client(project=project, credentials=_google_credentials(environ, chosen, secrets, cls.extra)).bucket(name)
        return storage.Client(project=project).bucket(name)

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
        "DATABRICKS_ACCESS": "app (service principal) ou user (OAuth da pessoa)",
    }
    secrets = {"DATABRICKS_CLIENT_SECRET": "secret do service principal, do cofre (fora do cluster)"}

    @classmethod
    def from_env(cls, environ: Mapping[str, str], volume: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``DatabricksVolume`` do volume (``catalogo.schema.volume``), pelo ambiente recebido."""
        name = _container(volume, "volume (catalogo.schema.volume)")
        chosen = _access(environ, "DATABRICKS_ACCESS", access)
        if chosen is not None:  # também no cluster: o volume montado usaria a identidade dele, não a pedida
            return DatabricksVolume(name, workspace=_databricks_workspace(environ, chosen, secrets, cls.extra))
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
        "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "AWS, AZURE ou GCP (com WORKLOAD_IDENTITY)",
        "SNOWFLAKE_ACCESS": "app (client OAuth do app registration) ou user (OAuth da pessoa), no lugar de SNOWFLAKE_AUTHENTICATOR",
        "SNOWFLAKE_OAUTH_CLIENT_ID": "client id do app registration (SNOWFLAKE_ACCESS=app)",
        "SNOWFLAKE_OAUTH_TOKEN_URL": "endereço do token no provedor de identidade (SNOWFLAKE_ACCESS=app)",
        "SNOWFLAKE_OAUTH_SCOPE": "escopo do token (SNOWFLAKE_ACCESS=app)",
    }
    secrets = {
        "SNOWFLAKE_PRIVATE_KEY": "chave privada PEM do usuário de serviço, do cofre (SNOWFLAKE_JWT)",
        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "senha da chave privada, se houver",
        "SNOWFLAKE_OAUTH_CLIENT_SECRET": "secret do app registration, do cofre (SNOWFLAKE_ACCESS=app)",
    }

    @classmethod
    def connect(cls, environ: Mapping[str, str], secrets: Optional[SecretProvider] = None,
                database: Optional[str] = None, access: Optional[Access] = None) -> Any:
        """Conexão do snowflake-connector-python pelo ambiente recebido, sem senha, no banco ``database`` se vier."""
        connector = _import("snowflake.connector", "snowflake", "snowflake-connector-python")
        account = _get(environ, "SNOWFLAKE_ACCOUNT")
        if not account:
            raise ConfigError("Defina SNOWFLAKE_ACCOUNT.")
        params: Dict[str, Any] = {"account": account}
        if database:
            params["database"] = database
        for key, var in (("role", "SNOWFLAKE_ROLE"), ("warehouse", "SNOWFLAKE_WAREHOUSE")):
            if _get(environ, var):
                params[key] = _get(environ, var)
        chosen = _access(environ, "SNOWFLAKE_ACCESS", access)
        if chosen is Access.USER:  # a integração SNOWFLAKE$LOCAL_APPLICATION já vem na conta: nada a registrar
            if _get(environ, "SNOWFLAKE_USER"):
                params["user"] = _get(environ, "SNOWFLAKE_USER")
            return _login("do Snowflake", lambda: connector.connect(authenticator="OAUTH_AUTHORIZATION_CODE", **params))
        if chosen is Access.APP:
            client_id, token_url, scope = _needed(
                environ, chosen, "SNOWFLAKE_OAUTH_CLIENT_ID", "SNOWFLAKE_OAUTH_TOKEN_URL", "SNOWFLAKE_OAUTH_SCOPE")
            if urlsplit(token_url).scheme != "https":
                raise ConfigError("SNOWFLAKE_OAUTH_TOKEN_URL precisa começar com https://: o secret vai nesse pedido.")
            secret = _vault(secrets, "SNOWFLAKE_OAUTH_CLIENT_SECRET").get_secret("SNOWFLAKE_OAUTH_CLIENT_SECRET")
            return connector.connect(authenticator="OAUTH_CLIENT_CREDENTIALS", oauth_client_id=client_id,
                                     oauth_client_secret=secret, oauth_token_request_url=token_url, oauth_scope=scope, **params)
        authenticator = (_get(environ, "SNOWFLAKE_AUTHENTICATOR") or "SNOWFLAKE_JWT").upper()
        if authenticator == "WORKLOAD_IDENTITY":
            provider = _get(environ, "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER")
            if provider not in ("AWS", "AZURE", "GCP"):
                raise ConfigError("SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER deve ser AWS, AZURE ou GCP.")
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
    def from_env(cls, environ: Mapping[str, str], stage: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``SnowflakeStage`` do stage (``banco.schema.stage``), pela conexão do ambiente recebido."""
        name = _container(stage, "stage (banco.schema.stage)")
        return SnowflakeStage(cls.connect(environ, secrets, access=access), name)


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
        "MSSQL_USER": "usuário, ou client id do service principal, ou da managed identity com ActiveDirectoryMsi; sem ele vale a do sistema",
        "MSSQL_AUTHENTICATION": "modo do Entra ID (padrão ActiveDirectoryMsi sem usuário; ActiveDirectoryServicePrincipal)",
        "MSSQL_DRIVER": "driver ODBC instalado (padrão ODBC Driver 18 for SQL Server)",
        "MSSQL_TRUST_SERVER_CERTIFICATE": "yes aceita certificado próprio (só dev)",
        "MSSQL_ACCESS": "app (app registration) ou user (OAuth da pessoa)",
        "AZURE_APP_TENANT": "tenant do app registration (MSSQL_ACCESS=user)",
        "AZURE_APP_CLIENT_ID": "client id do app registration (MSSQL_ACCESS=user)",
    }
    secrets = {"MSSQL_PASSWORD": "senha do usuário ou secret do service principal, do cofre"}
    ENTRA_SCOPE: ClassVar[str] = "https://database.windows.net/.default"
    ACCESS_TOKEN: ClassVar[int] = 1256  # SQL_COPT_SS_ACCESS_TOKEN, do driver ODBC da Microsoft

    def engine(self) -> Any:
        """O ``Engine`` do banco MSSQL_NAME, com o usuário e a senha desta config."""
        return self._connect(self.MSSQL_HOST, self.MSSQL_PORT, self.MSSQL_NAME, {"driver": self.MSSQL_DRIVER},
                             self.MSSQL_USER, self.MSSQL_PASSWORD)

    @staticmethod
    def _connect(host: str, port: int, database: str, query: Dict[str, str], user: Optional[str],
                 password: Optional[str], **options: Any) -> Any:
        _import("pyodbc", "tsql", "pyodbc e o driver ODBC do SQL Server")
        url = _import("sqlalchemy", "tsql", "sqlalchemy").URL.create(
            "mssql+pyodbc", username=user, password=password, host=host, port=port, database=database, query=query)
        return _engine(url, "tsql", fast_executemany=True, **options)

    @classmethod
    def from_env(cls, environ: Mapping[str, str], database: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Engine`` do SQL Server pelo ambiente recebido: managed identity, usuário com a senha do cofre, ou ``access``."""
        return cls._from_variables("MSSQL", "SQL Server", environ, database, secrets, access)

    @classmethod
    def _from_variables(cls, prefix: str, label: str, environ: Mapping[str, str], database: str,
                        secrets: Optional[SecretProvider], access: Optional[Access], **options: Any) -> Any:
        """O ``Engine`` com as variáveis ``<prefix>_*``: SQL Server, Synapse e Fabric falam o mesmo protocolo."""
        name = _container(database, "banco")
        host = _get(environ, f"{prefix}_HOST")
        if not host:
            raise ConfigError(f"{label} não configurado: defina {prefix}_HOST (e {prefix}_USER, se não usar managed identity).")
        chosen = _access(environ, f"{prefix}_ACCESS", access)
        user, authentication = _get(environ, f"{prefix}_USER"), _get(environ, f"{prefix}_AUTHENTICATION")
        if chosen is Access.APP:
            (user,), authentication = _needed(environ, chosen, f"{prefix}_USER"), "ActiveDirectoryServicePrincipal"
        elif chosen is Access.USER:  # o token vai na conexão: o driver ODBC só abre o navegador no Windows
            user = authentication = None
        managed = (authentication or "").lower() in ("activedirectorymsi", "activedirectorymanagedidentity")
        password = _vault(secrets, f"{prefix}_PASSWORD").get_secret(f"{prefix}_PASSWORD") if user and not managed else None
        query = {"driver": _get(environ, f"{prefix}_DRIVER") or "ODBC Driver 18 for SQL Server"}
        if chosen is not Access.USER and (authentication or not user):
            query["Authentication"] = authentication or "ActiveDirectoryMsi"
        trust = _get(environ, f"{prefix}_TRUST_SERVER_CERTIFICATE")
        if trust:
            query["TrustServerCertificate"] = trust
        port = _port(environ, f"{prefix}_PORT") or 1433
        if chosen is not Access.USER:
            return cls._connect(host, port, name, query, user, password, **options)
        credential = _entra_credential(environ, chosen, secrets, cls.extra, cls.ENTRA_SCOPE)
        engine = cls._connect(host, port, name, query, None, None, **options)

        def with_token(_dialect: Any, _record: Any, args: Any, params: Dict[str, Any]) -> None:
            """Cada conexão nova leva um token válido, que a credencial renova sozinha."""
            args[0] = args[0].replace(";Trusted_Connection=Yes", "")  # o driver recusa os dois juntos
            token = credential.get_token(cls.ENTRA_SCOPE).token.encode("utf-16-le")
            params["attrs_before"] = {cls.ACCESS_TOKEN: struct.pack(f"<I{len(token)}s", len(token), token)}

        _import("sqlalchemy.event", cls.extra, "sqlalchemy").listen(engine, "do_connect", with_token)
        return engine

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


class UnityCatalogConfig(CloudConfig):
    """Tabelas do Unity Catalog: pelo Spark do notebook ou do job, ou por um SQL warehouse, sem Spark."""

    cloud = "unity"
    extra = "unity"
    packages = ("databricks-sql-connector", "databricks-sqlalchemy", "databricks-sdk")
    variables = {
        "DATABRICKS_HOST": "workspace",
        "DATABRICKS_HTTP_PATH": "SQL warehouse (/sql/1.0/warehouses/<id>)",
        "DATABRICKS_CLIENT_ID": "service principal OAuth M2M",
        "DATABRICKS_ACCESS": "app (service principal) ou user (OAuth da pessoa)",
    }
    secrets = {"DATABRICKS_CLIENT_SECRET": "secret do service principal, do cofre"}

    @classmethod
    def from_env(cls, environ: Mapping[str, str], catalog: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Engine`` do SQL warehouse no catálogo ``catalog``, com o service principal ou, em ``Access.USER``, a pessoa."""
        name = _container(catalog, "catálogo")
        person = _access(environ, "DATABRICKS_ACCESS", access) is Access.USER
        names = ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH") + (() if person else ("DATABRICKS_CLIENT_ID",))
        values = {n: _get(environ, n) for n in names}
        missing = [n for n, value in values.items() if not value]
        if missing:
            raise ConfigError(f"SQL warehouse não configurado: defina {', '.join(missing)}"
                              f"{'' if person else ', com DATABRICKS_CLIENT_SECRET no cofre'}. No notebook ou no job, use UnityCatalogConfig.from_spark(spark, catalog).")
        host = str(values["DATABRICKS_HOST"]).removeprefix("https://").rstrip("/")
        secret = None if person else _vault(secrets, "DATABRICKS_CLIENT_SECRET").get_secret("DATABRICKS_CLIENT_SECRET")
        _import("databricks.sqlalchemy", cls.extra, "databricks-sqlalchemy")
        core = _import("databricks.sdk.core", cls.extra, "databricks-sdk")
        signed_in = _login("do Databricks", lambda: core.Config(
            host=f"https://{host}", auth_type="external-browser", client_id=_DATABRICKS_LOGIN)) if person else None

        def credentials() -> Any:
            if signed_in is not None:  # um login só; o SDK renova o token em cada pedido
                return signed_in.authenticate
            return core.oauth_service_principal(
                core.Config(host=f"https://{host}", client_id=values["DATABRICKS_CLIENT_ID"], client_secret=secret))

        url = _import("sqlalchemy", cls.extra, "sqlalchemy").URL.create(
            "databricks", host=host, query={"http_path": str(values["DATABRICKS_HTTP_PATH"]), "catalog": name})
        return _engine(url, cls.extra, connect_args={"credentials_provider": credentials})

    @classmethod
    def from_spark(cls, spark: Any, catalog: str) -> SparkCatalog:
        """O catálogo pela sessão do Spark do Databricks, inclusive serverless, com a identidade do job."""
        return SparkCatalog(_spark_session(spark), _container(catalog, "catálogo"))

    @classmethod
    def from_local(cls, environ: Mapping[str, str], catalog: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, catalog, cls.extra)


class SnowflakeDatabaseConfig(SnowflakeConfig):
    """Tabelas do Snowflake, com as mesmas variáveis do stage (aqui SNOWFLAKE_WAREHOUSE é obrigatória)."""

    cloud = "snowflake_db"

    @classmethod
    def from_env(cls, environ: Mapping[str, str], database: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """Conexão do snowflake-connector-python no banco ``database``, pelo ambiente recebido."""
        name = _container(database, "banco")
        if not _get(environ, "SNOWFLAKE_WAREHOUSE"):
            raise ConfigError("Defina SNOWFLAKE_WAREHOUSE: ler e gravar tabela usa um warehouse.")
        return cls.connect(environ, secrets, database=name, access=access)

    @classmethod
    def from_local(cls, environ: Mapping[str, str], database: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, database, cls.extra)


class BigQueryConfig(CloudConfig):
    """Tabelas do BigQuery, com a service account do job (ADC ou Workload Identity)."""

    cloud = "bigquery"
    extra = "bigquery"
    packages = ("google-cloud-bigquery",)
    variables = {
        "BIGQUERY_LOCATION": "região dos datasets (ex.: southamerica-east1); sem ela vale o padrão do projeto",
        "GOOGLE_APPLICATION_CREDENTIALS": "arquivo de credencial (só dev; no job vale a service account)",
        "GOOGLE_ACCESS": "app (chave da service account) ou user (OAuth da pessoa); sem ela, a service account do job",
        "GOOGLE_APP_CLIENT_ID": "client OAuth do tipo desktop (GOOGLE_ACCESS=user)",
    }
    secrets = {
        "GOOGLE_SERVICE_ACCOUNT_KEY": "JSON da chave da service account, do cofre (GOOGLE_ACCESS=app)",
        "GOOGLE_APP_CLIENT_SECRET": "secret do client OAuth, do cofre (GOOGLE_ACCESS=user)",
    }

    @classmethod
    def from_env(cls, environ: Mapping[str, str], project: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Client`` do google-cloud-bigquery no projeto ``project``."""
        name = _container(project, "projeto")
        location = _get(environ, "BIGQUERY_LOCATION")
        client = _import("google.cloud.bigquery", cls.extra, "google-cloud-bigquery").Client
        chosen = _access(environ, "GOOGLE_ACCESS", access)
        if chosen is not None:
            return client(project=name, location=location, credentials=_google_credentials(environ, chosen, secrets, cls.extra))
        return client(project=name, location=location)

    @classmethod
    def from_local(cls, environ: Mapping[str, str], project: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, project, cls.extra)


class RedshiftConfig(CloudConfig):
    """Tabelas do Amazon Redshift: credencial temporária do papel IAM, ou usuário com a senha do cofre."""

    cloud = "redshift"
    extra = "redshift"
    packages = ("sqlalchemy", "sqlalchemy-redshift", "psycopg2-binary", "boto3")
    variables = {
        "REDSHIFT_HOST": "endpoint do cluster ou do workgroup",
        "REDSHIFT_PORT": "porta (padrão 5439)",
        "REDSHIFT_WORKGROUP": "workgroup do Redshift Serverless, para a credencial temporária do papel IAM",
        "REDSHIFT_CLUSTER": "cluster provisionado, para a credencial temporária do papel IAM",
        "REDSHIFT_USER": "usuário de serviço, no lugar do papel IAM",
        "AWS_REGION": "região do Redshift",
        "AWS_PROFILE": "perfil do aws configure sso (AWS_ACCESS=user)",
        "AWS_ACCESS": "app (access key da aplicação) ou user (login do IAM Identity Center); sem ela, o papel IAM",
        "AWS_ACCESS_KEY_ID": "access key da aplicação (AWS_ACCESS=app)",
    }
    secrets = {
        "REDSHIFT_PASSWORD": "senha do usuário de serviço, do cofre (só com REDSHIFT_USER)",
        "AWS_SECRET_ACCESS_KEY": "secret da access key, do cofre (AWS_ACCESS=app)",
    }

    @classmethod
    def from_env(cls, environ: Mapping[str, str], database: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Engine`` do banco ``database`` pelo ambiente recebido. O TLS é o do dialeto, que confere o certificado."""
        name = _container(database, "banco")
        host, user = _get(environ, "REDSHIFT_HOST"), _get(environ, "REDSHIFT_USER")
        chosen = _access(environ, "AWS_ACCESS", access)
        if chosen is not None:  # quem age é a credencial pedida, não o usuário do banco
            user = None
        workgroup, cluster = _get(environ, "REDSHIFT_WORKGROUP"), _get(environ, "REDSHIFT_CLUSTER")
        if not host or not (user or workgroup or cluster):
            raise ConfigError("Redshift não configurado: defina REDSHIFT_HOST e REDSHIFT_WORKGROUP ou REDSHIFT_CLUSTER (papel "
                              "IAM), ou REDSHIFT_USER com o segredo REDSHIFT_PASSWORD no cofre.")
        password = _vault(secrets, "REDSHIFT_PASSWORD").get_secret("REDSHIFT_PASSWORD") if user else None
        _import("sqlalchemy_redshift", cls.extra, "sqlalchemy-redshift")
        url = _import("sqlalchemy", cls.extra, "sqlalchemy").URL.create(
            "redshift+psycopg2", username=user, password=password, host=host, port=_port(environ, "REDSHIFT_PORT") or 5439,
            database=name)
        engine = _engine(url, cls.extra)
        if not user:
            session = _aws_session(environ, chosen, secrets, cls.extra, _get(environ, "AWS_REGION"))

            def temporary(_dialect: Any, _record: Any, _args: Any, params: Dict[str, Any]) -> None:
                """Cada conexão nova pede a própria credencial, que vale por pouco tempo."""
                if workgroup:
                    got = session.client("redshift-serverless").get_credentials(workgroupName=workgroup, dbName=name)
                    params.update(user=got["dbUser"], password=got["dbPassword"])
                else:
                    got = session.client("redshift").get_cluster_credentials_with_iam(ClusterIdentifier=cluster, DbName=name)
                    params.update(user=got["DbUser"], password=got["DbPassword"])
                register_secret(params["password"])

            _import("sqlalchemy.event", cls.extra, "sqlalchemy").listen(engine, "do_connect", temporary)
        return engine

    @classmethod
    def from_local(cls, environ: Mapping[str, str], database: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, database, cls.extra)


class GlueConfig(CloudConfig):
    """Tabelas Iceberg no catálogo do AWS Glue, com os arquivos num bucket do S3 e o papel IAM do job."""

    cloud = "glue"
    extra = "glue"
    packages = ("pyiceberg", "boto3")
    variables = {
        "AWS_REGION": "região do Glue e do bucket",
        "AWS_PROFILE": "perfil do aws configure sso (AWS_ACCESS=user)",
        "AWS_ACCESS": "app (access key da aplicação) ou user (login do IAM Identity Center); sem ela, o papel IAM",
        "AWS_ACCESS_KEY_ID": "access key da aplicação (AWS_ACCESS=app)",
        "GLUE_CATALOG_ID": "conta dona do catálogo, se não for a do job (opcional)",
        "AWS_ENDPOINT_URL_GLUE": "endpoint alternativo do Glue (LocalStack em dev)",
        "AWS_ENDPOINT_URL_S3": "endpoint alternativo do S3 (MinIO/LocalStack em dev)",
    }
    secrets = {"AWS_SECRET_ACCESS_KEY": "secret da access key, do cofre (AWS_ACCESS=app)"}

    @classmethod
    def from_env(cls, environ: Mapping[str, str], bucket: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Catalog`` do pyiceberg sobre o Glue; as tabelas ficam em ``s3://<bucket>/<banco>.db/<tabela>``."""
        name = _container(bucket, "bucket")
        properties = {"type": "glue", "warehouse": f"s3://{name}"}
        for key, variable in (("glue.region", "AWS_REGION"), ("s3.region", "AWS_REGION"), ("glue.id", "GLUE_CATALOG_ID"),
                              ("glue.endpoint", "AWS_ENDPOINT_URL_GLUE"), ("s3.endpoint", "AWS_ENDPOINT_URL_S3")):
            value = _get(environ, variable)
            if value:
                properties[key] = value
        chosen = _access(environ, "AWS_ACCESS", access)
        if chosen is None:
            _import("boto3", cls.extra, "boto3")
        else:  # o pyiceberg usa a mesma credencial no Glue e no S3; a da pessoa vale até o login vencer
            keys = _aws_session(environ, chosen, secrets, cls.extra, _get(environ, "AWS_REGION")).get_credentials().get_frozen_credentials()
            for part, value in (("access-key-id", keys.access_key), ("secret-access-key", keys.secret_key), ("session-token", keys.token)):
                if value:
                    properties[f"client.{part}"] = value
                    if part != "access-key-id":
                        register_secret(value)
        return _import("pyiceberg.catalog", cls.extra, "pyiceberg[pyarrow,glue]").load_catalog(name, **properties)

    @classmethod
    def from_local(cls, environ: Mapping[str, str], bucket: str) -> Any:
        """Catálogo local (sqlite e arquivos em disco) do dev e do CI, em ``LAKE_LOCAL_ROOT/_iceberg``."""
        return IcebergConfig.from_local(environ, bucket)


class SynapseConfig(CloudConfig):
    """Tabelas do SQL pool dedicado do Azure Synapse."""

    cloud = "synapse_sql"
    extra = "tsql"
    packages = ("sqlalchemy", "pyodbc")
    variables = {
        "SYNAPSE_HOST": "endpoint do SQL pool dedicado (<workspace>.sql.azuresynapse.net)",
        "SYNAPSE_USER": "client id do service principal, ou da managed identity com ActiveDirectoryMsi; sem ele vale a do sistema",
        "SYNAPSE_AUTHENTICATION": "modo do Entra ID (padrão ActiveDirectoryMsi sem usuário; ActiveDirectoryServicePrincipal)",
        "SYNAPSE_DRIVER": "driver ODBC instalado (padrão ODBC Driver 18 for SQL Server)",
        "SYNAPSE_ACCESS": "app (app registration) ou user (OAuth da pessoa)",
        "AZURE_APP_TENANT": "tenant do app registration (SYNAPSE_ACCESS=user)",
        "AZURE_APP_CLIENT_ID": "client id do app registration (SYNAPSE_ACCESS=user)",
    }
    secrets = {"SYNAPSE_PASSWORD": "secret do service principal, do cofre (só com SYNAPSE_USER)"}
    PREFIX: ClassVar[str] = "SYNAPSE"
    LABEL: ClassVar[str] = "SQL pool do Synapse"

    @classmethod
    def from_env(cls, environ: Mapping[str, str], database: str, secrets: Optional[SecretProvider] = None,
                 access: Optional[Access] = None) -> Any:
        """``Engine`` do banco ``database`` pelo ambiente recebido: managed identity, service principal ou a pessoa."""
        return TSQLConfig._from_variables(cls.PREFIX, cls.LABEL, environ, database, secrets, access,
                                          ignore_no_transaction_on_rollback=True)  # o servidor desfaz sozinho no erro

    @classmethod
    def from_local(cls, environ: Mapping[str, str], database: str) -> Any:
        """O banco local (sqlite) do dev e do CI, em ``LAKE_LOCAL_ROOT``."""
        return _local_engine(environ, database, cls.extra)


class FabricWarehouseConfig(SynapseConfig):
    """Tabelas do Warehouse do Microsoft Fabric."""

    cloud = "fabric_warehouse"
    variables = {
        "FABRIC_WAREHOUSE_HOST": "endpoint SQL do Warehouse (<id>.datawarehouse.fabric.microsoft.com)",
        "FABRIC_WAREHOUSE_USER": "client id do service principal, ou da managed identity com ActiveDirectoryMsi; sem ele vale a do sistema",
        "FABRIC_WAREHOUSE_AUTHENTICATION": "modo do Entra ID (padrão ActiveDirectoryMsi sem usuário; ActiveDirectoryServicePrincipal)",
        "FABRIC_WAREHOUSE_DRIVER": "driver ODBC instalado (padrão ODBC Driver 18 for SQL Server)",
        "FABRIC_WAREHOUSE_ACCESS": "app (app registration) ou user (OAuth da pessoa)",
        "AZURE_APP_TENANT": "tenant do app registration (FABRIC_WAREHOUSE_ACCESS=user)",
        "AZURE_APP_CLIENT_ID": "client id do app registration (FABRIC_WAREHOUSE_ACCESS=user)",
    }
    secrets = {"FABRIC_WAREHOUSE_PASSWORD": "secret do service principal, do cofre (só com FABRIC_WAREHOUSE_USER)"}
    PREFIX = "FABRIC_WAREHOUSE"
    LABEL = "Warehouse do Fabric"

    @classmethod
    def from_env(cls, environ: Mapping[str, str], warehouse: str, secrets: Optional[SecretProvider] = None,  # type: ignore[override]
                 access: Optional[Access] = None) -> Any:
        """``Engine`` do Warehouse ``warehouse`` pelo ambiente recebido, como no Synapse."""
        return super().from_env(environ, warehouse, secrets, access)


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
    "unity": UnityCatalogConfig,
    "snowflake_db": SnowflakeDatabaseConfig,
    "bigquery": BigQueryConfig,
    "redshift": RedshiftConfig,
    "glue": GlueConfig,
    "synapse_sql": SynapseConfig,
    "fabric_warehouse": FabricWarehouseConfig,
}

__all__ = [
    "AWSConfig",
    "Access",
    "AzureConfig",
    "BaseConfig",
    "BigQueryConfig",
    "CONFIG_BY_PROVIDER",
    "CloudConfig",
    "ConfigError",
    "DatabaseConfig",
    "DatabricksConfig",
    "EnvSource",
    "FabricWarehouseConfig",
    "GlueConfig",
    "GoogleConfig",
    "IcebergConfig",
    "LocalConfig",
    "MaskConfig",
    "OneLakeConfig",
    "RedshiftConfig",
    "SnowflakeConfig",
    "SnowflakeDatabaseConfig",
    "StorageError",
    "SynapseConfig",
    "TSQLConfig",
    "UnityCatalogConfig",
]
