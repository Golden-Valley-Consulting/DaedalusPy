# daedaluspy-template: config/secrets.py v2.3.0 sha256:a97499b24f26dc76
"""
Segredos da biblioteca: de onde vêm connection string, chave privada e token.

Nenhum segredo fica em código, em ``.env`` versionado, em log, em ``repr`` ou em
mensagem de erro. O padrão de produção é o cofre da nuvem; variável de ambiente
só em desenvolvimento.

Toda origem implementa ``SecretProvider.get_secret(name) -> str``:

=============================== ==================================================== ===========================
Origem                          Onde                                                 Identidade
=============================== ==================================================== ===========================
KeyVaultSecretProvider          Azure Key Vault (AKS, VM, Functions, Databricks)     managed identity
NotebookKeyVaultProvider        Key Vault pelo notebookutils (Synapse e Fabric)      identidade do workspace
AwsSecretsManagerProvider       AWS Secrets Manager (Glue, EMR, Lambda, ECS)         papel IAM do job
GcpSecretManagerProvider        GCP Secret Manager (Dataproc, Cloud Run, GKE)        service account (ADC)
DatabricksSecretsProvider       Databricks secrets (``dbutils.secrets``)             identidade do job
EnvSecretProvider               variável de ambiente                                 só dev e CI (avisa fora)
=============================== ==================================================== ===========================

``secret_provider_from_env(environ)`` escolhe a origem pela variável ``SECRETS_PROVIDER``
do ambiente que recebe (``keyvault``, ``synapse``, ``fabric``, ``aws``, ``gcp``,
``databricks`` ou ``env``). Sem ela, só em desenvolvimento (``DAEDALUS_ENV=dev|ci|test``
ou ``LAKE_LOCAL_ROOT`` definida) cai na variável de ambiente; fora disso falha dizendo
o que configurar. A lib não lê ``os.environ`` sozinha: quem chama passa o ambiente
(o CLI passa ``os.environ``; o notebook pode montar o provedor direto).

Os nomes são lógicos e em maiúsculas (``AZURE_STORAGE_CONNECTION_STRING``). Cada
cofre converte para o formato que aceita: no Key Vault vira
``azure-storage-connection-string`` (só letras, números e hífen).

A chave da máscara também pode vir do cofre: ``MaskConfig(env_source=EnvSource.VAULT, secret_provider=cofre).mask_key()``.
"""
from __future__ import annotations

import logging
import re
import warnings
from abc import ABC, abstractmethod
from typing import Any, ClassVar, Dict, Mapping, Optional
from urllib.parse import urlsplit

from ..tools.logger.redact import register_secret

logger = logging.getLogger(__name__)

SECRETS_PROVIDER_ENV = "SECRETS_PROVIDER"
ENVIRONMENT_ENV = "DAEDALUS_ENV"
DEV_ENVIRONMENTS = frozenset({"dev", "ci", "test", "local"})
_SECRET_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,126}$")


class SecretError(RuntimeError):
    """Falha ao obter um segredo. A mensagem traz o nome do segredo e a origem, nunca o valor."""


class SecretMissing(SecretError, KeyError):
    """O segredo pedido não existe na origem configurada."""

    def __str__(self) -> str:
        return str(self.args[0]) if self.args else ""


class SecretAccessError(SecretError):
    """A origem existe, mas não respondeu ou negou acesso (identidade, rede, permissão)."""


class SecretConfigError(SecretError):
    """Nenhuma origem de segredo configurada, ou configuração incompleta."""


class EnvSecretWarning(UserWarning):
    """Segredo lido de variável de ambiente fora de desenvolvimento."""


def is_dev_environment(environ: Mapping[str, str]) -> bool:
    """Dev ou CI: ``DAEDALUS_ENV`` em dev/ci/test/local, ou lake local sem ``DAEDALUS_ENV``."""
    declared = (environ.get(ENVIRONMENT_ENV) or "").strip().lower()
    if declared:
        return declared in DEV_ENVIRONMENTS
    return bool(environ.get("LAKE_LOCAL_ROOT"))


def _check_name(name: str) -> str:
    if not isinstance(name, str) or not _SECRET_NAME.match(name):
        raise SecretError(f"Nome de segredo inválido: {name!r}. Use letras, números, '_', '-' ou '.'.")
    return name


class SecretProvider(ABC):
    """Origem de segredos (Template Method)."""

    source: ClassVar[str] = ""

    def get_secret(self, name: str) -> str:
        """Valor do segredo. ``SecretMissing`` se não existe; ``SecretAccessError`` se a origem falhou."""
        _check_name(name)
        try:
            value = self._fetch(name)
        except SecretError:
            raise
        except Exception as exc:  # erro do SDK do cofre: sem valor de segredo na mensagem
            if self._is_missing(exc):
                raise SecretMissing(f"Segredo '{name}' não existe em {self.label}.") from exc
            raise SecretAccessError(
                f"Não consegui ler o segredo '{name}' em {self.label} ({type(exc).__name__}). "
                "Confira a identidade em uso e a permissão de leitura de segredos."
            ) from exc
        if value is None or value == "":
            raise SecretMissing(f"Segredo '{name}' não existe ou está vazio em {self.label}.")
        register_secret(value)  # some de log e mensagem de erro em qualquer formato
        return value

    def get(self, name: str) -> str:
        """Apelido de ``get_secret`` (compatibilidade com a fundação 2.0)."""
        return self.get_secret(name)

    def get_optional(self, name: str) -> Optional[str]:
        """O segredo, ou ``None`` só quando ele não existe. Falha de acesso continua sendo erro."""
        try:
            return self.get_secret(name)
        except SecretMissing:
            return None

    @abstractmethod
    def _fetch(self, name: str) -> Optional[str]:
        """Busca o valor na origem. Devolve ``None`` ou levanta quando não existe."""

    def _is_missing(self, exc: BaseException) -> bool:
        """O erro da origem significa 'segredo não existe'?"""
        return False

    def describe(self) -> Dict[str, str]:
        """De onde vêm os segredos, sem nenhum valor (para doctor e logs)."""
        return {"source": self.source}

    @property
    def label(self) -> str:
        details = ", ".join(f"{k}={v}" for k, v in self.describe().items() if k != "source" and v)
        return f"{self.source} ({details})" if details else self.source

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.label})"


class EnvSecretProvider(SecretProvider):
    """Segredos nas variáveis do ambiente recebido (``environ``; o CLI passa ``os.environ``)."""

    source = "variável de ambiente"

    def __init__(self, environ: Mapping[str, str], prefix: str = ""):
        if environ is None or not hasattr(environ, "get"):
            raise SecretConfigError("EnvSecretProvider pede o ambiente: EnvSecretProvider(os.environ) ou um dicionário.")
        self.prefix = prefix
        self.environ = environ
        self._warned = False

    def _fetch(self, name: str) -> Optional[str]:
        if not is_dev_environment(self.environ) and not self._warned:
            self._warned = True
            # texto fixo de propósito: nada do ambiente nem do segredo entra no log
            message = (
                "Segredo lido de variável de ambiente fora de desenvolvimento (DAEDALUS_ENV não é dev/ci/test). "
                "Em produção use o cofre: SECRETS_PROVIDER=keyvault|synapse|fabric|aws|gcp|databricks."
            )
            warnings.warn(message, EnvSecretWarning, stacklevel=4)
            logger.warning(message)
        return self.environ.get(f"{self.prefix}{name}")

    def describe(self) -> Dict[str, str]:
        return {"source": self.source, "prefix": self.prefix}


def _key_vault_name(name: str) -> str:
    """Nome lógico → nome aceito pelo Key Vault (letras, números e hífen)."""
    converted = re.sub(r"[^0-9A-Za-z-]", "-", name).lower()
    if not re.match(r"^[0-9a-zA-Z-]{1,127}$", converted):
        raise SecretError(f"Nome de segredo inválido para o Key Vault: {name!r}.")
    return converted


class KeyVaultSecretProvider(SecretProvider):
    """Azure Key Vault com ``DefaultAzureCredential`` (managed identity; Azure CLI em dev)."""

    source = "Azure Key Vault"

    def __init__(self, vault_url: str, credential: Any = None, client: Any = None):
        if not vault_url or not str(vault_url).startswith("https://"):
            raise SecretConfigError(f"URL do Key Vault inválida: {vault_url!r} (ex.: https://<cofre>.vault.azure.net).")
        self.vault_url = str(vault_url).rstrip("/")
        self._credential = credential
        self._client = client

    def _secret_client(self) -> Any:
        if self._client is None:
            try:
                from azure.identity import DefaultAzureCredential
                from azure.keyvault.secrets import SecretClient
            except ImportError as exc:
                raise SecretConfigError(
                    "Instale azure-identity e azure-keyvault-secrets: pip install <sua_lib>[azure]."
                ) from exc
            self._client = SecretClient(self.vault_url, self._credential or DefaultAzureCredential())
        return self._client

    def _fetch(self, name: str) -> Optional[str]:
        secret = self._secret_client().get_secret(_key_vault_name(name))
        return None if secret is None else secret.value

    def _is_missing(self, exc: BaseException) -> bool:
        return type(exc).__name__ == "ResourceNotFoundError" or getattr(exc, "status_code", None) == 404

    def describe(self) -> Dict[str, str]:
        return {"source": self.source, "vault": self.vault_url}


class NotebookKeyVaultProvider(SecretProvider):
    """Key Vault pelo ``notebookutils``/``mssparkutils`` do Synapse e do Fabric, com a identidade do workspace."""

    source = "Key Vault (notebookutils)"
    PLATFORMS = ("fabric", "synapse")

    def __init__(self, vault_url: str, linked_service: Optional[str] = None, utils: Any = None, platform: str = "fabric"):
        if not vault_url:
            raise SecretConfigError("NotebookKeyVaultProvider precisa da URL ou do nome do Key Vault.")
        if platform not in self.PLATFORMS:
            raise SecretConfigError(f"platform deve ser fabric ou synapse; recebeu {platform!r}.")
        self.vault_url = vault_url
        self.linked_service = linked_service
        self.platform = platform
        self._utils = utils

    @property
    def vault_argument(self) -> str:
        """O que o ``getSecret`` da plataforma espera: URL no Fabric, nome do cofre no Synapse."""
        if self.platform == "synapse" and "://" in self.vault_url:
            return urlsplit(self.vault_url).netloc.split(".")[0]
        if self.platform == "fabric" and "://" not in self.vault_url:
            return f"https://{self.vault_url}.vault.azure.net/"
        return self.vault_url

    def _credentials(self) -> Any:
        if self._utils is None:
            try:
                import notebookutils  # type: ignore[import-not-found]
            except ImportError as exc:
                raise SecretConfigError(
                    "notebookutils não existe aqui: NotebookKeyVaultProvider só roda no Synapse ou no Fabric. "
                    "Fora deles use SECRETS_PROVIDER=keyvault."
                ) from exc
            # No Synapse, notebookutils.credentials é o do Fabric e não aceita linked service: vale o mssparkutils
            legacy = getattr(notebookutils, "mssparkutils", None)
            synapse = self.platform == "synapse" or not hasattr(notebookutils, "credentials")
            self._utils = legacy if synapse and legacy is not None else notebookutils
        return self._utils.credentials

    def _fetch(self, name: str) -> Optional[str]:
        credentials = self._credentials()
        if self.linked_service:
            value = credentials.getSecret(self.vault_argument, _key_vault_name(name), self.linked_service)
        else:
            value = credentials.getSecret(self.vault_argument, _key_vault_name(name))
        return None if value is None else str(value)

    def _is_missing(self, exc: BaseException) -> bool:
        text = str(exc)
        return "SecretNotFound" in text or "was not found" in text

    def describe(self) -> Dict[str, str]:
        return {
            "source": self.source, "platform": self.platform, "vault": self.vault_url,
            "linked_service": self.linked_service or "",
        }


class AwsSecretsManagerProvider(SecretProvider):
    """AWS Secrets Manager com a cadeia padrão do boto3 (papel IAM do Glue, EMR, Lambda ou ECS)."""

    source = "AWS Secrets Manager"

    def __init__(self, region_name: Optional[str] = None, prefix: str = "", client: Any = None):
        self.region_name = region_name
        self.prefix = prefix
        self._client = client

    def _secrets_client(self) -> Any:
        if self._client is None:
            try:
                import boto3
            except ImportError as exc:
                raise SecretConfigError("Instale boto3: pip install <sua_lib>[aws].") from exc
            self._client = boto3.session.Session(region_name=self.region_name).client("secretsmanager")
        return self._client

    def _fetch(self, name: str) -> Optional[str]:
        response = self._secrets_client().get_secret_value(SecretId=f"{self.prefix}{name}")
        if response.get("SecretString") is not None:
            return str(response["SecretString"])
        binary = response.get("SecretBinary")
        return None if binary is None else bytes(binary).decode("utf-8")

    def _is_missing(self, exc: BaseException) -> bool:
        response = getattr(exc, "response", None) or {}
        code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
        return code == "ResourceNotFoundException"

    def describe(self) -> Dict[str, str]:
        return {"source": self.source, "region": self.region_name or "", "prefix": self.prefix}


class GcpSecretManagerProvider(SecretProvider):
    """GCP Secret Manager com o ADC (service account do Dataproc, Cloud Run ou GKE com Workload Identity)."""

    source = "GCP Secret Manager"

    def __init__(self, project_id: str, version: str = "latest", client: Any = None):
        if not project_id:
            raise SecretConfigError("GcpSecretManagerProvider precisa do projeto (GOOGLE_CLOUD_PROJECT).")
        self.project_id = project_id
        self.version = version
        self._client = client

    def _secrets_client(self) -> Any:
        if self._client is None:
            try:
                from google.cloud import secretmanager
            except ImportError as exc:
                raise SecretConfigError("Instale google-cloud-secret-manager: pip install <sua_lib>[gcp].") from exc
            self._client = secretmanager.SecretManagerServiceClient()
        return self._client

    def _fetch(self, name: str) -> Optional[str]:
        path = f"projects/{self.project_id}/secrets/{name}/versions/{self.version}"
        response = self._secrets_client().access_secret_version(request={"name": path})
        return bytes(response.payload.data).decode("utf-8")

    def _is_missing(self, exc: BaseException) -> bool:
        return type(exc).__name__ == "NotFound" or getattr(exc, "code", None) == 404

    def describe(self) -> Dict[str, str]:
        return {"source": self.source, "project": self.project_id, "version": self.version}


class DatabricksSecretsProvider(SecretProvider):
    """Databricks secrets (``dbutils.secrets.get``) num escopo, com a identidade do job."""

    source = "Databricks secrets"

    def __init__(self, scope: str, dbutils: Any = None):
        if not scope:
            raise SecretConfigError("DatabricksSecretsProvider precisa do escopo (DATABRICKS_SECRET_SCOPE).")
        self.scope = scope
        self._dbutils = dbutils

    def _utils(self) -> Any:
        if self._dbutils is None:
            try:
                from pyspark.dbutils import DBUtils  # type: ignore[import-not-found]
                from pyspark.sql import SparkSession

                session = SparkSession.getActiveSession()
                if session is None:
                    raise ImportError("sem SparkSession ativa")
                self._dbutils = DBUtils(session)
            except ImportError:
                try:
                    from databricks.sdk import WorkspaceClient
                except ImportError as exc:
                    raise SecretConfigError(
                        "Sem dbutils nem databricks-sdk: rode no cluster ou pip install <sua_lib>[databricks]."
                    ) from exc
                self._dbutils = WorkspaceClient().dbutils
        return self._dbutils

    def _fetch(self, name: str) -> Optional[str]:
        value = self._utils().secrets.get(scope=self.scope, key=name)
        return None if value is None else str(value)

    def _is_missing(self, exc: BaseException) -> bool:
        text = str(exc)
        return type(exc).__name__ in ("NotFound", "ResourceDoesNotExist") or "does not exist" in text

    def describe(self) -> Dict[str, str]:
        return {"source": self.source, "scope": self.scope}


def _required(env: Mapping[str, str], name: str, choice: str) -> str:
    value = (env.get(name) or "").strip()
    if not value:
        raise SecretConfigError(f"{SECRETS_PROVIDER_ENV}={choice} pede a variável {name}.")
    return value


def secret_provider_from_env(environ: Mapping[str, str]) -> SecretProvider:
    """A origem de segredos declarada no ambiente recebido (``SECRETS_PROVIDER``)."""
    if environ is None or not hasattr(environ, "get"):
        raise SecretConfigError("secret_provider_from_env pede o ambiente: secret_provider_from_env(os.environ).")
    env = environ
    choice = (env.get(SECRETS_PROVIDER_ENV) or "").strip().lower()
    if choice == "keyvault":
        return KeyVaultSecretProvider(_required(env, "AZURE_KEY_VAULT_URL", choice))
    if choice in ("synapse", "fabric"):
        return NotebookKeyVaultProvider(
            _required(env, "AZURE_KEY_VAULT_URL", choice),
            linked_service=env.get("SYNAPSE_KEY_VAULT_LINKED_SERVICE") or None,
            platform=choice,
        )
    if choice == "aws":
        return AwsSecretsManagerProvider(
            region_name=env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or None, prefix=env.get("SECRETS_PREFIX", "")
        )
    if choice == "gcp":
        return GcpSecretManagerProvider(_required(env, "GOOGLE_CLOUD_PROJECT", choice))
    if choice == "databricks":
        return DatabricksSecretsProvider(_required(env, "DATABRICKS_SECRET_SCOPE", choice))
    if choice == "env":
        return EnvSecretProvider(environ=environ)
    if choice:
        raise SecretConfigError(
            f"{SECRETS_PROVIDER_ENV}={choice!r} inválido. Use keyvault, synapse, fabric, aws, gcp, databricks ou env (só dev)."
        )
    if is_dev_environment(env):
        return EnvSecretProvider(environ=environ)
    raise SecretConfigError(
        f"Nenhum cofre configurado: defina {SECRETS_PROVIDER_ENV} (keyvault, synapse, fabric, aws, gcp ou "
        f"databricks) e a variável do cofre. Variável de ambiente só vale em dev ({ENVIRONMENT_ENV}=dev)."
    )


__all__ = [
    "AwsSecretsManagerProvider",
    "DatabricksSecretsProvider",
    "EnvSecretProvider",
    "EnvSecretWarning",
    "GcpSecretManagerProvider",
    "KeyVaultSecretProvider",
    "NotebookKeyVaultProvider",
    "SecretAccessError",
    "SecretConfigError",
    "SecretError",
    "SecretMissing",
    "SecretProvider",
    "is_dev_environment",
    "secret_provider_from_env",
]
