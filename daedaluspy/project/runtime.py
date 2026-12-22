"""
O CLI é quem lê o ambiente. A lib gerada não lê ``os.environ`` sozinha nem guarda estado
global: tudo o que ela usa chega por parâmetro. Quando o pipeline roda pelo ``daedaluspy``,
o CLI monta o que o notebook ou o job montaria e passa para o config:

- o cofre (``secrets``), quando ``SECRETS_PROVIDER`` está definido;
- a chave da máscara (``mask_key``): do cofre (segredo ``DATA_MASK_KEY``) ou, só em dev e CI
  (``DAEDALUS_ENV=dev|ci|test|local``), da variável ``DATA_MASK_KEY``. Sem nenhuma das duas,
  o config recebe ``None`` e a leitura de coluna pessoal HMAC falha fechado;
- o logger do run: ``StorageDestination`` em ``logs/<pipeline>/``, no lake do alvo (ou da primeira fonte que
  tem lake, quando o alvo é banco ou catálogo Iceberg);
- a sessão do Spark, quando o config pede uma (``spark_session``).

As classes vêm da própria lib do usuário (``<lib>.config.secrets``, ``<lib>.governance.masks``,
``<lib>.tools.logger``): o CLI não tem cópia delas.
"""
import importlib
import os
from pathlib import Path
from types import ModuleType
from typing import Any, Callable, Mapping, Optional

from daedaluspy.project.discovery import importable

SECRETS_PROVIDER_ENV = "SECRETS_PROVIDER"
MASK_KEY_SECRET = "DATA_MASK_KEY"  # noqa: S105 - o nome do segredo no cofre, não o valor
LOG_PREFIX = "logs"


def lib_of(entity_class: Any) -> str:
    """A lib de uma classe de entidade (o primeiro nome do módulo)."""
    return str(entity_class.__module__).split(".", 1)[0]


class Runtime:
    """
    O que o CLI monta a partir do ambiente para rodar um pipeline. ``folder_of(lib)`` diz a
    pasta onde a lib está (para o import); ``environ`` é o ambiente lido (``os.environ``).
    """

    def __init__(self, folder_of: Callable[[str], Optional[Path]], environ: Optional[Mapping[str, str]] = None):
        self.folder_of = folder_of
        self.environ: Mapping[str, str] = os.environ if environ is None else environ

    def module(self, lib: str, name: str) -> ModuleType:
        folder = self.folder_of(lib)
        with importable(*([folder] if folder is not None else [])):
            return importlib.import_module(f"{lib}.{name}")

    def secrets(self, lib: str) -> Any:
        """O cofre de ``SECRETS_PROVIDER`` (pela lib), ou ``None`` quando a variável não está definida."""
        if not (self.environ.get(SECRETS_PROVIDER_ENV) or "").strip():
            return None
        return self.module(lib, "config.secrets").secret_provider_from_env(self.environ)

    def mask_key(self, lib: str) -> Any:
        """
        A ``MaskKey`` da lib: do cofre quando ``SECRETS_PROVIDER`` está definido; em dev e CI, da
        variável ``DATA_MASK_KEY``; fora disso ``None`` (coluna HMAC falha fechado ao ler ou gravar).
        """
        masks = self.module(lib, "governance.masks")
        provider = self.secrets(lib)
        if provider is not None:  # o mesmo MaskConfig do notebook, com a fonte VAULT
            config = self.module(lib, "config.config")
            return config.MaskConfig(env_source=config.EnvSource.VAULT, secret_provider=provider).mask_key()
        secrets_module = self.module(lib, "config.secrets")
        raw = (self.environ.get(MASK_KEY_SECRET) or "").strip()
        if raw and secrets_module.is_dev_environment(self.environ):
            return masks.MaskKey(raw, origin=f"variável de ambiente {MASK_KEY_SECRET} (dev/CI)")
        return None

    def logger(self, pipeline: str, entity: Any, client: Any) -> Any:
        """
        ``Logger([StorageDestination(...)])`` em ``logs/<pipeline>/``, no lake da ``entity``. Sem
        ``client`` (o pipeline só usa banco ou catálogo), em ``.daedaluspy/`` na pasta atual.
        """
        lib = lib_of(entity)
        logging_module = self.module(lib, "tools.logger")
        provider = entity.sample().storage_provider
        if client is None:
            base = self.module(lib, "data.base")
            provider = base.LocalStorageProvider(Path.cwd(), ".daedaluspy")
            client = provider.client()
        destination = logging_module.StorageDestination(provider, client, prefix=f"{LOG_PREFIX}/{pipeline}",
                                                         filename=pipeline)
        return logging_module.Logger([destination])

    def spark_session(self) -> Any:
        """A sessão do Spark ativa (ou uma nova, local): o config Spark recebe a sessão pronta."""
        from pyspark.sql import SparkSession  # type: ignore[import-not-found]  # opcional: só com engine Spark

        return SparkSession.builder.getOrCreate()


__all__ = ["LOG_PREFIX", "MASK_KEY_SECRET", "Runtime", "lib_of"]
