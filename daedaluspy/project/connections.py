"""
Cliente de storage de uma entidade, aberto pela configuração da própria lib.

O mapa provedor → fábrica é um só e mora na lib gerada:
``<lib>/config/config.py::CONFIG_BY_PROVIDER`` (``"azure": AzureConfig``,
``"onelake": OneLakeConfig``, ``"databricks": DatabricksConfig``...). O CLI não
guarda cópia dele: ``run``, ``show``, ``freshness``, ``privacy``, ``retention``,
``audit lake``, ``governance export`` e ``doctor`` passam por aqui.

A lib não lê o ambiente sozinha: o CLI passa ``os.environ``, o container da entidade
e o cofre (``SECRETS_PROVIDER``) a ``<Config>.from_env(environ, container, secrets)``
(container no Azure, S3 e GCS; workspace no OneLake; volume no Databricks; stage no
Snowflake). Com ``LAKE_LOCAL_ROOT`` no ambiente, o lake é o local
(``LocalConfig.from_env``), em qualquer provedor; banco e catálogo Iceberg viram um sqlite
nessa pasta (``from_local``). ``LocalStorageProvider`` dispensa
fábrica: ``provider.client()``. Dentro do Databricks, sem ``DATABRICKS_HTTP_PATH``, a tabela do
Unity Catalog abre pelo Spark do job (``from_spark``), sem SQL warehouse. Credencial nunca passa pela mensagem de erro: ela
leva só o tipo da exceção.
"""
import importlib
import os
from pathlib import Path
from types import ModuleType
from typing import Any, Dict, Mapping, Optional

from daedaluspy._validation import DaedalusError
from daedaluspy.project.discovery import importable

CONFIG_MAP_NAME = "CONFIG_BY_PROVIDER"
LOCAL_ROOT_ENV = "LAKE_LOCAL_ROOT"


def config_module(lib: str, folder: Optional[Path] = None) -> ModuleType:
    """``<lib>.config.config``; sem ele, erro com o comando que resolve."""
    module_name = f"{lib}.config.config"
    with importable(*([folder] if folder is not None else [])):
        try:
            return importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            if exc.name not in (module_name, f"{lib}.config", lib):
                raise
            raise DaedalusError(
                f"a lib {lib} não tem config/config.py.", code="CONFIG_MISSING",
                fix=f"daedaluspy upgrade --lib {lib}",
            ) from exc


def config_factories(lib: str, folder: Optional[Path] = None) -> Dict[str, Any]:
    """O ``CONFIG_BY_PROVIDER`` da lib (provedor → classe de config com ``from_env``)."""
    table = getattr(config_module(lib, folder), CONFIG_MAP_NAME, None)
    if not isinstance(table, dict):
        raise DaedalusError(
            f"{lib}/config/config.py não tem {CONFIG_MAP_NAME} (lib anterior à 2.1).", code="CONFIG_MISSING",
            fix=f"daedaluspy upgrade --lib {lib}",
        )
    return table


def config_for(lib: str, provider_name: str, folder: Optional[Path] = None) -> Any:
    """Classe de config da lib para o provedor; provedor sem fábrica é erro com a lista dos aceitos."""
    table = config_factories(lib, folder)
    factory = table.get(provider_name)
    if factory is None:
        known = ", ".join(sorted(table)) or "nenhum"
        raise DaedalusError(
            f"provedor de storage '{provider_name}' sem configuração na lib {lib} (provedores: {known}).",
            code="CONNECTION_MISSING", fix=f"daedaluspy upgrade --lib {lib}",
        )
    return factory


def local_lake(lib: str, provider: Any, folder: Optional[Path] = None) -> Any:
    """
    O cliente local do ``provider`` quando o lake é local (``LAKE_LOCAL_ROOT`` no ambiente ou
    ``LocalStorageProvider`` na entidade): ``LocalContainer``, ou o sqlite do banco e do catálogo
    Iceberg. ``None`` quando o lake é o da nuvem.
    """
    local_env = (os.environ.get(LOCAL_ROOT_ENV) or "").strip()
    if not local_env and getattr(provider, "provider_name", "") != "local":
        return None
    return open_client(lib, provider, folder)


def local_place(provider: Any, client: Any, path: str) -> str:
    """Onde o dado está em disco: o arquivo no container local, ou a tabela dentro de ``_sql`` ou ``_iceberg``."""
    if getattr(provider, "stores_files", True):
        return f"{client.base.as_posix()}/{path}"
    folder = Path(os.environ[LOCAL_ROOT_ENV]).resolve() / ("_iceberg" if provider.provider_name in ("iceberg", "glue") else "_sql")
    return f"{folder.as_posix()} (tabela {path})"


def open_client(lib: str, provider: Any, folder: Optional[Path] = None, environ: Optional[Mapping[str, str]] = None) -> Any:
    """Cliente do container do ``provider`` (o mesmo que o pipeline usaria em produção), pelo ``environ`` recebido ou pelo do processo."""
    from daedaluspy.project.runtime import Runtime

    name = getattr(provider, "provider_name", "")
    local_client = getattr(provider, "client", None)
    if name == "local" and callable(local_client):
        return local_client()
    environ = os.environ if environ is None else environ
    local = bool((environ.get(LOCAL_ROOT_ENV) or "").strip())
    files = getattr(provider, "stores_files", True)  # banco e catálogo Iceberg têm o local deles (from_local)
    factory = config_for(lib, "local" if local and files else name, folder)
    container = getattr(provider, "container", None)
    try:
        if not container:
            raise ValueError("entidade sem container no storage_provider")
        if local:
            return factory.from_env(environ, container) if files else factory.from_local(environ, container)
        runtime = Runtime(lambda _lib: folder, environ)
        if name == "unity" and environ.get("DATABRICKS_RUNTIME_VERSION") and not environ.get("DATABRICKS_HTTP_PATH"):
            return factory.from_spark(runtime.spark_session(), container)  # dentro do Databricks, a identidade é a do job
        secrets = runtime.secrets(lib)
        return factory.from_env(environ, container, secrets=secrets)
    except Exception as exc:  # config ausente: só o tipo; a lib nunca põe valor de segredo na mensagem
        raise DaedalusError(
            f"não consegui abrir o {'lake' if files else 'banco ou catálogo'} de {lib} ({name}, {'container' if files else 'nome'} {container or 'padrão'}): {type(exc).__name__}.",
            code="CONNECTION_FAILED",
            fix="defina LAKE_LOCAL_ROOT (dev) ou as variáveis do provedor; veja daedaluspy doctor --connection",
            not_done="Nada foi lido nem gravado.",
        ) from None


__all__ = [
    "CONFIG_MAP_NAME", "LOCAL_ROOT_ENV", "config_factories", "config_for", "config_module", "local_lake",
    "local_place", "open_client",
]
