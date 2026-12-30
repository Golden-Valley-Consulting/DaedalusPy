"""
Parte de nuvem do ``daedaluspy doctor``: SDK instalado, identidade ou cofre configurado
e, com ``--connection``, alcance ao container/bucket/volume/stage de cada entidade.

Só nomes de variáveis e "definida"/"ausente" aparecem; valor de segredo nunca. Sem
``--connection`` nada usa rede (DOC-02). Cada item sai como
``{name, status: ok|warn|fail|skipped, detail, fix}`` (DOC-05).

Chave da máscara (DOC-01, DOC-03): montada como o ``run`` monta (``Runtime.mask_key``: o
``MaskKey`` da própria lib, do cofre ou de ``DATA_MASK_KEY`` em dev). Com coluna ``personal``
no projeto, chave que não carrega é FALHA; sem dado pessoal, é aviso. Cofre sem
``--connection``: só a configuração é conferida.
"""
import functools
import importlib
import importlib.metadata
import os
import warnings
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from daedaluspy.lib_template.config.secrets import DEV_ENVIRONMENTS, ENVIRONMENT_ENV, SECRETS_PROVIDER_ENV
from daedaluspy.lib_template.data.base import redact_secrets
from daedaluspy.project.connections import CONFIG_MAP_NAME, LOCAL_ROOT_ENV, open_client
from daedaluspy.project.runtime import Runtime

OK, WARN, FAIL, SKIPPED = "ok", "warn", "fail", "skipped"


@dataclass
class Check:
    """Um item conferido pelo doctor."""

    name: str
    status: str
    detail: str
    fix: str = ""

    def to_dict(self) -> Dict[str, str]:
        return {"name": self.name, "status": self.status, "detail": self.detail, "fix": self.fix}

    def format(self) -> str:
        label = {OK: "ok   ", WARN: "AVISO", FAIL: "FALHA", SKIPPED: "pulado"}[self.status]
        line = f"  {label} {self.name}: {self.detail}"
        return f"{line}\n         corrigir: {self.fix}" if self.fix and self.status in (WARN, FAIL) else line


@dataclass(frozen=True)
class CloudNeeds:
    """O que cada nuvem precisa: pacotes (extra da lib) e as formas de autenticar."""

    label: str
    extra: str
    packages: Tuple[str, ...]
    identity: Tuple[Tuple[str, ...], ...]  # cada tupla: variáveis que, juntas, bastam para autenticar sem segredo
    secret: Optional[str]  # segredo lido do cofre quando não há identidade
    identity_hint: str


CLOUDS: Dict[str, CloudNeeds] = {
    "azure": CloudNeeds(
        "Azure Blob/ADLS Gen2", "azure", ("azure-storage-blob", "azure-identity"),
        (("AZURE_STORAGE_ACCOUNT_URL",),), "AZURE_STORAGE_CONNECTION_STRING",
        "defina AZURE_STORAGE_ACCOUNT_URL e dê à managed identity o papel Storage Blob Data Contributor no container",
    ),
    "onelake": CloudNeeds(
        "OneLake (Fabric)", "azure", ("azure-storage-blob", "azure-identity"),
        (("ONELAKE_WORKSPACE",),), None,
        "defina ONELAKE_WORKSPACE (e ONELAKE_LAKEHOUSE para o Spark); a identidade precisa de acesso ao workspace",
    ),
    "aws": CloudNeeds(
        "AWS S3", "aws", ("boto3",),
        (("AWS_REGION",), ("AWS_DEFAULT_REGION",), ("AWS_PROFILE",), ("AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE")), None,
        "no job vale o papel IAM (Glue/EMR/ECS); em dev, AWS_PROFILE ou AWS_REGION com SSO",
    ),
    "google": CloudNeeds(
        "Google Cloud Storage", "gcp", ("google-cloud-storage",),
        (("GOOGLE_CLOUD_PROJECT",), ("GOOGLE_APPLICATION_CREDENTIALS",)), None,
        "no job vale a service account (ADC/Workload Identity); defina GOOGLE_CLOUD_PROJECT",
    ),
    "databricks": CloudNeeds(
        "Databricks Volumes", "databricks", ("databricks-sdk",),
        (("DATABRICKS_RUNTIME_VERSION",), ("DATABRICKS_HOST", "DATABRICKS_CLIENT_ID"), ("DATABRICKS_CONFIG_PROFILE",)),
        "DATABRICKS_CLIENT_SECRET",
        "no cluster nada é preciso; fora dele, DATABRICKS_HOST + DATABRICKS_CLIENT_ID (OAuth M2M) com o secret no cofre",
    ),
    "snowflake": CloudNeeds(
        "Snowflake (stage)", "snowflake", ("snowflake-connector-python",),
        (("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER"),), "SNOWFLAKE_PRIVATE_KEY",
        "defina SNOWFLAKE_ACCOUNT e SNOWFLAKE_AUTHENTICATOR=WORKLOAD_IDENTITY, ou SNOWFLAKE_USER com a chave privada no cofre",
    ),
    "sql": CloudNeeds(
        "Banco SQL", "sql", ("sqlalchemy",), (), "DB_PASSWORD",
        "defina DB_HOST e DB_USER (e DB_DRIVER, se não for PostgreSQL), com o segredo DB_PASSWORD no cofre",
    ),
    "tsql": CloudNeeds(
        "SQL Server e Azure SQL", "tsql", ("sqlalchemy", "pyodbc"), (("MSSQL_HOST",),), None,
        "defina MSSQL_HOST; sem MSSQL_USER vale a managed identity, com ele o segredo MSSQL_PASSWORD vem do cofre",
    ),
    "iceberg": CloudNeeds(
        "Catálogo Iceberg", "iceberg", ("pyiceberg",), (("ICEBERG_URI",), ("ICEBERG_TYPE",)), None,
        "defina ICEBERG_URI (ou ICEBERG_TYPE=glue), com ICEBERG_CREDENTIAL ou ICEBERG_TOKEN no cofre",
    ),
    "unity": CloudNeeds(
        "Unity Catalog (Databricks)", "unity", ("databricks-sql-connector", "databricks-sqlalchemy", "databricks-sdk"), (),
        "DATABRICKS_CLIENT_SECRET",
        "defina DATABRICKS_HOST, DATABRICKS_HTTP_PATH e DATABRICKS_CLIENT_ID, com o secret no cofre; no notebook, "
        "UnityCatalogConfig.from_spark dispensa tudo isso",
    ),
    "snowflake_db": CloudNeeds(
        "Snowflake (tabelas)", "snowflake", ("snowflake-connector-python",),
        (("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER"),), "SNOWFLAKE_PRIVATE_KEY",
        "defina SNOWFLAKE_ACCOUNT e SNOWFLAKE_WAREHOUSE, com SNOWFLAKE_AUTHENTICATOR=WORKLOAD_IDENTITY ou SNOWFLAKE_USER e a "
        "chave privada no cofre",
    ),
    "bigquery": CloudNeeds(
        "BigQuery", "bigquery", ("google-cloud-bigquery",), (("GOOGLE_CLOUD_PROJECT",), ("GOOGLE_APPLICATION_CREDENTIALS",)),
        None, "no job vale a service account (ADC/Workload Identity); em dev, gcloud auth application-default login",
    ),
    "redshift": CloudNeeds(
        "Amazon Redshift", "redshift", ("sqlalchemy", "sqlalchemy-redshift", "psycopg2-binary", "boto3"),
        (("REDSHIFT_HOST", "REDSHIFT_WORKGROUP"), ("REDSHIFT_HOST", "REDSHIFT_CLUSTER")), "REDSHIFT_PASSWORD",
        "defina REDSHIFT_HOST e REDSHIFT_WORKGROUP ou REDSHIFT_CLUSTER (papel IAM), ou REDSHIFT_USER com a senha no cofre",
    ),
    "glue": CloudNeeds(
        "AWS Glue (Iceberg)", "glue", ("pyiceberg", "boto3"),
        (("AWS_REGION",), ("AWS_DEFAULT_REGION",), ("AWS_PROFILE",), ("AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE")), None,
        "no job vale o papel IAM (Glue/EMR/ECS); em dev, AWS_PROFILE ou AWS_REGION com SSO",
    ),
    "synapse_sql": CloudNeeds(
        "Azure Synapse (SQL pool)", "tsql", ("sqlalchemy", "pyodbc"), (("SYNAPSE_HOST",),), None,
        "defina SYNAPSE_HOST; sem SYNAPSE_USER vale a managed identity, com ele o segredo SYNAPSE_PASSWORD vem do cofre",
    ),
    "fabric_warehouse": CloudNeeds(
        "Fabric Warehouse", "tsql", ("sqlalchemy", "pyodbc"), (("FABRIC_WAREHOUSE_HOST",),), None,
        "defina FABRIC_WAREHOUSE_HOST; sem FABRIC_WAREHOUSE_USER vale a managed identity, com ele o segredo "
        "FABRIC_WAREHOUSE_PASSWORD vem do cofre",
    ),
}



@dataclass(frozen=True)
class AccessNeeds:
    """A variável ``*_ACCESS`` da plataforma e o que cada modo pede, só em nomes."""

    variable: str
    app: Tuple[str, ...]
    app_secret: str
    user: Tuple[str, ...]
    user_secret: Optional[str] = None


_AZURE_APP = ("AZURE_APP_TENANT", "AZURE_APP_CLIENT_ID")
_AWS_ACCESS = AccessNeeds("AWS_ACCESS", ("AWS_ACCESS_KEY_ID",), "AWS_SECRET_ACCESS_KEY", ("AWS_PROFILE",))
_SNOWFLAKE_ACCESS = AccessNeeds(
    "SNOWFLAKE_ACCESS", ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_OAUTH_CLIENT_ID", "SNOWFLAKE_OAUTH_TOKEN_URL", "SNOWFLAKE_OAUTH_SCOPE"),
    "SNOWFLAKE_OAUTH_CLIENT_SECRET", ("SNOWFLAKE_ACCOUNT",))
# banco SQL e catálogo Iceberg REST não têm os dois modos: ficam de fora
ACCESS: Dict[str, AccessNeeds] = {
    "azure": AccessNeeds("AZURE_ACCESS", ("AZURE_STORAGE_ACCOUNT_URL", *_AZURE_APP), "AZURE_APP_CLIENT_SECRET",
                         ("AZURE_STORAGE_ACCOUNT_URL", *_AZURE_APP)),
    "onelake": AccessNeeds("AZURE_ACCESS", _AZURE_APP, "AZURE_APP_CLIENT_SECRET", _AZURE_APP),
    "aws": _AWS_ACCESS,
    "glue": _AWS_ACCESS,
    "redshift": _AWS_ACCESS,
    "google": AccessNeeds("GOOGLE_ACCESS", ("GOOGLE_CLOUD_PROJECT",), "GOOGLE_SERVICE_ACCOUNT_KEY",
                          ("GOOGLE_CLOUD_PROJECT", "GOOGLE_APP_CLIENT_ID"), "GOOGLE_APP_CLIENT_SECRET"),
    "bigquery": AccessNeeds("GOOGLE_ACCESS", (), "GOOGLE_SERVICE_ACCOUNT_KEY", ("GOOGLE_APP_CLIENT_ID",), "GOOGLE_APP_CLIENT_SECRET"),
    "databricks": AccessNeeds("DATABRICKS_ACCESS", ("DATABRICKS_HOST", "DATABRICKS_CLIENT_ID"), "DATABRICKS_CLIENT_SECRET",
                              ("DATABRICKS_HOST",)),
    "unity": AccessNeeds("DATABRICKS_ACCESS", ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_CLIENT_ID"),
                         "DATABRICKS_CLIENT_SECRET", ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH")),
    "snowflake": _SNOWFLAKE_ACCESS,
    "snowflake_db": _SNOWFLAKE_ACCESS,
    "tsql": AccessNeeds("MSSQL_ACCESS", ("MSSQL_HOST", "MSSQL_USER"), "MSSQL_PASSWORD", ("MSSQL_HOST", *_AZURE_APP)),
    "synapse_sql": AccessNeeds("SYNAPSE_ACCESS", ("SYNAPSE_HOST", "SYNAPSE_USER"), "SYNAPSE_PASSWORD", ("SYNAPSE_HOST", *_AZURE_APP)),
    "fabric_warehouse": AccessNeeds("FABRIC_WAREHOUSE_ACCESS", ("FABRIC_WAREHOUSE_HOST", "FABRIC_WAREHOUSE_USER"),
                                    "FABRIC_WAREHOUSE_PASSWORD", ("FABRIC_WAREHOUSE_HOST", *_AZURE_APP)),
}

# tabela Delta: o lake e a credencial são os da nuvem; só o pacote muda
DELTA = CloudNeeds("Delta", "delta", ("deltalake",), (), None, "")

VAULT_VARIABLES = {
    "keyvault": ("AZURE_KEY_VAULT_URL",),
    "synapse": ("AZURE_KEY_VAULT_URL",),
    "fabric": ("AZURE_KEY_VAULT_URL",),
    "aws": (),
    "gcp": ("GOOGLE_CLOUD_PROJECT",),
    "databricks": ("DATABRICKS_SECRET_SCOPE",),
    "env": (),
}
VAULT_PACKAGES = {
    "keyvault": ("azure-keyvault-secrets", "azure-identity"),
    "aws": ("boto3",),
    "gcp": ("google-cloud-secret-manager",),
}


def _installed(dist: str) -> Optional[str]:
    try:
        return importlib.metadata.version(dist)
    except importlib.metadata.PackageNotFoundError:
        return None


def _defined(name: str) -> bool:
    return bool(os.environ.get(name, "").strip())


def _is_dev() -> bool:
    declared = os.environ.get(ENVIRONMENT_ENV, "").strip().lower()
    return declared in DEV_ENVIRONMENTS if declared else _defined("LAKE_LOCAL_ROOT")


def providers_in_use(manifest: Any) -> Dict[str, List[Tuple[str, Any]]]:
    """Provedor → [(entidade, instância)] das entidades da lib que importaram sem erro."""
    found: Dict[str, List[Tuple[str, Any]]] = {}
    for lib in manifest.libs:
        for entity in lib.entities:
            provider = getattr(entity.instance, "storage_provider", None)
            if provider is None:
                continue
            name = provider.describe().get("provider") or type(provider).__name__
            found.setdefault(str(name), []).append((entity.class_name, entity.instance))
    return found


def _package_checks(cloud: str, needs: CloudNeeds, lib_names: Sequence[str]) -> List[Check]:
    checks = []
    lib = lib_names[0] if lib_names else "<sua_lib>"
    for dist in needs.packages:
        version = _installed(dist)
        if version:
            checks.append(Check(f"{cloud}: pacote {dist}", OK, version))
        else:
            checks.append(Check(
                f"{cloud}: pacote {dist}", FAIL, "não instalado (as entidades usam esta nuvem)",
                f"pip install {lib}[{needs.extra}]  (ou pip install {dist})",
            ))
    return checks


def _access_check(name: str, needs: AccessNeeds) -> Optional[Check]:
    """O modo que ``*_ACCESS`` escolhe e o que falta para ele; ``None`` sem a variável."""
    mode = os.environ.get(needs.variable, "").strip().lower()
    if not mode:
        return None
    if mode not in ("app", "user"):
        return Check(name, FAIL, f"{needs.variable} com valor desconhecido", f"use {needs.variable}=app ou {needs.variable}=user")
    variables, secret = (needs.app, needs.app_secret) if mode == "app" else (needs.user, needs.user_secret)
    missing = [variable for variable in variables if not _defined(variable)]
    if secret and not _defined(SECRETS_PROVIDER_ENV) and not (_is_dev() and _defined(secret)):
        missing.append(f"{secret} (no cofre de {SECRETS_PROVIDER_ENV})")
    who = "app registration ou equivalente" if mode == "app" else "OAuth da pessoa, pelo navegador"
    if missing:
        return Check(name, FAIL, f"{needs.variable}={mode} ({who}) incompleto", f"defina {', '.join(missing)}")
    return Check(name, OK, f"{needs.variable}={mode}: {who}" + (f", com {secret} do cofre" if secret else ""))


def _identity_check(cloud: str, needs: CloudNeeds) -> Check:
    name = f"{cloud}: credencial"
    if _defined("LAKE_LOCAL_ROOT"):
        return Check(name, OK, "LAKE_LOCAL_ROOT definida: lake local (dev/CI), sem nuvem")
    declared = _access_check(name, ACCESS[cloud]) if cloud in ACCESS else None
    if declared is not None:
        return declared
    for group in needs.identity:
        if all(_defined(v) for v in group):
            return Check(name, OK, f"identidade sem segredo ({' + '.join(group)} definida)")
    if needs.secret and _defined(SECRETS_PROVIDER_ENV):
        return Check(name, OK, f"segredo {needs.secret} lido do cofre ({SECRETS_PROVIDER_ENV} definida)")
    if needs.secret and _is_dev():
        status = OK if _defined(needs.secret) else FAIL
        detail = f"dev: {needs.secret} {'definida' if status == OK else 'ausente'} no ambiente"
        return Check(name, status, detail, "" if status == OK else needs.identity_hint)
    if cloud in ("aws", "google", "bigquery", "glue"):
        return Check(name, WARN, "nenhuma variável; vale a identidade do ambiente (papel IAM/service account), se houver", needs.identity_hint)
    return Check(name, FAIL, "nenhuma identidade nem cofre configurado", needs.identity_hint)


def secrets_checks() -> List[Check]:
    """Origem dos segredos (SEC-07): cofre em produção, variável de ambiente só em dev."""
    choice = os.environ.get(SECRETS_PROVIDER_ENV, "").strip().lower()
    name = "segredos"
    if not choice:
        if _is_dev():
            return [Check(name, OK, f"dev: variáveis de ambiente ({SECRETS_PROVIDER_ENV} ausente)")]
        return [Check(
            name, WARN, f"{SECRETS_PROVIDER_ENV} ausente: segredos pedidos pela lib vão falhar fora de dev",
            f"defina {SECRETS_PROVIDER_ENV}=keyvault|synapse|fabric|aws|gcp|databricks e a variável do cofre",
        )]
    if choice not in VAULT_VARIABLES:
        return [Check(name, FAIL, f"{SECRETS_PROVIDER_ENV}={choice} inválido", "use keyvault, synapse, fabric, aws, gcp, databricks ou env")]
    checks = []
    missing = [v for v in VAULT_VARIABLES[choice] if not _defined(v)]
    if missing:
        checks.append(Check(name, FAIL, f"{SECRETS_PROVIDER_ENV}={choice} sem {', '.join(missing)}", f"defina {', '.join(missing)}"))
    elif choice == "env" and not _is_dev():
        checks.append(Check(
            name, WARN, f"{SECRETS_PROVIDER_ENV}=env fora de dev: segredo em variável de ambiente",
            "em produção use o cofre (keyvault, synapse, fabric, aws, gcp, databricks)",
        ))
    else:
        checks.append(Check(name, OK, f"{SECRETS_PROVIDER_ENV}={choice}" + (f" ({', '.join(VAULT_VARIABLES[choice])} definida)" if VAULT_VARIABLES[choice] else "")))
    for dist in VAULT_PACKAGES.get(choice, ()):
        version = _installed(dist)
        checks.append(Check(
            f"segredos: pacote {dist}", OK if version else FAIL, version or "não instalado",
            "" if version else f"pip install {dist}",
        ))
    return checks


def _short(exc: BaseException) -> str:
    text = " ".join(f"{type(exc).__name__}: {exc}".split())
    text = redact_secrets(text)
    return text if len(text) <= 240 else text[:239] + "…"


def _default_factories(
    manifest: Any, used: Dict[str, List[Tuple[str, Any]]], problems: List[Check]
) -> List[Tuple[str, Callable[[], Any], List[Tuple[str, Any]]]]:
    """A fábrica da lib para cada provedor e container das entidades usadas (o pipeline recebe o cliente pronto).

    Lib sem ``config/config.py`` não tem fábrica padrão (segue sem ela). Qualquer outro erro
    ao importar a config vira um item FALHA em ``problems``.
    """
    out: List[Tuple[str, Callable[[], Any], List[Tuple[str, Any]]]] = []
    for lib in manifest.libs:
        name = f"{lib.name}.config.config"
        try:
            module = importlib.import_module(name)
        except ModuleNotFoundError as exc:
            if exc.name not in (name, f"{lib.name}.config"):
                problems.append(Check(f"config {lib.name}", FAIL, f"não importou: {_short(exc)}", f"instale a dependência que falta ou rode 'daedaluspy upgrade' em {lib.name}"))
            continue
        except Exception as exc:  # erro dentro da config da lib: vira item do relatório
            problems.append(Check(f"config {lib.name}", FAIL, f"não importou: {_short(exc)}", f"corrija {lib.name}/config/config.py ou rode 'daedaluspy upgrade'"))
            continue
        table = getattr(module, CONFIG_MAP_NAME, {})  # o mapa único provedor → fábrica, da própria lib
        local = bool((os.environ.get(LOCAL_ROOT_ENV) or "").strip())  # o open_client usa o lake local, como o run
        for provider, entities in sorted(used.items()):
            files = getattr(entities[0][1].storage_provider, "stores_files", True)
            config = table.get("local" if local and files else provider)
            if config is None:
                continue
            by_container: Dict[Any, List[Tuple[str, Any]]] = {}
            for item in entities:
                by_container.setdefault(item[1].storage_provider.container, []).append(item)
            for container, group in sorted(by_container.items(), key=lambda kv: str(kv[0])):
                # o mesmo caminho do run: o ambiente, o container (bucket, workspace, volume, stage) e o cofre
                factory: Callable[[], Any] = functools.partial(
                    open_client, lib.name, group[0][1].storage_provider, Path(lib.path).parent)
                out.append((f"{config.__name__}.from_env({container})", factory, group))
    return out


def connection_checks(manifest: Any, used: Dict[str, List[Tuple[str, Any]]]) -> List[Check]:
    """Abre cada conexão de lake e confere cliente, container e permissão de leitura (``--connection``)."""
    checks: List[Check] = []
    targets = _default_factories(manifest, used, checks)
    if not targets:
        return checks + [Check("conexão", SKIPPED, "nenhuma fábrica de conexão do lake na lib para as entidades usadas")]
    for label, factory, entities in targets:
        try:
            client = factory() if callable(factory) else factory
        except Exception as exc:  # cada falha vira um item do relatório; o doctor segue para as outras
            checks.append(Check(f"conexão {label}", FAIL, f"não abriu: {_short(exc)}", "rode 'daedaluspy doctor' sem --connection e corrija os itens de credencial"))
            continue
        seen = set()
        for entity_name, instance in entities:
            provider = instance.storage_provider
            key = (type(provider).__name__, provider.container)
            if key in seen:
                continue
            seen.add(key)
            name = f"conexão {label} → {entity_name} ({provider.describe().get('provider')}:{provider.container})"
            try:
                provider.check_access(client)
            except Exception as exc:  # idem: falha de rede, permissão ou container errado
                checks.append(Check(name, FAIL, _short(exc), "confira a identidade, o papel de menor privilégio e o nome do container (docs/clouds.md)"))
            else:
                checks.append(Check(name, OK, "alcançável e com permissão de leitura"))
    return checks


MASK_CHECK = "máscara"
MASK_KEY_NAME = "DATA_MASK_KEY"


def personal_entities(manifest: Any) -> Dict[str, List[str]]:
    """Lib → entidades com ao menos uma coluna ``personal`` (só as que importaram sem erro)."""
    found: Dict[str, List[str]] = {}
    for lib in manifest.libs:
        for entity in lib.entities:
            source = getattr(entity, "cls", None) or getattr(entity, "instance", None)
            columns = getattr(source, "columns", None)
            if not callable(columns):
                continue
            if any(getattr(column, "personal", None) is not None for column in columns()):
                found.setdefault(lib.name, []).append(entity.class_name)
    return found


def _lib_module(lib: Any, relative: str) -> Any:
    from daedaluspy.project.discovery import importable

    with importable(Path(lib.path).parent):
        return importlib.import_module(f"{lib.name}.{relative}")


def _mask_check_for(lib: Any, entities: List[str], connect: bool, name: str) -> Check:
    """Monta a chave da máscara pelo mesmo caminho do ``run`` (``Runtime.mask_key`` com o ``MaskKey`` da lib)."""
    required = bool(entities)
    bad = FAIL if required else WARN
    impact = (
        f"{len(entities)} entidade(s) com dado pessoal ({', '.join(sorted(entities)[:6])}"
        f"{', …' if len(entities) > 6 else ''}) não podem ser lidas nem gravadas"
        if required else "nenhuma entidade com dado pessoal por enquanto"
    )
    vault_fix = (
        f"em produção: defina {SECRETS_PROVIDER_ENV}=keyvault|synapse|fabric|aws|gcp|databricks e a variável do cofre, "
        f"com o segredo {MASK_KEY_NAME} lá dentro (docs/clouds.md)"
    )
    dev_fix = f"em dev: export {ENVIRONMENT_ENV}=dev e {MASK_KEY_NAME}=<chave com 16+ caracteres, fora do git>"
    try:
        _lib_module(lib, "governance.masks")
    except Exception as exc:  # lib anterior à 2.0 ou import quebrado: vira item do relatório
        return Check(name, bad, f"não consegui carregar MaskKey de {lib.name}: {_short(exc)}; {impact}",
                     f"rode 'daedaluspy upgrade' em {lib.name}")

    choice = os.environ.get(SECRETS_PROVIDER_ENV, "").strip().lower()
    from_vault = bool(choice) and choice != "env"
    if not from_vault and not _is_dev():
        where = f"{SECRETS_PROVIDER_ENV}=env" if choice else f"{SECRETS_PROVIDER_ENV} ausente"
        return Check(
            name, bad,
            f"fora de dev ({ENVIRONMENT_ENV}={os.environ.get(ENVIRONMENT_ENV, '') or 'ausente'}) a chave de máscara "
            f"precisa vir do cofre, e {where}: {impact}",
            f"{vault_fix}; {dev_fix}",
        )
    if from_vault and not connect:
        missing = [v for v in VAULT_VARIABLES.get(choice, ()) if not _defined(v)]
        if choice not in VAULT_VARIABLES or missing:
            detail = f"{SECRETS_PROVIDER_ENV}={choice} " + ("inválido" if choice not in VAULT_VARIABLES else f"sem {', '.join(missing)}")
            return Check(name, bad, f"cofre da chave de máscara incompleto: {detail}; {impact}", vault_fix)
        return Check(
            name, OK,
            f"chave de máscara no cofre ({SECRETS_PROVIDER_ENV}={choice}, segredo {MASK_KEY_NAME}); "
            "não lida sem rede: use 'daedaluspy doctor --connection' para ler",
        )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            key = Runtime(lambda _name: Path(lib.path).parent).mask_key(lib.name)
        except Exception as exc:  # MaskKeyMissing, SecretConfigError, SecretAccessError: a mensagem nunca traz a chave
            absent = not from_vault and not _defined(MASK_KEY_NAME)
            detail = (
                f"chave de máscara ausente ({MASK_KEY_NAME} não definida)" if absent
                else f"chave de máscara não carregou: {_short(exc).rstrip('.')}"
            )
            wrong_value = not from_vault and not absent  # definida e recusada (curta): erro de configuração mesmo sem PII
            return Check(name, FAIL if wrong_value else bad, f"{detail}; {impact}", vault_fix if from_vault else dev_fix)
    if key is None:
        return Check(name, bad, f"chave de máscara ausente ({MASK_KEY_NAME} não definida); {impact}", dev_fix)
    return Check(name, OK, f"chave de máscara disponível ({key.origin}); o valor nunca é mostrado")


def mask_key_checks(manifest: Any, connect: bool = False) -> List[Check]:
    """
    A chave da máscara (DOC-01, DOC-03): com dado pessoal no projeto, chave que não carrega é FALHA.

    Sem rede (padrão e ``--offline``) só confere a configuração do cofre; com ``--connection``
    lê a chave pelo cofre. Variável de ambiente só vale em dev. O valor nunca aparece.
    """
    if not manifest.libs:
        return []
    personal = personal_entities(manifest)
    libs = [lib for lib in manifest.libs if lib.name in personal] or [lib for lib in manifest.libs if not getattr(lib, "error", None)][:1]
    checks = []
    for lib in libs:
        name = MASK_CHECK if len(libs) == 1 else f"{MASK_CHECK} {lib.name}"
        checks.append(_mask_check_for(lib, personal.get(lib.name, []), connect, name))
    return checks


def cloud_checks(root: Path, connect: bool = False, manifest: Any = None) -> List[Check]:
    """Itens de nuvem do doctor para as libs e pipelines em ``root``."""
    if manifest is None:
        from daedaluspy.project.manifest import load_manifest

        manifest = load_manifest(root)
    used = providers_in_use(manifest)
    lib_names = [lib.name for lib in manifest.libs]
    checks: List[Check] = []
    if not used:
        checks.append(Check("nuvem", SKIPPED, "nenhuma entidade com storage_provider encontrada"))
    for provider in sorted(used):
        needs = CLOUDS.get(provider)
        entities = ", ".join(sorted({name for name, _ in used[provider]})[:6])
        if needs is None:
            checks.append(Check(f"{provider}: entidades", OK, entities or "-"))
            continue
        checks.append(Check(f"{provider}: entidades", OK, f"{needs.label}: {entities}"))
        checks.extend(_package_checks(provider, needs, lib_names))
        checks.append(_identity_check(provider, needs))
        if any(instance.file_handler.extension == "delta" for _, instance in used[provider]):
            checks.extend(_package_checks(provider, DELTA, lib_names))
    checks.extend(secrets_checks())
    checks.extend(mask_key_checks(manifest, connect))
    if connect:
        checks.extend(connection_checks(manifest, used))
    else:
        checks.append(Check("conexão", SKIPPED, "sem rede por padrão; use 'daedaluspy doctor --connection' para testar o acesso"))
    return checks


def summarize(checks: Iterable[Check]) -> Tuple[List[str], List[str]]:
    """(problemas, avisos) para o resultado do doctor."""
    problems, warnings = [], []
    for check in checks:
        if check.status == FAIL:
            problems.append(f"{check.name}: {check.detail}")
        elif check.status == WARN:
            warnings.append(f"{check.name}: {check.detail}")
    return problems, warnings
