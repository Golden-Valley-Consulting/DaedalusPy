"""
Gerador de pipeline (``daedaluspy create-pipeline``).

Escreve ``<saída>/<sistema>_<dado>_<camada>/`` com ``config.py`` (o config recebe
o cliente do lake no ``__init__`` e guarda cada fonte num atributo e o alvo em
``self.target``), ``steps.py`` (um ProcessStep inicial, que recebe as fontes no
``__init__``), ``flowbuilder.py`` (o flow recebe o config e a lista de steps),
``main.py`` (``main(date_reference, lake)``), a pasta ``base/`` (a base do pipeline, um
arquivo por tema, com carimbo) e os testes dos steps. Entidades, máscara e logger vêm da lib; o pipeline
não depende do pacote ``daedaluspy`` em produção, e nada nele lê variável de ambiente.
"""
import inspect
import re
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from daedaluspy import __version__
from daedaluspy._validation import (
    closest,
    did_you_mean,
    ensure_within,
    to_pascal_case,
    to_snake_case,
    usage,
    validate_class_name,
    validate_identifier,
)
from daedaluspy.generators.entity import PROVIDERS, TABLE_STORES
from daedaluspy.generators.render import indent, pipeline_base, render, require_current_base, write_all
from daedaluspy.lib_template import PIPELINE_BASE_FILES
from daedaluspy.lib_template.config.config import CONFIG_BY_PROVIDER

TIERS = ("raw", "clear", "model")
TEMPLATE_TYPES = ("essential", "all")
# nuvem → config de conexão da lib: o mapa é o CONFIG_BY_PROVIDER da própria base (config/config.py)
CONNECTIONS = {name: factory.__name__ for name, factory in CONFIG_BY_PROVIDER.items()}
# nuvem → o cliente do lake que o config recebe (docstring do config e do main)
_LAKE_KINDS = {
    "local": "LocalContainer",
    "azure": "ContainerClient, SparkFileSystem ou LocalContainer",
    "onelake": "ContainerClient, SparkFileSystem ou LocalContainer",
    "aws": "Bucket do S3, SparkFileSystem ou LocalContainer",
    "google": "Bucket do GCS, SparkFileSystem ou LocalContainer",
    "databricks": "DatabricksVolume, SparkFileSystem ou LocalContainer",
    "snowflake": "SnowflakeStage ou LocalContainer",
    "sql": "Engine do SQLAlchemy",
    "tsql": "Engine do SQLAlchemy",
    "iceberg": "Catalog do pyiceberg",
    "unity": "SparkCatalog, ou o Engine do SQL warehouse",
    "snowflake_db": "conexão do snowflake-connector-python",
    "bigquery": "Client do google-cloud-bigquery",
    "redshift": "Engine do SQLAlchemy",
    "glue": "Catalog do pyiceberg",
    "synapse_sql": "Engine do SQLAlchemy",
    "fabric_warehouse": "Engine do SQLAlchemy",
}
# provider que só guarda tabela → a nuvem dele; o parâmetro do config é o do ``_CLIENTS``
_TABLE_PROVIDERS = {PROVIDERS[store]: store for store in TABLE_STORES}
_LAKE_PROVIDERS = {provider: store for store, provider in PROVIDERS.items() if store not in TABLE_STORES}
# parâmetro do config e do main → (o que ele é, na docstring)
_CLIENTS = {
    "lake": "cliente do storage das entidades",
    "banco": "conexão com o banco das entidades",
    "catalogo": "catálogo das tabelas",
}
_CATALOGS = ("iceberg", "glue", "unity")
_CLIENT_OF = {store: "catalogo" if store in _CATALOGS else "banco" for store in TABLE_STORES}  # as outras nuvens: lake
_NO_SECRET = ("unity", "bigquery", "glue")  # a identidade do job basta: a conexão não lê o cofre
DEFAULT_LIB_NAME = "corp_data"

# camada do alvo → camada padrão das fontes
_DEFAULT_SOURCE_TIER = {"raw": "raw", "clear": "raw", "model": "clear"}
_SOURCE_RE = re.compile(r"^(?P<name>[a-z][a-z0-9_]*)=(?P<cls>[A-Za-z_][A-Za-z0-9_]*)(?::(?P<tier>raw|clear|model))?$")


@dataclass(frozen=True)
class EntityRef:
    """Uma entidade da lib referenciada pelo pipeline: ``<lib>.data.<camada>.<módulo>.<Classe>``."""

    class_name: str
    module: str
    tier: str
    alias: Optional[str] = None  # o nome no pipeline, quando outra entidade dele tem a mesma classe em outra camada

    @property
    def local_name(self) -> str:
        """O nome da classe no código do pipeline."""
        return self.alias or self.class_name

    def import_line(self, lib: str) -> str:
        renamed = f" as {self.alias}" if self.alias else ""
        return f"from {lib}.data.{self.tier}.{self.module} import {self.class_name}{renamed}"

    def file(self, lib_dir: Path) -> Path:
        return lib_dir / "data" / self.tier / f"{self.module}.py"

    def exists_in(self, lib_dir: Optional[Path]) -> bool:
        if lib_dir is None:
            return False
        path = self.file(lib_dir)
        return path.is_file() and f"class {self.class_name}(" in path.read_text(encoding="utf-8")

    def saves_by_file(self, lib_dir: Optional[Path]) -> bool:
        """A entidade grava por arquivo (``SaveByFile``)? Lê só o código da lib, sem importar."""
        if lib_dir is None or not self.exists_in(lib_dir):
            return False
        return "SaveByFile(" in self.file(lib_dir).read_text(encoding="utf-8")

    def table_store(self, lib_dir: Optional[Path]) -> Optional[str]:
        """A nuvem de tabela (``sql``, ``unity``, ``glue``...) se a entidade mora numa (lê o código, sem importar)."""
        if lib_dir is None or not self.exists_in(lib_dir):
            return None
        match = _TABLE_PROVIDER_RE.search(self.file(lib_dir).read_text(encoding="utf-8"))
        return _TABLE_PROVIDERS[match["provider"]] if match else None

    def table_place(self, lib_dir: Optional[Path]) -> Optional[str]:
        """O banco ou o catálogo declarado no provider da entidade (lê o código, sem importar)."""
        store = self.table_store(lib_dir)
        if store is None or lib_dir is None:
            return None
        pattern = rf"storage_provider = \w+\([^)]*?\b{TABLE_STORES[store][1]}=[\"'](?P<place>[^\"']+)[\"']"
        match = re.search(pattern, self.file(lib_dir).read_text(encoding="utf-8"))
        return match["place"] if match else None

    def lake_store(self, lib_dir: Optional[Path]) -> "Optional[_Client]":
        """A nuvem e o container da entidade que grava no lake (lê o código, sem importar)."""
        if lib_dir is None or not self.exists_in(lib_dir):
            return None
        match = _LAKE_PROVIDER_RE.search(self.file(lib_dir).read_text(encoding="utf-8"))
        if match is None:
            return None
        names = dict(_KEYWORD_RE.findall(match["args"]))
        place = names.get("container") or "/".join(names[k] for k in ("workspace", "lakehouse") if k in names)
        return _Client(_LAKE_PROVIDERS[match["provider"]], place or None)

    def extension(self, lib_dir: Optional[Path]) -> Optional[str]:
        """Extensão do ``HandlerFactory.get_file_handler(...)`` da entidade (lê o código, sem importar)."""
        if lib_dir is None or not self.exists_in(lib_dir):
            return None
        match = _HANDLER_RE.search(self.file(lib_dir).read_text(encoding="utf-8"))
        return match["ext"].lower() if match else None


# O que o read_data_by_* devolve por extensão, e como o step inicial e o teste dele lidam com isso.
# Tabular (csv, parquet, xlsx): DataFrame. JSON: lista ou dicionário, como veio. XML: BytesIO.
# ZIP e PDF: BytesIO sem forma tabular; o step inicial pede o parser em vez de devolver bytes.
_FIRST_STEP_BODY = {
    "json": 'return pl.json_normalize(data.read(self.{source}))  # JSON como veio (lista ou dicionário) vira tabela',
    "xml": ('rows = ElementTree.parse(data.read(self.{source})).getroot()  # XML plano; aninhado pede parser à mão\n'
            '        return pl.DataFrame([{{field.tag: field.text for field in row}} for row in rows])'),
    "zip": ('# data.read(self.{source}) é o {ext} como veio (BytesIO): extraia a tabela e devolva um DataFrame.\n'
            '        raise NotImplementedError("Escreva a leitura do {ext} da fonte \'{source}\' neste step.")'),
}
_FIRST_STEP_BODY["pdf"] = _FIRST_STEP_BODY["zip"]
_FAKE_AS = {
    "json": '{cls}.fake(rows=20, seed={seed}).to_dicts()',
    "xml": 'BytesIO({cls}.fake(rows=20, seed={seed}, engine="pandas").to_xml(index=False, parser="etree").encode("utf-8"))',
    "zip": "BytesIO()",
    "pdf": "BytesIO()",
}
_HANDLER_RE = re.compile(r"get_file_handler\(\s*[\"'](?P<ext>\w+)[\"']")


_TABLE_PROVIDER_RE = re.compile(r"storage_provider = (?P<provider>" + "|".join(_TABLE_PROVIDERS) + r")\(")
_LAKE_PROVIDER_RE = re.compile(
    r"storage_provider = (?P<provider>" + "|".join(_LAKE_PROVIDERS) + r")\((?P<args>[^)]*)\)")
_KEYWORD_RE = re.compile(r"(\w+)=[\"']([^\"']+)[\"']")
_CLASS_RE = re.compile(r"^class (?P<cls>[A-Za-z_][A-Za-z0-9_]*)\(", re.MULTILINE)


def lib_entities(lib_dir: Path) -> Dict[str, List[str]]:
    """Classe de entidade → camadas em que ela está na lib (lê o código de ``data/<camada>``, sem importar)."""
    found: Dict[str, List[str]] = {}
    for tier in TIERS:
        for path in sorted((lib_dir / "data" / tier).glob("*.py")):
            for match in _CLASS_RE.finditer(path.read_text(encoding="utf-8")):
                found.setdefault(match["cls"], []).append(tier)
    return found


# a fonte vira atributo do config, parâmetro e atributo do step, e variável no teste: um destes nomes seria trocado
RESERVED_SOURCE_NAMES = frozenset({
    "target", "name", "tags", "logger", "engine", "mask_key", "lineage", "spark_session", "sources", "success_message", "error_message",
    "describe", "source_names", "validate",  # métodos do PipelineConfig
    "add_metric", "description", "execute", "reads", "run",  # do ProcessStep
    "self", "super", "data", "result", "pl", "pd",  # do código gerado
})


def parse_sources(raw: Iterable[str], target_tier: str) -> Dict[str, EntityRef]:
    """``["pedidos=PedidoVenda", "clientes=Cliente:raw"]`` → nome da fonte → entidade."""
    sources: Dict[str, EntityRef] = {}
    for chunk in raw:
        for item in chunk.split(","):
            item = item.strip()
            if not item:
                continue
            match = _SOURCE_RE.match(item)
            if not match:
                raise usage(f"--sources: '{item}' inválido; use nome=Entidade[:camada].", f"--sources {item}",
                            "--sources pedidos=PedidoVenda:raw clientes=Cliente", "SOURCES_INVALID")
            name = validate_identifier(match["name"], "Nome da fonte")
            if name in RESERVED_SOURCE_NAMES:
                raise usage(f"--sources: '{name}' já é usado no código do pipeline; dê outro nome à fonte.", f"--sources {item}",
                            "--sources pedidos=PedidoVenda:raw clientes=Cliente", "SOURCES_INVALID")
            if name in sources:
                raise usage(f"--sources: fonte '{name}' repetida.", f"--sources {item}",
                            "declare cada fonte uma vez", "SOURCE_DUPLICATE")
            class_name = validate_class_name(match["cls"], f"Entidade da fonte '{name}'")
            tier = match["tier"] or _DEFAULT_SOURCE_TIER[target_tier]
            sources[name] = EntityRef(class_name, to_snake_case(class_name), tier)
    return sources


_EACH_FILE_COMMENT = """
        # Arquivo a arquivo pela fonte "{source}": um parquet por arquivo e o controle em
        # _control/<pipeline>/arquivos.parquet. As duas decisões são obrigatórias."""
_EACH_FILE_KWARGS = """
            stop_on_file_error=False,  # True: para no primeiro arquivo que falhar
            reprocess_changed_files=True,  # True: arquivo já processado que chegou com outro etag roda de novo"""


def _identifier(name: str) -> str:
    """O nome do banco ou do catálogo como parte de um parâmetro Python: ``DW-Vendas`` → ``dw_vendas``."""
    return re.sub(r"\W+", "_", name, flags=re.ASCII).strip("_").lower() or "outro"


@dataclass(frozen=True)
class _Client:
    """Um cliente que o config recebe: a nuvem, o banco ou o catálogo, e o nome dele quando a entidade o declara."""

    store: str
    place: Optional[str] = None

    @property
    def kind(self) -> str:
        return _CLIENT_OF.get(self.store, "lake")


def _lake_snippet(client: _Client, name: str, lib: str) -> "tuple[str, str]":
    """Como o notebook ou o job monta o cliente do lake, do banco ou do catálogo, no README do pipeline: (imports, montagem)."""
    cloud = client.store
    if cloud in _CLIENT_OF:
        config: Any = CONFIG_BY_PROVIDER[cloud]
        argument = list(inspect.signature(config.from_env).parameters)[1]  # o nome que a config usa
        place = f'{argument}="{client.place or "<nome>"}"'
        if cloud == "unity":
            return (f"from {lib}.config.config import {CONNECTIONS[cloud]}",
                    f"{name} = {CONNECTIONS[cloud]}.from_spark(spark, {place})  # sem Spark: from_env, por um SQL warehouse")
        vault = "" if cloud in _NO_SECRET else ", secrets=cofre"
        return (f"import os\n\nfrom {lib}.config.config import {CONNECTIONS[cloud]}",
                f"{name} = {CONNECTIONS[cloud]}.from_env(os.environ, {place}{vault})")
    if cloud == "local":
        return (f"from {lib}.data.base import LocalContainer",
                f'{name} = LocalContainer(root="/caminho/do/lake", container_name="{client.place or "datalake"}")')
    config = CONNECTIONS[cloud]
    if cloud == "azure":
        return (f"from {lib}.config.config import AzureConfig, EnvSource, MaskConfig",
                "azure = AzureConfig(env_source=EnvSource.SPARK, spark_session=spark)  # AZURE_APP_* do Spark\n"
                f'{name} = azure.container_client(account_url="https://<conta>.blob.core.windows.net", '
                f'container="{client.place or "datalake"}")')
    return (f"from {lib}.config.config import {config}",
            f"{name} = ...  # cliente do lake: veja {config} em {lib}/config/config.py")


# nuvem → (classe do cofre, como o notebook monta o cofre) no README do pipeline
_VAULTS = {
    "azure": ("KeyVaultSecretProvider", 'cofre = KeyVaultSecretProvider("https://<cofre>.vault.azure.net")'),
    "onelake": ("NotebookKeyVaultProvider",
                'cofre = NotebookKeyVaultProvider("https://<cofre>.vault.azure.net", platform="fabric")'),
    "aws": ("AwsSecretsManagerProvider", 'cofre = AwsSecretsManagerProvider(region_name="<região>")'),
    "google": ("GcpSecretManagerProvider", 'cofre = GcpSecretManagerProvider("<projeto>")'),
    "databricks": ("DatabricksSecretsProvider", 'cofre = DatabricksSecretsProvider("<escopo>", dbutils=dbutils)'),
    "snowflake": ("KeyVaultSecretProvider", 'cofre = KeyVaultSecretProvider("https://<cofre>.vault.azure.net")'),
}
_VAULTS.update(unity=_VAULTS["databricks"], bigquery=_VAULTS["google"], redshift=_VAULTS["aws"], glue=_VAULTS["aws"],
               fabric_warehouse=_VAULTS["onelake"])
# nuvem → o destino do log no lake (todo run): classe e como monta
_LOG_DESTINATIONS = {
    "azure": ("BlobStorageDestination", 'BlobStorageDestination(lake, prefix="logs/{name}")'),
    "onelake": ("BlobStorageDestination", 'BlobStorageDestination(lake, prefix="logs/{name}")'),
    "aws": ("S3StorageDestination", 'S3StorageDestination(lake, prefix="logs/{name}")'),
    "google": ("GCSStorageDestination", 'GCSStorageDestination(lake, prefix="logs/{name}")'),
}


def _runtime_snippet(cloud: str, lib: str, name: str, imported: bool = False, lake: str = "lake") -> "tuple[str, str]":
    """
    Como o notebook monta a chave da máscara e o logger do run, no README do pipeline: (imports, montagem).
    A chave vem do ``MaskConfig`` da lib, no padrão das outras configs: o engenheiro escolhe só a fonte
    (``EnvSource``) e não precisa saber o nome da chave.
    """
    config_import = [] if imported else [f"from {lib}.config.config import EnvSource, MaskConfig"]
    if cloud == "local":
        imports = [*config_import, f"from {lib}.tools.logger import ConsoleDestination, Logger"]
        build = ['mask_key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=".env").mask_key()  # dev e testes',
                 "logger = Logger([ConsoleDestination()])"]
        return "\n".join(imports), "\n".join(build)
    vault_class, vault_build = _VAULTS.get(cloud, _VAULTS["azure"])
    if cloud in _CLIENT_OF:  # sem lake: o banco e o catálogo não guardam o arquivo do log
        log_class, log_build = "ConsoleDestination", "ConsoleDestination()"
    else:
        log_class, log_build = _LOG_DESTINATIONS.get(
            cloud, ("StorageDestination", f'StorageDestination(<Entidade>().storage_provider, lake, prefix="logs/{name}")'))
    log_line = re.sub(r"\blake,", f"{lake},", log_build.format(name=name))
    imports = [
        *config_import,
        f"from {lib}.config.secrets import {vault_class}",
        f"from {lib}.tools.logger import {', '.join(sorted({log_class, 'EmailDestination', 'Logger'}))}",
    ]
    build = [
        "# dev e testes: EnvSource.DOTENV, env_file_path=\".env\" · cofre: EnvSource.VAULT, secret_provider=cofre",
        "mask_key = MaskConfig(env_source=EnvSource.SPARK, spark_session=spark).mask_key()",
        f"{vault_build}  # o segredo do e-mail de alerta",
        "logger = Logger([",
        f"    {log_line},  # todo run: o resumo do run em JSON",
        '    EmailDestination(tenant_id="<tenant>", client_id="<app>", sender_email="<remetente>",',
        '                     recipient_email="<time de dados>", secrets=cofre),  # só em erro',
        "])",
    ]
    return "\n".join(imports), "\n".join(build)


class PipelineGenerator:
    """Gera a pasta do pipeline ``<sistema>_<dado>_<camada>``."""

    def __init__(
        self,
        system_name: str,
        dataname: str,
        tier: str,
        output_path: Path = Path("."),
        template_type: str = "all",
        lib_name: str = DEFAULT_LIB_NAME,
        lib_dir: Optional[Path] = None,
        cloud: str = "azure",
        entity_target: Optional[str] = None,
        entity_target_class: Optional[str] = None,
        sources: Iterable[str] = (),
        force: bool = False,
    ):
        if tier not in TIERS:
            raise usage(f"Camada '{tier}' inválida.{did_you_mean(tier, TIERS, 'Camadas')}", "--tier",
                        "--tier raw|clear|model", "TIER_INVALID")
        if template_type not in TEMPLATE_TYPES:
            raise usage(f"--template-type '{template_type}' inválido.{did_you_mean(template_type, TEMPLATE_TYPES, 'Tipos')}",
                        "--template-type", "--template-type essential|all", "TEMPLATE_TYPE_INVALID")
        if cloud not in CONNECTIONS:
            raise usage(f"Nuvem '{cloud}' inválida.{did_you_mean(cloud, CONNECTIONS, 'Nuvens')}", "--cloud",
                        f"--cloud {'|'.join(CONNECTIONS)}", "CLOUD_INVALID")
        validate_identifier(system_name, "Nome do sistema")
        validate_class_name(dataname, "Nome do dado")
        self.system = to_snake_case(system_name)
        self.tier = tier
        self.name = f"{self.system}_{to_snake_case(dataname)}_{tier}"
        target_class = validate_class_name(entity_target_class or dataname, "Classe da entidade alvo")
        target_module = to_snake_case(validate_identifier(entity_target or target_class, "Módulo da entidade alvo"))
        self.target = EntityRef(target_class, target_module, tier)
        self.prefix = to_pascal_case(to_snake_case(dataname))
        self.sources = self._named(parse_sources(sources, tier))
        self.lib = validate_identifier(lib_name, "Nome da biblioteca")
        self.lib_dir = Path(lib_dir) if lib_dir else None
        self.output_path = Path(output_path).resolve()
        self.template_type = template_type
        self.cloud = cloud
        self.force = force
        self._check_sources()

    def _named(self, sources: Dict[str, EntityRef]) -> Dict[str, EntityRef]:
        """As fontes; a que tem a mesma classe do alvo (ou de outra fonte) em outra camada ganha o nome com a camada."""
        same = [ref for ref in {self.target, *sources.values()}]
        def named(ref: EntityRef) -> EntityRef:
            clashes = any(other.class_name == ref.class_name and other.tier != ref.tier for other in same)
            return replace(ref, alias=f"{ref.class_name}{ref.tier.capitalize()}") if clashes else ref
        return {name: named(ref) for name, ref in sources.items()}

    def _check_sources(self) -> None:
        """
        Fonte que não está na lib é erro de uso (exit 2, nada criado), como no ``create-step
        --reads``: a entidade mais parecida vira o "Você quis dizer", e a que está em outra
        camada vira o ``:camada`` certo. Sem lib encontrada não há o que conferir.
        """
        if self.lib_dir is None:
            return
        known = lib_entities(self.lib_dir)
        for name, ref in self.sources.items():
            if ref.exists_in(self.lib_dir):
                continue
            where = f"--sources {name}={ref.class_name}"
            tiers = known.get(ref.class_name)
            if tiers:
                raise usage(f"--sources: a entidade {ref.class_name} da fonte '{name}' não está na camada {ref.tier} "
                            f"de {self.lib}; está em {', '.join(tiers)}.", where,
                            f"--sources {name}={ref.class_name}:{tiers[0]}", "SOURCE_UNKNOWN")
            close = closest(ref.class_name, known)
            fix = (f"--sources {name}={close}:{known[close][0]}" if close else
                   f"daedaluspy create-data {ref.class_name} --tier {ref.tier} --columns ... e rode o "
                   "create-pipeline de novo")
            raise usage(f"--sources: a entidade {ref.class_name} ({ref.tier}) da fonte '{name}' não existe em "
                        f"{self.lib}.{did_you_mean(ref.class_name, known, 'Entidades')}", where, fix, "SOURCE_UNKNOWN")

    @property
    def first_step(self) -> str:
        return f"Cria{self.target.class_name}"

    @property
    def each_file(self) -> Optional[str]:
        """Primeira fonte que grava por arquivo: o pipeline roda uma vez por arquivo dela."""
        return next((name for name, ref in self.sources.items() if ref.saves_by_file(self.lib_dir)), None)

    @property
    def project_dir(self) -> Path:
        out = self.output_path
        return out if out.name == self.name else ensure_within(out, out / self.name)

    def missing_entities(self) -> List[str]:
        """
        Entidades referenciadas que não existem na lib. Com a lib encontrada, só o alvo pode
        faltar (fonte que falta já parou no ``_check_sources``): vira aviso, porque o alvo
        costuma ser criado depois, com ``create-data``.
        """
        refs = [self.target, *self.sources.values()]
        return [f"{ref.class_name} ({ref.tier})" for ref in refs if not ref.exists_in(self.lib_dir)]

    def _store_of(self, ref: EntityRef) -> str:
        """A nuvem, o banco ou o catálogo da entidade; a que ainda não existe na lib vai no ``--cloud``."""
        if not ref.exists_in(self.lib_dir):
            return self.cloud
        store = ref.table_store(self.lib_dir)
        if store is None and self.cloud in _CLIENT_OF:
            return "azure"  # o --cloud fala do alvo novo; esta entidade mora no lake
        return store or self.cloud

    def _client_of(self, ref: EntityRef) -> _Client:
        found = ref.lake_store(self.lib_dir)
        if found is not None:
            return found
        client = _Client(self._store_of(ref), ref.table_place(self.lib_dir))
        if client.kind != "lake" or ref.exists_in(self.lib_dir):
            return client
        lakes = [other.lake_store(self.lib_dir) for other in self.sources.values()]
        return next((lake for lake in lakes if lake is not None and lake.store == client.store), client)  # o alvo ainda não existe

    def _client(self, ref: EntityRef) -> str:
        """O parâmetro do config que é o cliente da entidade: ``lake``, ``banco``, ``catalogo`` ou ``banco_<nome>``."""
        wanted = self._client_of(ref)
        return next(name for name, client in self._clients().items() if client == wanted)

    def _clients(self) -> Dict[str, _Client]:
        """
        Parâmetro do config → o cliente dele, na ordem lake, banco, catalogo (só os que o pipeline usa).
        Cada conexão é de um banco ou container só: com dois, cada um tem o parâmetro dele (``banco_erp``, ``lake_bronze``).
        """
        used = list(dict.fromkeys(self._client_of(ref) for ref in [*self.sources.values(), self.target]))
        found: Dict[str, _Client] = {}
        for kind in _CLIENTS:
            same = [client for client in used if client.kind == kind]
            if len(same) == 1:
                found[kind] = same[0]
            else:
                for client in same:
                    name = f"{kind}_{_identifier(client.place or 'alvo')}"
                    found[name if name not in found else f"{name}_{client.store}"] = client
        return found

    def _log_lake(self, clients: Dict[str, _Client]) -> str:
        """O parâmetro do lake que guarda o log do run: o do alvo, ou o primeiro."""
        target = self._client(self.target)
        lakes = [name for name, client in clients.items() if client.kind == "lake"]
        return target if target in lakes else next(iter(lakes), "lake")

    def _client_values(self) -> Dict[str, str]:
        """Os trechos dos templates que falam dos clientes que o config e o main recebem."""
        clients = self._clients()
        several = {client.kind for name, client in clients.items() if name != client.kind}
        docs = [f"{name}: {_CLIENTS[client.kind]}{f' em {client.place}' if client.kind in several and client.place else ''} "
                f"({_LAKE_KINDS.get(client.store, 'o cliente do storage')})."
                for name, client in clients.items()]
        snippets = [_lake_snippet(client, name, self.lib) for name, client in clients.items()]
        home = next(iter(clients.values())).store
        runtime = _runtime_snippet(home, self.lib, self.name, imported=any(client.store == "azure" for client in clients.values()),
                                   lake=self._log_lake(clients))
        call = ", ".join(f"{name}=..." for name in clients)
        cofre = [line for line in runtime[1].split("\n") if line.startswith("cofre = ")]
        needs_vault = any(client.store in _CLIENT_OF and client.store not in _NO_SECRET for client in clients.values())  # o cofre vem antes da conexão
        runtime_build = "\n".join(line for line in runtime[1].split("\n") if not needs_vault or line not in cofre)
        return {
            "client_params": ", ".join(f"{name}: Any" for name in clients),
            "client_names": ", ".join(clients),
            "client_args": ", ".join(f"{name}={name}" for name in clients),
            "client_docs": indent(docs, 12),
            "main_client_docs": indent(docs, 8),
            "main_client_params": indent([f"{name}: Any," for name in clients], 4),
            "main_example": f'"main() pede a data de referência: main(date(2026, 12, 18), {call}, mask_key=..., '
                            'logger=...). "' if len(clients) == 1 else
                            '"main() pede a data de referência: main(date(2026, 12, 18), "\n'
                            f'            "{call}, mask_key=..., logger=...). "',
            "lake_imports": "\n".join(dict.fromkeys(imports for imports, _ in snippets)),
            "lake_build": "\n".join([*(cofre if needs_vault else []), *(build for _, build in snippets)]),
            "runtime_imports": runtime[0],
            "runtime_build": runtime_build,
        }

    def _values(self) -> Dict[str, str]:
        entities = sorted({ref.import_line(self.lib) for ref in [self.target, *self.sources.values()]})
        each_file = self.each_file
        by_file = {name for name, ref in self.sources.items() if ref.saves_by_file(self.lib_dir)}
        pipeline_imports = ["Engine", "PipelineConfig", "Target", "WriteMode"]
        steps_imports = ["PipelineData", "ProcessStep"]
        if self.sources:
            pipeline_imports.append("Source")
            steps_imports.append("Source")
            lines = []
            for name, ref in self.sources.items():
                call = "Source.each_file" if name == each_file else "Source"
                if name in by_file:  # o nome de origem não sai do raw: a lib dá o nome <filename>_<timestamp>
                    lines.append("# fora do raw, cada arquivo se chama <filename>_<timestamp UTC>; o nome de origem "
                                 "fica no raw")
                lines.append(f"self.{name} = {call}({ref.local_name}, client={self._client(ref)})")
            sources_block = indent(lines, 8)
            names = list(self.sources)
            init_block = "\n".join([
                "",
                f"    def __init__(self, {', '.join(f'{n}: Source' for n in names)}) -> None:",
                f"        super().__init__(reads=[{', '.join(names)}])",
                *(f"        self.{n} = {n}" for n in names),
                "",
            ])
            first, ref = next(iter(self.sources.items()))
            ext = ref.extension(self.lib_dir) or ""
            execute_body = _FIRST_STEP_BODY.get(ext, "return data.read(self.{source})").format(
                source=first, ext=ext.upper())
        else:
            names = []
            sources_block = indent(["# self.pedidos = Source(PedidoVenda, client=lake)  ← declare aqui cada fonte, "
                                    "um atributo por fonte"], 8)
            init_block = ""
            execute_body = "return pl.DataFrame()  # declare as fontes em config.py e monte o alvo aqui"
        extensions = {name: ref.extension(self.lib_dir) or "" for name, ref in self.sources.items()}
        source_imports = sorted({ref.import_line(self.lib) for ref in self.sources.values()})
        source_imports += ["", "from ..base import PipelineData" + (", Source" if self.sources else "")]
        if any(_FAKE_AS.get(e, "").startswith("BytesIO") for e in extensions.values()):
            source_imports = ["from io import BytesIO", "", *source_imports]  # biblioteca padrão antes da lib
        test_sources = "".join(
            f"    {name} = {'Source.each_file' if name == each_file else 'Source'}({ref.local_name})\n"
            for name, ref in self.sources.items()
        )
        adds = [  # cada fonte no formato que o read_data_by_* devolve
            f"        .add({name}, "
            + _FAKE_AS.get(extensions[name], "{cls}.fake(rows=20, seed={seed})").format(cls=ref.local_name, seed=seed)
            + ")"
            for seed, (name, ref) in enumerate(self.sources.items(), start=1)
        ]
        test_data = ("\n".join(["    data = (", "        PipelineData.for_test()", *adds, "    )"]) if adds
                     else "    data = PipelineData.for_test()")
        return {
            "name": self.name,
            "lib": self.lib,
            "version": __version__,
            "tier": self.tier,
            "prefix": self.prefix,
            "target_class": self.target.class_name,
            "entity_imports": "\n".join(entities),
            "pipeline_imports": ", ".join(sorted(pipeline_imports)),
            "steps_imports": ", ".join(steps_imports),
            "description": f"Monta {self.target.class_name} ({self.tier}) a partir das fontes do __init__.",
            "tags": f'"{self.system}", "{self.tier}"',
            **self._client_values(),
            "target_client": self._client(self.target),
            "system": self.system,
            "sources_block": sources_block,
            "first_step": self.first_step,
            "first_step_snake": to_snake_case(self.first_step),
            "first_step_args": ", ".join(f"{n}=config.{n}" for n in names),
            "first_step_test_args": ", ".join(f"{n}={n}" for n in names),
            "init_block": init_block,
            "execute_body": execute_body,
            "stdlib_imports": "from xml.etree import ElementTree\n\n" if "ElementTree" in execute_body else "",
            "imports": "\n".join(source_imports),
            "test_sources": test_sources,
            "test_data": test_data,
            "each_file_comment": _EACH_FILE_COMMENT.format(source=each_file) if each_file else "",
            "each_file_kwargs": _EACH_FILE_KWARGS if each_file else "",
            "file_param": "\n    file: str | None = None," if each_file else "",
            "file_doc": ("\n        file: processa só este arquivo da data (nome no raw ou nome da saída); sem ele, todos."
                         if each_file else ""),
            "file_arg": ", file=file" if each_file else "",
            # arquivo a arquivo num alvo que não grava por arquivo: cada arquivo faz merge na partição
            "target_mode": "MERGE" if each_file and not self.target.saves_by_file(self.lib_dir) else "OVERWRITE_PARTITION",
        }

    def files(self) -> Dict[Path, str]:
        values = self._values()
        names = {
            "__init__.py": "pipeline/__init__.py.tmpl",
            "config.py": "pipeline/config.py.tmpl",
            "steps.py": "pipeline/steps.py.tmpl",
            "flowbuilder.py": "pipeline/flowbuilder.py.tmpl",
            "main.py": "pipeline/main.py.tmpl",
        }
        if self.template_type == "all":
            names.update({
                "tests/__init__.py": "pipeline/tests_init.py.tmpl",
                "tests/test_steps.py": "pipeline/test_steps.py.tmpl",
                "README.md": "pipeline/README.md.tmpl",
                "requirements.txt": "pipeline/requirements.txt.tmpl",
                ".gitignore": "pipeline/gitignore.tmpl",
            })
        files = {self.project_dir / relative: render(template, **values) for relative, template in names.items()}
        for relative in PIPELINE_BASE_FILES:
            files[self.project_dir / relative] = pipeline_base(self.lib, relative)
        return files

    def generate(self) -> Path:
        """Escreve o pipeline; confere todos os arquivos antes de escrever o primeiro."""
        if self.lib_dir is not None:
            require_current_base(self.lib_dir, "create-pipeline")
        write_all(self.files(), force=self.force)
        return self.project_dir
