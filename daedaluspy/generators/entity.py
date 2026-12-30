"""
Gerador de entidade de dados (``daedaluspy create-data``).

Escreve ``<lib>/data/<camada>/<entidade_snake>.py`` com a classe em PascalCase,
o contrato tipado (``Columns`` com ``Column``) e a docstring que mostra o
caminho no lake. Escreve junto ``<lib>/tests/data/test_<entidade_snake>.py``,
que trava esse caminho e confere que ``fake()`` respeita o contrato.

O caminho da docstring e do teste é calculado pela própria base da lib
(``daedaluspy.lib_template``), então gerador e runtime nunca divergem.
"""
import json
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from daedaluspy._validation import (
    did_you_mean,
    find_library,
    parse_columns,
    to_snake_case,
    usage,
    validate_class_name,
    validate_identifier,
)
from daedaluspy.generators.domain import DomainRegistry
from daedaluspy.generators.render import indent, render, write_all
from daedaluspy.lib_template.data import base as lib_base

TIERS = ("raw", "clear", "model")
EXTENSIONS = ("csv", "json", "parquet", "xlsx", "zip", "xml", "pdf", "delta")
DEFAULT_CONTAINER = "datalake"

# nuvem → classe do provider (todas exportadas por <lib>.data.base)
PROVIDERS = {
    "azure": "AzureStorageProvider",
    "aws": "AWSStorageProvider",
    "google": "GoogleStorageProvider",
    "onelake": "OneLakeStorageProvider",
    "databricks": "DatabricksStorageProvider",
    "snowflake": "SnowflakeStageProvider",
    "sql": "SQLStorageProvider",
    "tsql": "TSQLStorageProvider",
    "iceberg": "IcebergStorageProvider",
    "unity": "UnityCatalogStorageProvider",
    "snowflake_db": "SnowflakeStorageProvider",
    "bigquery": "BigQueryStorageProvider",
    "redshift": "RedshiftStorageProvider",
    "glue": "GlueStorageProvider",
    "synapse_sql": "SynapseStorageProvider",
    "fabric_warehouse": "FabricWarehouseStorageProvider",
}
# destino que só guarda tabela → (formato do file_handler, nome do --container e nome do --schema no provider)
TABLE_STORES = {
    "sql": ("sql", "database", "schema"),
    "tsql": ("sql", "database", "schema"),
    "iceberg": ("iceberg", "catalog", "namespace"),
    "unity": ("sql", "catalog", "schema"),
    "snowflake_db": ("sql", "database", "schema"),
    "bigquery": ("sql", "project", "dataset"),
    "redshift": ("sql", "database", "schema"),
    "glue": ("iceberg", "bucket", "database"),
    "synapse_sql": ("sql", "database", "schema"),
    "fabric_warehouse": ("sql", "warehouse", "schema"),
}
# storage de arquivo sem gravação atômica para o Delta → a tabela da mesma plataforma
_NO_DELTA = {"databricks": "unity", "snowflake": "snowflake_db"}
# nuvem → o que o --container é ali e um exemplo (só as três primeiras têm padrão: o nome é da empresa)
CONTAINER_HELP = {
    "azure": ("container", DEFAULT_CONTAINER),
    "aws": ("bucket", DEFAULT_CONTAINER),
    "google": ("bucket", DEFAULT_CONTAINER),
    "onelake": ("workspace do Fabric", "corp-dados"),
    "databricks": ("volume do Unity Catalog (catalogo.schema.volume)", "main.lake.datalake"),
    "snowflake": ("stage interno (banco.schema.stage)", "CORP_DB.LAKE.DATALAKE"),
    "sql": ("banco", "dw"),
    "tsql": ("banco", "dw"),
    "iceberg": ("catálogo", "corp"),
    "unity": ("catálogo do Unity Catalog", "main"),
    "snowflake_db": ("banco", "DW"),
    "bigquery": ("projeto do GCP", "corp-dados"),
    "redshift": ("banco", "dw"),
    "glue": ("bucket do S3 das tabelas", "corp-tabelas"),
    "synapse_sql": ("banco (SQL pool dedicado)", "dw"),
    "fabric_warehouse": ("Warehouse", "dw"),
}

# --save-by → (classe, parâmetro do __init__, tipo do parâmetro, valor de exemplo no teste)
SAVE_BY = {
    "date": ("SaveByDate", "date_reference", "datetime", "datetime(2026, 12, 18)"),
    "datetime": ("SaveByDatetime", "date_reference", "datetime", "datetime(2026, 12, 18, 9, 5)"),
    "sufix": ("SaveBySufix", "path_sufix", "str", '"exemplo"'),
    "file": ("SaveByFile", "date_reference", "datetime", "datetime(2026, 12, 18)"),
    "table": ("SaveByTable", "", "", ""),  # a tabela inteira: o __init__ não recebe nada
}
_SAMPLE_VALUES = {
    "date": datetime(2026, 12, 18),
    "datetime": datetime(2026, 12, 18, 9, 5),
    "sufix": "exemplo",
    "file": datetime(2026, 12, 18),
}
_SAMPLE_STEM = "arquivo_recebido"

# tipo do --columns → (código do dtype, import necessário)
COLUMN_TYPES = {
    "str": ("str", None),
    "int": ("int", None),
    "float": ("float", None),
    "bool": ("bool", None),
    "date": ("date", "date"),
    "datetime": ("datetime", "datetime"),
    "decimal": ("Decimal(18, 2)", "Decimal"),
}
DEFAULT_COLUMNS = (("id", "int"), ("name", "str"), ("created_at", "datetime"))

# Nomes de coluna que costumam ser dado pessoal: viram Personal(Category.TODO) para revisão.
_PERSONAL_HINTS = {"cpf", "rg", "nome", "email", "telefone", "celular", "endereco", "nascimento",
                   "phone", "mobile", "address", "birth", "birthdate", "ssn", "passport", "passaporte", "nif", "dni", "iban"}
_PERSON = {"customer", "person", "employee", "patient", "user", "first", "last", "full"}  # customer_name, first_name
_NOT_PERSON = {"produto", "empresa", "loja", "fantasia", "arquivo", "categoria", "fornecedor", "filial",
               "product", "company", "store", "file", "category", "supplier", "branch", "table", "column", "ip"}


@dataclass(frozen=True)
class DraftColumn:
    """Uma coluna achada pelo ``discover``: o nome como está no dado, o tipo e o que o rascunho diz dela."""

    name: str
    dtype: str = "str"  # um tipo do --columns, ou decimal(p, s)
    personal: bool = False
    note: str = ""  # por que revisar; vira comentário
    date_format: Optional[str] = None


_DECIMAL_RE = re.compile(r"decimal\((\d+), ?(\d+)\)\Z")
_CONTAINER_RE = re.compile(r"^[a-z0-9][a-z0-9.\-]{1,62}$")
_WORKSPACE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,127}$")


def looks_personal(column: str) -> bool:
    """Heurística do create-data: ``cpf``, ``nome_cliente``, ``email`` etc. (``nome_produto`` não)."""
    parts = set(column.lower().split("_"))
    hinted = bool(parts & _PERSONAL_HINTS) or ("name" in parts and bool(parts & _PERSON))
    return hinted and not parts & _NOT_PERSON


def _tuple_code(items: List[str]) -> str:
    """Tupla em código: ``()``, ``(a,)`` ou ``(a, b)``."""
    if len(items) == 1:
        return f"({items[0]},)"
    return "(" + ", ".join(items) + ")"


def _validate_text(value: str, label: str) -> str:
    if any(ch in value for ch in ('"""', "\\", "\r", "\n")) or not value.isprintable():
        raise usage(f"{label} inválido: use uma linha de texto, sem aspas triplas nem barra invertida.", label,
                    f"{label} \"Uma linha de texto\"", "TEXT_INVALID")
    return value


class EntityGenerator:
    """Gera a entidade e o teste dela dentro da lib."""

    def __init__(
        self,
        classname: str,
        tier: str,
        cloud: str,
        columns: Optional[Iterable[str]] = None,
        extension: Optional[str] = None,
        save_by: str = "date",
        container: Optional[str] = None,
        path_prefix: Optional[str] = None,
        primary_key: Sequence[str] = (),
        description: Optional[str] = None,
        output_path: Optional[Path] = None,
        lib: Optional[str] = None,
        lib_dir: Optional[Path] = None,
        force: bool = False,
        lakehouse: Optional[str] = None,
        domain: Optional[str] = None,
        schema: Optional[str] = None,
        filename: Optional[str] = None,
        table: Optional[str] = None,
        drafts: Optional[Sequence[DraftColumn]] = None,
        separator: Optional[str] = None,
        encoding: Optional[str] = None,
    ):
        self.classname = validate_class_name(classname, "Nome da entidade")
        self.module = to_snake_case(self.classname)
        if tier not in TIERS:
            raise usage(f"Camada '{tier}' inválida.{did_you_mean(tier, TIERS, 'Camadas')}", "--tier",
                        "--tier raw|clear|model", "TIER_INVALID")
        if cloud not in PROVIDERS:
            raise usage(f"Nuvem '{cloud}' inválida.{did_you_mean(cloud, PROVIDERS, 'Nuvens')}", "--cloud",
                        f"--cloud {'|'.join(PROVIDERS)}", "CLOUD_INVALID")
        if save_by not in SAVE_BY:
            raise usage(f"--save-by '{save_by}' inválido.{did_you_mean(save_by, SAVE_BY, 'Layouts')}", "--save-by",
                        f"--save-by {'|'.join(SAVE_BY)}", "SAVE_BY_INVALID")
        self.tier = tier
        self.cloud = cloud
        self.save_by = save_by
        self.extension = self._extension(extension, tier, cloud)
        self._check_save_by()
        self.schema = self._schema(cloud, schema, self.extension)
        self.container, self.lakehouse = self._storage_names(cloud, container, lakehouse, self.schema)
        self.path_prefix = path_prefix or self.module
        self.filename = filename or self.module
        self.table = table  # a tabela que já existe, quando o nome dela não é o filename
        # do CSV que já existe; None é o padrão da lib (vírgula e UTF-8) e não aparece no código
        self.csv_options = {k: v for k, v in (("separator", separator), ("encoding", encoding)) if v is not None}
        self.drafts = {c.name: c for c in drafts or ()}
        self.columns = [(c.name, c.dtype) for c in drafts] if drafts else self._columns(columns)
        names = {name for name, _ in self.columns}
        for key in primary_key:
            if key not in names:
                raise usage(f"--primary-key: coluna '{key}' não está em --columns.{did_you_mean(key, names, 'Colunas')}",
                            "--primary-key", "use colunas declaradas em --columns", "PRIMARY_KEY_UNKNOWN")
        self.primary_key = tuple(primary_key)
        self.description = _validate_text(description or f"Entidade {self.classname} da camada {tier}.", "--description")
        self.output_path = Path(output_path) if output_path else None
        self.lib = lib
        self.lib_dir = Path(lib_dir) if lib_dir else None
        self.force = force
        self.domain = domain

    @property
    def is_table(self) -> bool:
        return self.extension in ("delta", "iceberg", "sql")

    def _check_save_by(self) -> None:
        """``table`` só para tabela e ``file`` só para arquivo."""
        if self.save_by == "table" and not self.is_table:
            raise usage("--save-by table vale só para tabela (Delta, Iceberg ou SQL).", "--save-by",
                        f"--extension delta, --cloud {'|'.join(TABLE_STORES)} ou --save-by date", "SAVE_BY_TABLE")
        if self.save_by == "file" and self.is_table:
            raise usage(f"--save-by file grava arquivos; uma tabela {self.extension} não tem arquivo para nomear.",
                        "--save-by", "--save-by date|datetime|sufix|table", "SAVE_BY_FILE")

    @staticmethod
    def _schema(cloud: str, schema: Optional[str], extension: str) -> Optional[str]:
        """O schema do banco ou o namespace do catálogo: obrigatório neles, opcional no Delta do OneLake e recusado no lake."""
        if cloud not in TABLE_STORES:
            if schema is not None and not (cloud == "onelake" and extension == "delta"):
                raise usage(f"--schema vale só com --cloud {', '.join(TABLE_STORES)} ou onelake com --extension delta.",
                            "--schema", "tire --schema", "SCHEMA_ONLY_TABLES")
            return schema
        if not schema:
            raise usage(f"--cloud {cloud} pede --schema com o {TABLE_STORES[cloud][2]} da tabela.", "--schema",
                        "--schema vendas", "SCHEMA_REQUIRED")
        return schema

    @staticmethod
    def _storage_names(cloud: str, container: Optional[str], lakehouse: Optional[str],
                       schema: Optional[str] = None) -> Tuple[str, Optional[str]]:
        """Container (bucket, workspace, volume ou stage) e lakehouse, conferidos pela regra de cada nuvem."""
        what, example = CONTAINER_HELP[cloud]
        if container is None:
            if cloud in ("onelake", "databricks", "snowflake", *TABLE_STORES):
                raise usage(f"--cloud {cloud} pede --container com o {what}.", "--container",
                            f"--container {example}", "CONTAINER_REQUIRED")
            container = DEFAULT_CONTAINER
        if lakehouse is not None and cloud != "onelake":
            raise usage("--lakehouse vale só com --cloud onelake.", "--lakehouse",
                        "tire --lakehouse ou use --cloud onelake", "LAKEHOUSE_ONLY_ONELAKE")
        if cloud in ("azure", "aws", "google", "glue"):
            if not _CONTAINER_RE.match(container):
                raise usage(f"Container '{container}' inválido: use letras minúsculas, números, '-' ou '.'.",
                            "--container", f"--container {example}", "CONTAINER_INVALID")
        if cloud in ("azure", "aws", "google"):
            return container, None
        if cloud == "onelake":
            if not _WORKSPACE_RE.match(container):
                raise usage(f"Workspace '{container}' inválido: use letras, números, '_', '-' ou '.' (ou o GUID).",
                            "--container", f"--container {example}", "CONTAINER_INVALID")
            if not lakehouse:
                raise usage("--cloud onelake pede --lakehouse com o nome do lakehouse.", "--lakehouse",
                            "--lakehouse vendas", "LAKEHOUSE_REQUIRED")
        try:  # volume e stage: a regra é a do provider da própria lib (a mesma que roda em produção)
            if cloud == "onelake":
                lib_base.OneLakeStorageProvider(workspace=container, lakehouse=str(lakehouse), schema=schema)
            elif cloud in TABLE_STORES:
                if cloud != "glue" and not re.match(r"^[A-Za-z0-9_][A-Za-z0-9_\-]*$", container):  # vai entre aspas no código gerado
                    raise usage(f"Nome do {what} '{container}' inválido: use letras, números, '_' ou '-'.", "--container",
                                f"--container {example}", "CONTAINER_INVALID")
                getattr(lib_base, PROVIDERS[cloud])(container, schema)
            else:
                getattr(lib_base, PROVIDERS[cloud])(container=container)
        except lib_base.StorageError as exc:
            raise usage(f"--container/--lakehouse inválido para {cloud}: {exc}", "--container",
                        f"--container {example}", "CONTAINER_INVALID") from None
        return container, lakehouse

    def _provider(self, base: Any = lib_base) -> Any:
        provider_cls = getattr(base, PROVIDERS[self.cloud])
        if self.cloud == "onelake":
            return provider_cls(workspace=self.container, lakehouse=self.lakehouse, schema=self.schema)
        if self.cloud in TABLE_STORES:
            return provider_cls(self.container, self.schema, self.table)
        return provider_cls(container=self.container)

    def provider_code(self) -> str:
        """A linha do provider na entidade gerada (nomes já conferidos: sem aspas nem barra)."""
        if self.cloud == "onelake":
            schema = f', schema="{self.schema}"' if self.schema else ""
            return f'{PROVIDERS[self.cloud]}(workspace="{self.container}", lakehouse="{self.lakehouse}"{schema})'
        if self.cloud in TABLE_STORES:
            _, database, schema = TABLE_STORES[self.cloud]
            table = f', table="{self.table}"' if self.table else ""
            return f'{PROVIDERS[self.cloud]}({database}="{self.container}", {schema}="{self.schema}"{table})'
        return f'{PROVIDERS[self.cloud]}(container="{self._provider().container}")'

    @staticmethod
    def _extension(extension: Optional[str], tier: str, cloud: str) -> str:
        if cloud in TABLE_STORES:
            fixed = TABLE_STORES[cloud][0]
            if extension is not None:
                raise usage(f"--cloud {cloud} guarda tabela, não arquivo {extension}.", "--extension",
                            f"omita --extension (o formato é {fixed})", "EXTENSION_CLOUD")
            return fixed
        if extension is None:
            return "csv" if tier == "raw" else "parquet"
        if extension not in EXTENSIONS:
            raise usage(f"Extensão '{extension}' não suportada.{did_you_mean(extension, EXTENSIONS, 'Extensões')}",
                        "--extension", f"--extension {'|'.join(EXTENSIONS)}", "EXTENSION_INVALID")
        if extension == "delta" and cloud in _NO_DELTA:
            raise usage(f"--extension delta não funciona com --cloud {cloud}: a API de arquivos dele não faz a gravação "
                        "atômica que o Delta pede.", "--extension", f"--cloud {_NO_DELTA[cloud]} (a tabela no catálogo) ou "
                        "--extension parquet", "EXTENSION_CLOUD")
        if tier != "raw" and extension not in ("parquet", "delta"):
            raise usage(f"Entidade {tier} grava em Parquet ou em tabela; recebeu --extension {extension}.", "--extension",
                        f"omita --extension (a camada {tier} usa parquet) ou use --tier raw para {extension}",
                        "EXTENSION_TIER")
        return extension

    @staticmethod
    def _columns(columns: Optional[Iterable[str]]) -> List[Tuple[str, str]]:
        parsed = parse_columns(list(columns or []))
        if not parsed:
            return list(DEFAULT_COLUMNS)
        result = []
        for name, col_type in parsed:
            col_type = (col_type or "str").lower()
            if col_type not in COLUMN_TYPES:
                raise usage(
                    f"Tipo '{col_type}' da coluna '{name}' não suportado.{did_you_mean(col_type, COLUMN_TYPES, 'Tipos')}",
                    f"--columns {name}:{col_type}", f"--columns {name}:<{'|'.join(COLUMN_TYPES)}>", "COLUMN_TYPE_INVALID",
                )
            result.append((name, col_type))
        return result

    # --- caminho, calculado pela base da lib ---------------------------------
    def probe(self, base: Any = lib_base) -> lib_base.BaseEntity:
        """
        Instância da base com os mesmos atributos da entidade gerada (valida nomes e camada). O ``discover`` passa a
        base da lib do projeto em ``base``, porque o cliente de storage é dela.
        """
        save_by_cls = getattr(base, SAVE_BY[self.save_by][0])
        settings = {
            "data_layer": base.DataLayerOptions[self.tier.upper()],
            "path_prefix": self.path_prefix,
            "filename": None if self.save_by == "file" and self.tier == "raw" else self.filename,
            "file_handler": base.HandlerFactory.get_file_handler(self.extension, **self.csv_options),
            "storage_provider": self._provider(base),
        }

        def __init__(entity, *value):
            for key, setting in settings.items():
                setattr(entity, key, setting)
            entity.save_by = save_by_cls(*value)

        columns = {name.upper(): base.Column(name) for name, _ in self.columns}
        probe_cls = type(self.classname, (base.BaseEntity,), {"__init__": __init__, "Columns": type("Columns", (), columns)})
        try:
            probe: lib_base.BaseEntity = probe_cls(*([] if self.save_by == "table" else [_SAMPLE_VALUES[self.save_by]]))
            return probe
        except base.EntityDeclarationError as exc:
            raise usage(str(exc), "--path-prefix/--container", "use nomes em snake_case, ex.: --path-prefix pedido_venda",
                        "ENTITY_DECLARATION") from exc

    def expected_path(self) -> str:
        probe = self.probe()
        if self.save_by == "file":
            return probe.path_by_file(f"{_SAMPLE_STEM}.{self.extension}")
        return str(getattr(probe, f"path_by_{self.save_by}")())

    # --- renderização ---------------------------------------------------------
    def _column_lines(self) -> Tuple[List[str], set]:
        lines, needs = [], set()
        for name, col_type in self.columns:
            draft = self.drafts.get(name)
            decimal = _DECIMAL_RE.match(col_type)
            dtype, needed = (f"Decimal({decimal[1]}, {decimal[2]})", "Decimal") if decimal else COLUMN_TYPES[col_type]
            if needed:
                needs.add(needed)
            args = [repr(name).replace("'", '"'), dtype]
            if name in self.primary_key:
                args.append("nullable=False")
            if draft is not None and draft.date_format:
                args.append(f'date_format="{draft.date_format}"')
            if self._personal(name):
                needs.add("Personal")
                args.append("personal=Personal(Category.TODO)")
            note = f"  # {draft.note}" if draft is not None and draft.note else ""
            lines.append(f"{name.upper()} = Column({', '.join(args)}){note}")
        if "Personal" in needs:
            lines.insert(0, "# Privacidade: troque Category.TODO pela categoria certa e declare purposes=[...]")
        return lines, needs

    def _personal(self, name: str) -> bool:
        draft = self.drafts.get(name)
        return looks_personal(name) if draft is None else draft.personal

    def _privacy_block(self) -> str:
        personal = [name for name, _ in self.columns if self._personal(name)]
        if not personal:
            return ""
        subject = "self.Columns.CPF" if "cpf" in personal else "None  # coluna que identifica o titular, ex.: self.Columns.CPF"
        return indent(
            [
                "",
                "# Privacidade: a entidade tem dado pessoal; leitura pela lib sempre devolve mascarado.",
                f"self.subject_key = {subject}",
                "self.retention = None  # prazo de guarda, ex.: Retention(years=5, after=self.Columns.<DATA>)",
            ],
            8,
        )

    def _domain_block(self, attribute: Optional[str]) -> str:
        """O dono da entidade: o domínio de ``--domain`` ou, sem ele, o lugar de apontar."""
        if attribute is None:
            return indent(["self.domain = None  # aponte o domínio dono: Domains.<NOME> (sem dono, build e run saem com 3)"], 8)
        lines = [f"self.domain = Domains.{attribute}"]
        if self.tier == "model":
            lines.append(f"self.certified_by = Domains.{attribute}.steward")
        return indent(lines, 8)

    def render_entity(self, lib_name: str, domain: Optional[str] = None) -> str:
        """Código da entidade: colunas tipadas, layout, contrato, dono (``domain``: o atributo em ``Domains``) e privacidade."""
        column_lines, needs = self._column_lines()
        save_by_cls, param, param_type, _ = SAVE_BY[self.save_by]
        stdlib = sorted({n for n in needs if n in ("date", "datetime")} | ({"datetime"} if param_type == "datetime" else set()))
        base_names = {"BaseEntity", "Column", "DataLayerOptions", "HandlerFactory", PROVIDERS[self.cloud], save_by_cls}
        if "Decimal" in needs:
            base_names.add("Decimal")
        imports = []
        if stdlib:
            imports.append(f"from datetime import {', '.join(stdlib)}")
            imports.append("")
        imports.append(f"from {lib_name}.data.base import (")
        imports.extend(f"    {name}," for name in sorted(base_names))
        imports.append(")")
        if "Personal" in needs:
            imports.append(f"from {lib_name}.governance import Category, Personal")
        if domain is not None:
            imports.append(f"from {lib_name}.governance.domains import Domains")
        primary_key = _tuple_code([f"self.Columns.{key.upper()}" for key in self.primary_key])
        path_doc = self.probe().path_doc().replace("\n", "\n    ")
        content = render(
            "entity.py.tmpl",
            imports="\n".join(imports),
            classname=self.classname,
            description=self.description,
            path_doc=path_doc,
            columns=indent(column_lines, 8),
            init_signature=f"self, {param}: {param_type}" if param else "self",
            save_by_value=param,
            tier_upper=self.tier.upper(),
            path_prefix=self.path_prefix,
            filename="None" if self.save_by == "file" and self.tier == "raw" else f'"{self.filename}"',
            handler_args=", ".join([f'"{self.extension}"', *(f"{k}={json.dumps(v)}" for k, v in self.csv_options.items())]),
            provider=self.provider_code(),
            save_by=save_by_cls,
            primary_key=primary_key,
            domain_block=self._domain_block(domain),
            privacy_block=self._privacy_block(),
        )
        return content.rstrip() + "\n"

    def render_test(self, lib_name: str) -> str:
        _, param, _, sample = SAVE_BY[self.save_by]
        return render(
            "entity_test.py.tmpl",
            lib=lib_name,
            tier=self.tier,
            module=self.module,
            classname=self.classname,
            layout_name=self.save_by,
            init_call=f"{param}={sample}" if param else "",
            suffix=self.save_by,
            file_arg=f'"{_SAMPLE_STEM}.{self.extension}"' if self.save_by == "file" else "",
            expected_path=self.expected_path(),
        )

    def _test_file(self, lib_dir: Path) -> Path:
        """O teste da entidade; com a camada no nome quando a de outra camada já usa o nome curto."""
        short = lib_dir / "tests" / "data" / f"test_{self.module}.py"
        taken = short.is_file() and f".data.{self.tier}.{self.module} import" not in short.read_text(encoding="utf-8")
        return short.with_name(f"test_{self.module}_{self.tier}.py") if taken else short

    def files(self) -> Dict[Path, str]:
        """O que o ``generate`` grava (caminho → conteúdo), sem escrever nada: base do ``--dry-run``."""
        lib_dir = self.lib_dir.resolve() if self.lib_dir else find_library(self.lib)
        lib_name = validate_identifier(lib_dir.name, "Nome da biblioteca")
        domain = DomainRegistry(lib_dir).attribute(self.domain) if self.domain is not None else None
        files: Dict[Path, str] = {}
        if self.output_path:
            files[self.output_path / f"{self.module}.py"] = self.render_entity(lib_name, domain)
        else:
            tier_dir = lib_dir / "data" / self.tier
            for package in (lib_dir / "data", tier_dir, lib_dir / "tests", lib_dir / "tests" / "data"):
                init = package / "__init__.py"
                if not init.exists():
                    files[init] = ""
            files[tier_dir / f"{self.module}.py"] = self.render_entity(lib_name, domain)
            files[self._test_file(lib_dir)] = self.render_test(lib_name)
        return {path: content for path, content in files.items() if content or not path.exists()}

    def generate(self) -> List[Path]:
        """Escreve a entidade (e o teste, quando ela fica dentro da lib). Devolve os arquivos escritos."""
        targets = self.files()
        write_all({p: c for p, c in targets.items() if p.name != "__init__.py"}, force=self.force)
        write_all({p: c for p, c in targets.items() if p.name == "__init__.py"}, force=True)
        return [path for path in targets if path.name != "__init__.py"]
