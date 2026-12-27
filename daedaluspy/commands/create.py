"""Comandos de geração: create-lib, create-domain, create-data, create-service, create-pipeline, create-step."""
import argparse
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from daedaluspy._validation import DaedalusError, find_library, parse_columns, usage
from daedaluspy.commands.base import Command, CommandResult, arg
from daedaluspy.generators.domain import DomainGenerator
from daedaluspy.generators.entity import EXTENSIONS, PROVIDERS, SAVE_BY, TIERS, EntityGenerator
from daedaluspy.generators.library import LibraryGenerator
from daedaluspy.generators.pipeline import CONNECTIONS, DEFAULT_LIB_NAME, TEMPLATE_TYPES, PipelineGenerator
from daedaluspy.generators.plan import OVERWRITE, PRESERVE, UNCHANGED, FileChange, format_plan, plan_files, plan_payload
from daedaluspy.generators.service import SERVICE_TYPES, ServiceGenerator
from daedaluspy.generators.step import StepGenerator

FORCE_HELP = "Sobrescreve arquivos existentes"
DRY_RUN_HELP = "Mostra cada arquivo (criar, sobrescrever, inalterado) e o diff, sem gravar nada (sai com 0)"


def _relative(path: Path) -> str:
    try:
        return Path(path).resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return str(path)


def add_write_flags(parser: argparse.ArgumentParser, force_help: str = FORCE_HELP) -> None:
    """``--dry-run`` e ``--force``: as duas flags de todo comando que grava arquivo (UX-20, UX-21)."""
    parser.add_argument("--dry-run", dest="dry_run", action="store_true", help=DRY_RUN_HELP)
    parser.add_argument("--force", action="store_true", help=force_help)


def refused_without_force(plan: List[FileChange], force: bool, guarded: Optional[List[Path]] = None) -> List[str]:
    """Aviso do dry-run quando o comando real recusaria (arquivo existente sem ``--force``)."""
    if force:
        return []
    existing = [c for c in plan if c.action in (OVERWRITE, UNCHANGED)]
    if guarded is not None:
        wanted = {p.resolve() for p in guarded}
        existing = [c for c in existing if c.path.resolve() in wanted]
    if not existing:
        return []
    names = ", ".join(_relative(c.path) for c in existing[:5]) + (" ..." if len(existing) > 5 else "")
    return [f"sem --force o comando recusa (exit 1): {len(existing)} arquivo(s) já existem ({names})."]


def dry_run_result(command: str, plan: List[FileChange], warnings: Optional[List[str]] = None,
                   extra: Optional[Dict[str, Any]] = None) -> CommandResult:
    """Resultado do ``--dry-run``: cada arquivo com a ação, o diff de quem seria sobrescrito, exit 0."""
    base = Path.cwd()
    return CommandResult(
        message=format_plan(plan, f"{command} (dry-run: nada será gravado)", base),
        data={**plan_payload(plan, base), **(extra or {})}, warnings=list(warnings or []),
    )


class CreateLibCommand(Command):
    name = "create-lib"
    help = "Cria uma biblioteca de dados corporativa"
    examples = (
        "daedaluspy create-lib corp_data",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("name", help="Nome do pacote da lib, ex.: corp_data")
        parser.add_argument("--dataname", help="Cria também uma entidade raw com este nome")
        parser.add_argument("--systemname", help="Cria também um serviço de API com este nome")
        add_write_flags(parser, "Regrava só a base gerenciada (com carimbo); governança da empresa, entidades, "
                                "serviços, README e setup.py ficam como estão")

    def execute(self, args: Any) -> CommandResult:
        generator = LibraryGenerator(
            name=args.name,
            data_name=arg(args, "dataname"),
            system_name=arg(args, "systemname"),
            force=arg(args, "force", False),
        )
        if arg(args, "dry_run", False):
            plan = generator.plan()
            warnings = [_kept_warning(plan)] if any(c.action == PRESERVE for c in plan) else []
            if generator.refuses():
                warnings.append(f"sem --force o create-lib recusa (exit 1): a pasta {generator.name}/ já existe "
                                "e não está vazia.")
            return dry_run_result(f"create-lib {generator.name}", plan, warnings, {"lib": generator.name})
        written = generator.generate()
        kept = [_relative(p) for p in generator.kept]
        message = f"Biblioteca '{generator.name}' criada com sucesso em {_relative(generator.lib_dir)}"
        if kept:
            message = (f"Biblioteca '{generator.name}': base gerenciada regravada em {_relative(generator.lib_dir)}; "
                       f"{len(kept)} arquivo(s) da empresa preservados.")
        return CommandResult(
            message=message,
            data={"lib": generator.name, "path": str(generator.lib_dir), "files": [str(p) for p in written],
                  "preserved": kept},
            warnings=[f"preservados (arquivos da empresa; --force não regrava): {', '.join(kept)}"] if kept else [],
        )


def _kept_warning(plan: List[FileChange]) -> str:
    kept = [_relative(c.path) for c in plan if c.action == PRESERVE]
    return f"{len(kept)} arquivo(s) da empresa ficam como estão (--force não regrava): {', '.join(kept)}"


class CreateDomainCommand(Command):
    name = "create-domain"
    help = "Cria um domínio de dados, com dono e steward, para o create-data --domain"
    description = (
        "Acrescenta o domínio a <lib>/governance/domains.py. Dono (negócio) e steward (técnico) são\n"
        "obrigatórios: use papéis e caixas de grupo, nunca o nome de uma pessoa."
    )
    examples = (
        'daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br '
        '--steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br',
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("name", help="Nome do domínio em snake_case, ex.: vendas")
        parser.add_argument("--owner", required=True, metavar="PAPEL", help="Papel do negócio que responde pelo dado")
        parser.add_argument("--owner-contact", dest="owner_contact", required=True, metavar="E-MAIL",
                            help="Caixa de grupo do dono")
        parser.add_argument("--steward", required=True, metavar="PAPEL", help="Papel técnico que cuida do dado")
        parser.add_argument("--steward-contact", dest="steward_contact", required=True, metavar="E-MAIL",
                            help="Caixa de grupo do steward")
        parser.add_argument("--description", default="", help="O que o domínio cobre (uma linha)")
        parser.add_argument("--lib", help="Nome da lib (padrão: a lib encontrada a partir da pasta atual)")
        parser.add_argument("--dry-run", dest="dry_run", action="store_true", help=DRY_RUN_HELP)

    def execute(self, args: Any) -> CommandResult:
        generator = DomainGenerator(
            args.name, owner=args.owner, owner_contact=args.owner_contact, steward=args.steward,
            steward_contact=args.steward_contact, description=arg(args, "description", "") or "", lib=arg(args, "lib"),
        )
        data = {"domain": generator.domain.name, "attribute": f"Domains.{generator.attribute}"}
        if arg(args, "dry_run", False):
            return dry_run_result(f"create-domain {generator.domain.name}", plan_files(generator.files(), Path.cwd()),
                                  extra=data)
        path = generator.generate()
        return CommandResult(
            message=(f"Domínio '{generator.domain.name}' criado com sucesso em {_relative(path)}\n"
                     f"  entidade nova: daedaluspy create-data <Entidade> --domain {generator.domain.name} ...\n"
                     f"  entidade que já existe: self.domain = Domains.{generator.attribute}"),
            data={**data, "path": str(path)},
        )


class CreateDataCommand(Command):
    name = "create-data"
    help = "Cria uma entidade de dados (e o teste do caminho dela)"
    examples = (
        "daedaluspy create-data PedidoVenda --tier raw --cloud azure --columns id_pedido:int,valor:decimal --primary-key id_pedido --domain vendas",
        "daedaluspy create-data NotaFiscalXml --tier raw --cloud azure --extension xml --save-by file",
        "daedaluspy create-data VendaCliente --tier clear --cloud onelake --container corp-dados --lakehouse vendas",
        "daedaluspy create-data VendaCliente --tier clear --cloud databricks --container main.lake.datalake",
        "daedaluspy create-data VendaCliente --tier clear --cloud snowflake --container CORP_DB.LAKE.DATALAKE",
        "daedaluspy create-data VendaCliente --tier clear --cloud azure --extension delta",
        "daedaluspy create-data VendaCliente --tier clear --cloud tsql --container dw --schema vendas",
        "daedaluspy create-data VendaCliente --tier model --cloud iceberg --container corp --schema vendas --save-by table",
        "daedaluspy create-data VendaCliente --tier clear --cloud unity --container main --schema vendas",
        "daedaluspy create-data VendaCliente --tier clear --cloud snowflake_db --container DW --schema vendas",
        "daedaluspy create-data VendaCliente --tier clear --cloud onelake --container corp-dados --lakehouse vendas --extension delta --schema dbo",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("name", help="Classe da entidade em PascalCase, ex.: PedidoVenda")
        parser.add_argument("--tier", required=True, choices=TIERS)
        parser.add_argument("--cloud", required=True, choices=tuple(PROVIDERS))
        parser.add_argument(
            "--extension", choices=EXTENSIONS, help="Padrão: csv na raw, parquet na clear e na model (delta grava tabela)"
        )
        parser.add_argument(
            "--columns", nargs="*",
            help="Colunas nome[:tipo] (int, str, float, bool, date, datetime, decimal); sem tipo vira str",
        )
        parser.add_argument("--save-by", dest="save_by", choices=tuple(SAVE_BY), default="date",
                            help="Como a entidade grava (padrão: date); table é a tabela inteira")
        parser.add_argument(
            "--container", default=None,
            help="Container ou bucket (azure, aws, google; padrão: datalake), workspace (onelake), "
                 "catalogo.schema.volume (databricks), banco.schema.stage (snowflake), banco (sql, tsql, "
                 "snowflake_db, redshift, synapse_sql), catálogo (iceberg, unity), projeto (bigquery), "
                 "bucket das tabelas (glue) ou Warehouse (fabric_warehouse)",
        )
        parser.add_argument("--schema", help="Schema do banco, namespace do catálogo, dataset (bigquery) ou banco do Glue; no "
                                             "onelake com --extension delta, o schema do lakehouse que registra a tabela")
        parser.add_argument("--lakehouse", help="Lakehouse do Fabric (só com --cloud onelake)")
        parser.add_argument("--path-prefix", dest="path_prefix", help="Pasta da entidade na camada (padrão: nome em snake_case)")
        parser.add_argument("--primary-key", dest="primary_key", nargs="*", default=[], help="Colunas da chave")
        parser.add_argument("--domain", help="Domínio dono da entidade, criado com create-domain (ex.: vendas). Sem ele, "
                                             "o build e o run saem com 3 até você apontar o dono")
        parser.add_argument("--description", help="Primeira linha da docstring")
        parser.add_argument("--output", help="Pasta de saída (sem teste gerado)")
        parser.add_argument("--lib", help="Nome da lib (padrão: a lib encontrada a partir da pasta atual)")
        add_write_flags(parser)

    def execute(self, args: Any) -> CommandResult:
        primary_key: List[str] = []
        for chunk in arg(args, "primary_key", []) or []:
            primary_key.extend(item.strip() for item in chunk.split(",") if item.strip())
        generator = EntityGenerator(
            classname=args.name,
            tier=args.tier,
            cloud=args.cloud,
            columns=arg(args, "columns"),
            extension=arg(args, "extension"),
            save_by=arg(args, "save_by", "date"),
            container=arg(args, "container"),
            lakehouse=arg(args, "lakehouse"),
            schema=arg(args, "schema"),
            path_prefix=arg(args, "path_prefix"),
            primary_key=primary_key,
            description=arg(args, "description"),
            output_path=arg(args, "output"),
            lib=arg(args, "lib"),
            force=arg(args, "force", False),
            domain=arg(args, "domain"),
        )
        if arg(args, "dry_run", False):
            files = generator.files()
            plan = plan_files(files, Path.cwd())
            guarded = [p for p in files if p.name != "__init__.py"]
            return dry_run_result(f"create-data {generator.classname}", plan,
                                  refused_without_force(plan, generator.force, guarded),
                                  {"entity": generator.classname, "path_example": generator.expected_path()})
        written = generator.generate()
        lines = [f"Entidade '{generator.classname}' criada com sucesso na camada {generator.tier}."]
        lines.extend(f"  {_relative(path)}" for path in written)
        lines.append(f"  caminho: {generator.expected_path()}")
        if generator.domain:
            lines.append(f"  dono: domínio {generator.domain}")
        else:
            lines.append("  dono: aponte self.domain = Domains.<NOME> (crie com daedaluspy create-domain)"
                         + ("; na model, também self.certified_by" if generator.tier == "model" else "")
                         + ". O check avisa; build e run saem com 3 enquanto a entidade não tiver dono.")
        return CommandResult(
            message="\n".join(lines),
            data={
                "entity": generator.classname,
                "tier": generator.tier,
                "domain": generator.domain,
                "files": [str(p) for p in written],
                "path_example": generator.expected_path(),
            },
        )


def _parse_models(raw_models: Optional[List[Any]]) -> List[Dict[str, Any]]:
    models: List[Dict[str, Any]] = []
    for raw in raw_models or []:
        if isinstance(raw, dict):
            models.append(raw)
        elif raw.lstrip().startswith("{"):
            try:
                models.append(json.loads(raw))
            except json.JSONDecodeError as exc:
                raise usage(f"--models: JSON inválido em {raw!r} ({exc.msg}).", "--models",
                            '--models \'{"name": "ativo", "type": "bool"}\' ou --models id:int nome:str',
                            "MODELS_JSON") from exc
        else:
            models.extend({"name": name, "type": col_type or "str"} for name, col_type in parse_columns([raw]))
    return models


class CreateServiceCommand(Command):
    name = "create-service"
    help = "Cria um serviço de integração (API ou banco)"
    examples = (
        "daedaluspy create-service Meuerp --type api --models uf:str regiao:str",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("name")
        parser.add_argument("--type", required=True, choices=SERVICE_TYPES)
        parser.add_argument(
            "--models", nargs="*",
            help='Campos do modelo: nome[:tipo] ou JSON, ex.: id:int nome:str \'{"name": "ativo", "type": "bool", "default": true}\'',
        )
        parser.add_argument("--output")
        parser.add_argument("--lib")
        add_write_flags(parser)

    def execute(self, args: Any) -> CommandResult:
        generator = ServiceGenerator(
            service_name=args.name,
            service_type=args.type,
            models=_parse_models(arg(args, "models")),
            output_path=arg(args, "output"),
            lib=arg(args, "lib"),
            force=arg(args, "force", False),
        )
        if arg(args, "dry_run", False):
            plan = plan_files(generator.all_files(), Path.cwd())
            return dry_run_result(f"create-service {args.name}", plan,
                                  refused_without_force(plan, generator.force, list(generator.files())),
                                  {"service": args.name, "type": args.type})
        out = generator.generate()
        names = generator.names
        usage_hint = (f"Source.service({names.service_class}.<método>, client=<serviço recebido no config>, "
                      f"model={names.model_class})")
        return CommandResult(
            message=(f"Serviço '{args.name}' ({args.type}) criado com sucesso em {_relative(out)}\n"
                     f"No pipeline: {usage_hint}, com {names.service_class} de {names.service_module}.py e "
                     f"{names.model_class} de {names.models_module}.py"),
            data={"service": args.name, "type": args.type, "path": str(out), "service_class": names.service_class,
                  "model_class": names.model_class},
        )


class CreatePipelineCommand(Command):
    name = "create-pipeline"
    help = "Cria um pipeline <sistema>_<dado>_<camada>: fontes nomeadas, steps e um alvo"
    examples = (
        "daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda clientes=Cliente",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("system_name", help="Sistema de origem, ex.: vendas")
        parser.add_argument("dataname", help="Dado do alvo, ex.: VendaCliente")
        parser.add_argument("--tier", required=True, choices=TIERS)
        parser.add_argument("--sources", nargs="*", default=[],
                            help="Fontes nome=Entidade[:camada], ex.: pedidos=PedidoVenda clientes=Cliente:raw")
        parser.add_argument("--output", default=".")
        parser.add_argument("--template-type", "--template_type", dest="template_type", default="all", choices=TEMPLATE_TYPES)
        parser.add_argument("--lib", "--lib-name", "--lib_name", dest="lib_name", default=None, help="Nome da lib dos imports")
        parser.add_argument("--cloud", "--cloud-provider", "--cloud_provider", dest="cloud_provider", default="azure",
                            choices=tuple(CONNECTIONS), help="Onde o alvo grava, se ele ainda não existe na lib (padrão: azure)")
        parser.add_argument("--entity-target", "--entity_target", dest="entity_target", default=None, help="Módulo da entidade alvo (padrão: dado em snake_case)")
        parser.add_argument("--entity-target-class", "--entity_target_class", dest="entity_target_class", default=None, help="Classe da entidade alvo (padrão: dado)")
        add_write_flags(parser)

    @staticmethod
    def _lib(name: Optional[str], warnings: List[str]) -> "tuple[str, Optional[Path]]":
        try:
            lib_dir = find_library(name)
            return lib_dir.name, lib_dir
        except DaedalusError:
            if name:
                return name, None
            warnings.append(
                f"nenhuma biblioteca encontrada; usando '{DEFAULT_LIB_NAME}' nos imports. Informe --lib <nome>."
            )
            return DEFAULT_LIB_NAME, None

    def execute(self, args: Any) -> CommandResult:
        warnings: List[str] = []
        lib_name, lib_dir = self._lib(arg(args, "lib_name"), warnings)
        generator = PipelineGenerator(
            system_name=args.system_name,
            dataname=args.dataname,
            tier=args.tier,
            output_path=Path(arg(args, "output", ".") or "."),
            template_type=arg(args, "template_type", "all"),
            lib_name=lib_name,
            lib_dir=lib_dir,
            cloud=arg(args, "cloud_provider", "azure"),
            entity_target=arg(args, "entity_target"),
            entity_target_class=arg(args, "entity_target_class"),
            sources=arg(args, "sources", []) or [],
            force=arg(args, "force", False),
        )
        if arg(args, "dry_run", False):
            plan = plan_files(generator.files(), Path.cwd())
            return dry_run_result(f"create-pipeline {generator.name}", plan,
                                  warnings + refused_without_force(plan, generator.force),
                                  {"pipeline": generator.name, "lib": lib_name})
        project_dir = generator.generate()
        if lib_dir is not None:
            for missing in generator.missing_entities():
                warnings.append(f"entidade {missing} não existe em {lib_name}; crie com 'daedaluspy create-data'.")
        return CommandResult(
            message=f"Pipeline '{generator.name}' criado com sucesso em {_relative(project_dir)}",
            data={"pipeline": generator.name, "path": str(project_dir), "lib": lib_name},
            warnings=warnings,
        )


class CreateStepCommand(Command):
    name = "create-step"
    help = "Cria um step num pipeline existente, com teste, e o encaixa no FlowBuilder"
    examples = (
        "daedaluspy create-step vendas_venda_cliente_clear AdicionaCliente --reads clientes",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("pipeline", help="Nome ou pasta do pipeline")
        parser.add_argument("step", help="Nome do step em PascalCase, ex.: RemovePedidosCancelados")
        parser.add_argument("--reads", nargs="*", default=[], help="Fontes que o step lê, ex.: --reads clientes")
        parser.add_argument("--description", help="Docstring do step (uma linha)")
        parser.add_argument("--no-flow", dest="no_flow", action="store_true",
                            help="Não mexe no flowbuilder.py (adicione o step à mão)")
        add_write_flags(parser, "Sobrescreve o teste do step")

    def execute(self, args: Any) -> CommandResult:
        from daedaluspy.project.discovery import find_pipeline_dir

        pipeline_dir = find_pipeline_dir(args.pipeline)
        generator = StepGenerator(
            pipeline_dir,
            args.step,
            reads=arg(args, "reads", []) or [],
            description=arg(args, "description"),
            add_to_flow=not arg(args, "no_flow", False),
            force=arg(args, "force", False),
        )
        if arg(args, "dry_run", False):
            plan = plan_files(generator.files(), Path.cwd())
            return dry_run_result(f"create-step {pipeline_dir.name} {generator.step}", plan,
                                  refused_without_force(plan, generator.force, generator.conflicts()),
                                  {"step": generator.step, "pipeline": pipeline_dir.name})
        written = generator.generate()
        lines = [f"Step '{generator.step}' criado com sucesso em {_relative(pipeline_dir)}"]
        lines.extend(f"  {_relative(path)}" for path in written)
        return CommandResult(
            message="\n".join(lines),
            data={"step": generator.step, "pipeline": pipeline_dir.name, "files": [str(p) for p in written]},
        )


COMMANDS = (CreateLibCommand, CreateDomainCommand, CreateDataCommand, CreateServiceCommand, CreatePipelineCommand, CreateStepCommand)


def register(subparsers: Any) -> None:
    for command in COMMANDS:
        command.register(subparsers)
