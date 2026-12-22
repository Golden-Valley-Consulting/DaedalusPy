"""Comando ls: lista entidades, pipelines e serviços do projeto, com o seletor. Não usa credencial."""
import argparse
from typing import Any, Dict, List

from daedaluspy.commands.base import Command, CommandResult, arg, output_format
from daedaluspy.commands.common import add_project_argument, add_select_arguments, load_project, table
from daedaluspy.project.graph import ENTITY, NODE_TYPES, PIPELINE


class LsCommand(Command):
    name = "ls"
    help = "Lista entidades, pipelines e serviços com tier, dono, tags, layout e PII (aceita --select)"
    examples = (
        "daedaluspy ls",
        "daedaluspy ls --select tier:clear",
        "daedaluspy ls --select VendaCliente+ --output name",
        "daedaluspy ls --select tag:diario --exclude tier:raw --json",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        add_select_arguments(parser)
        parser.add_argument("--resource-type", dest="resource_type", choices=NODE_TYPES,
                            help="Só um tipo de nó: entity, pipeline ou service")
        parser.add_argument("--output", choices=("table", "name"), default="table",
                            help="table (padrão) ou name (um nome por linha, para pipe)")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args)
        resource = arg(args, "resource_type")
        # sem seletor, projeto sem nó é 0 com a dica do próximo comando; seleção explícita vazia é 2
        selection = project.select(arg(args, "select"), arg(args, "exclude"),
                                   types=[resource] if resource else None, empty_ok=True)
        project.write_manifest()
        rows: List[Dict[str, Any]] = []
        for node_id in selection.nodes:
            node = project.graph.nodes[node_id]
            item = node.to_dict()
            if node.type == ENTITY:
                info = project.graph.entities.get(node_id)
                instance = info.instance if info is not None else None
                item["format"] = instance.file_handler.extension if instance is not None else None
                item["produced_by"] = project.graph.producers(node_id)
            if node.type == PIPELINE:
                item["target"] = project.graph.target_of(node_id)
                item["depends_on"] = sorted(project.graph.pipeline_dependencies(node_id))
            rows.append(item)
        if not rows:
            what = f"nenhum nó do tipo {resource} no projeto" if resource and project.graph.nodes else "nenhum nó no projeto"
            message = (f"{what}. Próximo passo: daedaluspy create-data <Entidade> --tier raw --cloud <nuvem> "
                       "(depois create-pipeline <sistema> <Entidade> --tier clear --sources <fonte>=<Entidade>).")
            if arg(args, "output") == "name" and output_format(args) == "text":
                message = ""  # para pipe: nenhum nome, e a dica vai no aviso
        elif arg(args, "output") == "name" and output_format(args) == "text":
            message = "\n".join(r["id"] for r in rows)
        else:
            message = table(
                [
                    (r["type"], r["id"], r["tier"], r["domain"] or "", r["owner_slug"] or "", ",".join(r["tags"]),
                     r.get("format") or "", r["layout"] or "", "sim" if r["pii"] else "")
                    for r in rows
                ],
                ("tipo", "nome", "tier", "domínio", "dono (owner:)", "tags", "formato", "layout", "pii"),
            ) + f"\n{len(rows)} nó(s)"
        warnings = [f"{p.name}: não carregou ({p.error})" for p in project.manifest.pipelines if p.error]
        if not rows and arg(args, "output") == "name" and output_format(args) == "text":
            warnings.append("nenhum nó no projeto: daedaluspy create-data <Entidade> --tier raw --cloud <nuvem>")
        return CommandResult(
            message=message, warnings=warnings,
            data={"select": selection.select, "exclude": selection.exclude, "nodes": rows},
        )


def register(subparsers: Any) -> None:
    LsCommand.register(subparsers)
