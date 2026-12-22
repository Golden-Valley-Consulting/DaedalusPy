"""
Comando path: mostra onde uma entidade grava, para uma data, um sufixo ou um arquivo.

Com ``LAKE_LOCAL_ROOT`` (ou ``LocalStorageProvider``), mostra também o caminho completo no disco.
Não lê dado. No arquivo a arquivo, o ``--file`` de uma entidade fora do raw é o nome da saída
(``<filename>_<timestamp UTC>.<ext>``), que vale direto, ou o nome de origem no raw, achado no
controle do pipeline que grava a entidade (só o ``_control`` e a listagem do raw são lidos). Numa
entidade do raw, o caminho sai com o nome ``***.<ext>`` (o nome de origem não sai do raw) e cada
saída já gravada do arquivo aparece embaixo.
"""
import argparse
from datetime import datetime
from pathlib import Path
from typing import Any, List

from daedaluspy._validation import DaedalusError, did_you_mean
from daedaluspy.commands.base import EXIT_USAGE, Command, CommandResult, arg
from daedaluspy.lib_template.governance.masks import shown_entity_path
from daedaluspy.project.connections import local_lake, local_place
from daedaluspy.project.file_names import (
    ResolvedOutput,
    is_output_name,
    outputs_of_source,
    resolution_error,
    resolve_output,
)
from daedaluspy.project.manifest import EntityInfo, load_manifest
from daedaluspy.project.project import Project

SAMPLE_FILE = "nome_do_arquivo.ext"


def _parse_when(value: str) -> datetime:
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise DaedalusError(f"--date '{value}' inválida; use AAAA-MM-DD ou AAAA-MM-DDTHH:MM.", exit_code=EXIT_USAGE)


def _find(entities: List[EntityInfo], name: str) -> EntityInfo:
    lib, _, class_name = name.rpartition(".")
    matches = [e for e in entities if e.class_name == class_name and (not lib or e.lib == lib)]
    if not matches:
        raise DaedalusError(
            f"Entidade '{name}' não encontrada.{did_you_mean(class_name, [e.class_name for e in entities], 'Entidades')}",
            exit_code=EXIT_USAGE, code="ENTITY_UNKNOWN", fix="daedaluspy ls --select type:entity",
        )
    if len(matches) > 1:
        raise DaedalusError(f"Mais de uma entidade '{name}'; use <lib>.{class_name}.")
    return matches[0]


class PathCommand(Command):
    name = "path"
    help = "Mostra o caminho de uma entidade no lake para uma data, um sufixo ou um arquivo"
    examples = (
        "daedaluspy path VendaCliente --date 2026-12-18",
        "daedaluspy path PosicaoEstoque --date 2026-12-18T09:05",
        "daedaluspy path NotaFiscalXml --date 2026-12-18 --file nfe_000123.xml",
        "daedaluspy path ItemNotaFiscal --date 2026-12-18 --file nfe_000123.xml",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("entity", help="Classe da entidade, ex.: PedidoVenda (ou corp_data.PedidoVenda)")
        parser.add_argument("--date", help="Data (AAAA-MM-DD) ou data e hora (AAAA-MM-DDTHH:MM)")
        parser.add_argument("--sufix", help="Sufixo, para entidades SaveBySufix")
        parser.add_argument("--file", help="Arquivo, para entidades SaveByFile: no raw, o nome de origem; fora do raw, "
                                           "o nome da saída (<filename>_<timestamp>.<ext>) ou o de origem no raw")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        manifest = load_manifest(Path(arg(args, "root", ".") or "."))
        info = _find(manifest.entities, args.entity)
        if info.cls is None or info.error:
            raise DaedalusError(f"{info.class_name} não carregou: {info.error}")
        when = _parse_when(args.date) if arg(args, "date") else None
        sufix = arg(args, "sufix")
        entity = info.cls.sample(date_reference=when, path_sufix=sufix)
        if entity.is_legacy:
            raise DaedalusError(f"{info.class_name} é 1.x (sem save_by): declare o layout para usar o path.")
        layout = entity.save_by
        kind = layout.method_suffix
        if kind == "sufix" and not sufix:
            raise DaedalusError(f"{info.class_name} grava por sufixo: informe --sufix.", exit_code=EXIT_USAGE)
        if kind in ("date", "datetime", "file") and when is None:
            raise DaedalusError(f"{info.class_name} grava {layout.label}: informe --date.", exit_code=EXIT_USAGE)
        outputs: List[ResolvedOutput] = []
        file = arg(args, "file")
        if kind == "file" and entity.tier == "raw":
            # no raw o nome é o de origem (pode ter dado pessoal, AUD-36): sai ***.<ext>; as saídas, do controle
            path = shown_entity_path(entity, str(entity.path_by_file(file or SAMPLE_FILE)))
            if file:
                outputs = self._outputs(args, info, when, file)
        elif kind == "file":
            name = f"{entity.filename}_<timestamp UTC>.{entity.file_handler.extension}"
            if file:
                name = file if is_output_name(entity, file) else self._resolve(args, info, entity, when, file)
            path = str(entity.path_by_file(name))
        else:
            path = getattr(entity, f"path_by_{kind}")()
        container = entity.storage_provider.container or "(sem container)"
        header = f"{info.class_name} ({entity.tier}) · {type(layout).__name__} · container {container}"
        lines = [header, f"  layout: {entity.layout()}", f"  {path}"]
        lib = manifest.lib(info.lib)
        lake = local_lake(info.lib, entity.storage_provider, lib.path.parent if lib is not None else None)
        local_path = local_place(entity.storage_provider, lake, path) if lake is not None else None
        if local_path is not None:
            lines.append(f"  no disco: {local_path}")
        if kind == "file" and entity.tier == "raw" and file:  # explícito: não é o nome no storage
            lines.append("  (no raw o arquivo fica com o nome de origem, que não sai do raw: aqui ele sai ***)")
            lines.extend(f"  saída em {o.entity_id} ({o.pipeline}): {o.output_path}" for o in outputs)
            if not outputs:
                lines.append("  sem saída fora do raw no controle dos pipelines que leem este arquivo (ainda não "
                             "processado, ou o nome não está no raw nesta data)")
        return CommandResult(
            message="\n".join(lines),
            data={
                "entity": info.class_name, "lib": info.lib, "tier": entity.tier, "save_by": type(layout).__name__,
                "container": entity.storage_provider.container, "layout": entity.layout(), "path": path,
                "local_path": local_path,
                "outputs": [{"pipeline": o.pipeline, "entity": o.entity_id, "path": o.output_path} for o in outputs],
            },
        )

    @staticmethod
    def _project(args: Any) -> Project:
        return Project.load(Path(arg(args, "root", ".") or "."))

    @staticmethod
    def _node_id(project: Project, info: EntityInfo) -> str:
        for node_id, candidate in project.graph.entities.items():
            if candidate.class_name == info.class_name and candidate.lib == info.lib:
                return str(node_id)
        return info.class_name

    def _resolve(self, args: Any, info: EntityInfo, entity: Any, when: Any, file: str) -> str:
        """O nome da saída do ``--file`` (nome de origem no raw) pelo controle do pipeline que grava a entidade."""
        project = self._project(args)
        try:
            return resolve_output(project, self._node_id(project, info), entity, when.date(), file)
        except Exception as exc:
            raise resolution_error(exc) from None

    def _outputs(self, args: Any, info: EntityInfo, when: Any, file: str) -> List[ResolvedOutput]:
        """As saídas, fora do raw, do arquivo de origem do ``--file`` (pelo controle de cada pipeline que o lê)."""
        project = self._project(args)
        try:
            return outputs_of_source(project, self._node_id(project, info), when.date(), file)
        except Exception as exc:
            raise resolution_error(exc) from None


def register(subparsers: Any) -> None:
    PathCommand.register(subparsers)
