"""Comando upgrade: atualiza a base das libs (arquivos com carimbo) para a versão instalada."""
import argparse
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from daedaluspy._validation import DaedalusError, did_you_mean, find_library
from daedaluspy.commands.base import EXIT_FAILURE, EXIT_OK, Command, CommandResult, ErrorInfo, arg
from daedaluspy.generators.step import read_config
from daedaluspy.generators.upgrade import CURRENT, REFUSE, LibraryUpgrader, PipelineUpgrader, UpgradeAction
from daedaluspy.lib_template import TEMPLATE_VERSION
from daedaluspy.project.discovery import find_libs, find_pipelines


def _pipelines(root: Path, libs: Set[str]) -> List[Tuple[Path, str]]:
    """Os pipelines do projeto que usam uma das libs a atualizar (pelo import do config.py)."""
    found = []
    for pipeline_dir in find_pipelines(root):
        try:
            pipeline_lib = read_config(pipeline_dir / "config.py").lib
        except DaedalusError:
            continue  # config.py com erro de sintaxe: o check mostra; o upgrade não mexe nele
        if pipeline_lib in libs:
            found.append((pipeline_dir, pipeline_lib))
    return found


def _resolve_libs(root: Path, lib: str) -> List[Path]:
    if not lib:
        libs = find_libs(root)
        if not libs:
            raise DaedalusError(
                f"Nenhuma lib encontrada a partir de {root}.", 1, where=str(root),
                fix="daedaluspy create-lib <nome>  (ou rode dentro da pasta do projeto)",
                not_done="Nada foi alterado.", code="LIB_NOT_FOUND",
            )
        return libs
    candidates = find_libs(root)
    for found in candidates:
        if found.name == lib:
            return [found]
    try:
        return [find_library(lib, cwd=root)]
    except DaedalusError:
        raise DaedalusError(
            f"Lib '{lib}' não encontrada a partir de {root}.{did_you_mean(lib, [p.name for p in candidates], 'Libs')}",
            2, fix="daedaluspy ls --resource-type entity  (mostra as libs do projeto)",
            not_done="Nada foi alterado.", code="LIB_UNKNOWN",
        ) from None


class UpgradeCommand(Command):
    name = "upgrade"
    help = "Atualiza a base das libs para a versão instalada do DaedalusPy"
    description = (
        "Regenera só os arquivos base (com carimbo): os da lib e a pasta base/ de cada pipeline. Arquivo base\n"
        "editado à mão ou sem carimbo é recusado:\n"
        "o comando sai com 1, mostra o diff e pede --force. Entidades, serviços, steps e\n"
        "governance/{domains,purposes,policies}.py nunca são tocados."
    )
    examples = (
        "daedaluspy upgrade --dry-run",
        "daedaluspy upgrade corp_data",
        "daedaluspy upgrade corp_data --force",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("lib_name", nargs="?", metavar="lib", help="Só esta lib (padrão: todas a partir da pasta)")
        parser.add_argument("--lib", help=argparse.SUPPRESS)
        parser.add_argument("--dry-run", dest="dry_run", action="store_true",
                            help="Mostra o plano e o diff unificado sem escrever nada")
        parser.add_argument("--force", action="store_true",
                            help="Substitui também arquivos base editados à mão ou sem carimbo")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        root = Path(arg(args, "root", ".") or ".").resolve()
        lib = arg(args, "lib_name") or arg(args, "lib") or ""
        libs = _resolve_libs(root, lib)
        dry_run = bool(arg(args, "dry_run", False))
        force = bool(arg(args, "force", False))

        plans: List[Tuple[str, Path, Any, List[UpgradeAction]]] = []
        for lib_dir in libs:
            upgrader: Any = LibraryUpgrader(lib_dir, force=force)
            plans.append(("lib", lib_dir, upgrader, upgrader.plan()))
        for pipeline_dir, pipeline_lib in _pipelines(root, {d.name for d in libs}):
            upgrader = PipelineUpgrader(pipeline_dir, pipeline_lib, force=force)
            plans.append(("pipeline", pipeline_dir, upgrader, upgrader.plan()))
        refused = [(d, a) for _, d, _, actions in plans for a in actions if a.action == REFUSE]
        changes = sum(1 for _, _, _, actions in plans for a in actions if a.writes)

        lines: List[str] = []
        data: Dict[str, Any] = {"template_version": TEMPLATE_VERSION, "dry_run": dry_run, "force": force,
                                "libs": [], "pipelines": []}
        for kind, folder, _, actions in plans:
            pending = [a for a in actions if a.action != CURRENT]
            header = f"{folder.name} → base v{TEMPLATE_VERSION}"
            if not pending:
                lines.append(f"{header}: nada a fazer")
            else:
                lines.append(header + (" (dry-run: nada gravado)" if dry_run else ""))
                lines.extend(a.format() for a in pending)
            if dry_run:
                lines.extend(a.diff for a in pending if a.diff)
            data[f"{kind}s"].append({kind: folder.name, "path": str(folder), "actions": [a.to_dict() for a in actions]})

        if refused:
            # Nada é gravado: o upgrade não fica pela metade nem passa por cima de código do usuário.
            if not dry_run:
                lines.extend(a.diff for _, a in refused if a.diff)
            names = ", ".join(f"{d.name}/{a.file}" for d, a in refused)
            target = f" {lib}" if lib else ""
            error = ErrorInfo(
                f"{len(refused)} arquivo(s) base editado(s) à mão ou sem carimbo: {names}",
                EXIT_FAILURE, where=str(root), fix=f"revise o diff acima; daedaluspy upgrade{target} --force",
                not_done="Nenhum arquivo foi alterado.", code="UPGRADE_EDITED",
            )
            if dry_run:
                return CommandResult(message="\n".join(lines), data=data,
                                     warnings=[f"{error.message}; o upgrade real vai recusar sem --force."])
            data["refused"] = [f"{d.name}/{a.file}" for d, a in refused]
            return CommandResult(message="\n".join(lines), data=data, exit_code=EXIT_FAILURE,
                                 errors=[error])

        if changes == 0:
            data["nothing_to_do"] = True
            return CommandResult(message="\n".join(lines), data=data, exit_code=EXIT_OK)
        if not dry_run:
            for _, _, upgrader, actions in plans:
                upgrader.apply(actions)
            lines.append(f"{changes} arquivo(s) gravado(s). Rode: daedaluspy check && daedaluspy test --unit")
        return CommandResult(message="\n".join(lines), data=data)


def register(subparsers: Any) -> None:
    UpgradeCommand.register(subparsers)
