"""Comando check: plano dos pipelines e políticas (DPY nativas + @policy da lib), sem dado nem credencial."""
import argparse
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_FAILURE, EXIT_OK, Command, CommandResult, ErrorInfo, arg
from daedaluspy.commands.common import add_select_arguments
from daedaluspy.policies import ERROR, Finding, default_registry
from daedaluspy.project.graph import ENTITY, PIPELINE, ProjectGraph
from daedaluspy.project.manifest import Manifest, PipelineInfo, load_manifest
from daedaluspy.project.selector import Selector


def _entities_of(pipeline: PipelineInfo) -> Set[str]:
    if pipeline.config is None:
        return set()
    names = {s.entity.__name__ for s in pipeline.config.sources.values() if getattr(s, "entity", None) is not None}
    names.add(pipeline.config.target.entity.__name__)
    return names


def _scope(findings: List[Finding], pipeline: Optional[PipelineInfo]) -> List[Finding]:
    """Com um pipeline escolhido, mostra só o que é dele, das entidades que ele usa e das libs."""
    if pipeline is None:
        return findings
    entities = _entities_of(pipeline)
    kept = []
    for finding in findings:
        if finding.pipeline is not None and finding.pipeline != pipeline.name:
            continue
        if finding.pipeline is None and finding.entity is not None and finding.entity not in entities:
            continue
        kept.append(finding)
    return kept


def _select(manifest: Manifest, select: Optional[List[str]], exclude: Optional[List[str]]) -> "tuple[Set[str], Set[str]]":
    """Entidades (classe) e pipelines da seleção. O --select limita os objetos, nunca as regras."""
    graph = ProjectGraph.from_manifest(manifest)
    nodes = Selector(graph).select(select, exclude).nodes
    entities = {graph.entities[n].class_name for n in nodes if graph.nodes[n].type == ENTITY and n in graph.entities}
    pipelines = {n for n in nodes if graph.nodes[n].type == PIPELINE}
    return entities, pipelines


def _scope_selection(findings: List[Finding], entities: Set[str], pipelines: Set[str]) -> List[Finding]:
    kept = []
    for finding in findings:
        if finding.pipeline is not None:
            if finding.pipeline in pipelines:
                kept.append(finding)
        elif finding.entity is not None:
            if finding.entity in entities:
                kept.append(finding)
        else:
            kept.append(finding)  # achado da lib ou do projeto: vale para qualquer seleção
    return kept


def _stable(findings: List[Finding]) -> List[Finding]:
    """Ordem estável: erros antes, depois código, objeto e coluna."""
    return sorted(findings, key=lambda f: (f.severity != ERROR, f.code, f.lib or "", f.entity or "",
                                           f.pipeline or "", f.step or "", f.column or "", f.message))


def format_report(manifest: Manifest, findings: List[Finding]) -> str:
    lines: List[str] = []
    for lib in manifest.libs:
        version = f"v{lib.template_version}" if lib.template_version else "1.x (sem carimbo)"
        lines.append(f"{lib.name} (lib {version}): {len(lib.entities)} entidade(s)")
    for pipeline in manifest.pipelines:
        lines.append("")
        lines.append(pipeline.plan() if pipeline.flow is not None else f"{pipeline.name}: não carregou")
    errors = [f for f in findings if f.severity == ERROR]
    warnings = [f for f in findings if f.severity != ERROR]
    if findings:
        lines.append("")
        lines.extend(f.format() for f in errors + warnings)
    lines.append("")
    lines.append(f"check: {len(errors)} erro(s), {len(warnings)} aviso(s)")
    return "\n".join(lines).lstrip("\n")


class CheckCommand(Command):
    name = "check"
    help = "Confere libs e pipelines: plano numerado e políticas (sai com 3 se houver erro)"
    examples = (
        "daedaluspy check",
        "daedaluspy check vendas_venda_cliente_clear",
        "daedaluspy check --select tier:clear --json",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("pipeline", nargs="?", help="Só este pipeline (padrão: todos a partir da pasta atual)")
        add_select_arguments(parser)
        parser.add_argument("--warn-error", dest="warn_error", action="store_true", help="Aviso vira erro (exit 3)")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        root = Path(arg(args, "root", ".") or ".")
        name = arg(args, "pipeline")
        manifest = load_manifest(root, pipeline=name)
        if name and not manifest.pipelines:
            raise DaedalusError(f"Pipeline '{name}' não encontrado a partir de {root.resolve()}.")
        if not manifest.libs and not manifest.pipelines:
            raise DaedalusError(f"Nenhuma lib nem pipeline encontrado a partir de {root.resolve()}.",
                                exit_code=2, code="PROJECT_EMPTY", fix="daedaluspy create-lib <nome>")
        registry = default_registry().with_lib_policies(manifest)
        findings = _scope(registry.run(manifest), manifest.pipelines[0] if name else None)
        select, exclude = arg(args, "select"), arg(args, "exclude")
        report_manifest = manifest
        if select or exclude:
            entities, pipelines = _select(manifest, select, exclude)
            findings = _scope_selection(findings, entities, pipelines)
            report_manifest = Manifest(
                root=manifest.root, libs=manifest.libs,
                pipelines=[p for p in manifest.pipelines if p.name in pipelines],
            )
        if arg(args, "warn_error", False):
            findings = [replace(f, severity=ERROR) for f in findings]
        findings = _stable(findings)
        errors = sum(1 for f in findings if f.severity == ERROR)
        broken = _import_errors(manifest)
        return CommandResult(
            message=format_report(report_manifest, findings),
            errors=broken,
            data={
                "manifest": manifest.to_dict(),
                "findings": [f.to_dict() for f in findings],
                "errors": errors,
                "warnings": len(findings) - errors,
                "summary": {"errors": errors, "warnings": len(findings) - errors},
                "policies": [p.code for p in registry],
                "select": select, "exclude": exclude,
                "import_errors": manifest.import_failures(),
            },
            exit_code=EXIT_FAILURE if broken else (EXIT_CONTRACT if errors else EXIT_OK),
        )


def _import_errors(manifest: Manifest) -> List[ErrorInfo]:
    """
    Código que nem importa (``SyntaxError``, ``ImportError``) é falha de carga, não achado de
    contrato: o check sai com 1 e aponta ``arquivo:linha`` (CHK-03). O achado DPY002/DPY006
    continua na tabela.
    """
    grouped: Dict[Tuple[str, str], List[str]] = {}
    for failure in manifest.import_failures():  # a entidade quebrada derruba o pipeline que a importa: um erro só
        grouped.setdefault((failure["where"], failure["error"]), []).append(failure["object"])
    errors = []
    for (where, error), objects in grouped.items():
        path, _, line = where.rpartition(":")
        if path:
            try:
                where = f"{Path(path).resolve().relative_to(manifest.root).as_posix()}:{line}"
            except ValueError:
                pass
        errors.append(ErrorInfo(
            message=f"{', '.join(objects)} não carrega(m): {error}", exit_code=EXIT_FAILURE, where=where,
            code="IMPORT_ERROR", fix=f"corrija {where} e rode daedaluspy check de novo",
            not_done="As políticas não conferiram esse código.",
        ))
    return errors


def register(subparsers: Any) -> None:
    CheckCommand.register(subparsers)
