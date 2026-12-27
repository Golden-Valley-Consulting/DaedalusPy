"""Comandos de governança: ``export`` (Parquet para o painel), ``quality``, ``report`` e ``contract``."""
from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from daedaluspy._validation import DaedalusError, describe_exception, ensure_within, storage_error, usage
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_OK, Command, CommandGroup, CommandResult, arg
from daedaluspy.commands.common import ReferenceDate, add_select_arguments, load_project
from daedaluspy.commands.privacy import lib_folders
from daedaluspy.generators.plan import CREATE, OVERWRITE
from daedaluspy.governance.artifacts import artifacts_dir, header, relative_or_str, write_atomic, write_json
from daedaluspy.governance.committee import build_committee
from daedaluspy.governance.committee import to_html as committee_html
from daedaluspy.governance.contract import API_VERSION, contract_path, render_contract
from daedaluspy.governance.export import TABLES, build_export, previous_first_seen, snapshot_path, write_export
from daedaluspy.governance.lake import LakeAccess, select_entities
from daedaluspy.governance.project import organization
from daedaluspy.governance.quality import FAILED, average, build_scores
from daedaluspy.policies import default_registry
from daedaluspy.project.discovery import importable

LAKE_SCHEME = "lake:"
EXAMPLES = """Exemplos:
  daedaluspy governance export --to ./gov                 # pasta local (dev e CI)
  daedaluspy governance export --to ./gov --dry-run       # cada tabela: criar/sobrescrever, linhas antes e depois
  daedaluspy governance export --to ./gov --select owner:vendas   # só o que o seletor escolher
  daedaluspy governance export --to lake:governanca/gov --lib corp_data   # lake, pelo StorageProvider da lib

Destino: <destino>/<tabela>/snapshot_date=AAAA-MM-DD/<tabela>.parquet. Reexportar no
mesmo dia sobrescreve o snapshot. Rode 'daedaluspy audit lake' antes para preencher gov_drift.
"""


def _lake_writer(manifest: Any, target: str, lib: str) -> Tuple[Callable[[str, bytes], None], str]:
    write, _, destination = _lake_access(manifest, target, lib)
    return write, destination


def _lake_access(manifest: Any, target: str, lib: str) -> Tuple[Callable[[str, bytes], None], Callable[[str], bool], str]:
    """Gravação e consulta (``exists``) no lake pelo provider da lib, e o destino para mostrar."""
    spec = target[len(LAKE_SCHEME):].strip("/")
    container, _, prefix = spec.partition("/")
    if not container:
        raise DaedalusError("--to lake:<container>/<prefixo>: informe o container.", exit_code=2)
    if ".." in prefix.split("/"):
        raise DaedalusError("--to: o prefixo no lake não pode ter '..'.", exit_code=2)
    info = manifest.lib(lib)
    sample = next((e.instance for e in manifest.entities if e.lib == lib and e.instance is not None
                   and getattr(e.instance.storage_provider, "stores_files", True)), None)
    if info is None or sample is None:
        raise DaedalusError(f"--to lake: precisa de uma lib com entidade no lake para saber o provider (lib '{lib}').")
    provider = type(sample.storage_provider)(container=container)
    client = LakeAccess(manifest).client_for(_with_provider(sample, provider))

    def full(path: str) -> str:
        return f"{prefix}/{path}" if prefix else path

    def write(path: str, data: bytes) -> None:
        provider.save_data_buffer(data, full(path), client)

    def exists(path: str) -> bool:
        return bool(provider.exists(full(path), client))

    return write, exists, f"{provider.provider_name}:{container}/{prefix}"


def _rows_in(path: Path) -> Optional[int]:
    """Linhas de um Parquet já exportado (só o rodapé), ou ``None`` se não dá para ler."""
    import pyarrow.parquet as pq

    try:
        return int(pq.ParquetFile(path).metadata.num_rows)
    except Exception:  # snapshot ilegível: o dry-run mostra a ação sem a contagem anterior
        return None


def _export_plan(export: Any, local: Optional[Path], exists: Optional[Callable[[str], bool]],
                 warnings: List[str]) -> List[Dict[str, Any]]:
    """
    Cada tabela do snapshot com a ação (``criar`` ou ``sobrescrever``: reexportar no mesmo dia
    substitui o snapshot) e, para quem seria sobrescrito, as linhas antes e depois. Parquet
    não tem diff de texto: a contagem é o diff. Nada é gravado.
    """
    counts = export.counts()
    plan = []
    for name in TABLES:
        relative = snapshot_path(name, export.snapshot_date)
        item: Dict[str, Any] = {"path": relative, "table": name, "rows": counts[name], "action": None,
                                "rows_before": None}
        if local is not None:
            current = local / relative
            item["action"] = OVERWRITE if current.is_file() else CREATE
            item["rows_before"] = _rows_in(current) if current.is_file() else None
        elif exists is not None:
            try:
                item["action"] = OVERWRITE if exists(relative) else CREATE
            except Exception as exc:  # sem acesso ao lake no dry-run: a ação fica em aberto, com o motivo
                warnings.append(f"lake não consultado no dry-run ({describe_exception(exc)}).")
                exists = None
        plan.append(item)
    return plan


def _local_writer(base: Path) -> Callable[[str, bytes], None]:
    def write(path: str, data: bytes) -> None:
        write_atomic(ensure_within(base, base / path), data)
    return write


def _with_provider(sample: Any, provider: Any) -> Any:
    """Objeto com o módulo da entidade (para achar a lib) e o provider do destino."""
    holder = type(type(sample).__name__, (), {"__module__": type(sample).__module__})()
    holder.storage_provider = provider
    return holder


class ExportCommand(Command):
    name = "export"
    help = "Exporta a governança (entidades, colunas, linhagem, achados, execuções, qualidade, drift, glossário) em Parquet"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--to", required=True, help="Pasta local ou lake:<container>/<prefixo>")
        parser.add_argument("--date", help="Data do snapshot (padrão: hoje, UTC; a saída mostra a data usada e o "
                                           "JSON grava date_reference_source)")
        parser.add_argument("--dry-run", dest="dry_run", action="store_true",
                            help="Mostra cada tabela (criar ou sobrescrever) e as linhas antes e depois, sem gravar")
        parser.add_argument("--lib", help="Lib cujo provider grava no lake (com --to lake:...)")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")
        add_select_arguments(parser)
        parser.epilog = EXAMPLES

    def execute(self, args: Any) -> CommandResult:
        when = ReferenceDate.from_args(arg(args, "date"))
        snapshot = when.value
        target = str(arg(args, "to"))
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        scope = None
        if arg(args, "select") or arg(args, "exclude"):
            scope = set(project.select(arg(args, "select"), arg(args, "exclude")).nodes)
        with importable(*lib_folders(manifest)):
            findings = default_registry().with_lib_policies(manifest).run(manifest)
            first_seen: Dict[str, str] = {}
            local = None
            if not target.startswith(LAKE_SCHEME):
                local = Path(target).resolve()
                if local.exists() and not local.is_dir():
                    raise DaedalusError(f"--to {target} existe e não é pasta.", exit_code=2)
                first_seen = previous_first_seen(local, snapshot.isoformat())
            export = build_export(manifest, findings, snapshot, first_seen, scope)
            counts = export.counts()
            dry_run = bool(arg(args, "dry_run"))
            lines = [f"governance export · snapshot {when.label}" + (" · dry-run" if dry_run else "")]
            written: List[str] = []
            destination = target
            warnings = list(export.warnings)
            plan: List[Dict[str, Any]] = []
            if dry_run:
                exists = None
                if local is None:
                    try:
                        _, exists, destination = _lake_access(manifest, target, _export_lib(manifest, args))
                    except DaedalusError:
                        raise
                    except Exception as exc:  # o plano sai mesmo sem credencial, com a ação em aberto
                        warnings.append(f"lake não consultado no dry-run ({describe_exception(exc)}).")
                plan = _export_plan(export, local, exists, warnings)
                for item in plan:
                    before = "" if item["rows_before"] is None else f" (antes {item['rows_before']})"
                    lines.append(f"  {item['action'] or '?':<12} {item['path']:<58} {item['rows']:>6} linha(s){before}")
                actions = Counter(item["action"] or "em aberto" for item in plan)
                lines.append("dry-run: " + ", ".join(f"{n} {a}" for a, n in sorted(actions.items()))
                             + f" em {destination}. Nada foi gravado.")
            else:
                lines.extend(f"  {name:<20} {counts[name]:>6} linha(s)" for name in TABLES)
                writer: Callable[[str, bytes], None]
                if local is not None:
                    writer = _local_writer(local)
                    written = write_export(export, writer)
                else:
                    writer, destination = _lake_writer(manifest, target, _export_lib(manifest, args))
                    written = _write_to_lake(export, writer, destination)
                lines.append(f"Gravado em {destination} ({len(written)} tabela(s)).")
        return CommandResult(
            message="\n".join(lines),
            data={"snapshot_date": export.snapshot_date, **when.to_dict(), "destination": destination, "counts": counts,
                  "files": written, "dry_run": dry_run, "plan": plan},
            warnings=warnings,
        )


def _write_to_lake(export: Any, writer: Callable[[str, bytes], None], destination: str) -> List[str]:
    """
    Grava as tabelas no lake. Erro de storage (container ausente, sem permissão, rede) sai em
    quatro partes, com o que já foi gravado, e não como "erro interno".
    """
    done: List[str] = []

    def tracked(path: str, data: bytes) -> None:
        writer(path, data)
        done.append(path)

    try:
        return write_export(export, tracked)
    except Exception as exc:
        paths = [snapshot_path(name, export.snapshot_date) for name in TABLES]
        pending = paths[min(len(done), len(paths) - 1)]
        not_done = ("Nada foi gravado no lake." if not done else
                    f"{len(done)} de {len(TABLES)} tabela(s) foram gravadas ({', '.join(done)}); "
                    "as demais não. Reexportar na mesma data sobrescreve o snapshot.")
        error = storage_error(exc, action="gravar", where=f"{destination.rstrip('/')}/{pending}", not_done=not_done,
                              context=f"governance export não gravou em {destination}")
        if error is None:
            raise
        raise error from exc


def _export_lib(manifest: Any, args: Any) -> str:
    libs = [lib.name for lib in manifest.libs]
    lib = arg(args, "lib") or (libs[0] if len(libs) == 1 else None)
    if lib is None:
        raise DaedalusError("--to lake: com mais de uma lib, diga qual com --lib.", exit_code=2,
                            fix=f"--lib {'|'.join(libs)}", code="LIB_AMBIGUOUS")
    return str(lib)


def _scope(project: Any, args: Any) -> Optional[Any]:
    if arg(args, "select") or arg(args, "exclude"):
        return set(project.select(arg(args, "select"), arg(args, "exclude")).nodes)
    return None


class QualityCommand(Command):
    name = "quality"
    help = "Nota de qualidade de cada entidade (0 a 100), pelas regras que já rodaram"
    examples = (
        "daedaluspy governance quality",
        "daedaluspy governance quality --select tier:model --min 95   # sai com 3 se alguma ficar abaixo",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        add_select_arguments(parser)
        parser.add_argument("--min", dest="minimum", type=float, help="Nota mínima: abaixo dela, reprovada ou sem medição sai com 3")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        minimum = arg(args, "minimum")
        if minimum is not None and not 0 <= minimum <= 100:
            raise usage("--min fora da faixa.", "--min", "use de 0 a 100", "MIN_INVALID", "Nada foi medido.")
        project = load_project(args, libs_required=True)
        scores, warnings = build_scores(project.manifest, _scope(project, args))
        lines = ["qualidade · nota de 0 a 100, pela medição mais recente de cada entidade"]
        below = []
        for score in scores:
            note = "    -" if score.score is None else f"{score.score:5.1f}"
            parts = ", ".join(f"{name} {value:g}" for name, value in score.dimensions.items() if value is not None)
            lines.append(f"  {note}  {score.entity:<28} {score.status:<12} {parts}" + (f" · dado de {score.date_reference}" if score.date_reference else ""))
            lines.extend(f"         {item}" for item in score.failing)
            if minimum is not None and (score.score is None or score.score < minimum or score.status == FAILED):
                below.append(score.entity)
        mean = average(scores)
        lines.append("Média: " + ("sem medição; rode daedaluspy test <Entidade> --date <data>" if mean is None else f"{mean:g}"))
        if below:
            lines.append(f"Abaixo de {minimum:g}, reprovada ou sem medição: {', '.join(below)}")
        return CommandResult(message="\n".join(lines), warnings=warnings, exit_code=EXIT_CONTRACT if below else EXIT_OK,
                             data={"average": mean, "minimum": minimum, "below": below, "entities": [s.to_dict() for s in scores]})


class ReportCommand(Command):
    name = "report"
    help = "Relatório do comitê: situação de cada domínio, evolução e o que precisa de decisão (HTML e JSON)"
    examples = (
        "daedaluspy governance report",
        "daedaluspy governance report --history ./gov --date 2026-12-20   # compara com o export anterior",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        add_select_arguments(parser)
        parser.add_argument("--date", help="Data da reunião (padrão: hoje, UTC)")
        parser.add_argument("--history", help="Pasta local do governance export, para mostrar a evolução")
        parser.add_argument("--min", dest="minimum", type=float, help="Nota mínima: abaixo dela vira assunto para decidir")
        parser.add_argument("--output", help="Pasta de saída (padrão: .daedaluspy/committee)")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        when = ReferenceDate.from_args(arg(args, "date"))
        history = None if arg(args, "history") is None else Path(arg(args, "history")).resolve()
        if history is not None and not history.is_dir():
            raise usage("a pasta do histórico não existe.", "--history", "use a pasta do daedaluspy governance export --to",
                        "HISTORY_MISSING", "Nada foi gravado.")
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        with importable(*lib_folders(manifest)):
            findings = default_registry().with_lib_policies(manifest).run(manifest)
            scores, warnings = build_scores(manifest, _scope(project, args))
            organizations = [o for o in (organization(manifest, lib.name) for lib in manifest.libs) if o is not None]
            laws = list({law.code(): law for o in organizations for law in getattr(o, "laws", ()) or ()}.values())
            report = build_committee(manifest, scores, findings, when.value, history, laws, arg(args, "minimum"))
        folder = Path(arg(args, "output") or artifacts_dir(manifest.root) / "committee")
        name = f"comite_{when.value.isoformat()}"
        page = write_atomic(folder / f"{name}.html", committee_html(report, organizations[0].name if organizations else None).encode("utf-8"))
        data = write_json(folder / f"{name}.json", {**header(manifest), **report.to_dict()})
        lines = [f"relatório do comitê · {when.label}", f"  {len(report.domains)} domínio(s), {len(report.scores)} entidade(s), "
                 f"{len(report.decisions)} assunto(s) para decidir",
                 *(f"  - {d.subject} → {d.who}" for d in report.decisions[:5]),
                 *([f"  ... e mais {len(report.decisions) - 5}"] if len(report.decisions) > 5 else []),
                 f"Gravado em {relative_or_str(manifest.root, page)}"]
        return CommandResult(message="\n".join(lines), warnings=warnings,
                             data={**report.to_dict(), "files": {"html": str(page), "json": str(data)}})


class ContractCommand(Command):
    name = "contract"
    help = "Gera o contrato de cada entidade no padrão aberto ODCS, em YAML"
    examples = (
        "daedaluspy governance contract                     # contracts/<lib>/<camada>/<entidade>.odcs.yaml",
        "daedaluspy governance contract --select tier:model --output contratos",
        "daedaluspy governance contract --check             # no CI: sai com 3 se o contrato ficou atrás do código",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        add_select_arguments(parser)
        parser.add_argument("--output", default="contracts", help="Pasta de saída (padrão: contracts)")
        parser.add_argument("--check", action="store_true", help="Só compara com o que está na pasta, sem gravar")
        parser.add_argument("--lib", help="Só esta lib")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        folder = Path(manifest.root) / arg(args, "output", "contracts")
        check = bool(arg(args, "check", False))
        lines, items = [], []
        stale = 0
        for info in select_entities(project, arg(args, "select"), arg(args, "exclude"), arg(args, "lib")):
            path = folder / contract_path(info)
            text = render_contract(manifest, info).encode("utf-8")
            current = path.read_bytes().replace(b"\r\n", b"\n") if path.is_file() else None
            state = "igual" if current == text else "falta" if current is None and check else "criado" if current is None \
                else "desatualizado" if check else "atualizado"
            stale += current != text
            if not check and current != text:
                write_atomic(ensure_within(folder, path), text)
            shown = relative_or_str(manifest.root, path)
            lines.append(f"  {state:<14} {shown}")
            items.append({"entity": info.class_name, "lib": info.lib, "path": shown, "status": state})
        lines.append(f"{len(items)} contrato(s) ODCS {API_VERSION}, " + (
            f"{stale} fora do código" + ("; rode daedaluspy governance contract e revise o diff" if stale else "") if check
            else f"{stale} gravado(s)"))
        return CommandResult(message="\n".join(lines), data={"api_version": API_VERSION, "check": check, "contracts": items},
                             exit_code=EXIT_CONTRACT if check and stale else EXIT_OK)


class GovernanceCommand(CommandGroup):
    """Grupo ``governance``: ``export``, ``quality``, ``report`` e ``contract``."""

    name = "governance"
    help = "Governança: painel, nota de qualidade, relatório do comitê e contrato ODCS"
    description = ("Governança: export grava as tabelas gov_* (entidades, colunas, donos, finalidades,\n"
                   "linhagem) a partir do código, sem ler dado, para o painel de governança; quality dá a nota de cada\n"
                   "entidade; report gera a página do comitê; contract gera o contrato no padrão ODCS.")
    examples = (
        "daedaluspy governance export --to ./gov",
        "daedaluspy governance export --to ./gov --dry-run",
        "daedaluspy governance quality --min 95",
        "daedaluspy governance report --history ./gov",
        "daedaluspy governance contract --check",
    )
    subcommands = (ExportCommand, QualityCommand, ReportCommand, ContractCommand)


def register(subparsers: Any) -> None:
    GovernanceCommand.register(subparsers)

