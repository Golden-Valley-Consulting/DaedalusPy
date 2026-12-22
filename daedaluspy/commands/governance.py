"""Comando ``governance export``: as oito tabelas de governança em Parquet, para o painel."""
from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from daedaluspy._validation import DaedalusError, describe_exception, ensure_within, storage_error
from daedaluspy.commands.base import Command, CommandGroup, CommandResult, arg
from daedaluspy.commands.common import ReferenceDate, add_select_arguments, load_project
from daedaluspy.commands.privacy import lib_folders
from daedaluspy.generators.plan import CREATE, OVERWRITE
from daedaluspy.governance.artifacts import write_atomic
from daedaluspy.governance.export import TABLES, build_export, previous_first_seen, snapshot_path, write_export
from daedaluspy.governance.lake import LakeAccess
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


class GovernanceCommand(CommandGroup):
    """Grupo ``governance``: ``export``."""

    name = "governance"
    help = "Governança: exporta as tabelas gov_* para o painel"
    description = ("Governança: export grava as tabelas gov_* (entidades, colunas, donos, finalidades,\n"
                   "linhagem) a partir do código, sem ler dado, para o painel de governança.")
    examples = (
        "daedaluspy governance export --to ./gov",
        "daedaluspy governance export --to ./gov --dry-run",
        "daedaluspy governance export --help",
    )
    subcommands = (ExportCommand,)


def register(subparsers: Any) -> None:
    GovernanceCommand.register(subparsers)

