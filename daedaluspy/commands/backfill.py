"""
Comando backfill: roda o pipeline uma vez por data do intervalo, em ordem crescente.

Uma data que falha não para as outras (a menos que se passe ``--fail-fast``). No fim o
comando lista as datas que falharam e imprime o comando que reprocessa só elas
(``--dates 2026-11-03,2026-11-17``). Com vários pipelines, roda data a data e, em cada
data, na ordem do grafo, para o pipeline a jusante ler a partição recém-gerada.
"""
import argparse
from collections import Counter
from datetime import date
from typing import Any, Dict, List, Optional

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.commands.base import EXIT_USAGE, Command, CommandResult, ErrorInfo, arg
from daedaluspy.commands.common import (
    add_project_argument,
    add_select_arguments,
    load_project,
    parse_date,
    selection_args,
)
from daedaluspy.commands.gates import owner_blocked, owner_findings, owner_warning
from daedaluspy.commands.run import format_session, node_errors, ordered_pipelines
from daedaluspy.generators.plan import CREATE, OVERWRITE
from daedaluspy.project.artifacts import current_invocation
from daedaluspy.project.project import Project
from daedaluspy.project.runner import FAILED, Runner, RunSession, date_range

MAX_DAYS = 3660
DATE_OK, DATE_FAILED, NOT_RUN = "OK", "FALHOU", "não executada"


def _dates(args: Any) -> List[date]:
    explicit = arg(args, "dates")
    start, end = arg(args, "start"), arg(args, "end")
    if explicit and (start or end):
        raise DaedalusError("use --dates ou --from/--to, não os dois.", exit_code=EXIT_USAGE, code="USAGE")
    if explicit:
        days = sorted({parse_date(item.strip(), "--dates") for item in explicit.split(",") if item.strip()})
        if not days:
            raise DaedalusError("--dates vazio.", exit_code=EXIT_USAGE, code="USAGE")
        return days
    if not start or not end:
        raise DaedalusError("informe --from e --to (ou --dates).", exit_code=EXIT_USAGE, code="USAGE",
                            fix="daedaluspy backfill <pipeline> --from 2026-11-01 --to 2026-11-30")
    first, last = parse_date(start, "--from"), parse_date(end, "--to")
    if first > last:
        raise DaedalusError(f"--from {first} é depois de --to {last}.", exit_code=EXIT_USAGE, code="DATE_RANGE",
                            fix=f"daedaluspy backfill <pipeline> --from {last} --to {first}")
    days = date_range(first, last)
    if len(days) > MAX_DAYS:
        raise DaedalusError(f"intervalo de {len(days)} dias passa do limite de {MAX_DAYS}.", exit_code=EXIT_USAGE,
                            code="DATE_RANGE")
    return days


def _check_layouts(project: Project, pipelines: List[str]) -> None:
    for name in pipelines:
        info = project.pipeline(name)
        if info.config is None:
            continue
        sample = info.config.target.entity.sample()
        if not sample.is_legacy and sample.save_by.method_suffix == "table":
            raise DaedalusError(
                f"{name} grava {info.config.target.entity.__name__} como tabela inteira (SaveByTable): não há partição "
                "por data para preencher.", exit_code=EXIT_USAGE, code="BACKFILL_TABLE",
                fix=f"daedaluspy run {name} --date <data>",
            )
        if not sample.is_legacy and sample.save_by.method_suffix == "sufix":
            raise DaedalusError(
                f"{name} grava {info.config.target.entity.__name__} por sufixo (SaveBySufix): não há partição por data "
                "para preencher.", exit_code=EXIT_USAGE, code="BACKFILL_SUFIX", fix=f"daedaluspy run {name} --date <data>",
            )


def _planned_paths(project: Project, pipelines: List[str], days: List[date]) -> "tuple[List[Dict[str, Any]], List[str]]":
    """
    Cada (data, pipeline) com o caminho do alvo e a ação: ``criar`` (a partição não existe) ou
    ``sobrescrever`` (existe e o run substitui ou faz merge). O lake só é consultado com
    ``exists`` (somente leitura); sem acesso, a ação fica em aberto e o motivo vai no aviso.
    """
    plan: List[Dict[str, Any]] = []
    warnings: List[str] = []
    clients: Dict[str, Any] = {}
    for day in days:
        for name in pipelines:
            info = project.pipeline(name)
            path, action, mode = None, None, None
            if info.config is not None:
                target = info.config.target
                entity = target.entity_for(day)
                mode = target.mode.value
                kind = entity.save_by.method_suffix
                path = entity.path_by_file("<arquivo>") if kind == "file" else getattr(entity, f"path_by_{kind}")()
                if kind != "file":
                    action = _partition_action(project, entity, path, name, info.config, clients, warnings)
            plan.append({"date": day.isoformat(), "pipeline": name, "path": path, "action": action, "mode": mode})
    return plan, warnings


def _partition_action(project: Any, entity: Any, path: str, name: str, config: Any, clients: Dict[str, Any],
                      warnings: List[str]) -> Optional[str]:
    if name not in clients:
        try:
            clients[name] = project.storage_client(config.target.entity)
        except Exception as exc:  # sem credencial no dry-run: o plano sai sem a ação, com o motivo
            clients[name] = None
            warnings.append(f"{name}: lake não consultado no dry-run ({describe_exception(exc)}); "
                            "a ação de cada partição fica em aberto.")
    client = clients[name]
    if client is None:
        return None
    try:
        exists = entity.path_exists if hasattr(entity, "path_exists") else entity.storage_provider.exists
        return OVERWRITE if exists(path, client) else CREATE
    except Exception as exc:  # idem: a consulta falhou, o plano continua
        warnings.append(f"{name}: não consegui conferir {path} ({describe_exception(exc)}).")
        return None


class BackfillCommand(Command):
    name = "backfill"
    help = "Roda o pipeline uma vez por data do intervalo; uma data que falha não para as outras"
    examples = (
        "daedaluspy backfill vendas_venda_cliente_clear --from 2026-11-01 --to 2026-11-30",
        "daedaluspy backfill vendas_venda_cliente_clear --from 2026-11-01 --to 2026-11-30 --dry-run",
        "daedaluspy backfill vendas_venda_cliente_clear --dates 2026-11-03,2026-11-17",
        "daedaluspy backfill --select VendaCliente+ --from 2026-12-01 --to 2026-12-07 --fail-fast",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("pipeline", nargs="?", help="Pipeline (ou entidade: o pipeline que a produz)")
        add_select_arguments(parser)
        parser.add_argument("--from", "--start", dest="start", help="Primeira data, AAAA-MM-DD (inclusive)")
        parser.add_argument("--to", "--end", dest="end", help="Última data, AAAA-MM-DD (inclusive)")
        parser.add_argument("--dates", help="Datas avulsas separadas por vírgula (para reprocessar as que falharam)")
        parser.add_argument("--fail-fast", dest="fail_fast", action="store_true", help="Para na primeira data que falhar")
        parser.add_argument("--dry-run", dest="dry_run", action="store_true",
                            help="Lista as datas e os caminhos de saída sem rodar nem gravar")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        parts = selection_args(args, "pipeline")
        if not parts:
            raise DaedalusError("informe o pipeline ou --select.", exit_code=EXIT_USAGE, code="USAGE",
                                fix="daedaluspy backfill <pipeline> --from AAAA-MM-DD --to AAAA-MM-DD")
        days = _dates(args)
        project = load_project(args)
        pipelines, warnings = ordered_pipelines(project, parts, arg(args, "exclude"))
        _check_layouts(project, pipelines)
        ungoverned = owner_findings(project, pipelines)
        if arg(args, "dry_run", False):  # antes de qualquer gravação: nem o manifest é escrito
            if ungoverned:
                warnings = warnings + [owner_warning(ungoverned, "backfill --dry-run")]
            with project.importable():
                plan, lake_warnings = _planned_paths(project, pipelines, days)
            lines = [f"backfill (dry-run: nada roda nem é gravado): {len(days)} data(s) × {len(pipelines)} pipeline(s)"]
            lines.extend(f"  {item['action'] or '?':<12} {item['date']}  {item['pipeline']}  → {item['path']}"
                         for item in plan)
            actions = Counter(item["action"] or "em aberto" for item in plan)
            lines.append("dry-run: " + ", ".join(f"{n} {a}" for a, n in sorted(actions.items())) + ". Nada foi gravado.")
            return CommandResult(message="\n".join(lines), warnings=warnings + lake_warnings,
                                 data={"dry_run": True, "dates": [d.isoformat() for d in days], "plan": plan,
                                       "summary": dict(actions)})
        project.write_manifest()
        session = RunSession(project, "backfill", {
            "select": " ".join(parts), "dates": [d.isoformat() for d in days],
        })
        if ungoverned:
            label = f"{days[0].isoformat()}..{days[-1].isoformat()}" if len(days) > 1 else days[0].isoformat()
            return owner_blocked(session, ungoverned, "backfill", label, warnings,
                                 {"pipelines": pipelines, "dates": {d.isoformat(): NOT_RUN for d in days}})
        runner = Runner(project, session, invocation_id=current_invocation().invocation_id)
        by_date: Dict[str, str] = {d.isoformat(): NOT_RUN for d in days}
        with project.importable():
            try:
                for day in days:
                    if DATE_FAILED in by_date.values() and arg(args, "fail_fast", False):
                        break  # as datas que sobram ficam "não executada" e entram no --dates sugerido
                    before = len(session.results)
                    runner.run_many(pipelines, day)
                    failed = any(r.status == FAILED for r in session.results[before:])
                    by_date[day.isoformat()] = DATE_FAILED if failed else DATE_OK
            finally:
                session.write()
        lines = [format_session(session, single=False)]
        lines.append("datas: " + ", ".join(f"{d} {s}" for d, s in by_date.items()))
        failed_dates = [d for d, s in by_date.items() if s == DATE_FAILED]
        not_run = [d for d, s in by_date.items() if s == NOT_RUN]
        errors = node_errors(session)
        if failed_dates or not_run:
            ok = len(days) - len(failed_dates) - len(not_run)
            selection = " ".join(parts) if len(parts) == 1 and not arg(args, "select") else "--select " + " ".join(parts)
            selection += f" --exclude {' '.join(arg(args, 'exclude'))}" if arg(args, "exclude") else ""
            retry = f"daedaluspy backfill {selection} --dates {','.join(failed_dates + not_run)}"
            if failed_dates:
                lines.append(f"{len(failed_dates)} data(s) falharam: {', '.join(failed_dates)}")
            if not_run:
                lines.append(f"{len(not_run)} data(s) não executada(s) (--fail-fast parou antes): {', '.join(not_run)}")
            lines.append(f"reprocessar só elas: {retry}")
            parts_done = [f"{ok} de {len(days)} data(s) rodaram e gravaram."]
            if failed_dates:
                parts_done.append("Nas que falharam, o detalhe de cada pipeline diz o que foi gravado.")
            if not_run:
                parts_done.append(f"As não executadas ({', '.join(not_run)}) não rodaram nem gravaram nada.")
            errors.append(ErrorInfo(
                message=(f"backfill com {len(failed_dates)} data(s) com falha"
                         + (f" ({', '.join(failed_dates)})" if failed_dates else "")
                         + (f" e {len(not_run)} não executada(s) ({', '.join(not_run)})" if not_run else "") + "."),
                exit_code=session.exit_code, fix=retry, code="BACKFILL_FAILED", not_done=" ".join(parts_done),
            ))
        return CommandResult(
            message="\n".join(lines), exit_code=session.exit_code, warnings=warnings, errors=errors,
            data={"run_results_path": str(session.path), "status": session.status(), "summary": session.summary(),
                  "dates": by_date, "failed_dates": failed_dates, "not_run_dates": not_run,
                  "retry_dates": failed_dates + not_run, "results": [r.to_dict() for r in session.results]},
        )


def register(subparsers: Any) -> None:
    BackfillCommand.register(subparsers)
