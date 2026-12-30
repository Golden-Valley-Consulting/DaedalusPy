"""
Comando freshness: idade da partição mais recente de cada entidade, comparada com o ``freshness`` dela.

A idade é agora − horário de gravação (last-modified) da partição mais recente,
em UTC; a saída mostra também a data da partição. Só lista e lê metadado: nunca
abre o conteúdo dos arquivos. Grava ``.daedaluspy/freshness.json``.
"""
import argparse
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Union

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.commands.base import (
    EXIT_FAILURE,
    EXIT_FRESHNESS,
    EXIT_OK,
    EXIT_USAGE,
    Command,
    CommandResult,
    ErrorInfo,
    arg,
    combine_exit_codes,
)
from daedaluspy.commands.common import add_project_argument, add_select_arguments, load_project, table
from daedaluspy.project.artifacts import artifacts_dir, iso, write_artifact
from daedaluspy.project.graph import ENTITY, PIPELINE
from daedaluspy.project.project import Project

FRESHNESS_FILE = "freshness.json"
LABELS = {"ok": "ok", "warn": "aviso", "error": "erro", "none": "sem freshness"}


def parse_now(value: Optional[str]) -> datetime:
    """``--now`` (ISO 8601, para reproduzir uma medição) ou o relógio em UTC."""
    if not value:
        return datetime.now(timezone.utc)
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise DaedalusError(f"--now '{value}' inválido; use ISO 8601, ex. --now 2026-12-18T09:00:00Z.",
                            exit_code=EXIT_USAGE, code="DATE_INVALID") from exc
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def fmt_utc(moment: Union[datetime, str, None]) -> str:
    """Instante para a tabela de texto, em UTC e com ``Z`` (igual ao JSON): ``2026-12-18T09:00:00Z``."""
    if not moment:
        return ""
    when = moment if isinstance(moment, datetime) else datetime.fromisoformat(moment.replace("Z", "+00:00"))
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return when.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fmt_age(hours: Optional[float]) -> str:
    """Idade legível: 45min, 5h12min, 3d 4h."""
    if hours is None:
        return ""
    minutes = int(round(hours * 60))
    if minutes < 60:
        return f"{minutes}min"
    if minutes < 48 * 60:
        return f"{minutes // 60}h{minutes % 60:02d}min"
    return f"{minutes // (24 * 60)}d {(minutes // 60) % 24}h"


def _limits(item: Dict[str, Any]) -> str:
    warn, error = item.get("warn_after_hours"), item.get("error_after_hours")
    parts = []
    if warn is not None:
        parts.append(f"aviso>{warn:g}h")
    if error is not None:
        parts.append(f"erro>{error:g}h")
    return " ".join(parts)


def selected_entities(project: Project, select: Optional[List[str]], exclude: Optional[List[str]]) -> List[str]:
    """Entidades da seleção; pipeline selecionado entra pelo alvo dele."""
    selection = project.select(select, exclude)
    entities: List[str] = []
    for node_id in selection.nodes:
        node_type = project.graph.nodes[node_id].type
        target = project.graph.target_of(node_id) if node_type == PIPELINE else None
        candidate = node_id if node_type == ENTITY else target
        if candidate and candidate in project.graph.entities and candidate not in entities:
            entities.append(candidate)
    if not entities:
        raise DaedalusError(
            "a seleção não tem entidade.", exit_code=EXIT_USAGE, code="SELECTOR_EMPTY",
            fix="daedaluspy ls --select type:entity", not_done="Nada foi medido.",
        )
    return sorted(entities)


class FreshnessCommand(Command):
    name = "freshness"
    help = "Mede a idade da partição mais recente de cada entidade (sai com 4 se alguma está vencida)"
    description = (
        "Para cada entidade com freshness, acha a partição mais recente e lê o horário de gravação dela.\n"
        "Status ok, aviso ou erro. Sai com 4 se alguma está em erro (ou em aviso, com --warn-error).\n"
        "Só lê metadado do lake; grava .daedaluspy/freshness.json."
    )
    examples = (
        "daedaluspy freshness",
        "daedaluspy freshness --select tier:clear",
        "daedaluspy freshness --select VendaCliente --warn-error --json",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        add_select_arguments(parser)
        parser.add_argument("--warn-error", dest="warn_error", action="store_true",
                            help="Trata aviso como erro (exit 4)")
        parser.add_argument("--now", help="Instante da medição em ISO 8601 (padrão: agora, em UTC)")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args)
        now = parse_now(arg(args, "now"))
        warn_error = bool(arg(args, "warn_error", False))
        entities = selected_entities(project, arg(args, "select"), arg(args, "exclude"))

        items: List[Dict[str, Any]] = []
        codes: List[int] = []
        with project.importable():
            for entity_id in entities:
                item, code = self._measure(project, entity_id, now, warn_error)
                items.append(item)
                codes.append(code)

        summary = {key: sum(1 for i in items if i["status"] == key) for key in ("ok", "warn", "error", "none")}
        exit_code = combine_exit_codes(codes)
        payload = {"now": iso(now.replace(microsecond=0)), "warn_error": warn_error, "summary": summary, "entities": items}
        path = write_artifact(artifacts_dir(project.root), FRESHNESS_FILE, payload)

        rows = [
            (i["entity"], LABELS[i["status"]], i.get("partition") or "", fmt_utc(i.get("written_at")),
             fmt_age(i.get("age_hours")), _limits(i), i.get("message") or "")
            for i in items
        ]
        message = table(rows, ("entidade", "status", "partição", "gravado em (UTC)", "idade", "limites", "detalhe"))
        message += (f"\nok={summary['ok']} aviso={summary['warn']} erro={summary['error']} "
                    f"sem freshness={summary['none']} · medido em {fmt_utc(now)}")
        data = {"freshness_path": str(path), **payload}
        if exit_code == EXIT_OK:
            return CommandResult(message=message, data=data)
        failing = [i for i in items if i["exit_code"] != EXIT_OK]
        names = ", ".join(i["entity"] for i in failing)
        first = failing[0]
        error = ErrorInfo(
            f"freshness fora do limite ou não medido: {names}", exit_code,
            where=first.get("prefix") or str(project.root),
            fix=first.get("fix") or f"daedaluspy lineage {first['entity']} --upstream",
            not_done="Nenhum dado foi lido nem alterado.", code="FRESHNESS",
        )
        return CommandResult(message=message, data=data, exit_code=exit_code, errors=[error])

    @staticmethod
    def _measure(project: Project, entity_id: str, now: datetime, warn_error: bool) -> "tuple[Dict[str, Any], int]":
        info = project.graph.entities[entity_id]
        instance = info.instance
        item: Dict[str, Any]
        if instance is None:
            item = {"entity": entity_id, "status": "error", "prefix": None,
                    "message": f"não carregou: {info.error}", "fix": f"daedaluspy check {entity_id}"}
            return {**item, "exit_code": EXIT_FAILURE}, EXIT_FAILURE
        if getattr(instance, "freshness", None) is None:
            item = {**instance.freshness_status(None, now).to_dict(), "entity": entity_id, "exit_code": EXIT_OK, "fix": None}
            try:  # sem prazo não há o que cobrar, mas a partição nova diz ao monitor o que falta medir
                partition = instance.last_partition(project.client_for(entity_id)[0])
            except Exception as exc:  # noqa: BLE001
                item["message"] = f"{item.get('message')}; partição não lida: {describe_exception(exc)}"
                return item, EXIT_OK
            if partition is not None:
                item.update(partition=partition.partition, written_at=iso(partition.written_at))
            return item, EXIT_OK
        try:
            client, origin = project.client_for(entity_id)
            status = instance.freshness_status(client, now)
        except Exception as exc:  # conexão ou listagem falhou: erro de execução, não de frescor; as outras entidades seguem
            item = {"entity": entity_id, "status": "error", "prefix": instance.partition_prefix(),
                    "message": describe_exception(exc), "fix": getattr(exc, "fix", None) or "daedaluspy doctor"}
            return {**item, "exit_code": EXIT_FAILURE}, EXIT_FAILURE
        item = {**status.to_dict(), "entity": entity_id, "connection": origin}
        code = EXIT_OK
        if status.status == "error" or (status.status == "warn" and warn_error):
            code = EXIT_FRESHNESS
            producers = project.graph.producers(entity_id)
            item["fix"] = (f"daedaluspy run {producers[0]} --date <AAAA-MM-DD>" if producers
                           else f"confira a carga de {instance.partition_prefix()}/")
        else:
            item["fix"] = None
        item["exit_code"] = code
        return item, code


def register(subparsers: Any) -> None:
    FreshnessCommand.register(subparsers)
