"""
Comandos de privacidade: ``privacy ropa``, ``privacy subject`` e ``retention``.

Desenho técnico, não parecer jurídico: bases, prazos e finalidades são validados pelo
encarregado (DPO). Nenhum comando mostra valor pessoal, token HMAC de titular ou segredo.
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import (
    EXIT_CONTRACT,
    EXIT_FAILURE,
    EXIT_OK,
    EXIT_USAGE,
    Command,
    CommandGroup,
    CommandResult,
    arg,
)
from daedaluspy.commands.common import add_select_arguments, load_project, parse_date, parse_optional_date
from daedaluspy.governance.artifacts import artifacts_dir, header, write_json
from daedaluspy.governance.lake import LakeAccess, select_entities
from daedaluspy.governance.project import LibGovernance, consumers, lib_module, producers, relative
from daedaluspy.governance.retention import RetentionJob
from daedaluspy.governance.subject import SubjectSearch
from daedaluspy.lib_template.tools.logger.redact import shown_path
from daedaluspy.policies import ERROR, default_registry
from daedaluspy.policies.registry import PolicyRegistry
from daedaluspy.project.discovery import importable
from daedaluspy.project.manifest import Manifest
from daedaluspy.project.project import Project

EXAMPLES_ROPA = """Exemplos:
  daedaluspy privacy ropa                       # todas as libs, em .daedaluspy/ropa/
  daedaluspy privacy ropa --lib corp_data --output docs/privacidade
  daedaluspy privacy ropa --select owner:vendas  # o mesmo seletor do ls/run/build
  daedaluspy privacy ropa --json                # o registro no envelope JSON
"""
EXAMPLES_SUBJECT = """Exemplos:
  printf '%s' "$CPF" | daedaluspy privacy subject
  printf '%s' "$CPF" | daedaluspy privacy subject --from 2026-01-01 --to 2026-12-31 --json
  daedaluspy privacy subject --no-data          # só pelo código: onde o titular pode aparecer

O identificador entra só pelo stdin: não existe argumento nem flag para ele, e ele
nunca é ecoado, gravado em log ou no JSON. Ele é conferido contra o tipo do subject_key
de cada entidade (CPF com dígito verificador, e-mail nome@dominio.tld, o formato de um
rules.identifier("ssn", ...) para outro país, ou texto livre para matrícula e nome): identificador que não vale para nenhum tipo do escopo sai com 2
e nada é pesquisado. O e-mail só é aceito se alguma entidade declara subject_key de e-mail;
aí ele é procurado em toda coluna de e-mail.
"""
EXAMPLES_RETENTION = """Exemplos:
  daedaluspy retention --date 2026-12-20                      # só o plano
  daedaluspy retention --date 2026-12-20 --dry-run            # o plano, sem gravar nem os artefatos
  daedaluspy retention --select Cliente --date 2026-12-20 --apply
  daedaluspy retention --select tier:raw --exclude Cliente --date 2026-12-20
"""


# ---------------------------------------------------------------------------
# apoio
# ---------------------------------------------------------------------------
def chosen_entities(project: Project, args: Any) -> List[Any]:
    """Entidades do escopo pelo seletor único (``--select``/``--exclude``) e ``--lib``."""
    return select_entities(project, arg(args, "select"), arg(args, "exclude"), arg(args, "lib"))


def lib_folders(manifest: Manifest) -> List[Path]:
    return sorted({lib.path.parent for lib in manifest.libs})


def lib_runtime(manifest: Manifest, lib: str, module: str) -> Any:
    """Módulo gerado da lib (``governance.masks``, ``governance.types``); falta → pede upgrade."""
    found = lib_module(manifest, lib, module)
    if found is None:
        raise DaedalusError(
            f"A lib {lib} não tem {module.replace('.', '/')}.py (base anterior à 2.1); "
            f"rode 'daedaluspy upgrade --lib {lib}'."
        )
    return found


def lib_governance(manifest: Manifest, lib: str) -> LibGovernance:
    """Máscaras e tipos da lib: retenção e busca de titular comparam com as classes dela."""
    return LibGovernance(masks=lib_runtime(manifest, lib, "governance.masks"),
                         types=lib_runtime(manifest, lib, "governance.types"))


def is_mask_key_missing(exc: BaseException) -> bool:
    return type(exc).__name__ == "MaskKeyMissing"


def common_scope(parser: argparse.ArgumentParser) -> None:
    add_select_arguments(parser)
    parser.add_argument("--lib", help="Só esta lib")
    parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")


def _by_lib(infos: Sequence[Any]) -> Dict[str, List[Any]]:
    grouped: Dict[str, List[Any]] = {}
    for info in infos:
        grouped.setdefault(info.lib, []).append(info)
    return grouped


# ---------------------------------------------------------------------------
# privacy ropa
# ---------------------------------------------------------------------------
class RopaCommand(Command):
    name = "ropa"
    help = "Gera o registro das operações de tratamento a partir do código: HTML, Parquet e JSON"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        common_scope(parser)
        parser.add_argument("--output", help="Pasta de saída (padrão: .daedaluspy/ropa)")
        parser.epilog = EXAMPLES_ROPA

    def execute(self, args: Any) -> CommandResult:
        from daedaluspy.governance.ropa import DRAFT_NOTICE, build_ropa, write_ropa

        project = load_project(args, libs_required=True)
        manifest = project.manifest
        infos = chosen_entities(project, args)
        privacy = PolicyRegistry([p for p in default_registry() if p.code.startswith("PRIV-")])
        names = {(i.lib, i.class_name) for i in infos}
        findings = [
            f for f in privacy.run(manifest)
            if f.severity == ERROR and (f.entity is None or (f.lib, f.entity) in names or f.lib is None)
        ]
        ropa = build_ropa(manifest, infos, findings)
        folder = Path(arg(args, "output") or artifacts_dir(manifest.root) / "ropa")
        files = write_ropa(ropa, folder)
        status = "COMPLETO" if ropa.complete else "INCOMPLETO"
        lines = [
            f"ROPA {status}: {len(ropa.rows)} operação(ões) (entidade × coluna pessoal × finalidade × lei).",
            DRAFT_NOTICE,
        ]
        lines.extend(f"  {kind}: {relative(manifest, path)}" for kind, path in files.items())
        if ropa.missing:
            lines.append("")
            lines.append("O que falta para o registro ficar completo:")
            lines.extend(f"  - {item}" for item in ropa.missing)
        return CommandResult(
            message="\n".join(lines),
            data={"ropa": ropa.to_dict(), "files": {k: str(v) for k, v in files.items()}},
            exit_code=EXIT_OK if ropa.complete else EXIT_CONTRACT,
        )


# ---------------------------------------------------------------------------
# privacy subject
# ---------------------------------------------------------------------------
def read_identifier() -> str:
    """Lê o identificador do stdin (nunca de argumento). Terminal interativo é recusado."""
    stream = sys.stdin
    if stream is None or stream.isatty():
        raise DaedalusError(
            "o identificador entra só pelo stdin, ex.: printf '%s' \"$CPF\" | daedaluspy privacy subject. "
            "Nada foi pesquisado.", exit_code=2,
        )
    value = stream.read().strip()
    if not value:
        raise DaedalusError("stdin vazio: passe o identificador do titular pelo stdin. Nada foi pesquisado.", exit_code=2)
    return value


class SubjectCommand(Command):
    name = "subject"
    help = "Onde um titular aparece, sem mostrar valor nem token; identificador só pelo stdin"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        common_scope(parser)
        parser.add_argument("--from", dest="date_from", help="Primeira partição (AAAA-MM-DD)")
        parser.add_argument("--to", dest="date_to", help="Última partição (AAAA-MM-DD)")
        parser.add_argument("--no-data", dest="no_data", action="store_true",
                            help="Só pelo código: onde o titular pode aparecer, sem ler dado nem stdin")
        # O identificador nunca entra por argumento: o que vier aqui é recusado sem eco (SUB-01).
        parser.add_argument("--cpf", "--email", "--identifier", "--id", "--value", dest="forbidden",
                            help=argparse.SUPPRESS)
        parser.add_argument("leftover", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
        parser.epilog = EXAMPLES_SUBJECT

    def execute(self, args: Any) -> CommandResult:
        if arg(args, "forbidden") is not None or arg(args, "leftover"):
            raise DaedalusError(
                "o identificador entra só pelo stdin (printf '%s' \"$CPF\" | daedaluspy privacy subject); "
                "argumento recusado sem eco. Nada foi pesquisado.", exit_code=2,
            )
        start = parse_optional_date(arg(args, "date_from"), "--from")
        end = parse_optional_date(arg(args, "date_to"), "--to")
        if start and end and start > end:
            raise DaedalusError("--from depois de --to. Nada foi pesquisado.", exit_code=2)
        no_data = bool(arg(args, "no_data", False))
        identifier = None if no_data else read_identifier()
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        infos = chosen_entities(project, args)
        if no_data:
            return self._map(manifest, infos)
        with importable(*lib_folders(manifest)):
            return self._search(manifest, infos, identifier or "", start, end)

    @staticmethod
    def _where(manifest: Manifest, name: str) -> Dict[str, List[str]]:
        return {"producers": producers(manifest, name), "consumers": consumers(manifest, name)}

    def _map(self, manifest: Manifest, infos: Sequence[Any]) -> CommandResult:
        rows = []
        for info in sorted(infos, key=lambda i: (i.lib, i.class_name)):
            instance = info.instance
            personal = [str(c) for c in instance.columns() if getattr(c, "personal", None) is not None]
            key = None if instance.subject_key is None else str(instance.subject_key)
            if not personal and key is None:
                continue
            rows.append({"lib": info.lib, "entity": info.class_name, "tier": instance.tier, "subject_key": key,
                         "personal_columns": personal, **self._where(manifest, info.class_name)})
        lines = ["Onde o titular pode aparecer (só pelo código, nenhum dado lido):"]
        for row in rows:
            key = row["subject_key"] or "sem subject_key (PRIV-05)"
            lines.append(f"  {row['lib']}.{row['entity']} ({row['tier']}): chave {key}; pessoais: "
                         f"{', '.join(row['personal_columns']) or '-'}")
        return CommandResult(message="\n".join(lines), data={"mode": "no-data", **header(manifest), "entities": rows})

    @staticmethod
    def _plans(manifest: Manifest, infos: Sequence[Any], identifier: str, access: Any,
               start: Optional[date], end: Optional[date]) -> List[Tuple[str, Any, Any]]:
        """
        (lib, busca, plano) de cada lib, decididos só pelo código. Identificador que não vale para
        nenhum tipo de subject_key do escopo sai com 2 aqui, antes de ler a chave ou dado (SUB-02).
        """
        found: List[Tuple[str, Any, Any]] = []
        for lib, members in sorted(_by_lib(infos).items()):
            search = SubjectSearch([m.instance for m in members], access.client_for, access.mask_key(lib),
                                   lib_governance(manifest, lib), start, end)
            found.append((lib, search, search.plan(identifier)))
        declared = [(lib, plan) for lib, _, plan in found if plan.declared]
        if declared and not any(plan.compatible for _, plan in declared):
            keys = ", ".join(f"{lib}.{name}.{text}" for lib, plan in declared for name, text in sorted(plan.declared.items()))
            kinds = {kind for _, plan in declared for kind in plan.kinds}
            what, where, fix, not_done = declared[0][1].parts(keys, kinds)
            raise DaedalusError(what, exit_code=EXIT_USAGE, code="SUBJECT_IDENTIFIER_INVALID", where=where, fix=fix,
                                not_done=not_done)
        return found

    @staticmethod
    def _label(kind: Optional[str]) -> str:
        return {"cpf": "CPF", "email": "e-mail", None: "texto livre"}.get(kind, str(kind))

    def _search(self, manifest: Manifest, infos: Sequence[Any], identifier: str,
                start: Optional[date], end: Optional[date]) -> CommandResult:
        access = LakeAccess(manifest)
        merged_hits: Dict[str, Dict[str, Any]] = {}
        searched: Dict[str, int] = {}
        incomplete: List[Dict[str, str]] = []
        via: Dict[str, str] = {}
        columns: Dict[str, List[str]] = {}
        skipped: Dict[str, str] = {}
        plans = self._plans(manifest, infos, identifier, access, start, end)
        kind = plans[0][2].kind if plans else None
        repeated = {name for name, times in Counter(i.class_name for i in infos).items() if times > 1}

        def label(lib: str, name: str) -> str:
            """O nome da entidade; com a lib quando outra do escopo tem o mesmo."""
            return f"{lib}.{name}" if name.split(" (", 1)[0] in repeated else name

        for lib, search, plan in plans:
            if plan.declared and not plan.compatible:  # outra lib tem o tipo: esta fica de fora, com o motivo
                skipped.update({f"{lib}.{name}": reason for name, reason in plan.skipped.items()})
                incomplete.extend({"where": shown_path(where), "reason": reason} for where, reason in plan.incomplete)
                continue
            try:
                report = search.find(identifier, plan)
            except DaedalusError:
                raise
            except Exception as exc:
                if is_mask_key_missing(exc):
                    raise DaedalusError(
                        f"sem a chave da máscara da lib {lib} (DATA_MASK_KEY ou cofre): o titular não pode "
                        "ser procurado. Nada foi lido.", exit_code=EXIT_FAILURE,
                    ) from None
                raise DaedalusError(f"busca do titular falhou em {lib}: {type(exc).__name__}. Nada foi alterado.") from None
            for entity, entry in report.entities().items():
                entry = {**entry, "partitions": [shown_path(p) for p in entry.get("partitions", [])]}
                merged_hits[label(lib, entity)] = {**entry, "lib": lib, **self._where(manifest, entity.split(" (", 1)[0])}
            searched.update({label(lib, name): count for name, count in report.searched.items()})
            via.update({label(lib, name): way for name, way in report.via.items()})
            columns.update({f"{lib}.{name}": list(cols) for name, cols in report.columns.items()})
            skipped.update({f"{lib}.{name}": reason for name, reason in report.skipped.items()})
            incomplete.extend({"where": shown_path(where), "reason": reason} for where, reason in report.incomplete)
        del identifier  # nunca guardado no resultado
        data = {
            **header(manifest),
            "scope": {"from": start.isoformat() if start else None, "to": end.isoformat() if end else None,
                      "entities": sorted(f"{i.lib}.{i.class_name}" for i in infos), "partitions_read": searched},
            "identifier_kind": self._label(kind),
            "searched_in": dict(sorted(columns.items())),
            "skipped": dict(sorted(skipped.items())),
            "result": "incomplete" if incomplete else ("found" if merged_hits else "not_found"),
            "found": {name: {k: v for k, v in entry.items()} for name, entry in sorted(merged_hits.items())},
            "via": dict(sorted(via.items())),
            "incomplete": incomplete,
        }
        lines: List[str] = []
        if merged_hits:
            lines.append("Titular encontrado (sem valor nem token):")
            for name, entry in sorted(merged_hits.items()):
                lines.append(f"  {name if name.startswith(entry['lib'] + '.') else entry['lib'] + '.' + name}: coluna {entry['column']}, {entry['rows']} linha(s) em "
                             f"{len(entry['partitions'])} partição(ões) [{via.get(name, '-')}]")
                lines.extend(f"      {shown_path(path)}" for path in entry["partitions"])
                if entry["producers"] or entry["consumers"]:
                    lines.append(f"      produz: {', '.join(entry['producers']) or '-'}; "
                                 f"consome: {', '.join(entry['consumers']) or '-'}")
        where = "; ".join(f"{name} ({', '.join(cols) or 'pela referência'})" for name, cols in sorted(columns.items()))
        lines.append(f"Procurado ({self._label(kind)}) em: {where or 'nenhuma entidade'}.")
        if skipped:
            lines.append("Não procurado (outro tipo de titular, ou conteúdo que a lib não lê):")
            lines.extend(f"  - {name}: {reason}" for name, reason in sorted(skipped.items()))
        if incomplete:
            lines.append("busca incompleta: o resultado NÃO pode ser lido como 'não encontrado'. Faltou:")
            lines.extend(f"  - {item['where']}: {item['reason']}" for item in incomplete)
            return CommandResult(message="\n".join(lines), data=data, exit_code=EXIT_FAILURE)
        if not merged_hits:
            total = sum(searched.values())
            lines.append(f"Titular não encontrado: {self._label(kind)} procurado em {len(searched)} entidade(s), "
                         f"{total} partição(ões) lidas.")
        return CommandResult(message="\n".join(lines), data=data)


class PrivacyCommand(CommandGroup):
    """Grupo ``privacy``: ``ropa`` e ``subject``. ``lgpd`` é o nome antigo e continua valendo."""

    name = "privacy"
    aliases = ("lgpd",)
    help = "Privacidade (LGPD, GDPR, CCPA...): registro das operações (ropa) e busca de titular (subject)"
    description = ("Privacidade, pelas leis que a empresa declara em governance/organization.py: ropa grava o registro\n"
                   "das operações de tratamento a partir do código; subject procura um titular no lake, com o\n"
                   "identificador só pelo stdin.")
    examples = (
        "daedaluspy privacy ropa",
        "daedaluspy privacy ropa --select owner:vendas --json",
        "printf '%s' \"$CPF\" | daedaluspy privacy subject --from 2026-01-01 --to 2026-12-31",
        "daedaluspy privacy subject --help",
    )
    subcommands = (RopaCommand, SubjectCommand)


# ---------------------------------------------------------------------------
# retention
# ---------------------------------------------------------------------------
class RetentionCommand(Command):
    name = "retention"
    help = "Retenção: mostra o plano por padrão; --apply apaga ou anonimiza o que venceu"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        common_scope(parser)
        parser.add_argument("--date", required=True, help="Data de referência do corte (AAAA-MM-DD)")
        parser.add_argument("--apply", action="store_true", help="Executa o plano (sem isso, nada é alterado)")
        parser.add_argument("--dry-run", dest="dry_run", action="store_true",
                            help="Só o plano, sem gravar nem o retention.json nem o run_results.json; "
                                 "com --apply, mostra o que o --apply faria e não executa (sai com 0)")
        parser.epilog = EXAMPLES_RETENTION

    def execute(self, args: Any) -> CommandResult:
        reference = parse_date(arg(args, "date"), "--date")
        dry_run = bool(arg(args, "dry_run", False))
        # --dry-run vale mais que --apply (UX-21): o plano do que o --apply faria, sem tocar em nada
        apply_asked = bool(arg(args, "apply", False))
        apply = apply_asked and not dry_run
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        infos = chosen_entities(project, args)
        without = sorted(f"{i.lib}.{i.class_name}" for i in infos
                         if i.instance.retention is None and any(getattr(c, "personal", None) is not None
                                                                for c in i.instance.columns()))
        access = LakeAccess(manifest)
        plans: List[Dict[str, Any]] = []
        texts: List[str] = []
        failure: Optional[str] = None
        with importable(*lib_folders(manifest)):
            for lib, members in sorted(_by_lib(infos).items()):
                chosen = [m.instance for m in members if m.instance.retention is not None]
                if not chosen:
                    continue
                job = RetentionJob(chosen, access.client_for, reference, lib_governance(manifest, lib))
                report = self._run(job, apply)
                if isinstance(report, tuple):
                    report, failure = report
                plans.extend(report.to_dict().get("entities", []))
                texts.append(report.format())
                if failure:
                    break
        status = "falhou" if failure else ("aplicado" if apply else "planejado")
        payload = {**header(manifest), "date_reference": reference.isoformat(), "applied": apply,
                   "status": status, "plans": plans, "without_retention": without, "dry_run": dry_run}
        if not dry_run:  # --dry-run: nem os artefatos do .daedaluspy/ mudam
            write_json(artifacts_dir(manifest.root) / "retention.json", payload)
            payload["run_results_path"] = str(self._record_run(project, args, reference, apply, plans, failure))
        lines = [text for text in texts if text]
        if not plans:
            lines.append("Nenhuma entidade do escopo declara retention.")
        if without:
            lines.append(f"Sem retention (PRIV-06), fora do plano: {', '.join(without)}")
        if not apply and plans:
            if apply_asked:
                lines.append("dry-run: isto é o que o --apply faria. Nada foi alterado nem gravado; "
                             "tire --dry-run para executar.")
            else:
                lines.append("Plano apenas: nada foi alterado. Rode de novo com --apply para executar."
                             + (" (--dry-run: nenhum artefato gravado.)" if dry_run else ""))
        if failure:
            lines.append(failure)
        return CommandResult(message="\n".join(lines), data=payload,
                             exit_code=EXIT_FAILURE if failure else EXIT_OK)

    @staticmethod
    def _record_run(project: Project, args: Any, reference: date, apply: bool, plans: List[Dict[str, Any]],
                    failure: Optional[str]) -> Path:
        """Registra a retenção no ``run_results.json`` (uma linha por entidade, só contagens) para o gov_run."""
        from daedaluspy.project.runner import FAILED, SUCCESS, NodeResult, RunSession

        session = RunSession(project, "retention", {
            "select": " ".join(arg(args, "select") or []), "exclude": " ".join(arg(args, "exclude") or []),
            "date": reference.isoformat(), "apply": apply,
        })
        for plan in plans:
            counts: Dict[str, int] = {}
            failed = False
            for item in plan.get("items", []):
                failed = failed or item.get("status") == "failed"
                if item.get("action") == "manter":
                    continue
                key = f"{item.get('action')} ({item.get('status')})"
                counts[key] = counts.get(key, 0) + int(item.get("rows") or 0)
            status = FAILED if failed or failure else SUCCESS
            summary = ", ".join(f"{k}: {v}" for k, v in sorted(counts.items())) or "nada vencido"
            session.add(NodeResult(
                str(plan.get("entity")), "entity", "retention", reference.isoformat(), status,
                EXIT_FAILURE if status == FAILED else EXIT_OK,
                message=f"{'aplicado' if apply else 'planejado'} · {summary}",
                report={"retention": {
                    "applied": apply, "cutoff": plan.get("cutoff"), "then": plan.get("then"), "rule": plan.get("rule"),
                    "legal_hold": plan.get("legal_hold"), "counts": counts,
                    "partitions": sum(1 for i in plan.get("items", []) if i.get("action") != "manter"),
                }},
            ))
        return session.write()

    @staticmethod
    def _run(job: RetentionJob, apply: bool) -> Any:
        report = job.plan()
        if not apply:
            return report
        try:
            return job.apply(report)
        except Exception as exc:
            failed = getattr(exc, "report", None)
            if failed is None:
                raise DaedalusError(f"retenção falhou antes de começar: {type(exc).__name__}. Nada foi alterado.") from None
            return failed, (
                f"Retenção não terminou ({type(exc).__name__}): as partições marcadas 'feito' foram processadas; "
                "as marcadas 'falhou' ou 'não feito' ficaram como estavam. Corrija o que o FALHOU acima diz e rode "
                "de novo (é idempotente)."
            )


def register(subparsers: Any) -> None:
    PrivacyCommand.register(subparsers)
    RetentionCommand.register(subparsers)
