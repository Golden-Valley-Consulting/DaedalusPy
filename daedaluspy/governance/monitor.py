"""
O retrato da governança que o ``daedaluspy monitor`` mostra: o código e o que os outros comandos já guardaram, juntos.

Nada aqui lê dado do lake nem usa credencial. O que o código diz (entidades, donos, colunas, linhagem, ``check``) só é
recalculado quando um arquivo do projeto muda; o resto vem dos artefatos. Sai contagem, papel e nome de coluna, nunca
valor de linha, e o texto de erro passa pela limpeza de dado pessoal.

``attention`` é a lista do que pede ação, da mais grave para a menos. Uma falha só sai dela quando uma execução da mesma
data dá certo: a execução boa do dia seguinte não a esconde.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import threading
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Tuple

from daedaluspy import __version__
from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.governance import records, retention
from daedaluspy.governance.artifacts import artifacts_dir, git_commit, read_json, run_results_dir, safe_text
from daedaluspy.governance.glossary import build_glossary
from daedaluspy.governance.indicators import INDICATORS, SCORE, TARGETS_FILE, build_indicators, load_targets
from daedaluspy.governance.project import entity_laws, organization
from daedaluspy.governance.quality import FAILED, NOT_MEASURED, NOT_TABULAR, average, build_scores, score_history
from daedaluspy.governance.ropa import build_ropa
from daedaluspy.lib_template.tools.text import plural
from daedaluspy.policies import default_registry
from daedaluspy.project.artifacts import iso, reading, utc_now
from daedaluspy.project.discovery import purge_modules
from daedaluspy.project.monitoring import pipeline_history
from daedaluspy.project.project import Project

SCHEMA_VERSION = "1"
CRITICAL, WARNING, INFO = "critical", "warning", "info"
RUNS_PER_PIPELINE = 90
REFRESH_AFTER = 60  # segundos: sem mudança em arquivo, as idades são recalculadas depois disto
# A nuvem de cada provedor da lib: é por ela que a página separa o projeto multicloud.
CLOUDS = {"azure": "Azure", "synapse_sql": "Azure", "onelake": "Microsoft Fabric", "fabric_warehouse": "Microsoft Fabric",
          "aws": "AWS", "redshift": "AWS", "glue": "AWS", "google": "Google Cloud", "bigquery": "Google Cloud", "databricks": "Databricks",
          "unity": "Databricks", "snowflake": "Snowflake", "snowflake_db": "Snowflake", "local": "Local"}
_STAGES = (("prod", "prd"), ("pre", "stag", "stg", "homolog", "hml", "hom", "qa"), ("ci", "test"), ("dev", "local"))  # a ordem dos ambientes na página
_ORDER = {CRITICAL: 0, WARNING: 1, INFO: 2}
_ENGINEERING = "engenharia de dados"
_PRIVACY = "encarregado"

# (id, o que mede, arquivo, comando, idade máxima em dias). Medição mais velha que isso não sustenta um "está tudo certo".
EVIDENCE: Tuple[Tuple[str, str, str, str, int], ...] = (
    ("freshness", "Atualização dos dados", "freshness.json", "daedaluspy freshness", 1),
    ("quality", "Qualidade", "quality.json", "daedaluspy test <Entidade> --date <data>", 7),
    ("audit_cloud", "Nuvem contra o código", "audit_cloud.json", "daedaluspy audit cloud", 7),
    ("audit_lake", "Metadados do lake", "audit_lake.json", "daedaluspy audit lake", 7),
    ("retention", "Prazos de guarda", "retention.json", "daedaluspy retention --date <data>", 31),
)


# ---------------------------------------------------------------------------
# apoio
# ---------------------------------------------------------------------------
def _moment(value: Any) -> Optional[datetime]:
    try:
        found = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return found if found.tzinfo else found.replace(tzinfo=timezone.utc)


def _hours(value: Any, now: datetime) -> Optional[float]:
    moment = _moment(value)
    return None if moment is None else round((now - moment).total_seconds() / 3600, 2)


def _measured_at(document: Any) -> Optional[str]:
    if not isinstance(document, Mapping):
        return None
    return (document.get("metadata") or {}).get("generated_at") or document.get("generated_at")


def _fingerprint(paths: Iterable[Path]) -> str:
    """Muda quando um arquivo aparece, some ou é gravado de novo."""
    found = []
    for path in paths:
        try:
            stat = path.stat()
        except OSError:  # apagado no meio da leitura: a próxima olhada pega
            continue
        found.append((path.as_posix(), stat.st_mtime_ns, stat.st_size))
    return hashlib.sha256(json.dumps(sorted(found)).encode("utf-8")).hexdigest()


def _item(severity: str, area: str, title: str, detail: Optional[str] = None, owner: Optional[str] = None,
          action: Optional[str] = None, target: Optional[Tuple[str, str]] = None, since: Optional[str] = None,
          plain: Optional[str] = None) -> Dict[str, Any]:
    return {"severity": severity, "area": area, "title": title, "plain": safe_text(plain or detail), "detail": safe_text(detail), "owner": owner,
            "action": safe_text(action), "target": None if target is None else {"kind": target[0], "id": target[1]},
            "since": since}


# ---------------------------------------------------------------------------
# execuções
# ---------------------------------------------------------------------------
def _files(run: Mapping[str, Any]) -> List[Mapping[str, Any]]:
    return [f for f in run.get("files") or [] if isinstance(f, Mapping)]


def reprocess_command(run: Mapping[str, Any]) -> str:
    """O comando que refaz a data. No arquivo a arquivo, o ``run`` já pega só o que é novo ou falhou."""
    return f"daedaluspy run {run.get('pipeline')} --date {run.get('date_reference')}"


_NO_SOURCE = re.compile(r"SourceNotFound: Fonte (\w+)")
_STEP = re.compile(r"FALHOU no step \S+ ([^:]+): (\w+)")
_RULE = re.compile(r"^(?:(\S+) )?(.+): (\d+) de (\d+) linha\(s\)$")
_RULES = {"not_null": "sem valor", "unique": "com valor repetido", "email": "com e-mail inválido", "cpf": "com CPF inválido",
          "cnpj": "com CNPJ inválido"}


def plain_error(text: Optional[str]) -> Optional[str]:
    """O erro em uma frase, para a lista. O texto inteiro continua no detalhe."""
    if not text:
        return None
    source = _NO_SOURCE.search(text)
    if source:
        return f"O dado de {source.group(1)} não estava no lake nesta data."
    step = _STEP.search(text)
    if step:
        return f"O passo {step.group(1)} parou com {step.group(2)}."
    return text.split(". ", 1)[0].rstrip(".") + "."


def plain_rule(text: str) -> str:
    """``email email: 1 de 3 linha(s)`` vira ``email: 1 de 3 linhas com e-mail inválido``."""
    found = _RULE.match(text)
    if found is None:
        return text
    column, rule, failed, total = found.groups()
    where = "chave" if column == "primary_key" else column
    return f"{where + ': ' if where else ''}{failed} de {plural(int(total), 'linha')} {_RULES.get(rule, f'fora da regra {rule}')}"


def compact_run(run: Mapping[str, Any]) -> Dict[str, Any]:
    """Uma execução só com o que a página mostra."""
    target = run.get("target")
    files = _files(run)
    failed = [f for f in files if f.get("status") == "failed"]
    ok = run.get("status") == "success"
    steps = [{"name": s.get("step"), "kind": s.get("kind"), "status": s.get("status"), "rows_in": s.get("rows_in"),
              "rows_out": s.get("rows_out"), "duration_s": s.get("duration_s"), "error": safe_text(s.get("error"))}
             for s in run.get("results") or [] if isinstance(s, Mapping)]
    why = next((f.get("error") for f in failed if f.get("error")), None) or run.get("error")
    return {
        "plain": None if ok else safe_text(plain_error(why)),
        "pipeline": run.get("pipeline"), "date": run.get("date_reference"), "ok": ok, "status": run.get("status"),
        "started_at": run.get("started_at"), "duration_s": run.get("duration_s"), "engine": run.get("engine"),
        "rows": target.get("rows") if isinstance(target, Mapping) else None,
        "files_ok": len(files) - len(failed), "files_failed": len(failed), "error": safe_text(run.get("error")),
        "file_errors": [{"file": f.get("file"), "error": safe_text(f.get("error"))} for f in failed[:20]],
        "command": None if ok else reprocess_command(run), "steps": steps, "redone": False,
    }


def _forced(run: Mapping[str, Any]) -> bool:
    """``run --file``: refaz um arquivo e não diz nada dos outros da data."""
    files = _files(run)
    return bool(files) and all(f.get("change") == "forçado" for f in files)


def open_failures(history: Iterable[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    """As datas cuja última execução completa falhou, da mais nova para a mais antiga."""
    latest: Dict[Tuple[str, str], Mapping[str, Any]] = {}
    for run in history:  # já vem da mais nova para a mais antiga
        if not _forced(run):
            latest.setdefault((str(run.get("pipeline")), str(run.get("date_reference"))), run)
    return [run for run in latest.values() if run.get("status") != "success"]


# ---------------------------------------------------------------------------
# frescor
# ---------------------------------------------------------------------------
def freshness_now(document: Optional[Mapping[str, Any]], now: datetime) -> Dict[str, Dict[str, Any]]:
    """O frescor com a idade de agora: a medição de ontem que dizia "ok" pode já ter passado do limite."""
    found = {}
    for item in (document or {}).get("entities") or []:
        status, age = item.get("status"), _hours(item.get("written_at"), now)
        warn, error = item.get("warn_after_hours"), item.get("error_after_hours")
        current = status
        if status in ("ok", "warn") and age is not None:
            current = "error" if error and age > error else "warn" if warn and age > warn else status
        found[str(item.get("entity"))] = {
            "status": current, "measured_status": status, "partition": item.get("partition"), "written_at": item.get("written_at"),
            "age_hours": age, "warn_after_hours": warn, "error_after_hours": error, "message": safe_text(item.get("message")),
        }
    return found


# ---------------------------------------------------------------------------
# o código
# ---------------------------------------------------------------------------
class CodeView:
    """O que sai do código do projeto: não muda enquanto os arquivos não mudarem."""

    def __init__(self, root: Path) -> None:
        self.project = Project.load(root)
        manifest = self.project.manifest
        with self.project.importable():
            self.findings = default_registry().with_lib_policies(manifest).run(manifest)
            self.glossary = [term.to_dict() for term in build_glossary(manifest)]
            personal = [i for i in manifest.entities if i.instance is not None
                        and any(getattr(c, "personal", None) is not None for c in i.instance.columns())]
            self.treatment = records.treatment(build_ropa(manifest, personal, []).rows) if personal else []
            self.organizations = {lib.name: organization(manifest, lib.name) for lib in manifest.libs}
            self.laws = {(i.lib, i.class_name): list(entity_laws(manifest, i)) for i in personal}
        self.artifact = self.project.artifact(self.findings)
        self.commit = git_commit(manifest.root)

    @staticmethod
    def files(root: Path) -> List[Path]:
        """Os arquivos do código, sem as pastas de build, ambiente e artefato."""
        from daedaluspy.project.discovery import _walk

        return [path for folder in _walk(root, max_depth=8) for path in folder.glob("*.py")]

    def forget(self) -> None:
        """Tira a lib e os pipelines da memória, para a próxima leitura vir do disco."""
        manifest = self.project.manifest
        for name in {lib.name for lib in manifest.libs} | {p.name for p in manifest.pipelines}:
            purge_modules(name)

    def company_laws(self) -> List[Any]:
        found = {law.code(): law for o in self.organizations.values() for law in getattr(o, "laws", ()) or ()}
        return list(found.values())


def _owner(entity: Mapping[str, Any]) -> Optional[str]:
    return (((entity.get("domain_info") or {}).get("owner")) or {}).get("role")


def _columns(entity: Mapping[str, Any]) -> List[Dict[str, Any]]:
    found = []
    for column in entity.get("columns") or []:
        personal = column.get("personal") or {}
        reference = column.get("references") or {}
        found.append({
            "name": column.get("name"), "dtype": column.get("dtype"), "nullable": column.get("nullable"),
            "description": column.get("description"), "rules": column.get("rules") or [], "term": column.get("term"),
            "personal": personal.get("category"), "purposes": personal.get("purposes") or [], "mask": personal.get("mask"),
            "references": f"{reference['entity']}.{reference.get('column')}" if reference.get("entity") else None,
        })
    return found


# ---------------------------------------------------------------------------
# privacidade
# ---------------------------------------------------------------------------
def _broken_record(path: Path, exc: Exception) -> Dict[str, Any]:
    message = exc.message if isinstance(exc, DaedalusError) else describe_exception(exc)
    return {"id": path.stem, "state": "ilegível", "error": safe_text(str(message)), "missing": [], "overdue": [], "deadlines": []}


def _incidents(root: Path, code: CodeView, now: datetime) -> List[Dict[str, Any]]:
    found = []
    for path in sorted((root / "privacy" / "incidents").glob("*.json")):
        try:
            record = records.load_record(path)
            discovered = records.parse_moment((record or {}).get("ciencia_em"))
            if record is None or discovered is None:
                raise DaedalusError(f"{path.name}: ciencia_em não é uma data.")
        except (DaedalusError, OSError) as exc:
            found.append(_broken_record(path, exc))
            continue
        involved = [(e.get("lib"), e.get("entidade")) for e in record.get("dados", [])]
        laws = {law.code(): law for key in involved for law in code.laws.get(key, ())} or {law.code(): law for law in code.company_laws()}
        deadlines = records.incident_deadlines(list(laws.values()), discovered)
        status = records.incident_status(record, deadlines, now)
        answers = record["respostas"]
        found.append({
            "id": record.get("id"), "discovered_at": discovered.isoformat(timespec="minutes"), "error": None,
            "state": "prazo vencido" if status.overdue else "completo" if status.complete else "em aberto",
            "entities": sorted({str(name) for _, name in involved}), "missing": status.missing, "overdue": status.overdue,
            "deadlines": [{**d.to_dict(), "feito": bool(answers.get(d.answer))} for d in deadlines],
        })
    return found


def _ripd(root: Path) -> List[Dict[str, Any]]:
    found = []
    for path in sorted((root / "privacy" / "ripd").glob("*.json")):
        try:
            record = records.load_record(path)
            if record is None:
                continue
            status = records.ripd_status(record)
        except (DaedalusError, OSError, KeyError) as exc:
            found.append(_broken_record(path, exc))
            continue
        found.append({"id": record.get("id"), "state": "revisar" if status.overdue else "completo" if status.complete else "incompleto",
                      "missing": status.missing, "overdue": status.overdue, "error": None,
                      "attention": record.get("pontos_de_atencao") or []})
    return found


def _erasures(root: Path) -> List[Dict[str, Any]]:
    found = []
    for path in sorted((artifacts_dir(root) / "erase").glob("*.json")):
        document = read_json(path) or {}
        results = [r for r in (document.get("libs_result") or {}).values() if isinstance(r, Mapping)]
        items = [i for r in results for i in r.get("items") or []]
        found.append({"request": document.get("request"), "status": document.get("status"), "at": _measured_at(document),
                      "ok": bool(results) and all(r.get("ok") for r in results),
                      "entities": sorted({str(i.get("entity")) for i in items}), "rows": sum(i.get("rows") or 0 for i in items)})
    return sorted(found, key=lambda e: str(e["at"]), reverse=True)


# O que a guarda já mandou tratar e ainda não foi: "manter", "retido" e "já anonimizado" não pedem nada.
_DUE = (retention.DELETE_FILE, retention.DELETE_ROWS, retention.ANONYMIZE_FILE, retention.ANONYMIZE_ROWS, retention.IMPOSSIBLE)


def _retention(document: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    plans = []
    for plan in (document or {}).get("plans") or []:
        items = plan.get("items") or []
        waiting = [i for i in items if i.get("action") in _DUE and i.get("status") not in (retention.DONE, retention.ALREADY_DONE)]
        plans.append({"entity": plan.get("entity"), "rule": plan.get("rule"), "cutoff": plan.get("cutoff"),
                      "legal_hold": safe_text(plan.get("legal_hold")), "partitions": len(waiting),
                      "rows": sum(i.get("rows") or 0 for i in waiting)})
    return {"date": (document or {}).get("date_reference"), "applied": bool((document or {}).get("applied")), "plans": plans}


# ---------------------------------------------------------------------------
# o que pede ação
# ---------------------------------------------------------------------------
class _Attention:
    """Monta a lista do que pede ação a partir do retrato."""

    def __init__(self, snapshot: Mapping[str, Any]) -> None:
        self.s = snapshot
        self.entities = {e["id"]: e for e in snapshot["entities"]}
        self.items: List[Dict[str, Any]] = []

    def add(self, *args: Any, **kwargs: Any) -> None:
        self.items.append(_item(*args, **kwargs))

    def owner(self, entity: Any) -> str:
        return (self.entities.get(str(entity)) or {}).get("owner") or "definir dono"

    def build(self) -> List[Dict[str, Any]]:
        for part in (self.runs, self.quality, self.freshness, self.privacy, self.retention, self.findings, self.owners, self.evidence):
            part()
        return sorted(self.items, key=lambda i: _ORDER[i["severity"]])  # estável: dentro da gravidade, a ordem das áreas

    def runs(self) -> None:
        owners = {p["id"]: p["owner"] for p in self.s["pipelines"]}
        for run in self.s["open_failures"]:
            files = f"{plural(run['files_failed'], 'arquivo')} com falha, {run['files_ok']} ok. " if run["files_failed"] else ""
            why = next((f["error"] for f in run["file_errors"] if f["error"]), None) if run["files_failed"] else run["error"]
            self.add(CRITICAL, "Execuções", f"{run['pipeline']} falhou para {_day(run['date'])}", files + (why or ""),
                     owners.get(run["pipeline"]) or _ENGINEERING, run["command"], ("pipeline", str(run["pipeline"])), run["started_at"],
                     plain=run["plain"])

    def quality(self) -> None:
        unmeasured: List[str] = []
        without_rules: List[str] = []
        for entity in self.s["entities"]:
            quality = entity["quality"]
            if not entity["measurable"]:
                continue
            if quality is None or quality["status"] == NOT_MEASURED:
                read = quality is not None and quality["measured_at"]  # lida, mas sem regra que desse nota
                (without_rules if read else unmeasured).append(entity["id"])
            elif quality["status"] == FAILED:
                self.add(CRITICAL, "Qualidade", f"{entity['id']} reprovada no contrato", "; ".join(quality["failing"][:3]),
                         self.owner(entity["id"]), "corrigir na origem ou rever a regra", ("entity", entity["id"]), quality["measured_at"])
            elif quality["failing"]:
                self.add(WARNING, "Qualidade", f"{entity['id']} com aviso de qualidade", "; ".join(quality["failing"][:3]),
                         self.owner(entity["id"]), "conferir a regra com o dono", ("entity", entity["id"]), quality["measured_at"])
        if unmeasured:
            self.add(WARNING, "Qualidade", f"{plural(len(unmeasured), 'entidade')} sem medição de qualidade", _some(unmeasured),
                     _ENGINEERING, f"daedaluspy test {unmeasured[0]} --date <data>")
        if without_rules:
            self.add(WARNING, "Qualidade", f"{plural(len(without_rules), 'entidade')} sem regra de qualidade", _some(without_rules),
                     _ENGINEERING, "declarar regras nas colunas da entidade: nullable=False, Rule.unique, Rule.accepted")

    def freshness(self) -> None:
        for entity in self.s["entities"]:
            fresh = entity["freshness"]
            if not fresh or fresh["status"] not in ("warn", "error"):
                continue
            aged = fresh["measured_status"] != fresh["status"]  # venceu depois da medição: pode haver partição mais nova
            late = fresh["status"] == "error" and not aged
            detail = "passou do limite desde a última medição" if aged else fresh["message"] or (
                f"última partição: {_day(fresh['partition'])}" if fresh["partition"] else "nenhuma partição encontrada")
            self.add(CRITICAL if late else WARNING, "Atualização", f"{entity['id']} {'pode estar atrasada' if aged else 'atrasada'}", detail,
                     self.owner(entity["id"]), "daedaluspy freshness" if aged else self._producer(entity), ("entity", entity["id"]),
                     fresh["written_at"])

    @staticmethod
    def _producer(entity: Mapping[str, Any]) -> str:
        producers = entity["produced_by"]
        return f"daedaluspy run {producers[0]} --date <data>" if producers else "conferir a carga da origem"

    def privacy(self) -> None:
        for incident in self.s["privacy"]["incidents"]:
            state = incident["state"]
            if state == "ilegível":
                self.add(CRITICAL, "Privacidade", f"Registro do incidente {incident['id']} não pôde ser lido", incident["error"], _PRIVACY,
                         "corrigir o JSON")
            elif state == "prazo vencido":
                self.add(CRITICAL, "Privacidade", f"Incidente {incident['id']} com prazo vencido", "; ".join(incident["overdue"]), _PRIVACY,
                         "comunicar já e registrar o motivo da demora", since=incident["discovered_at"],
                         plain=f"{plural(len(incident['overdue']), 'comunicação', 'comunicações')} fora do prazo legal.")
            elif state == "em aberto":
                self.add(WARNING, "Privacidade", f"Incidente {incident['id']} em aberto",
                         f"{plural(len(incident['missing']), 'resposta')} por preencher", _PRIVACY,
                         f"daedaluspy privacy incident --id {incident['id']}", since=incident["discovered_at"])
        for report in self.s["privacy"]["ripd"]:
            if report["state"] != "completo":
                detail = report["error"] or ("o tratamento mudou no código desde a aprovação" if report["overdue"] else
                                             f"{plural(len(report['missing']), 'resposta')} por preencher")
                self.add(WARNING, "Privacidade", f"Relatório de impacto {report['id']} {report['state']}", detail, _PRIVACY,
                         "daedaluspy privacy ripd")
        for erase in self.s["privacy"]["erasures"]:
            if not erase["ok"]:
                self.add(CRITICAL, "Privacidade", f"Eliminação {erase['request']} não terminou", str(erase["status"] or ""), _PRIVACY,
                         "rodar de novo o daedaluspy privacy erase com o mesmo protocolo", since=erase["at"])

    def retention(self) -> None:
        plan_of = self.s["retention"]
        if plan_of["date"] is None or plan_of["date"] > self.s["meta"]["generated_at"][:10]:
            return  # plano de uma data futura é simulação
        for plan in plan_of["plans"]:
            if plan["partitions"] and not plan["legal_hold"]:
                state = "tem dado com a guarda vencida" if plan["rows"] else "tem dado com a guarda por conferir"
                self.add(WARNING, "Guarda", f"{plan['entity']} {state}",
                         f"{plural(plan['rows'], 'linha')} em {plural(plan['partitions'], 'partição', 'partições')}. {plan['rule']}",
                         self.owner(plan["entity"]), f"daedaluspy retention --date {plan_of['date']} --select {plan['entity']}",
                         ("entity", str(plan["entity"])))

    def findings(self) -> None:
        grouped: Dict[Tuple[str, str, str], List[Mapping[str, Any]]] = {}
        for finding in self.s["findings"]:
            severity = CRITICAL if finding["severity"] == "error" else WARNING
            grouped.setdefault((severity, finding["source"], finding["code"]), []).append(finding)
        for (severity, source, code), items in grouped.items():
            first = items[0]
            where = first["entity"] or first["pipeline"]
            title = f"{code} em {where}" if len(items) == 1 and where else f"{code} em {plural(len(items), 'ponto')}"
            kind = "entity" if first["entity"] in self.entities else None
            self.add(severity, source, title, first["message"], self.owner(first["entity"]) if kind else _ENGINEERING, first["fix"],
                     ("entity", first["entity"]) if kind and len(items) == 1 else None)

    def owners(self) -> None:
        orphans = [e["id"] for e in self.s["entities"] if not e["owner"]]
        if orphans:
            self.add(WARNING, "Responsáveis", f"{plural(len(orphans), 'entidade')} sem dono", _some(orphans), "comitê de governança",
                     "escolher o domínio em governance/domains.py")

    def evidence(self) -> None:
        for proof in self.s["evidence"]:
            if proof["state"] == "ausente":
                self.add(INFO, "Medições", f"{proof['title']}: nunca medido aqui", None, _ENGINEERING, proof["command"])
            elif proof["state"] == "velha":
                self.add(WARNING, "Medições", f"{proof['title']}: medição antiga",
                         f"a última tem mais de {plural(proof['max_age_days'], 'dia')}", _ENGINEERING, proof["command"], since=proof["at"])


def _day(value: Any) -> str:
    try:
        return datetime.strptime(str(value)[:10], "%Y-%m-%d").strftime("%d/%m/%Y")
    except ValueError:
        return str(value)


def _some(names: List[str], limit: int = 5) -> str:
    return ", ".join(names[:limit]) + (f" e mais {len(names) - limit}" if len(names) > limit else "")


# ---------------------------------------------------------------------------
# o retrato
# ---------------------------------------------------------------------------
def _finding(source: str, finding: Mapping[str, Any]) -> Dict[str, Any]:
    return {"source": source, "severity": "error" if finding.get("severity") == "error" else "warn", "code": str(finding.get("code")),
            "message": safe_text(finding.get("message")), "fix": safe_text(finding.get("fix")), "entity": finding.get("entity"),
            "pipeline": finding.get("pipeline"), "column": finding.get("column"), "file": finding.get("file"), "line": finding.get("line")}


def _evidence(root: Path, now: datetime) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    found, documents = [], {}
    for key, title, name, command, limit in EVIDENCE:
        folder = run_results_dir(root) if key == "quality" else artifacts_dir(root)
        document = documents[key] = read_json(folder / name)
        at = _measured_at(document)
        if key == "audit_lake" and document is None and documents.get("audit_cloud") is not None:
            continue  # a auditoria da nuvem já faz tudo o que a do lake faz
        age = _hours(at, now)
        state = "ausente" if document is None else "velha" if age is None or age > limit * 24 else "em dia"
        found.append({"id": key, "title": title, "command": command, "at": at, "age_hours": age, "max_age_days": limit, "state": state})
    return found, documents


def _targets(root: Path) -> Tuple[Dict[str, Tuple[float, float]], Optional[str]]:
    """As metas do projeto; arquivo quebrado deixa as de fábrica e diz o erro na página."""
    try:
        return load_targets(root), None
    except DaedalusError as exc:
        return {i.id: (i.target, i.tolerance) for i in (*INDICATORS, SCORE)}, exc.message


def cloud_of(entity: Mapping[str, Any]) -> str:
    return CLOUDS.get(str((entity.get("storage") or {}).get("provider")), "Outro banco")


def build_snapshot(code: CodeView, now: Optional[datetime] = None, given: Optional[Path] = None, environment: str = "local") -> Dict[str, Any]:
    """O retrato inteiro de um ambiente, pronto para virar JSON. ``given`` é o nome pelo qual a pasta do projeto foi aberta."""
    now = now or utc_now()
    manifest = code.project.manifest
    root = Path(manifest.root)
    evidence, documents = _evidence(root, now)
    fresh = freshness_now(documents["freshness"], now)
    scores, warnings = build_scores(manifest)
    rated = {s.entity: s for s in scores}
    trend = score_history(manifest)
    history = pipeline_history(root)
    verdicts = {(e.get("lib"), e.get("entity")): e.get("status") for e in (documents["audit_cloud"] or {}).get("entities") or []}
    treated = {(t["lib"], t["entidade"]): t for t in code.treatment}

    published = read_json(artifacts_dir(root) / "environment.json") or {}
    storages = published.get("storages") or {}  # a nuvem é a do ambiente que mediu, e não a deste computador

    entities = []
    for key, entity in code.artifact["entities"].items():
        if entity.get("external"):
            continue
        entity = {**entity, "storage": storages.get(key) or entity.get("storage")}
        name, domain = str(entity.get("name")), entity.get("domain_info") or {}
        treatment = treated.get((entity.get("lib"), name))
        entities.append({
            "id": key, "name": name, "lib": entity.get("lib"), "tier": entity.get("tier"), "description": entity.get("description"),
            "domain": domain.get("name"), "owner": _owner(entity), "owner_contact": (domain.get("owner") or {}).get("contact"),
            "steward": (domain.get("steward") or {}).get("role"), "steward_contact": (domain.get("steward") or {}).get("contact"),
            "format": entity.get("format"), "measurable": entity.get("format") not in NOT_TABULAR, "layout": entity.get("layout"), "storage": entity.get("storage"), "file": entity.get("file"), "home": cloud_of(entity),
            "classification": entity.get("classification"), "primary_key": entity.get("primary_key") or [], "columns": _columns(entity),
            "personal": sum(1 for c in entity.get("columns") or [] if c.get("personal")), "error": safe_text(entity.get("error")),
            "produced_by": entity.get("produced_by") or [], "consumed_by": entity.get("consumed_by") or [],
            "quality": None if key not in rated else {**rated[key].to_dict(), "failing": [plain_rule(f) for f in rated[key].failing]}, "quality_history": trend.get(key, []),
            "freshness": fresh.get(key), "cloud": verdicts.get((entity.get("lib"), name)),
            "retention": None if treatment is None else treatment["retencao"], "treatment": treatment,
        })

    nodes = {n["id"]: n for n in code.artifact["nodes"]}
    kept: Dict[str, List[Dict[str, Any]]] = {}
    for run in history:
        runs = kept.setdefault(str(run.get("pipeline")), [])
        if len(runs) < RUNS_PER_PIPELINE:
            runs.append(compact_run(run))
    failures = [compact_run(run) for run in open_failures(history)]
    pending = {(run["pipeline"], run["date"]) for run in failures}
    for runs in kept.values():
        for run in runs:
            run["redone"] = not run["ok"] and (run["pipeline"], run["date"]) not in pending
    broken = Counter(str(run["pipeline"]) for run in failures)
    homes = {e["id"]: e["home"] for e in entities}
    pipelines = []
    for name in sorted(set(code.artifact["pipelines"]) | set(kept)):
        info, node = code.artifact["pipelines"].get(name) or {}, nodes.get(name) or {}
        pipelines.append({
            "id": name, "description": info.get("description"), "domain": node.get("domain"), "owner": node.get("owner"),
            "tags": info.get("tags") or [], "engine": info.get("engine"), "target": info.get("target"), "home": homes.get(str(info.get("target"))), "in_code": bool(info),
            "sources": [str(s.get("node")) for s in (info.get("sources") or {}).values()],
            "steps": [{"n": s.get("n"), "name": s.get("name"), "description": s.get("description")} for s in info.get("steps") or []],
            "open_failures": broken[name], "runs": kept.get(name, []),
        })

    findings = [_finding("Código", f) for f in code.artifact.get("findings") or []]
    for source, key in (("Nuvem", "audit_cloud"), ("Lake", "audit_lake")):
        findings += [_finding(source, f) for f in (documents[key] or {}).get("findings") or []]
    targets, targets_error = _targets(root)
    snapshot: Dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "meta": {
            "project": root.name, "organization": next((o.name for o in code.organizations.values() if o is not None), None),
            "generated_at": iso(now), "daedaluspy_version": __version__, "git_commit": code.commit, "live": False, "code_error": None,
            "libs": [{"name": lib["name"], "version": lib.get("template_version")} for lib in code.artifact["project"]["libs"]],
            "laws": [law.code() for law in code.company_laws()], "warnings": warnings,
            "environment": environment, "published_at": published.get("published_at"), "published_commit": published.get("git_commit"),
            "targets_error": targets_error,
        },
        "entities": entities, "pipelines": pipelines, "open_failures": failures,
        "nodes": [{"id": n["id"], "type": n["type"], "tier": n.get("tier"), "domain": n.get("domain"), "pii": bool(n.get("pii"))}
                  for n in code.artifact["nodes"]],
        "edges": [{"source": e["source"], "target": e["target"]} for e in code.artifact["edges"]],
        "privacy": {"incidents": _incidents(root, code, now), "ripd": _ripd(root), "erasures": _erasures(root)},
        "retention": _retention(documents["retention"]), "findings": findings, "evidence": evidence, "glossary": code.glossary,
        "indicators": build_indicators(entities, pipelines, targets),
    }
    snapshot = dict(_portable(snapshot, root, given))
    snapshot["attention"] = _Attention(snapshot).build()
    snapshot["domains"] = _domains(snapshot)
    snapshot["summary"] = _summary(snapshot, scores)
    return snapshot


def _names(folder: Path) -> List[str]:
    """Os nomes da mesma pasta: o real, o do atalho por onde o usuário entrou e, no macOS, /var além de /private/var."""
    found = {folder, folder.resolve()}
    found |= {Path(p.as_posix()[len("/private"):]) for p in found if p.as_posix().startswith("/private/")}
    here = os.environ.get("PWD")
    try:
        if here and os.path.samefile(here, folder):
            found.add(Path(here))
    except OSError:  # PWD de outro shell: não é uma pasta daqui
        pass
    return sorted({text for p in found for text in (p.as_posix(), str(p))}, key=len, reverse=True)  # /private/var antes de /var


def _portable(value: Any, root: Path, given: Optional[Path] = None) -> Any:
    """Sem o caminho da máquina: a página pode ir para outra pessoa, e a pasta do usuário não é assunto dela."""
    return _shorten(value, [(text, short) for folder, short in ((given or root, "."), (root, "."), (Path.home(), "~")) for text in _names(folder)])


def _shorten(value: Any, names: List[Tuple[str, str]]) -> Any:
    if isinstance(value, str):
        for text, short in names:
            value = value.replace(text, short)
        return value
    if isinstance(value, dict):
        return {key: _shorten(item, names) for key, item in value.items()}
    return [_shorten(item, names) for item in value] if isinstance(value, (list, tuple)) else value


def _without_age(value: Any) -> Any:
    """O retrato sem o que muda sozinho com o relógio."""
    if isinstance(value, dict):
        return {key: _without_age(item) for key, item in value.items() if key not in ("age_hours", "generated_at")}
    return [_without_age(item) for item in value] if isinstance(value, list) else value


def _domains(snapshot: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """A situação de cada domínio, com o pior primeiro."""
    found = []
    for name in sorted({e["domain"] for e in snapshot["entities"]}, key=lambda n: (n is None, n or "")):
        mine = [e for e in snapshot["entities"] if e["domain"] == name]
        ids = {e["id"] for e in mine}
        values = [e["quality"]["score"] for e in mine if e["quality"] and e["quality"]["score"] is not None]
        found.append({
            "domain": name, "owner": next((e["owner"] for e in mine if e["owner"]), None), "entities": len(mine),
            "personal": sum(bool(e["personal"]) for e in mine), "score": round(sum(values) / len(values), 1) if values else None,
            "failed_quality": sum(bool(e["quality"]) and e["quality"]["status"] == FAILED for e in mine),
            "late": sum(bool(e["freshness"]) and e["freshness"]["status"] in ("warn", "error") for e in mine),
            "open_failures": sum(p["open_failures"] for p in snapshot["pipelines"] if p["domain"] == name),
            "findings": sum(f["severity"] == "error" and f["entity"] in ids for f in snapshot["findings"]),
        })
    return sorted(found, key=lambda d: -(d["failed_quality"] + d["late"] + d["open_failures"] + d["findings"]))


def _summary(snapshot: Mapping[str, Any], scores: List[Any]) -> Dict[str, Any]:
    severities = Counter(item["severity"] for item in snapshot["attention"])
    fresh = Counter((e["freshness"] or {}).get("status") for e in snapshot["entities"])
    return {
        "critical": severities[CRITICAL], "warning": severities[WARNING], "info": severities[INFO], "score": average(scores),
        "measured": sum(s.status != NOT_MEASURED for s in scores), "failed_quality": sum(s.status == FAILED for s in scores),
        "entities": len(snapshot["entities"]), "pipelines": len(snapshot["pipelines"]),
        "personal_entities": sum(bool(e["personal"]) for e in snapshot["entities"]),
        "pipelines_failing": sum(bool(p["open_failures"]) for p in snapshot["pipelines"]),
        "fresh_ok": fresh["ok"], "fresh_late": fresh["warn"] + fresh["error"],
        "cloud_ok": sum(e["cloud"] == "conforme" for e in snapshot["entities"]),
        "cloud_bad": sum(e["cloud"] == "não conforme" for e in snapshot["entities"]),
    }


class Monitor:
    """O retrato sempre atual de um projeto. Pode ser chamado por várias conexões ao mesmo tempo."""

    def __init__(self, root: Path, live: bool = False, clock: Callable[[], datetime] = utc_now,
                 environment: str = "local") -> None:
        self.given = Path(root).absolute()
        self.root = self.given.resolve()
        self.live = live
        self.clock = clock
        self._lock = threading.Lock()
        self._code_mark = _fingerprint(CodeView.files(self.root))
        self._code = CodeView(self.root)
        self._code_error: Optional[str] = None
        self.environments: Dict[str, Optional[Path]] = {environment: None}  # None: os artefatos deste computador
        self._built: Dict[str, Tuple[str, datetime, str, Dict[str, Any]]] = {}  # ambiente → marca, quando, versão, retrato

    def _data_files(self) -> List[Path]:
        """O que alimenta o retrato do ambiente em leitura."""
        folders = {artifacts_dir(self.root), run_results_dir(self.root)}
        found = [p for folder in folders for pattern in ("*.json", "erase/*.json", "pipelines/*/*.json", "pipelines/*/history/*.json")
                 for p in folder.glob(pattern)]
        return found + [p for kind in ("incidents", "ripd") for p in (self.root / "privacy" / kind).glob("*.json")]

    def _reload(self) -> None:
        """Lê o código de novo se ele mudou. Código quebrado mantém o último retrato bom e diz o erro."""
        mark = _fingerprint(CodeView.files(self.root))
        if mark == self._code_mark:
            return
        self._code_mark = mark
        self._code.forget()
        try:
            self._code = CodeView(self.root)
            self._code_error = None
        except Exception as exc:  # noqa: BLE001  (qualquer erro do código do usuário: a página segue de pé)
            self._code_error = _portable(safe_text(describe_exception(exc)), self.root, self.given)
        self._built.clear()

    def _of(self, name: str, folder: Optional[Path]) -> Tuple[str, Dict[str, Any]]:
        with reading(folder):
            now, mark = self.clock(), _fingerprint([*self._data_files(), self.root / TARGETS_FILE])
            known = self._built.get(name)
            if known is not None and known[0] == mark and (now - known[1]).total_seconds() < REFRESH_AFTER:
                return known[2], known[3]
            snapshot = build_snapshot(self._code, now, self.given, name)
        waiting = folder is not None and not (Path(folder) / "environment.json").is_file()  # o lugar ainda não respondeu: nada a dizer
        snapshot["meta"].update(live=self.live, code_error=self._code_error, waiting=waiting)
        stable = json.dumps(_without_age(snapshot), sort_keys=True, default=str)
        version = hashlib.sha256(stable.encode("utf-8")).hexdigest()[:16]
        self._built[name] = (mark, now, version, snapshot)
        return version, snapshot

    def page(self) -> Tuple[str, Dict[str, Dict[str, Any]]]:
        """``(versão, {ambiente: retrato})``, com a produção primeiro. A versão só muda quando algo além do horário muda."""
        with self._lock:
            self._reload()
            names = sorted(self.environments, key=lambda n: (next((i for i, start in enumerate(_STAGES) if n.startswith(start)), len(_STAGES)), n))
            built = {name: self._of(name, self.environments[name]) for name in names}
            version = "-".join(f"{name}.{built[name][0]}" for name in names)
            return hashlib.sha256(version.encode("utf-8")).hexdigest()[:16], {name: built[name][1] for name in names}

    def snapshot(self) -> Tuple[str, Dict[str, Any]]:
        """A versão e o retrato do primeiro ambiente."""
        version, found = self.page()
        return version, next(iter(found.values()))

    def show(self, folders: Mapping[str, Path]) -> None:
        """Troca os ambientes da página pelos que o ``--from`` trouxe."""
        with self._lock:
            self.environments = dict(folders)
            self._built = {name: built for name, built in self._built.items() if name in folders}


__all__ = ["CRITICAL", "INFO", "WARNING", "CodeView", "Monitor", "build_snapshot", "compact_run", "freshness_now", "open_failures"]
