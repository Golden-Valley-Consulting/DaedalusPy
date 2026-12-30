"""
A nota de qualidade de cada entidade, de 0 a 100, a partir das regras que já rodaram (``run``, ``build`` e ``test``).

A conta é simples de propósito, para o comitê conseguir refazer:

1. Cada regra vale a parte das linhas que passaram: 100 linhas com 5 falhas valem 95.
2. A nota de uma dimensão é a média das regras dela.
3. A nota da entidade é a média das dimensões que têm regra. Dimensão sem regra não entra na conta e aparece como lacuna.

A nota não substitui o contrato: regra ``error`` que falha reprova a entidade, com qualquer nota. Só contagens saem daqui.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from daedaluspy.governance.artifacts import artifacts_dir, lib_runs, read_json, run_results_dir
from daedaluspy.governance.project import project_graph

COMPLETENESS, UNIQUENESS, VALIDITY, CONSISTENCY, TIMELINESS = "completude", "unicidade", "validade", "consistência", "atualidade"
DIMENSIONS = (COMPLETENESS, UNIQUENESS, VALIDITY, CONSISTENCY, TIMELINESS)
PASSED, FAILED, NOT_MEASURED = "aprovada", "reprovada", "sem medição"
_BY_RULE = {
    "not_null": COMPLETENESS, "primary_key not_null": COMPLETENESS, "coluna ausente": COMPLETENESS, "min_rows": COMPLETENESS,
    "unique": UNIQUENESS, "primary_key unique": UNIQUENESS,
    **{name: VALIDITY for name in ("ge", "le", "between", "accepted", "regex", "email", "cpf", "identifier", "tipo", "cabeçalho",
                                   "coluna a mais")},
}
NOT_TABULAR = frozenset({"json", "xml", "pdf", "zip"})  # sem coluna, não há regra para medir
_FRESHNESS = {"ok": 100.0, "warn": 50.0, "error": 0.0}


def dimension_of(rule: str) -> str:
    """A dimensão de uma regra. ``@check`` da entidade olha a linha inteira: é consistência."""
    text = str(rule)
    return _BY_RULE.get(text) or _BY_RULE.get(text.split("(", 1)[0]) or CONSISTENCY


@dataclass
class EntityScore:
    """A nota de uma entidade e de onde ela veio."""

    lib: str
    entity: str
    tier: str
    domain: Optional[str]
    status: str = NOT_MEASURED
    score: Optional[float] = None
    dimensions: Dict[str, Optional[float]] = field(default_factory=lambda: dict.fromkeys(DIMENSIONS))
    rules: Dict[str, int] = field(default_factory=lambda: dict.fromkeys(DIMENSIONS, 0))
    failing: List[str] = field(default_factory=list)  # regras que falharam, com a contagem
    date_reference: Optional[str] = None
    measured_at: Optional[str] = None
    rows: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {"lib": self.lib, "entity": self.entity, "tier": self.tier, "domain": self.domain, "status": self.status,
                "score": self.score, "dimensions": self.dimensions, "rules": self.rules, "failing": self.failing,
                "date_reference": self.date_reference, "measured_at": self.measured_at, "rows": self.rows}


def _reports(root: Path) -> List[Tuple[str, str, Optional[str], Optional[str], Dict[str, Any]]]:
    """``(quando, data, nó do teste, pipeline, ValidationReport)`` de tudo o que os artefatos guardam."""
    folder = run_results_dir(root)
    document = read_json(folder / "run_results.json")
    found: List[Tuple[str, str, Optional[str], Optional[str], Dict[str, Any]]] = []
    if isinstance(document, dict):
        when = str((document.get("metadata") or {}).get("generated_at") or "")
        for item in document.get("results") or []:
            if isinstance(item, dict) and item.get("phase") == "test" and isinstance(item.get("report"), dict):
                found.append((when, str(item.get("date_reference") or ""), item.get("node"), None, item["report"]))
    for node, item in ((read_json(folder / "quality.json") or {}).get("entities") or {}).items():
        found.append((str(item.get("measured_at") or ""), str(item.get("date_reference") or ""), node, None, item.get("report") or {}))
    pipelines = folder / "pipelines"
    files = [*pipelines.glob("*/run_results.json"), *pipelines.glob("*/history/*.json")] if pipelines.is_dir() else []
    for run in [r for source in (document, *(read_json(f) for f in files)) for r in lib_runs(source)]:
        for report in run.get("validation") or []:
            found.append((str(run.get("started_at") or ""), str(run.get("date_reference") or ""), None, run.get("pipeline"), report))
    return found


def _node(graph: Any, node: Optional[str], pipeline: Optional[str], name: str) -> Optional[str]:
    """O nó da entidade. Nome repetido em outra camada só vale quando dá para saber de quem é."""
    if node in graph.entities:
        return node
    same = [key for key, info in graph.entities.items() if info.class_name == name]
    target = graph.target_of(pipeline) if pipeline in graph.nodes else None
    if target in same:
        return str(target)
    return same[0] if len(same) == 1 else None


def _apply(score: EntityScore, report: Dict[str, Any], freshness: Optional[str]) -> None:
    parts: Dict[str, List[float]] = {name: [] for name in DIMENSIONS}
    blocked = False
    for result in report.get("results") or []:
        total, failed = result.get("total_rows") or 0, result.get("failed_rows") or 0
        if result.get("skipped") or (not total and not failed):
            continue
        parts[dimension_of(result.get("rule") or "")].append(100.0 * (1 - min(failed, total) / total) if total else 0.0)
        if failed:
            blocked = blocked or result.get("severity") == "error"
            column = f"{result['column']} " if result.get("column") else ""
            score.failing.append(f"{column}{result.get('rule')}: {failed} de {total} linha(s)")
    if freshness in _FRESHNESS:
        parts[TIMELINESS].append(_FRESHNESS[str(freshness)])
        if freshness != "ok":
            score.failing.append(f"frescor: {freshness}")
            blocked = blocked or freshness == "error"
    score.rules = {name: len(values) for name, values in parts.items()}
    score.dimensions = {name: round(sum(values) / len(values), 1) if values else None for name, values in parts.items()}
    measured = [value for value in score.dimensions.values() if value is not None]
    # o frescor sozinho não aprova: sem nenhuma regra do contrato medida, a entidade está sem medição
    if blocked or any(parts[name] for name in DIMENSIONS if name != TIMELINESS):
        score.score = round(sum(measured) / len(measured), 1)
        score.status = FAILED if blocked else PASSED


def build_scores(manifest: Any, scope: Optional[Any] = None) -> Tuple[List[EntityScore], List[str]]:
    """A nota de cada entidade pela medição mais recente dela, e os avisos."""
    graph = project_graph(manifest)
    latest: Dict[str, Tuple[str, str, Dict[str, Any]]] = {}
    ambiguous = set()
    for when, day, node, pipeline, report in _reports(manifest.root):
        key = _node(graph, node, pipeline, str(report.get("entity") or ""))
        if key is None:
            ambiguous.add(str(report.get("entity")))
        elif key not in latest or (when, day) > latest[key][:2]:
            latest[key] = (when, day, report)
    fresh = read_json(artifacts_dir(manifest.root) / "freshness.json") or {}
    ages = {str(item.get("entity")): str(item.get("status")) for item in fresh.get("entities", [])}
    scores = []
    for key, info in sorted(graph.entities.items(), key=lambda pair: (pair[1].lib, pair[0])):
        if info.instance is None or (scope is not None and key not in scope):
            continue
        score = EntityScore(info.lib, key, info.instance.tier, getattr(info.instance.domain, "name", None))
        when, day, report = latest.get(key, ("", "", {}))
        score.date_reference, score.measured_at, score.rows = day or None, when or None, report.get("rows")
        _apply(score, report, ages.get(key))
        scores.append(score)
    known = {info.class_name for info in graph.entities.values()}
    warnings = [f"{name}: há mais de uma entidade com este nome e a medição não diz qual; rode daedaluspy test {name}"
                for name in sorted(ambiguous & known)]
    return scores, warnings


def score_history(manifest: Any) -> Dict[str, List[Dict[str, Any]]]:
    """A nota de cada entidade por data, só pelas regras do contrato (sem o frescor, que é de agora). Da mais antiga para a mais nova."""
    graph = project_graph(manifest)
    latest: Dict[Tuple[str, str], Tuple[str, Dict[str, Any]]] = {}
    for when, day, node, pipeline, report in _reports(manifest.root):
        key = _node(graph, node, pipeline, str(report.get("entity") or ""))
        if key is not None and day and when >= latest.get((key, day), ("", {}))[0]:
            latest[key, day] = (when, report)
    found: Dict[str, List[Dict[str, Any]]] = {}
    for (key, day), (_, report) in sorted(latest.items()):
        score = EntityScore("", key, "", None)
        _apply(score, report, None)
        if score.score is not None:
            found.setdefault(key, []).append({"date": day, "score": score.score, "rows": report.get("rows"), "status": score.status})
    return found


def score_rows(scores: Any) -> List[Dict[str, Any]]:
    """Linhas de ``gov_quality_score``: uma por dimensão, e a ``nota`` da entidade."""
    rows = []
    for score in scores:
        base = {"lib": score.lib, "entity": score.entity, "tier": score.tier, "domain": score.domain, "status": score.status,
                "date_reference": score.date_reference, "measured_at": score.measured_at}
        rows.append({**base, "dimension": "nota", "score": score.score, "rules": sum(score.rules.values())})
        rows.extend({**base, "dimension": name, "score": score.dimensions[name], "rules": score.rules[name]} for name in DIMENSIONS)
    return rows


def average(scores: Any) -> Optional[float]:
    """A média das notas que existem."""
    values = [s.score for s in scores if s.score is not None]
    return round(sum(values) / len(values), 1) if values else None


__all__ = ["DIMENSIONS", "EntityScore", "FAILED", "NOT_MEASURED", "PASSED", "average", "build_scores", "dimension_of", "score_history",
           "score_rows"]
