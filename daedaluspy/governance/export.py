"""
Exportação da governança para o painel (``daedaluspy governance export``).

Nove tabelas Parquet, planas e com tipos simples (string, int64, double, bool,
timestamp), para o Power BI e o Fabric lerem direto:

| Tabela | Grão | Fonte |
|---|---|---|
| ``gov_entity`` | entidade | código (manifest) |
| ``gov_column`` | coluna | código |
| ``gov_lineage`` | aresta fonte → pipeline → alvo | código |
| ``gov_policy_finding`` | achado do check | políticas (GOV, PRIV, GLO, DPY e as da empresa) |
| ``gov_run`` | etapa de execução e retenção | ``run_results.json`` (do CLI e de cada pipeline) |
| ``gov_quality`` | regra de qualidade por execução | ``validation`` e ``report`` do ``run_results.json`` |
| ``gov_quality_score`` | nota por entidade e dimensão | a medição mais recente de cada entidade |
| ``gov_drift`` | divergência entre código e lake | ``.daedaluspy/audit_lake.json`` |
| ``gov_glossary`` | termo do glossário | ``term`` e ``definition`` das colunas |

Cada exportação é um snapshot: ``<destino>/<tabela>/snapshot_date=AAAA-MM-DD/<tabela>.parquet``.
Reexportar no mesmo dia sobrescreve o snapshot, sem duplicar. Sem valor pessoal e sem
nome de pessoa: só papel e caixa de grupo; textos livres passam pela limpeza de segredo e PII.
"""
from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set

from daedaluspy.governance.artifacts import artifacts_dir, lib_runs, read_json, run_results_dir, safe_text
from daedaluspy.governance.glossary import glossary_records
from daedaluspy.governance.project import entities, lineage
from daedaluspy.governance.quality import build_scores, score_rows
from daedaluspy.governance.roles import role_pair
from daedaluspy.lib_template.tools.logger.redact import REDACTED, shown_path

SCHEMA_VERSION = "1"

# tabela → [(coluna, tipo)] com tipos simples. A ordem é o contrato da tabela.
STRING, INT, FLOAT, BOOL, TIMESTAMP = "string", "int64", "double", "bool", "timestamp"
_COMMON = [("schema_version", STRING), ("snapshot_date", STRING), ("exported_at", TIMESTAMP)]
TABLES: Dict[str, List[tuple]] = {
    "gov_entity": _COMMON + [
        ("lib", STRING), ("entity", STRING), ("module", STRING), ("tier", STRING), ("description", STRING),
        ("domain", STRING), ("owner_role", STRING), ("owner_contact", STRING), ("steward_role", STRING),
        ("steward_contact", STRING), ("classification", STRING), ("certified", BOOL), ("certified_by_role", STRING),
        ("version", INT), ("provider", STRING), ("container", STRING), ("layout", STRING),
        ("has_personal", BOOL), ("personal_columns", INT), ("subjects", STRING), ("retention", STRING),
        ("legal_hold", STRING), ("freshness_warn_hours", FLOAT), ("freshness_error_hours", FLOAT),
    ],
    "gov_column": _COMMON + [
        ("lib", STRING), ("entity", STRING), ("column", STRING), ("position", INT), ("dtype", STRING),
        ("nullable", BOOL), ("description", STRING), ("term", STRING), ("definition", STRING), ("personal", BOOL), ("category", STRING),
        ("sensitive", BOOL), ("mask", STRING), ("purposes", STRING), ("legal_bases", STRING),
        ("references_entity", STRING), ("references_column", STRING), ("primary_key", BOOL),
    ],
    "gov_lineage": _COMMON + [
        ("pipeline", STRING), ("kind", STRING), ("source_name", STRING), ("source", STRING), ("target", STRING),
    ],
    "gov_policy_finding": _COMMON + [
        ("finding_key", STRING), ("code", STRING), ("severity", STRING), ("lib", STRING), ("entity", STRING),
        ("column", STRING), ("pipeline", STRING), ("step", STRING), ("message", STRING), ("fix", STRING),
        ("file", STRING), ("line", INT), ("first_seen", STRING),
    ],
    "gov_run": _COMMON + [
        ("source", STRING), ("pipeline", STRING), ("date_reference", STRING), ("run_status", STRING),
        ("started_at", STRING), ("run_duration_s", FLOAT), ("step_number", INT), ("step", STRING),
        ("step_kind", STRING), ("step_status", STRING), ("rows_in", INT), ("rows_out", INT),
        ("duration_s", FLOAT), ("message", STRING), ("error_type", STRING),
    ],
    "gov_quality": _COMMON + [
        ("pipeline", STRING), ("date_reference", STRING), ("entity", STRING), ("rule", STRING), ("column", STRING),
        ("severity", STRING), ("status", STRING), ("failed_rows", INT), ("total_rows", INT), ("message", STRING),
    ],
    "gov_quality_score": _COMMON + [
        ("lib", STRING), ("entity", STRING), ("tier", STRING), ("domain", STRING), ("dimension", STRING), ("score", FLOAT),
        ("rules", INT), ("status", STRING), ("date_reference", STRING), ("measured_at", STRING),
    ],
    "gov_drift": _COMMON + [
        ("code", STRING), ("severity", STRING), ("lib", STRING), ("entity", STRING), ("column", STRING),
        ("path", STRING), ("message", STRING), ("audited_at", STRING),
    ],
    "gov_glossary": _COMMON + [
        ("lib", STRING), ("term_code", STRING), ("term", STRING), ("definition", STRING), ("owner_role", STRING),
        ("owner_contact", STRING), ("entity", STRING), ("column", STRING),
    ],
}


@dataclass
class Export:
    """Tabelas montadas (linhas por tabela) e avisos de fonte ausente."""

    snapshot_date: str
    tables: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    warnings: List[str] = field(default_factory=list)

    def counts(self) -> Dict[str, int]:
        return {name: len(self.tables.get(name, [])) for name in TABLES}


def _join(items: Sequence[Any]) -> Optional[str]:
    values = [str(x) for x in items if x is not None and str(x)]
    return ", ".join(values) if values else None


def _first_line(text: Optional[str]) -> Optional[str]:
    if not text:
        return None
    lines = [line.strip() for line in text.strip().splitlines() if line.strip()]
    return lines[0] if lines else None


def _in_scope(info: Any, scope: Optional[Set[str]]) -> bool:
    return scope is None or info.class_name in scope or f"{info.lib}.{info.class_name}" in scope


def entity_rows(manifest: Any, scope: Optional[Set[str]] = None) -> List[Dict[str, Any]]:
    rows = []
    for info in sorted(entities(manifest), key=lambda i: (i.lib, i.class_name)):
        if not _in_scope(info, scope):
            continue
        e = info.instance
        domain = e.domain
        owner, owner_contact = role_pair(getattr(domain, "owner", None))
        steward, steward_contact = role_pair(getattr(domain, "steward", None))
        certified, _ = role_pair(getattr(e, "certified_by", None))
        personal = [c for c in e.columns() if getattr(c, "personal", None) is not None]
        retention = e.retention
        hold = getattr(retention, "legal_hold", None)
        freshness = e.freshness
        subjects = getattr(e, "subjects", None)
        subject_items = subjects if isinstance(subjects, (tuple, list, set, frozenset)) else ((subjects,) if subjects else ())
        provider = e.storage_provider
        rows.append({
            "lib": info.lib, "entity": info.class_name, "module": info.module, "tier": e.tier,
            "description": _first_line(type(e).__doc__), "domain": getattr(domain, "name", None),
            "owner_role": owner, "owner_contact": owner_contact, "steward_role": steward,
            "steward_contact": steward_contact, "classification": e.classification.value,
            "certified": certified is not None, "certified_by_role": certified,
            "version": int(getattr(e, "version", 1) or 1),
            "provider": getattr(provider, "provider_name", None), "container": getattr(provider, "container", None),
            "layout": None if getattr(e, "save_by", None) is None else type(e.save_by).__name__,
            "has_personal": bool(personal), "personal_columns": len(personal),
            "subjects": _join(sorted(str(getattr(s, "value", s)) for s in subject_items)),
            "retention": None if retention is None else retention.describe(),
            "legal_hold": None if hold is None else (hold.describe() if hasattr(hold, "describe") else str(hold)),
            "freshness_warn_hours": None if freshness is None else freshness.warn_after_hours,
            "freshness_error_hours": None if freshness is None else freshness.error_after_hours,
        })
    return rows


def column_rows(manifest: Any, scope: Optional[Set[str]] = None) -> List[Dict[str, Any]]:
    rows = []
    for info in sorted(entities(manifest), key=lambda i: (i.lib, i.class_name)):
        if not _in_scope(info, scope):
            continue
        e = info.instance
        keys = {str(k) for k in (getattr(e, "primary_key", ()) or ())}
        for position, column in enumerate(e.columns(), start=1):
            described = column.describe()
            personal = getattr(column, "personal", None)
            reference = described.get("references") or {}
            rows.append({
                "lib": info.lib, "entity": info.class_name, "column": str(column), "position": position,
                "dtype": described.get("dtype"), "nullable": bool(getattr(column, "nullable", True)),
                "description": getattr(column, "description", None),
                "term": getattr(column, "term", None), "definition": getattr(column, "definition", None),
                "personal": personal is not None,
                "category": None if personal is None else personal.category.value,
                "sensitive": bool(personal is not None and personal.is_sensitive),
                "mask": None if personal is None else personal.effective_mask.value,
                "purposes": None if personal is None else _join(sorted(p.label for p in personal.purposes)),
                "legal_bases": None if personal is None else _join(sorted({basis.label for basis in personal.legal_bases})),
                "references_entity": reference.get("entity"), "references_column": reference.get("column"),
                "primary_key": str(column) in keys,
            })
    return rows


def lineage_rows(manifest: Any, scope: Optional[Set[str]] = None) -> List[Dict[str, Any]]:
    """Uma linha por aresta do grafo do projeto; com seleção, as arestas que tocam um nó escolhido."""
    return [
        {"pipeline": e.pipeline, "kind": e.kind, "source_name": e.source_name, "source": e.source, "target": e.target}
        for e in lineage(manifest)
        if scope is None or e.source in scope or e.target in scope
    ]


def finding_key(finding: Dict[str, Any]) -> str:
    parts = [str(finding.get(k) or "") for k in ("code", "lib", "entity", "column", "pipeline", "step", "message")]
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()[:16]


def finding_rows(findings: Sequence[Any], first_seen: Dict[str, str], snapshot: str) -> List[Dict[str, Any]]:
    rows = []
    for finding in findings:
        data = finding.to_dict()
        data["message"] = safe_text(data.get("message"))
        data["fix"] = safe_text(data.get("fix"))
        key = finding_key(data)
        rows.append({
            "finding_key": key, "code": data.get("code"), "severity": data.get("severity"), "lib": data.get("lib"),
            "entity": data.get("entity"), "column": data.get("column"), "pipeline": data.get("pipeline"),
            "step": data.get("step"), "message": data["message"], "fix": data["fix"], "file": data.get("file"),
            "line": data.get("line"), "first_seen": first_seen.get(key, snapshot),
        })
    return sorted(rows, key=lambda r: (r["code"] or "", r["lib"] or "", r["entity"] or "", r["finding_key"]))


def _error_type(error: Optional[str]) -> Optional[str]:
    if not error:
        return None
    head = str(error).split(":", 1)[0].strip()
    return head if head.replace("_", "").replace(".", "").isalnum() else "Error"


def _quality_rows(pipeline: Optional[str], day: Optional[str], report: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Linhas de ``gov_quality`` de um ``ValidationReport.to_dict()`` (sem amostra: só contagens)."""
    rows = []
    for result in report.get("results", []):
        rows.append({
            "pipeline": pipeline, "date_reference": day, "entity": result.get("entity") or report.get("entity"),
            "rule": result.get("rule"), "column": result.get("column"), "severity": result.get("severity"),
            "status": "skipped" if result.get("skipped") else ("failed" if result.get("failed_rows") else "passed"),
            "failed_rows": result.get("failed_rows"), "total_rows": result.get("total_rows"),
            "message": safe_text(result.get("message")),
        })
    return rows


def _file_label(name: Any) -> str:
    """
    O arquivo de um run no ``gov_run``: o nome da saída (``<filename>_<timestamp>.<ext>``) sai como está;
    outro nome (``run_results.json`` de antes da 2.1, com o nome de origem ou ``pii-...``) sai ``***``.
    """
    from daedaluspy.lib_template.data.base import SaveByFile

    text = str(name or "")
    return text if SaveByFile.parse_output_name(text) is not None else REDACTED


def _pipeline_rows(run: Dict[str, Any]) -> tuple:
    """``gov_run`` (uma linha por etapa e por arquivo) e ``gov_quality`` (uma por regra) de um RunResult."""
    base = {
        "source": "pipeline", "pipeline": run.get("pipeline"), "date_reference": run.get("date_reference"),
        "run_status": run.get("status"), "started_at": run.get("started_at"), "run_duration_s": run.get("duration_s"),
    }
    steps = list(run.get("results") or [])
    for item in run.get("files") or []:
        label = _file_label(item.get("file"))
        steps.extend({**step, "step": f"{label} · {step.get('step')}"} for step in item.get("steps") or [])
    runs = [{
        **base, "step_number": step.get("number"), "step": safe_text(step.get("step")), "step_kind": step.get("kind"),
        "step_status": step.get("status"), "rows_in": step.get("rows_in"), "rows_out": step.get("rows_out"),
        "duration_s": step.get("duration_s"), "message": safe_text(step.get("message")),
        "error_type": _error_type(step.get("error")),
    } for step in steps]
    if not runs:  # falhou antes do primeiro step (raw ausente, conexão): o run aparece mesmo assim
        runs = [{
            **base, "step_number": None, "step": None, "step_kind": "run", "step_status": run.get("status"),
            "rows_in": None, "rows_out": None, "duration_s": run.get("duration_s"),
            "message": safe_text(run.get("error")), "error_type": None,
        }]
    quality: List[Dict[str, Any]] = []
    for report in run.get("validation") or []:
        quality.extend(_quality_rows(run.get("pipeline"), run.get("date_reference"), report))
    if not run.get("validation"):  # run_results anterior à 2.1: só o resumo do validate
        target = (run.get("target") or {}).get("entity")
        quality.extend({
            "pipeline": run.get("pipeline"), "date_reference": run.get("date_reference"), "entity": target,
            "rule": "validate", "column": None, "severity": "error", "status": step.get("status"),
            "failed_rows": None, "total_rows": step.get("rows_in"), "message": safe_text(step.get("message")),
        } for step in steps if step.get("kind") == "validate")
    return runs, quality


def _retention_row(entity: Any, day: Any, applied: bool, started: Any, status: Any, counts: Dict[str, int]) -> Dict[str, Any]:
    return {
        "source": "retention", "pipeline": f"retention:{entity}", "date_reference": day,
        "run_status": "applied" if applied else "planned", "started_at": started, "run_duration_s": None,
        "step_number": None, "step": entity, "step_kind": "retention", "step_status": status,
        "rows_in": sum(counts.values()), "rows_out": None, "duration_s": None,
        "message": safe_text(", ".join(f"{k}: {v}" for k, v in sorted(counts.items()))), "error_type": None,
    }


def run_rows(root: Path) -> tuple:
    """
    Linhas de ``gov_run`` e ``gov_quality`` e os avisos de fonte ausente.

    Fontes: o ``run_results.json`` da última chamada do CLI (``run``, ``build``, ``backfill``,
    ``test``, ``retention``), o último run de cada pipeline (``pipelines/<nome>/run_results.json``),
    o histórico de runs (``pipelines/<nome>/history/*.json``, sem repetir o mesmo run) e, sem
    retenção no ``run_results.json``, o ``.daedaluspy/retention.json``. A qualidade vem do
    ``validation`` (``ValidationReport.to_dict()``) de cada run e do ``report`` de cada teste.
    """
    warnings: List[str] = []
    runs: List[Dict[str, Any]] = []
    quality: List[Dict[str, Any]] = []
    folder = run_results_dir(root)
    document = read_json(folder / "run_results.json")
    pipeline_files = sorted((folder / "pipelines").glob("*/run_results.json")) if (folder / "pipelines").is_dir() else []
    # o histórico (pipelines/<nome>/history/, gravado pelo CLI a cada run) entra também: gov_run não fica só com o último
    pipeline_files += sorted((folder / "pipelines").glob("*/history/*.json")) if (folder / "pipelines").is_dir() else []
    if document is None and not pipeline_files:
        warnings.append(f"sem {folder / 'run_results.json'}: gov_run e gov_quality saem sem execução de pipeline (rode um pipeline)")
    seen = set()
    pipeline_runs = lib_runs(document) + [run for path in pipeline_files for run in lib_runs(read_json(path))]
    for run in pipeline_runs:
        key = (run.get("pipeline"), run.get("invocation_id"), run.get("date_reference"), run.get("started_at"))
        if key in seen:
            continue
        seen.add(key)
        step_rows, quality_rows = _pipeline_rows(run)
        runs.extend(step_rows)
        quality.extend(quality_rows)
    retention_logged = False
    cli_results = (document.get("results") or []) if isinstance(document, dict) else []
    for item in cli_results:
        if not isinstance(item, dict):
            continue
        report = item.get("report") if isinstance(item.get("report"), dict) else None
        if item.get("phase") == "test" and report is not None:
            quality.extend(_quality_rows(None, item.get("date_reference"), report))
        elif item.get("phase") == "retention" and report is not None:
            retention_logged = True
            detail = report.get("retention") or {}
            runs.append(_retention_row(
                item.get("node"), item.get("date_reference"), bool(detail.get("applied")),
                ((document or {}).get("metadata") or {}).get("generated_at"), item.get("status"), detail.get("counts") or {},
            ))
    retention = None if retention_logged else read_json(artifacts_dir(root) / "retention.json")
    if retention is not None:
        for plan in retention.get("plans", []):
            counts: Dict[str, int] = {}
            for entry in plan.get("items", []):
                if entry.get("action") == "manter":
                    continue
                label = f"{entry.get('action')} ({entry.get('status')})"
                counts[label] = counts.get(label, 0) + int(entry.get("rows") or 0)
            runs.append(_retention_row(plan.get("entity"), retention.get("date_reference"), bool(retention.get("applied")),
                                       retention.get("generated_at"), retention.get("status"), counts))
    return runs, quality, warnings


def drift_rows(root: Path) -> tuple:
    audit = read_json(artifacts_dir(root) / "audit_lake.json")
    if audit is None:
        return [], ["sem .daedaluspy/audit_lake.json: gov_drift sai vazia (rode 'daedaluspy audit lake')"]
    rows = [
        {
            "code": f.get("code"), "severity": f.get("severity"), "lib": f.get("lib"), "entity": f.get("entity"),
            "column": f.get("column"), "path": shown_path(f.get("path")), "message": safe_text(f.get("message")),
            "audited_at": audit.get("generated_at"),
        }
        for f in audit.get("findings", [])
    ]
    return rows, []


def glossary_rows(manifest: Any, scope: Optional[Set[str]] = None) -> List[Dict[str, Any]]:
    rows = []
    for entry in glossary_records(manifest):
        usages = entry.get("usages") or [{"entity": None, "column": None}]
        for usage in usages:
            if scope is not None and usage.get("entity") not in scope:
                continue
            rows.append({
                "lib": entry["lib"], "term_code": entry.get("code"), "term": entry["name"],
                "definition": entry["definition"], "owner_role": entry.get("owner_role"),
                "owner_contact": entry.get("owner_contact"), "entity": usage.get("entity"), "column": usage.get("column"),
            })
    return rows


def build_export(manifest: Any, findings: Sequence[Any], snapshot_date: date,
                 first_seen: Optional[Dict[str, str]] = None, scope: Optional[Set[str]] = None) -> Export:
    """
    As nove tabelas. ``scope`` (nós do seletor: entidades e pipelines) limita as tabelas do
    código e os achados aos nós escolhidos; execuções e drift vêm inteiros dos artefatos.
    """
    snapshot = snapshot_date.isoformat()
    result = Export(snapshot_date=snapshot)
    runs, quality, run_warnings = run_rows(manifest.root)
    drift, drift_warnings = drift_rows(manifest.root)
    scores, score_warnings = build_scores(manifest, scope)
    if scope is not None:
        findings = [f for f in findings if (f.entity in scope or f.pipeline in scope)]
    result.tables = {
        "gov_entity": entity_rows(manifest, scope),
        "gov_column": column_rows(manifest, scope),
        "gov_lineage": lineage_rows(manifest, scope),
        "gov_policy_finding": finding_rows(findings, first_seen or {}, snapshot),
        "gov_run": runs,
        "gov_quality": quality,
        "gov_quality_score": score_rows(scores),
        "gov_drift": drift,
        "gov_glossary": glossary_rows(manifest, scope),
    }
    result.warnings = run_warnings + score_warnings + drift_warnings
    return result


# ---------------------------------------------------------------------------
# gravação
# ---------------------------------------------------------------------------
def _arrow_type(kind: str) -> Any:
    import pyarrow as pa

    return {
        STRING: pa.string(), INT: pa.int64(), FLOAT: pa.float64(), BOOL: pa.bool_(),
        TIMESTAMP: pa.timestamp("us", tz="UTC"),
    }[kind]


def table_bytes(name: str, rows: List[Dict[str, Any]], snapshot: str, exported_at: datetime) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    arrays = []
    fields = []
    for column, kind in TABLES[name]:
        if column == "schema_version":
            values: List[Any] = [SCHEMA_VERSION] * len(rows)
        elif column == "snapshot_date":
            values = [snapshot] * len(rows)
        elif column == "exported_at":
            values = [exported_at] * len(rows)
        else:
            values = [row.get(column) for row in rows]
            if kind == INT:
                values = [None if v is None else int(v) for v in values]
            elif kind == FLOAT:
                values = [None if v is None else float(v) for v in values]
            elif kind == STRING:
                values = [None if v is None else str(v) for v in values]
        arrow_type = _arrow_type(kind)
        arrays.append(pa.array(values, type=arrow_type))
        fields.append(pa.field(column, arrow_type))
    schema = pa.schema(fields, metadata={b"daedalus.schema_version": SCHEMA_VERSION.encode()})
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_arrays(arrays, schema=schema), buffer)
    return buffer.getvalue()


def snapshot_path(name: str, snapshot: str) -> str:
    return f"{name}/snapshot_date={snapshot}/{name}.parquet"


def write_export(export: Export, writer: Callable[[str, bytes], None]) -> List[str]:
    """Grava as nove tabelas pelo ``writer(caminho_relativo, bytes)`` e devolve os caminhos."""
    exported_at = datetime.now(timezone.utc).replace(microsecond=0)
    written = []
    for name in TABLES:
        path = snapshot_path(name, export.snapshot_date)
        writer(path, table_bytes(name, export.tables.get(name, []), export.snapshot_date, exported_at))
        written.append(path)
    return written


def previous_first_seen(folder: Path, snapshot: str) -> Dict[str, str]:
    """``finding_key → first_seen`` dos snapshots anteriores de ``gov_policy_finding`` numa pasta local."""
    import pyarrow.parquet as pq

    base = Path(folder) / "gov_policy_finding"
    seen: Dict[str, str] = {}
    if not base.is_dir():
        return seen
    for part in sorted(base.glob("snapshot_date=*/gov_policy_finding.parquet")):
        if part.parent.name.split("=", 1)[1] >= snapshot:
            continue
        with pq.ParquetFile(part) as source:
            table = source.read(columns=["finding_key", "first_seen"])
        for key, first in zip(table.column("finding_key").to_pylist(), table.column("first_seen").to_pylist(), strict=True):
            if key and first and (key not in seen or first < seen[key]):
                seen[key] = first
    return seen


__all__ = [
    "SCHEMA_VERSION",
    "TABLES",
    "Export",
    "build_export",
    "previous_first_seen",
    "snapshot_path",
    "table_bytes",
    "write_export",
]
