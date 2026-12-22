"""
Monitoramento: histórico das execuções de pipeline e o que o painel (``docs generate``) mostra.

Cada pipeline grava o último run em ``<run_results>/pipelines/<nome>/run_results.json``
(a lib faz isso, inclusive em falha). O CLI guarda uma cópia de cada run em
``pipelines/<nome>/history/``, para o painel e o ``gov_run`` terem o histórico e não só o
último. O histórico guarda no máximo ``HISTORY_KEEP`` runs por pipeline; os mais antigos saem.

Nada aqui lê dado do lake: só os artefatos que ``run``, ``freshness`` e ``audit lake`` gravam.
"""
import json
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from daedaluspy.project.artifacts import artifacts_dir, read_artifact, run_results_dir

RUN_FILE = "run_results.json"
HISTORY_DIR = "history"
HISTORY_KEEP = 500  # runs por pipeline no histórico
RECENT_RUNS = 20  # runs no "histórico recente" do painel


def _read_json(path: Path) -> Optional[Dict[str, Any]]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    return data if isinstance(data, dict) else None


def _history_name(run: Dict[str, Any]) -> str:
    """``<início compacto>_<data>_<invocação>.json``: ordena por início e não colide entre invocações."""
    started = re.sub(r"[^0-9TZ]", "", str(run.get("started_at") or "sem-inicio"))
    day = re.sub(r"[^0-9-]", "", str(run.get("date_reference") or ""))
    invocation = re.sub(r"[^0-9a-f]", "", str(run.get("invocation_id") or ""))[:12] or "sem-id"
    return f"{started}_{day}_{invocation}.json"


def archive_run(pipeline_folder: Path, keep: int = HISTORY_KEEP) -> Optional[Path]:
    """
    Copia o ``run_results.json`` do pipeline para ``history/`` e apaga o excedente mais antigo.

    Sem ``run_results.json`` (o pipeline nem começou) não faz nada e devolve ``None``. Erro de
    disco sobe: o histórico do painel não pode sumir em silêncio.
    """
    folder = Path(pipeline_folder)
    run = _read_json(folder / RUN_FILE)
    if run is None:
        return None
    history = folder / HISTORY_DIR
    history.mkdir(parents=True, exist_ok=True)
    target = history / _history_name(run)
    temporary = target.with_suffix(".tmp")
    temporary.write_text(json.dumps(run, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, target)
    for old in sorted(history.glob("*.json"))[:-keep] if keep > 0 else []:
        old.unlink()
    return target


def pipeline_history(root: Path) -> List[Dict[str, Any]]:
    """Todos os runs guardados em ``pipelines/*/history/``, do mais novo para o mais antigo."""
    base = run_results_dir(root) / "pipelines"
    runs = [run for path in sorted(base.glob(f"*/{HISTORY_DIR}/*.json")) if (run := _read_json(path)) is not None]
    return sorted(runs, key=lambda r: (str(r.get("started_at") or ""), str(r.get("pipeline") or "")), reverse=True)


def last_runs(root: Path) -> Dict[str, Dict[str, Any]]:
    """O último run de cada pipeline (``pipelines/<nome>/run_results.json``)."""
    base = run_results_dir(root) / "pipelines"
    found: Dict[str, Dict[str, Any]] = {}
    for path in sorted(base.glob(f"*/{RUN_FILE}")):
        run = _read_json(path)
        if run is not None:
            found[str(run.get("pipeline") or path.parent.name)] = run
    return found


def load_monitoring(root: Path) -> Dict[str, Any]:
    """O que a seção Monitoramento do painel mostra; cada parte é ``None`` quando o comando ainda não rodou."""
    history = pipeline_history(root)
    return {
        "last_runs": last_runs(root),
        "recent": history[:RECENT_RUNS],
        "history_count": len(history),
        "freshness": read_artifact(artifacts_dir(root), "freshness.json"),
        "audit": read_artifact(artifacts_dir(root), "audit_lake.json"),
    }


__all__ = [
    "HISTORY_DIR", "HISTORY_KEEP", "RECENT_RUNS", "archive_run", "last_runs", "load_monitoring", "pipeline_history",
]
