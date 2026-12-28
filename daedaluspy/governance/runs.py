"""
As execuções que os pipelines gravaram no lake.

Em produção o pipeline roda só com a lib (Databricks, Synapse, uma função serverless): o disco dele some no fim e o
DaedalusPy nem está lá. O que fica é o registro que o ``Logger`` da lib grava em cada run, também quando falha, em
``logs/<pipeline>/AAAA/MM/AAAA.MM.DD/*.json``, no lake do alvo ou de uma fonte. O job de governança lê esses registros
e os põe no histórico, no mesmo formato do ``daedaluspy run``. Só leitura no lake.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.governance.artifacts import artifacts_dir, read_json, run_results_dir, safe_text, write_json
from daedaluspy.governance.monitor import RUNS_PER_PIPELINE, _moment
from daedaluspy.project.artifacts import iso, utc_now
from daedaluspy.project.monitoring import HISTORY_DIR, _history_name
from daedaluspy.project.project import Project
from daedaluspy.project.runtime import LOG_PREFIX

RUNS_FILE = "runs.json"  # até quando os registros já foram lidos
FIRST_READ = timedelta(days=90)
OVERLAP = timedelta(days=2)  # run que começou antes da última leitura e terminou depois
_DAY = re.compile(r"/(\d{4})\.(\d{2})\.(\d{2})/[^/]+\.json$")


def _months(start: date, end: date) -> Iterator[str]:
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        yield f"{year:04}/{month:02}"
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)


def _lakes(project: Project) -> Dict[Tuple[str, str], Tuple[str, List[str]]]:
    """``(nuvem, raiz) -> (uma entidade de lá, pipelines que leem ou gravam lá)``. Banco e catálogo não guardam log."""
    found: Dict[Tuple[str, str], Tuple[str, List[str]]] = {}
    for name in project.graph.pipelines:
        near = [node for node in (project.graph.target_of(name), *project.graph.parents(name)) if node in project.graph.entities]
        for node in near:
            provider = getattr(project.entity(node).instance, "storage_provider", None)
            if provider is None or not getattr(provider, "stores_files", True):
                continue
            key = (str(getattr(provider, "provider_name", "")), "/".join(str(getattr(provider, part, "") or "") for part in ("container", "root")))
            pipelines = found.setdefault(key, (node, []))[1]
            if name not in pipelines:
                pipelines.append(name)
    return found


def _record(data: bytes, pipeline: str) -> Optional[Dict[str, Any]]:
    """O run dentro do registro do ``Logger``; o que não é run deste pipeline fica de fora."""
    try:
        document = json.loads(data.decode("utf-8"))
    except ValueError:
        return None
    run = document.get("data") if isinstance(document, dict) else None
    if not isinstance(run, dict) or run.get("pipeline") != pipeline or not run.get("started_at") or not run.get("invocation_id"):
        return None
    return run


def gather_runs(project: Project, since: Optional[datetime] = None, now: Optional[datetime] = None) -> Tuple[int, List[str]]:
    """
    Traz para o histórico os runs gravados desde ``since`` (padrão: a última leitura, ou 90 dias). Devolve quantos são
    novos e o que não deu para ler. Com algum lake sem ler, a marca não anda: a próxima vez lê o mesmo período.
    """
    now = now or utc_now()
    marker = artifacts_dir(project.root) / RUNS_FILE
    known = [at for at in (since, _moment((read_json(marker) or {}).get("read_until"))) if at is not None]
    start = (max(known) - OVERLAP if known else now - FIRST_READ).date()
    base, new, failures = run_results_dir(project.root) / "pipelines", 0, []
    with project.importable():
        for (cloud, _), (node, pipelines) in sorted(_lakes(project).items()):
            provider = project.entity(node).instance.storage_provider
            try:
                client, _origin = project.client_for(node)
                for pipeline in pipelines:
                    new += _bring(provider, client, pipeline, start, now.date(), base)
            except Exception as exc:  # noqa: BLE001  (um lake sem acesso não esconde os outros)
                text = str(exc) if isinstance(exc, DaedalusError) else describe_exception(exc)
                failures.append(f"Execuções em {cloud} ({getattr(provider, 'container', '')}): {safe_text(text)}")
    if not failures:
        write_json(marker, {"read_until": iso(now)})
    return new, failures


def _bring(provider: Any, client: Any, pipeline: str, start: date, end: date, base: Any) -> int:
    paths = []
    for month in _months(start, end):
        for path in provider.list_paths(f"{LOG_PREFIX}/{pipeline}/{month}", client):
            found = _DAY.search(path)
            if found and date(*(int(part) for part in found.groups())) >= start:
                paths.append(path)
    newest = sorted(paths, key=lambda p: (_DAY.search(p).group(0), p), reverse=True)[:RUNS_PER_PIPELINE]  # type: ignore[union-attr]
    new = 0
    for path in newest:
        run = _record(bytes(provider.get_data_buffer(path, client).getvalue()), pipeline)
        if run is None:
            continue
        target = base / pipeline / HISTORY_DIR / _history_name(run)
        if not target.is_file():
            write_json(target, run)
            new += 1
    return new


def read_until(document: Optional[Mapping[str, Any]]) -> Optional[datetime]:
    """Até quando os runs já foram lidos, pelo que o ambiente publicou: o job sem disco continua de onde parou."""
    return None if document is None else _moment(document.get("runs_read_until"))


__all__ = ["RUNS_FILE", "gather_runs", "read_until"]
