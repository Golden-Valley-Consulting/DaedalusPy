"""
Como o monitor se abastece: mede aqui, ou busca o que os ambientes publicaram, na hora ou de tempos em tempos.

Medir é rodar os comandos de sempre (``freshness``, ``test``, ``audit cloud`` e ``retention`` sem ``--apply``), cada um no
próprio processo e com a identidade de quem abriu o monitor. No Databricks, rodam no processo do job: a sessão do Spark, que lê o
Unity Catalog, não passa para um processo filho. Nenhum deles grava no lake. A lista é fixa: quem está na
página escolhe quando medir, nunca o que rodar.
"""
from __future__ import annotations

import os
import subprocess  # noqa: S404  (só o próprio daedaluspy, com argumentos fixos)
import sys
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from daedaluspy._validation import describe_exception
from daedaluspy.governance.artifacts import artifacts_dir, read_json, run_results_dir, safe_text
from daedaluspy.governance.monitor import _measured_at, _moment
from daedaluspy.project.artifacts import iso, utc_now

INTERVALS = (0, 5, 15, 60, 360, 1440)  # minutos; 0 é desligado
DAILY = timedelta(hours=24)  # no automático, auditoria e guarda rodam uma vez por dia
TIMEOUT = 3600
Progress = Callable[[str, int, int], None]


def _command(root: Path, argv: List[str]) -> Tuple[int, str]:
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        from daedaluspy.cli import run  # a CLI importa este módulo

        result = run([*argv, "--root", str(root)])
        return result.exit_code, "\n".join(e.format() for e in result.errors) or result.message
    environ = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
    try:
        done = subprocess.run([sys.executable, "-m", "daedaluspy", *argv, "--root", str(root)], cwd=root, env=environ,  # noqa: S603
                              capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=TIMEOUT, check=False)
    except subprocess.TimeoutExpired:
        return 1, f"passou de {TIMEOUT // 60} minutos"
    return done.returncode, (done.stderr or done.stdout).strip()


def _age(path: Path, now: datetime) -> Optional[timedelta]:
    at = _moment(_measured_at(read_json(path)))
    return None if at is None else now - at


def to_test(entities: List[Mapping[str, Any]], fresh: Mapping[str, Any], known: Mapping[str, Any]) -> List[Tuple[str, str]]:
    """``(entidade, data)`` do que tem partição nova ou regravada desde a última nota. O resto não é lido de novo."""
    partitions = {str(i.get("entity")): i for i in fresh.get("entities") or []}
    found = []
    for entity in entities:
        if not entity.get("measurable", True):
            continue  # json, xml e pdf não têm coluna para dar nota
        name = str(entity["id"])
        part = partitions.get(name) or {}
        note, day, written = known.get(name) or {}, str(part.get("partition") or ""), _moment(part.get("written_at"))
        measured = _moment(note.get("measured_at"))
        if day and (str(note.get("date_reference") or "") != day or measured is None or (written is not None and measured < written)):
            found.append((name, day))
    return found


def measure(root: Path, entities: List[Mapping[str, Any]], progress: Progress = lambda *_: None, everything: bool = True,
            run: Callable[[Path, List[str]], Tuple[int, str]] = _command, now: Optional[datetime] = None) -> List[str]:
    """
    Roda as medições e devolve o que não deu para medir. Achar problema não é erro da medição: o que diz se ela aconteceu
    é o artefato novo, e não o código de saída. ``everything=False`` pula auditoria e guarda com menos de um dia.
    """
    now = now or utc_now()
    folder, failures = artifacts_dir(root), []
    daily = [("Nuvem contra o código", ["audit", "cloud"], "audit_cloud.json"),
             ("Prazos de guarda", ["retention", "--date", now.date().isoformat()], "retention.json")]
    if not everything:
        daily = [d for d in daily if (_age(folder / d[2], now) or DAILY) >= DAILY]
    total = 2 + len(daily)

    def step(number: int, title: str, argv: List[str], path: Path) -> None:
        progress(title, number, total)
        before = path.stat().st_mtime_ns if path.is_file() else None
        code, text = run(root, argv)
        after = path.stat().st_mtime_ns if path.is_file() else None
        if after is None or after == before:
            failures.append(f"{title}: {safe_text(text.splitlines()[0]) if text else f'saiu com {code}'}")

    step(1, "Atualização dos dados", ["freshness"], folder / "freshness.json")
    quality = run_results_dir(root) / "quality.json"
    known = (read_json(quality) or {}).get("entities") or {}
    progress("Qualidade", 2, total)
    for name, day in to_test(entities, read_json(folder / "freshness.json") or {}, known):
        step(2, f"Qualidade de {name}", ["test", name, "--date", day], quality)
    for number, (title, argv, name) in enumerate(daily, start=3):
        step(number, title, argv, folder / name)
    return failures


class Collector:
    """Uma coleta por vez, pedida na página ou pelo relógio. ``work(everything, progress)`` faz a coleta."""

    def __init__(self, work: Callable[[bool, Progress], List[str]], kind: str, minutes: int = 0,
                 clock: Callable[[], datetime] = utc_now) -> None:
        self.kind = kind  # "medir" ou "buscar": a página diz o que o botão faz
        self._work, self._clock = work, clock
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._step: Optional[Dict[str, Any]] = None
        self._last: Optional[datetime] = None
        self._errors: List[str] = []
        self._minutes = 0
        self._next: Optional[datetime] = None
        self._ticking = False
        self.every(minutes)

    def state(self) -> Dict[str, Any]:
        with self._lock:
            return {"kind": self.kind, "running": self._step is not None, "step": self._step, "errors": list(self._errors), "minutes": self._minutes,
                    "last": None if self._last is None else iso(self._last), "next": None if self._next is None else iso(self._next)}

    def every(self, minutes: int) -> None:
        """Liga, troca ou desliga (0) o automático."""
        if minutes not in INTERVALS:
            raise ValueError(f"intervalo fora da lista: {minutes}")
        with self._lock:
            self._minutes = minutes
            self._next = self._clock() + timedelta(minutes=minutes) if minutes else None
            start = bool(minutes) and not self._ticking
            self._ticking = self._ticking or start
        self._wake.set()
        if start:
            threading.Thread(target=self._tick, daemon=True, name="monitor-automatico").start()

    def switch(self, work: Callable[[bool, Progress], List[str]], kind: str) -> None:
        """Troca o que o botão faz, sem reiniciar a página. A coleta em andamento termina como começou."""
        with self._lock:
            self._work, self.kind, self._errors, self._last = work, kind, [], None

    def now(self, everything: bool = True) -> bool:
        """Começa uma coleta e volta já. ``False`` se já há uma em andamento."""
        with self._lock:
            if self._step is not None:
                return False
            self._step = {"title": "Começando", "number": 0, "total": 0}
        threading.Thread(target=self._run, args=(everything,), daemon=True, name="monitor-coleta").start()
        return True

    def _progress(self, title: str, number: int, total: int) -> None:
        with self._lock:
            self._step = {"title": title, "number": number, "total": total}

    def _run(self, everything: bool) -> None:
        try:
            errors = self._work(everything, self._progress)
        except Exception as exc:  # noqa: BLE001  (sem rede, sem permissão: a página diz o motivo e segue com o que tem)
            errors = [str(safe_text(describe_exception(exc)))]
        with self._lock:
            self._errors, self._last, self._step = errors, self._clock(), None
            self._next = self._last + timedelta(minutes=self._minutes) if self._minutes else None

    def _tick(self) -> None:
        while True:
            with self._lock:
                if not self._minutes:
                    self._ticking = False
                    return
                wait = (self._next - self._clock()).total_seconds() if self._next and self._step is None else 1.0
            if wait <= 0:
                self.now(everything=False)
                wait = 1.0
            self._wake.wait(min(wait, 60))
            self._wake.clear()


__all__ = ["INTERVALS", "Collector", "measure", "to_test"]
