"""
Artefatos que o CLI grava em ``.daedaluspy/``: ``manifest.json``, ``run_results.json``,
``freshness.json`` e ``audit_lake.json``.

Todo artefato começa com o bloco ``metadata`` (``schema_version``,
``daedaluspy_version``, ``generated_at``, ``invocation_id``, ``command``). O JSON
Schema de cada um mora em ``daedaluspy/schemas/``. O ``invocation_id`` é um por
chamada do CLI e é o mesmo no envelope ``--json`` e nos artefatos daquela chamada.
"""
import json
import os
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from importlib import resources
from pathlib import Path
from typing import Any, Dict, Iterator, Optional

from daedaluspy import __version__

SCHEMA_VERSION = "1"
ARTIFACTS_DIR = ".daedaluspy"
ARTIFACTS_ENV = "DAEDALUSPY_ARTIFACTS_DIR"
RUN_RESULTS_ENV = "DAEDALUSPY_RUN_RESULTS_DIR"


def utc_now() -> datetime:
    """Agora em UTC, sem microssegundos (para artefatos e envelopes)."""
    return datetime.now(timezone.utc).replace(microsecond=0)


def iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass
class Invocation:
    """Uma chamada do CLI: identificador único e o comando."""

    command: str = ""
    invocation_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    started_at: datetime = field(default_factory=utc_now)

    def metadata(self) -> Dict[str, Any]:
        return {
            "schema_version": SCHEMA_VERSION,
            "daedaluspy_version": __version__,
            "generated_at": iso(utc_now()),
            "invocation_id": self.invocation_id,
            "command": self.command,
        }


_current = Invocation()


def new_invocation(command: str = "") -> Invocation:
    """Começa uma chamada nova (o ``cli.main`` chama uma vez por comando)."""
    global _current
    _current = Invocation(command=command)
    return _current


def current_invocation() -> Invocation:
    return _current


_reading: ContextVar[Optional[Path]] = ContextVar("daedaluspy_reading", default=None)


@contextmanager
def reading(folder: Optional[Path]) -> Iterator[None]:
    """Dentro do bloco, os artefatos são os de ``folder`` (os de outro ambiente, trazidos pelo ``monitor --from``). ``None`` não muda nada."""
    token = _reading.set(None if folder is None else Path(folder))
    try:
        yield
    finally:
        _reading.reset(token)


def artifacts_dir(project_dir: Path) -> Path:
    """``$DAEDALUSPY_ARTIFACTS_DIR`` ou ``<projeto>/.daedaluspy``."""
    chosen = _reading.get()
    if chosen is not None:
        return chosen
    folder = os.environ.get(ARTIFACTS_ENV)
    return Path(folder) if folder else Path(project_dir).resolve() / ARTIFACTS_DIR


def run_results_dir(project_dir: Path) -> Path:
    """``$DAEDALUSPY_RUN_RESULTS_DIR`` ou a pasta de artefatos."""
    folder = os.environ.get(RUN_RESULTS_ENV)
    return Path(folder) if folder and _reading.get() is None else artifacts_dir(project_dir)


ARTIFACTS_GITIGNORE = "# Artefatos do DaedalusPy (manifest, run_results, freshness...): fora do git.\n*\n"


def ignore_artifacts(path: Path) -> None:
    """
    A pasta ``.daedaluspy/`` se tira do git sozinha, como a ``.pytest_cache/``: um ``.gitignore``
    com ``*`` dentro dela, gravado uma vez (UX-29). Vale onde o CLI roda, que é a pasta do
    projeto, sem mexer no ``.gitignore`` de ninguém (SEC-01). Pasta com outro nome (escolhida
    por ``$DAEDALUSPY_ARTIFACTS_DIR`` ou ``$DAEDALUSPY_RUN_RESULTS_DIR``) fica como está.
    """
    path = Path(path)
    for folder in (path, *path.parents):
        if folder.name == ARTIFACTS_DIR:
            marker = folder / ".gitignore"
            if not marker.exists():
                folder.mkdir(parents=True, exist_ok=True)
                marker.write_text(ARTIFACTS_GITIGNORE, encoding="utf-8")
            return


def write_artifact(folder: Path, name: str, payload: Dict[str, Any]) -> Path:
    """Grava ``<pasta>/<nome>`` com ``metadata`` na frente. Escreve num temporário e troca (nada fica pela metade)."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    ignore_artifacts(folder)
    document = {"metadata": current_invocation().metadata(), **payload}
    path = folder / name
    temporary = folder / f".{name}.{os.getpid()}.tmp"
    temporary.write_text(json.dumps(document, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(temporary, path)
    return path


def read_artifact(folder: Path, name: str) -> Optional[Dict[str, Any]]:
    """Lê um artefato, ou ``None`` se ele ainda não existe."""
    path = Path(folder) / name
    if not path.is_file():
        return None
    data: Dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


def load_schema(name: str) -> Dict[str, Any]:
    """JSON Schema publicado de um artefato (``manifest``, ``run_results``, ``freshness``, ``audit_lake``)."""
    source = resources.files("daedaluspy") / "schemas" / f"{name}.schema.json"
    schema: Dict[str, Any] = json.loads(source.read_text(encoding="utf-8"))
    return schema
