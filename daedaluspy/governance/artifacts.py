"""
Arquivos que os comandos de governança gravam em ``.daedaluspy/`` e metadados do cabeçalho
(versão da lib, commit, horário). Tudo determinístico, salvo o horário de geração.
"""
from __future__ import annotations

import json
import os
import subprocess  # noqa: S404  (git com argumentos fixos)
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from daedaluspy import __version__
from daedaluspy.lib_template.tools.logger.redact import scrub_text
from daedaluspy.project.artifacts import (
    ARTIFACTS_DIR,
    RUN_RESULTS_ENV,
    current_invocation,
    ignore_artifacts,
    iso,
    run_results_dir,
    utc_now,
)
from daedaluspy.project.artifacts import artifacts_dir as _project_artifacts_dir


def artifacts_dir(root: Path) -> Path:
    """A mesma pasta de artefatos do resto do CLI: ``$DAEDALUSPY_ARTIFACTS_DIR`` ou ``<projeto>/.daedaluspy``."""
    return _project_artifacts_dir(Path(root))


def now_utc() -> str:
    """Agora em UTC com ``Z`` (``2026-12-20T17:53:57Z``), como o ``generated_at`` do ``run_results.json``."""
    return iso(utc_now())


def write_atomic(path: Path, data: bytes) -> Path:
    """Grava num temporário da mesma pasta e troca de uma vez: nunca deixa arquivo pela metade."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    ignore_artifacts(path.parent)
    handle, temp = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(data)
        os.replace(temp, path)
    except BaseException:
        if os.path.exists(temp):
            os.unlink(temp)
        raise
    return path


def write_json(path: Path, payload: Dict[str, Any]) -> Path:
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False, default=str)
    return write_atomic(path, (text + "\n").encode("utf-8"))


def read_json(path: Path) -> Optional[Any]:
    """Conteúdo do JSON, ou ``None`` se o arquivo não existe. JSON quebrado é erro (falha alto)."""
    path = Path(path)
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def lib_runs(document: Any) -> List[Dict[str, Any]]:
    """Os ``RunResult`` (formato da lib) de um ``run_results.json``: o do CLI traz um por nó em ``results[].run``."""
    if not isinstance(document, dict):
        return []
    if document.get("pipeline") and "node" not in document:  # gravado pelo main() do pipeline, sem o CLI
        return [document]
    return [
        item["run"] for item in document.get("results") or []
        if isinstance(item, dict) and isinstance(item.get("run"), dict) and item["run"].get("pipeline")
    ]


def git_commit(root: Path) -> Optional[str]:
    """Commit atual do repositório (curto), ou ``None`` fora de um repositório git."""
    try:
        command = ["git", "rev-parse", "--short=12", "HEAD"]  # noqa: S607
        result = subprocess.run(command, cwd=root, capture_output=True, check=False, timeout=15)  # noqa: S603
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    return result.stdout.decode("ascii", "replace").strip() or None


def lib_version(lib: Any) -> Optional[str]:
    """Versão da lib: ``__version__`` do pacote, senão a do carimbo do template."""
    init = Path(lib.path) / "__init__.py"
    if init.is_file():
        for line in init.read_text(encoding="utf-8").splitlines():
            if line.startswith("__version__"):
                return line.split("=", 1)[1].strip().strip("\"'")
    return getattr(lib, "template_version", None)


def header(manifest: Any) -> Dict[str, Any]:
    """Cabeçalho comum dos artefatos: ``metadata`` (UX-27), horário, versões e commit."""
    return {
        "metadata": current_invocation().metadata(),
        "generated_at": now_utc(),
        "daedaluspy_version": __version__,
        "git_commit": git_commit(manifest.root),
        "libs": {lib.name: lib_version(lib) for lib in manifest.libs},
    }


def relative_or_str(root: Path, path: Path) -> str:
    try:
        return Path(path).resolve().relative_to(Path(root).resolve()).as_posix()
    except ValueError:
        return str(path)


def safe_text(value: Optional[str]) -> Optional[str]:
    """Texto livre que vai para artefato: sem segredo, CPF, e-mail nem telefone."""
    return None if value is None else scrub_text(str(value))


__all__ = [
    "ARTIFACTS_DIR",
    "RUN_RESULTS_ENV",
    "artifacts_dir",
    "git_commit",
    "header",
    "lib_runs",
    "lib_version",
    "now_utc",
    "read_json",
    "relative_or_str",
    "run_results_dir",
    "safe_text",
    "write_atomic",
    "write_json",
]
