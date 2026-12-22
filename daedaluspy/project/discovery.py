"""
Descoberta de libs e pipelines a partir de uma pasta.

Lib: pasta com ``__init__.py`` e a base das entidades: ``data/base/__init__.py`` (2.1) ou
``data/base.py`` (1.x e 2.0, até o ``upgrade``). Pipeline: pasta com ``config.py`` e ``flowbuilder.py``. A
busca desce até 3 níveis e ignora pastas de build, venv e cache. Pasta que não
dá para listar (sem permissão) nunca some em silêncio: vai para ``unreadable``
de quem chamou (o ``check`` mostra como DPY012) e para o log de aviso.
"""
import contextlib
import importlib
import logging
import sys
from collections import deque
from pathlib import Path
from typing import Iterator, List, Optional

from daedaluspy._validation import DaedalusError, did_you_mean

logger = logging.getLogger(__name__)

MAX_DEPTH = 3
_SKIP = {
    ".git", ".hg", "__pycache__", ".venv", "venv", "env", "node_modules", "dist", "build",
    ".daedaluspy", ".pytest_cache", ".ruff_cache", ".mypy_cache", "site-packages", ".tox",
}


def _walk(root: Path, max_depth: int = MAX_DEPTH, unreadable: Optional[List[Path]] = None) -> Iterator[Path]:
    """
    Pastas a partir de ``root`` (inclusive), em largura, até ``max_depth`` níveis. Pasta que
    não dá para listar (sem permissão) entra em ``unreadable`` (quando dada) e gera aviso no
    log (stderr): nunca some calada.
    """
    queue = deque([(root, 0)])
    while queue:
        folder, depth = queue.popleft()
        yield folder
        if depth >= max_depth:
            continue
        try:
            children = sorted(p for p in folder.iterdir() if p.is_dir())
        except OSError as exc:  # sem permissão, link quebrado, pasta sumiu: avisa, nunca cala
            logger.warning("Pasta que não pôde ser listada, libs e pipelines dentro dela não foram vistos: %s (%s)",
                           folder, type(exc).__name__)
            if unreadable is not None and folder not in unreadable:
                unreadable.append(folder)
            continue
        for child in children:
            if child.name in _SKIP or child.name.endswith(".egg-info") or child.name.startswith("."):
                continue
            queue.append((child, depth + 1))


def is_lib(path: Path) -> bool:
    data = path / "data"
    return (path / "__init__.py").is_file() and ((data / "base" / "__init__.py").is_file() or (data / "base.py").is_file())


def is_pipeline(path: Path) -> bool:
    return (path / "config.py").is_file() and (path / "flowbuilder.py").is_file()


def find_libs(root: Path, unreadable: Optional[List[Path]] = None) -> List[Path]:
    return [p for p in _walk(Path(root).resolve(), unreadable=unreadable) if is_lib(p)]


def find_pipelines(root: Path, unreadable: Optional[List[Path]] = None) -> List[Path]:
    return [p for p in _walk(Path(root).resolve(), unreadable=unreadable) if is_pipeline(p)]


def find_pipeline_dir(name_or_path: str, root: Optional[Path] = None) -> Path:
    """Pasta do pipeline pelo caminho ou pelo nome (busca a partir da pasta atual)."""
    candidate = Path(name_or_path)
    if candidate.is_dir() and is_pipeline(candidate):
        return candidate.resolve()
    found = find_pipelines(root or Path.cwd())
    matches = [p for p in found if p.name == candidate.name]
    if not matches:
        raise DaedalusError(
            f"Pipeline '{name_or_path}' não encontrado a partir de {root or Path.cwd()} "
            f"(procuro pastas com config.py e flowbuilder.py).{did_you_mean(candidate.name, [p.name for p in found], 'Pipelines')}",
            exit_code=2, code="PIPELINE_UNKNOWN", fix="daedaluspy ls --select type:pipeline",
        )
    if len(matches) > 1:
        raise DaedalusError(f"Mais de um pipeline '{name_or_path}': {', '.join(str(m) for m in matches)}.")
    return matches[0]


def purge_modules(top_level: str) -> None:
    """Esquece um pacote já importado, para importar de novo a versão do disco."""
    for name in list(sys.modules):
        if name == top_level or name.startswith(top_level + "."):
            del sys.modules[name]
    importlib.invalidate_caches()


@contextlib.contextmanager
def importable(*folders: Path) -> Iterator[None]:
    """Coloca as pastas no ``sys.path`` durante o bloco (para importar lib e pipeline do disco)."""
    added = [str(Path(f).resolve()) for f in folders if str(Path(f).resolve()) not in sys.path]
    for folder in reversed(added):
        sys.path.insert(0, folder)
    try:
        yield
    finally:
        for folder in added:
            if folder in sys.path:
                sys.path.remove(folder)
