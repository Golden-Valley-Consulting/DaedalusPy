"""
Plano de escrita de arquivos: o que o ``--dry-run`` mostra antes de qualquer gravação.

Cada arquivo que um comando gravaria vira um ``FileChange`` com a ação (``criar``,
``sobrescrever``, ``inalterado`` ou ``preservar``) e, para quem seria sobrescrito, o diff
unificado do arquivo atual (``a/``) para o novo (``b/``). O plano só lê o disco: montar o
plano nunca escreve nada, e o mesmo plano é o que o comando real grava.
"""
import difflib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from daedaluspy.lib_template.tools.text import plural

CREATE = "criar"
OVERWRITE = "sobrescrever"
UNCHANGED = "inalterado"
PRESERVE = "preservar"  # existe e o comando não toca (arquivo da empresa no create-lib --force)
ACTIONS = (CREATE, OVERWRITE, UNCHANGED, PRESERVE)

MAX_DIFF_LINES = 400  # diff maior que isso é cortado no texto (o JSON leva inteiro)


def unified_diff(old: str, new: str, relative: str) -> str:
    """Diff unificado do arquivo atual (``a/``) para o que seria gravado (``b/``)."""
    return "\n".join(difflib.unified_diff(
        old.splitlines(), new.splitlines(), fromfile=f"a/{relative}", tofile=f"b/{relative}", lineterm="",
    ))


def count_changes(diff: str) -> "tuple[int, int]":
    """Linhas acrescentadas e removidas de um diff unificado."""
    added = removed = 0
    for line in diff.splitlines():
        if line.startswith("+") and not line.startswith("+++"):
            added += 1
        elif line.startswith("-") and not line.startswith("---"):
            removed += 1
    return added, removed


def relative_to(path: Path, base: Optional[Path]) -> str:
    """Caminho para mostrar: relativo à base quando dá, absoluto quando não."""
    if base is not None:
        try:
            return Path(path).resolve().relative_to(Path(base).resolve()).as_posix()
        except ValueError:
            pass
    return str(path)


@dataclass(frozen=True)
class FileChange:
    """Um arquivo no plano: caminho, ação, motivo e o diff (só quando seria sobrescrito)."""

    path: Path
    action: str
    reason: str = ""
    diff: str = ""

    @property
    def counts(self) -> "tuple[int, int]":
        return count_changes(self.diff)

    @property
    def writes(self) -> bool:
        return self.action in (CREATE, OVERWRITE)

    def format(self, base: Optional[Path] = None) -> str:
        added, removed = self.counts
        delta = f" (+{added} -{removed})" if added or removed else ""
        reason = f"  {self.reason}" if self.reason else ""
        return f"  {self.action:<12} {relative_to(self.path, base)}{delta}{reason}"

    def to_dict(self, base: Optional[Path] = None) -> Dict[str, Any]:
        added, removed = self.counts
        return {
            "path": relative_to(self.path, base), "action": self.action, "reason": self.reason,
            "added": added, "removed": removed, "diff": self.diff,
        }


def _read(path: Path) -> Optional[str]:
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return None


def change_for(path: Path, content: str, base: Optional[Path] = None, reason: str = "") -> FileChange:
    """Ação de um arquivo de texto contra o disco: criar, inalterado ou sobrescrever (com diff)."""
    path = Path(path)
    if not path.exists():
        return FileChange(path, CREATE, reason)
    current = _read(path)
    if current == content:
        return FileChange(path, UNCHANGED, reason)
    shown = relative_to(path, base)
    diff = unified_diff(current, content, shown) if current is not None else f"(arquivo binário: {shown})"
    return FileChange(path, OVERWRITE, reason, diff)


def plan_files(files: Mapping[Path, str], base: Optional[Path] = None,
               preserve: Iterable[Path] = (), preserve_reason: str = "") -> List[FileChange]:
    """
    Plano de ``files`` (caminho → conteúdo novo), em ordem de caminho. Os caminhos de
    ``preserve`` que já existem ficam ``preservar`` (não são gravados); os que faltam são criados.
    """
    kept = {Path(p).resolve() for p in preserve}
    plan = []
    for path in sorted(files, key=lambda p: str(p)):
        if Path(path).resolve() in kept and Path(path).exists():
            plan.append(FileChange(Path(path), PRESERVE, preserve_reason))
        else:
            plan.append(change_for(Path(path), files[path], base))
    return plan


def summary(plan: Sequence[FileChange]) -> Dict[str, int]:
    """Quantos arquivos em cada ação (todas as ações aparecem, mesmo com 0)."""
    count = {action: 0 for action in ACTIONS}
    for change in plan:
        count[change.action] = count.get(change.action, 0) + 1
    return count


def summary_line(plan: Sequence[FileChange]) -> str:
    return ", ".join(f"{n} {action}" for action, n in summary(plan).items() if n)


def format_plan(plan: Sequence[FileChange], header: str, base: Optional[Path] = None,
                diffs: bool = True) -> str:
    """Texto do dry-run: cabeçalho, uma linha por arquivo, os diffs e o resumo."""
    lines = [header]
    lines.extend(change.format(base) for change in plan)
    if diffs:
        for change in plan:
            if change.diff:
                diff_lines = change.diff.splitlines()
                if len(diff_lines) > MAX_DIFF_LINES:
                    cut = len(diff_lines) - MAX_DIFF_LINES
                    diff_lines = [*diff_lines[:MAX_DIFF_LINES], f"... (+{plural(cut, 'linha')}; o --json traz o diff inteiro)"]
                lines.extend(diff_lines)
    lines.append(f"dry-run: {summary_line(plan) or 'nenhum arquivo'}. Nada foi gravado.")
    return "\n".join(lines)


def plan_payload(plan: Sequence[FileChange], base: Optional[Path] = None) -> Dict[str, Any]:
    """Bloco ``result`` do ``--json`` de um dry-run."""
    return {"dry_run": True, "files": [c.to_dict(base) for c in plan], "summary": summary(plan)}


__all__ = [
    "ACTIONS", "CREATE", "FileChange", "OVERWRITE", "PRESERVE", "UNCHANGED", "change_for", "count_changes",
    "format_plan", "plan_files", "plan_payload", "relative_to", "summary", "summary_line", "unified_diff",
]
