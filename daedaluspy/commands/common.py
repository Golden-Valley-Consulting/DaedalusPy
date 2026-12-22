"""Peças comuns dos comandos de grafo: flags de seleção, carga do projeto, datas e tabelas."""
import argparse
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_USAGE, arg
from daedaluspy.project.project import Project

DATE_EXAMPLE = "2026-12-18"
DATETIME_EXAMPLE = "2026-12-18T09:05"


def add_project_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual; apelido: --project-dir)")


def add_select_arguments(parser: argparse.ArgumentParser) -> None:
    """``--select/-s`` e ``--exclude`` com a gramática do seletor (aceitam vários valores)."""
    parser.add_argument("-s", "--select", nargs="+", default=None, metavar="SELETOR",
                        help="Nós escolhidos: nome, tier:, tag:, owner:, +X, X+, 'a b' (união), 'a,b' (interseção)")
    parser.add_argument("--exclude", nargs="+", default=None, metavar="SELETOR", help="Remove nós da seleção")


def load_project(args: Any, libs_required: bool = False) -> Project:
    """
    O projeto a partir de ``--root``/``--project-dir``. Sem lib nem pipeline: erro de uso (2).
    ``libs_required`` (privacidade, governança, auditoria): sem lib também é 2, e entidade que não
    carrega falha alto (1) em vez de sumir do escopo.
    """
    root = Path(arg(args, "root", ".") or ".")
    project = Project.load(root, require=not libs_required)
    if not libs_required:
        return project
    if not project.manifest.libs:
        raise DaedalusError(f"nenhuma lib encontrada a partir de {root.resolve()}.", exit_code=EXIT_USAGE,
                            code="PROJECT_EMPTY", where=str(root.resolve()), not_done="Nada foi lido nem gravado.",
                            fix="daedaluspy create-lib <nome> ou informe --project-dir <pasta>")
    broken = [e for e in project.manifest.entities if e.instance is None]
    if broken:
        names = ", ".join(f"{e.lib}.{e.class_name}" for e in broken)
        raise DaedalusError(f"entidade(s) que não carregam: {names}.", code="ENTITY_BROKEN", where=names,
                            fix="daedaluspy check (mostra o erro de cada uma)", not_done="Nada foi lido nem gravado.")
    return project


def selection_args(args: Any, positional: Optional[str] = None) -> List[str]:
    """Junta o alvo posicional (se houver) e o ``--select``."""
    parts: List[str] = []
    if positional and arg(args, positional):
        value = arg(args, positional)
        parts.extend(value if isinstance(value, list) else [value])
    parts.extend(arg(args, "select") or [])
    return parts


def _date_error(message: str, flag: str, example: str, code: str) -> DaedalusError:
    return DaedalusError(message, exit_code=EXIT_USAGE, code=code, where=flag, fix=f"{flag} {example}",
                         not_done="Nada foi executado.")


def parse_date(value: Optional[str], flag: str = "--date") -> date:
    """Data ISO 8601 (``2026-12-18``). Inválida ou ausente: erro de uso com exemplo."""
    if not value:
        raise _date_error(f"{flag} é obrigatório (nada de data escondida).", flag, DATE_EXAMPLE, "DATE_REQUIRED")
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise _date_error(f"{flag} '{value}' inválida; use AAAA-MM-DD.", flag, DATE_EXAMPLE, "DATE_INVALID") from exc


def parse_optional_date(value: Optional[str], flag: str) -> Optional[date]:
    """Como ``parse_date``, para flag opcional: sem valor, ``None``."""
    return None if value is None else parse_date(value, flag)


TODAY_UTC = "today_utc"
FROM_FLAG = "flag"


@dataclass(frozen=True)
class ReferenceDate:
    """
    Data de referência de um comando em que ``--date`` é opcional (``audit lake``, ``governance export``).

    Sem a flag, a data é a de hoje em UTC, e isso fica explícito: ``label`` vai na saída de texto e
    ``to_dict()`` no JSON, com ``date_reference_source`` = ``today_utc`` ou ``flag``. Nada de ``now()``
    escondido: quem lê a saída sabe que data o comando usou e de onde ela veio.
    """

    value: date
    source: str
    flag: str = "--date"

    @classmethod
    def from_args(cls, raw: Optional[str], flag: str = "--date", today: Optional[date] = None) -> "ReferenceDate":
        if raw is not None:
            return cls(parse_date(raw, flag), FROM_FLAG, flag)
        return cls(today or datetime.now(timezone.utc).date(), TODAY_UTC, flag)

    @property
    def label(self) -> str:
        """``2026-12-20 (hoje, UTC: sem --date)`` ou ``2026-12-18 (--date)``."""
        if self.source == TODAY_UTC:
            return f"{self.value.isoformat()} (hoje, UTC: sem {self.flag}; fixe com {self.flag} AAAA-MM-DD)"
        return f"{self.value.isoformat()} ({self.flag})"

    def to_dict(self) -> Dict[str, str]:
        return {"date_reference": self.value.isoformat(), "date_reference_source": self.source}


def parse_moment(value: Optional[str], flag: str = "--date") -> datetime:
    """Data ou data e hora ISO 8601 (``2026-12-18`` ou ``2026-12-18T09:05``)."""
    if not value:
        raise _date_error(f"{flag} é obrigatório (nada de data escondida).", flag, DATE_EXAMPLE, "DATE_REQUIRED")
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise _date_error(f"{flag} '{value}' inválida; use AAAA-MM-DD ou AAAA-MM-DDTHH:MM.", flag, DATETIME_EXAMPLE,
                      "DATE_INVALID")


def table(rows: Sequence[Sequence[Any]], headers: Sequence[str]) -> str:
    """Tabela de texto alinhada (sem cor)."""
    text_rows = [[("" if cell is None else str(cell)) for cell in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in text_rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    lines = ["  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)).rstrip()]
    lines.extend("  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)).rstrip() for row in text_rows)
    return "\n".join(lines)


def fmt_int(value: int) -> str:
    """Número no formato pt-BR: 12.480."""
    return f"{value:,}".replace(",", ".")


def fmt_seconds(value: float) -> str:
    return f"{value:.1f}s".replace(".", ",")


def summary_line(ok: int, warn: int, error: int, skipped: int) -> str:
    return f"OK={ok} AVISO={warn} ERRO={error} PULADO={skipped}"
