# daedaluspy-template: base/cli.py v2.4.0 sha256:5672d47909bcdfdb
"""A linha de comando do main: argparse em português e saída que não quebra fora de UTF-8."""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import date
from typing import (
    TYPE_CHECKING,
    Any,
    Mapping,
    Optional,
    Sequence,
)

from corp_data.data.base.columns import (
    ContractError,
)
from corp_data.tools.logger.redact import (
    Identifier,
    scrub_text,
)

from .config import _closed_error, guarded_text, own_error
from .errors import DataCheckFailed, FilesFailed, MissingDateReference, OwnershipMissing, StepFailed, UnknownFile

if TYPE_CHECKING:
    from .config import Source


EXIT_INTERRUPTED = 130


_ARGPARSE_PT = (
    ("the following arguments are required", "faltam os argumentos obrigatórios"),
    ("unrecognized arguments", "argumentos não reconhecidos"),
    ("expected one argument", "espera um valor"),
    ("ambiguous option", "opção ambígua"),
    ("could match", "pode ser"),
    ("argument ", "argumento "),
)


class _HelpFormatter(argparse.HelpFormatter):
    def add_usage(self, usage: Any, actions: Any, groups: Any, prefix: Optional[str] = None) -> None:
        super().add_usage(usage, actions, groups, "uso: " if prefix is None else prefix)


class _ArgumentParser(argparse.ArgumentParser):
    """``ArgumentParser`` do ``main`` em português. Erro de uso sai com 2, com o exemplo."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(add_help=False, formatter_class=_HelpFormatter, **kwargs)
        self._positionals.title = "argumentos"
        self._optionals.title = "opções"
        self.add_argument("-h", "--help", action="help", default=argparse.SUPPRESS, help="mostra esta ajuda e sai")

    def error(self, message: str) -> Any:
        for english, portuguese in _ARGPARSE_PT:
            message = message.replace(english, portuguese)
        self.print_usage(sys.stderr)
        self.exit(
            2, f"{self.prog}: erro de uso: {message}\n  ex.: {self.prog} --date 2026-12-18\nNada foi executado.\n"
        )


def _safe_output() -> None:
    """Fora de UTF-8 (cp1252 no Windows, ascii), caractere que falta vira '?' em vez de UnicodeEncodeError."""
    for stream in (sys.stdout, sys.stderr):
        encoding = str(getattr(stream, "encoding", "") or "").lower().replace("_", "-")
        if encoding and not encoding.startswith("utf") and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(errors="replace")
            except (OSError, ValueError):  # stream fechado: segue com o que tem
                continue


@dataclass(frozen=True)
class _InputFile:
    """Um arquivo de entrada de Source.each_file."""

    day: date
    name: str
    path: str
    entity: Any
    key: str = ""
    shown_path: str = ""


def _external(source: Source) -> bool:
    """A fonte traz dado de fora do lake mascarado: entidade do raw ou serviço (AUD-53)."""
    if source.kind == "service":
        return True
    return bool(source.entity is not None and source.entity.sample().tier == "raw")


def _describe_failure(
    exc: BaseException,
    source_paths: Optional[Mapping[str, str]] = None,
    identifiers: Sequence[Identifier] = (),
    raw_file: Optional[str] = None,
) -> str:
    if isinstance(exc, FilesFailed):
        return f"FALHOU: {exc}"
    if isinstance(exc, StepFailed):
        position = f"{exc.number}/{exc.total} " if exc.number is not None else ""
        return f"FALHOU no step {position}{exc.step}: {exc.result.error}"
    if isinstance(exc, ContractError):
        return scrub_text(f"FALHOU na validação do contrato: {exc}", identifiers)
    if isinstance(exc, OwnershipMissing):  # sem scrub: o texto só tem o que vem do código (ver OwnershipMissing)
        return f"FALHOU na governança: {exc}"
    if raw_file is not None and not own_error(exc):  # a conta do Spark pode falhar só aqui, com o valor
        return f"FALHOU: {_closed_error(exc, raw_file, None, identifiers)}"
    return f"FALHOU: {guarded_text(exc, source_paths, identifiers)}"


def _exit_code(exc: BaseException) -> int:
    """0 ok, 1 execução, 2 uso (data ausente, arquivo fora da janela), 3 contrato ou entidade sem dono."""
    if isinstance(exc, (FilesFailed, OwnershipMissing)):
        return exc.exit_code
    if isinstance(exc, (UnknownFile, MissingDateReference)):
        return 2
    if isinstance(exc, ContractError):
        return 3
    if isinstance(exc, StepFailed) and isinstance(exc.cause, (DataCheckFailed, ContractError)):
        return 3
    return 1
