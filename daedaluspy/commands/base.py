"""
Base dos comandos do CLI.

Cada comando é uma classe ``Command`` com ``name``, ``help``, ``examples``,
``add_arguments(parser)`` e ``execute(args) -> CommandResult``. O ``cli.py`` só
monta o parser e mostra o resultado: em texto (PT-BR) ou em JSON com ``--json``
(ou ``--format json``). Erro nunca sai com código 0.

Códigos de saída (precedência quando há mais de um: 130, 2, 1, 3, 4, 0):
    0    ok
    1    falha de execução (step, fonte ausente, storage, credencial, chave de máscara)
    2    uso incorreto (flag, valor, alvo inexistente, seletor vazio); nada é executado
    3    contrato, regra ou política violados
    4    dado atrasado (freshness)
    130  interrompido (Ctrl-C)
"""
import argparse
import json
import sys
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Dict, Iterable, List, Optional, TextIO, Tuple, Type

from daedaluspy import __version__
from daedaluspy._validation import (  # noqa: F401  (EXIT_* e combine_exit_codes seguem importáveis daqui)
    EXIT_CONTRACT,
    EXIT_FAILURE,
    EXIT_FRESHNESS,
    EXIT_INTERRUPTED,
    EXIT_OK,
    EXIT_USAGE,
    DaedalusError,
    combine_exit_codes,
)
from daedaluspy.commands.parser import DaedalusHelpFormatter
from daedaluspy.project.artifacts import SCHEMA_VERSION, current_invocation, iso, utc_now

_KIND = {
    EXIT_FAILURE: "execução",
    EXIT_USAGE: "uso",
    EXIT_CONTRACT: "contrato",
    EXIT_FRESHNESS: "frescor",
    EXIT_INTERRUPTED: "interrompido",
}
_NOT_DONE = {EXIT_USAGE: "Nada foi executado."}


@dataclass
class ErrorInfo:
    """Um erro em quatro partes: o que, onde, como corrigir e o que não aconteceu."""

    message: str
    exit_code: int = EXIT_FAILURE
    where: Optional[str] = None
    fix: Optional[str] = None
    not_done: Optional[str] = None
    code: Optional[str] = None
    traceback: Optional[str] = None

    @classmethod
    def from_exception(cls, exc: DaedalusError) -> "ErrorInfo":
        return cls(
            message=exc.message, exit_code=exc.exit_code, where=exc.where, fix=exc.fix,
            not_done=exc.not_done, code=exc.code,
        )

    @property
    def kind(self) -> str:
        return _KIND.get(self.exit_code, "erro")

    def format(self) -> str:
        lines = [f"ERRO [{self.kind}] {self.message}"]
        if self.where:
            lines.append(f"  onde:     {self.where}")
        if self.fix:
            lines.append(f"  corrigir: {self.fix}")
        if self.traceback:
            lines.append(self.traceback.rstrip())
        not_done = self.not_done or _NOT_DONE.get(self.exit_code)
        lines.append(f"{not_done + ' ' if not_done else ''}exit {self.exit_code}")
        return "\n".join(lines)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code, "kind": self.kind, "message": self.message, "where": self.where,
            "fix": self.fix, "not_done": self.not_done or _NOT_DONE.get(self.exit_code), "exit_code": self.exit_code,
        }


@dataclass
class CommandResult:
    """O que um comando devolve: mensagem para gente, dados para máquina e o código de saída."""

    message: str = ""
    data: Dict[str, Any] = field(default_factory=dict)
    exit_code: int = EXIT_OK
    warnings: List[str] = field(default_factory=list)
    to_stderr: bool = False  # mensagem de erro vai para o stderr
    errors: List[ErrorInfo] = field(default_factory=list)
    command: str = ""
    quiet: bool = False  # --quiet/-q: no texto, só os erros (o JSON sai inteiro)

    @property
    def ok(self) -> bool:
        return self.exit_code == EXIT_OK

    @classmethod
    def from_error(cls, error: ErrorInfo, data: Optional[Dict[str, Any]] = None) -> "CommandResult":
        return cls(data=data or {}, exit_code=error.exit_code, errors=[error], to_stderr=True)

    def to_dict(self) -> Dict[str, Any]:
        """Envelope do ``--json`` (``schema_version`` 1). ``data`` é apelido de ``result`` e sai na 2.2."""
        invocation = current_invocation()
        return {
            "schema_version": SCHEMA_VERSION,
            "command": self.command or invocation.command,
            "daedaluspy_version": __version__,
            "invocation_id": invocation.invocation_id,
            "generated_at": iso(utc_now()),
            "ok": self.ok,
            "exit_code": self.exit_code,
            "message": self.message,
            "result": self.data,
            "data": self.data,
            "errors": [e.to_dict() for e in self.errors],
            "warnings": list(self.warnings),
        }

    def emit(self, as_json: bool, out: Optional[TextIO] = None, err: Optional[TextIO] = None) -> None:
        """
        JSON inteiro no stdout; ou o resultado no stdout e avisos e erros no stderr. Com
        ``quiet``, o modo texto mostra só os erros (o código de saída não muda).
        """
        out = out or sys.stdout
        err = err or sys.stderr
        if as_json:
            print(json.dumps(self.to_dict(), ensure_ascii=False, indent=2, default=str), file=out)
            return
        if not self.quiet:
            for warning in self.warnings:
                print(f"AVISO: {warning}", file=err)
        if self.message and not (self.quiet and not self.to_stderr):
            print(self.message, file=err if self.to_stderr else out)
        for error in self.errors:
            print(error.format(), file=err)


def _json_default(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"{type(value).__name__} não é serializável")


class Command(ABC):
    """Um subcomando do ``daedaluspy``."""

    name: ClassVar[str] = ""
    help: ClassVar[str] = ""
    description: ClassVar[str] = ""  # texto longo do --help; sem ele, vale o help
    examples: ClassVar[Tuple[str, ...]] = ()
    formats: ClassVar[Tuple[str, ...]] = ("text", "json")

    @abstractmethod
    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        """Declara os argumentos do comando."""

    @abstractmethod
    def execute(self, args: argparse.Namespace) -> CommandResult:
        """Faz o trabalho e devolve o resultado. Erro de uso levanta ``DaedalusError``."""

    def run(self, args: Any) -> CommandResult:
        """Apelido de ``execute`` (compatível com os testes da 1.x)."""
        return self.execute(args)

    @classmethod
    def epilog(cls) -> Optional[str]:
        return examples_epilog(cls.examples)

    @classmethod
    def register(cls, subparsers: Any) -> argparse.ArgumentParser:
        parser: argparse.ArgumentParser = subparsers.add_parser(
            cls.name, help=cls.help, description=cls.description or cls.help, epilog=cls.epilog(),
            formatter_class=DaedalusHelpFormatter,
        )
        command = cls()
        command.add_arguments(parser)
        add_common_arguments(parser, cls.formats)
        parser.set_defaults(command=command)
        return parser


class CommandGroup:
    """
    Grupo de subcomandos (``docs``, ``privacy``, ``governance``, ``audit``): o ``--help`` do
    grupo também tem descrição e ``Exemplos:``. As flags comuns ficam nos subcomandos.
    """

    name: ClassVar[str] = ""
    aliases: ClassVar[Tuple[str, ...]] = ()  # nomes antigos que continuam valendo
    help: ClassVar[str] = ""
    description: ClassVar[str] = ""
    examples: ClassVar[Tuple[str, ...]] = ()
    subcommands: ClassVar[Tuple[Type[Command], ...]] = ()

    @classmethod
    def register(cls, subparsers: Any) -> argparse.ArgumentParser:
        parser: argparse.ArgumentParser = subparsers.add_parser(
            cls.name, aliases=list(cls.aliases), help=cls.help, description=cls.description or cls.help, epilog=examples_epilog(cls.examples),
            formatter_class=DaedalusHelpFormatter,
        )
        children = parser.add_subparsers(dest=f"{cls.name}_command", required=True, metavar="<subcomando>")
        for command in cls.subcommands:
            command.register(children)
        return parser


def examples_epilog(examples: Iterable[str]) -> Optional[str]:
    """Bloco ``Exemplos:`` do ``--help`` (UX-17)."""
    lines = list(examples)
    if not lines:
        return None
    return "Exemplos:\n" + "\n".join(f"  {line}" for line in lines)


def add_common_arguments(parser: argparse.ArgumentParser, formats: Tuple[str, ...] = ("text", "json")) -> None:
    """
    Flags que todo comando aceita: --json/--format, -q/--quiet, -v/--verbose, --no-color e
    --project-dir (apelido de --root).
    """
    parser.add_argument("--json", action="store_true", dest="as_json", help="Saída em JSON (atalho de --format json)")
    parser.add_argument("--format", dest="output_format", choices=formats, default=None,
                        help=f"Formato da saída: {', '.join(formats)} (padrão: text)")
    parser.add_argument("-q", "--quiet", action="store_true",
                        help="Só erros: não mostra resultado, avisos nem progresso em texto (o exit não muda)")
    parser.add_argument("-v", "--verbose", action="store_true", help="Mostra o traceback em erro inesperado")
    parser.add_argument("--no-color", dest="no_color", action="store_true", help="Sem cor (a saída já não usa cor)")
    has_root = any("--root" in action.option_strings for action in parser._actions)
    if has_root and not any("--project-dir" in action.option_strings for action in parser._actions):
        parser.add_argument("--project-dir", dest="root", default=argparse.SUPPRESS,
                            help="Pasta do projeto (apelido de --root)")


def output_format(args: Any) -> str:
    """Formato pedido: ``--json`` vale ``json``; senão ``--format`` ou ``text``."""
    if getattr(args, "as_json", False):
        return "json"
    return getattr(args, "output_format", None) or "text"


def quiet(args: Any) -> bool:
    """``--quiet``/``-q`` (no comando ou antes dele) ou ``--json``: nada de progresso no stderr."""
    return bool(getattr(args, "quiet", False) or getattr(args, "quiet_global", False)
                or getattr(args, "as_json", False))


def arg(args: Any, name: str, default: Any = None) -> Any:
    """Lê um argumento opcional (objetos de teste podem não ter todos os atributos)."""
    return getattr(args, name, default)


def as_paths(items: Dict[str, Any]) -> Dict[str, Any]:
    """Converte ``Path`` em texto para o JSON."""
    converted: Dict[str, Any] = json.loads(json.dumps(items, default=_json_default))
    return converted


def usage_error(message: str, **parts: Any) -> DaedalusError:
    """Erro de uso (exit 2): nada é executado."""
    return DaedalusError(message, exit_code=EXIT_USAGE, **parts)
