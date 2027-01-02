"""
Parser do CLI em português: ``uso:``, ``argumentos``, ``opções``, ``-h`` e as mensagens de
erro do argparse (regra 12). Erro de uso vira ``DaedalusError`` com exit 2, para o texto e o
JSON saírem no formato único. Subcomandos herdam a classe (``add_subparsers`` usa o tipo do
parser pai).
"""
import argparse
import re
from typing import Any, NoReturn, Optional, Sequence

from daedaluspy._validation import DaedalusError, did_you_mean

EXIT_USAGE = 2
HELP_TEXT = "Mostra esta ajuda e sai"
_ARGUMENT = re.compile(r"argument ([^:]+):")
_INVALID_CHOICE = re.compile(r"invalid choice: '(?P<value>[^']*)' \(choose from (?P<options>.*)\)")

# Na ordem: as frases mais longas antes das que elas contêm.
ARGPARSE_PT = (
    ("the following arguments are required", "faltam os argumentos obrigatórios"),
    ("unrecognized arguments", "argumentos não reconhecidos"),
    ("ambiguous option", "opção ambígua"),
    ("could match", "pode ser"),
    ("one of the arguments", "um dos argumentos"),
    (" is required", " é obrigatório"),
    ("invalid choice", "opção inválida"),
    ("choose from", "escolha entre"),
    ("expected at least one argument", "espera pelo menos um valor"),
    ("expected at most one argument", "espera no máximo um valor"),
    ("expected one argument", "espera um valor"),
    ("not allowed with argument", "não pode ser usado junto com"),
    ("ignored explicit argument", "argumento explícito ignorado"),
    ("invalid int value", "número inteiro inválido"),
    ("invalid float value", "número decimal inválido"),
    ("argument ", "argumento "),
)
_EXPECTED_N = re.compile(r"expected (\d+) arguments?")
_INVALID_TYPE = re.compile(r"invalid (\w+) value")


def translate(message: str) -> str:
    """Mensagem de erro do argparse em português."""
    for english, portuguese in ARGPARSE_PT:
        message = message.replace(english, portuguese)
    message = _EXPECTED_N.sub(lambda m: f"espera {m.group(1)} valor(es)", message)
    return _INVALID_TYPE.sub(lambda m: f"valor inválido para {m.group(1)}", message)


class DaedalusHelpFormatter(argparse.RawDescriptionHelpFormatter):
    """Ajuda com ``uso:`` e o epílogo (``Exemplos:``) como foi escrito."""

    def add_usage(self, usage: Optional[str], actions: Any, groups: Any, prefix: Optional[str] = None) -> None:
        super().add_usage(usage, actions, groups, "uso: " if prefix is None else prefix)

    def _format_action(self, action: argparse.Action) -> str:
        """Subcomandos com ``sections`` (``((título, (comando, ...)), ...)``) saem separados por seção."""
        sections = getattr(action, "sections", None)
        if not sections:
            return super()._format_action(action)
        commands = {child.dest: child for child in action._get_subactions()}  # type: ignore[attr-defined]
        parts = []
        for title, names in sections:
            parts.append(f"{' ' * self._current_indent}{title}:\n")
            self._indent()
            parts.extend(super(DaedalusHelpFormatter, self)._format_action(commands[name]) for name in names)
            self._dedent()
            parts.append("\n")
        return "".join(parts)


class DaedalusArgumentParser(argparse.ArgumentParser):
    """``ArgumentParser`` em português; erro de uso levanta ``DaedalusError`` (exit 2)."""

    def __init__(self, **kwargs: Any) -> None:
        add_help = bool(kwargs.pop("add_help", True))
        kwargs["formatter_class"] = DaedalusHelpFormatter
        super().__init__(add_help=False, **kwargs)
        self._positionals.title = "argumentos"
        self._optionals.title = "opções"
        if add_help:
            self.add_argument("-h", "--help", action="help", default=argparse.SUPPRESS, help=HELP_TEXT)

    def _get_formatter(self, *args: Any, **kwargs: Any) -> argparse.HelpFormatter:
        # O argparse do Python 3.15 passa a saída (file) para decidir se usa cor.
        # Quem trocar o formatter_class depois de criar o parser continua com a ajuda em português.
        if not (isinstance(self.formatter_class, type) and issubclass(self.formatter_class, DaedalusHelpFormatter)):
            self.formatter_class = DaedalusHelpFormatter
        return super()._get_formatter(*args, **kwargs)

    def error(self, message: str) -> NoReturn:
        argument = _ARGUMENT.match(message)
        where = f"{self.prog} {argument.group(1)}" if argument else self.prog
        choice = _INVALID_CHOICE.search(message)
        if choice:  # 'buidl' → "Você quis dizer 'build'?", sem a lista inteira de opções
            options: Sequence[str] = re.findall(r"'([^']*)'", choice["options"])
            label = message.split(":", 1)[0]
            message = f"{label}: '{choice['value']}' não existe.{did_you_mean(choice['value'], options, 'Opções')}"
        raise DaedalusError(
            f"{self.prog}: {translate(message)}", exit_code=EXIT_USAGE, where=where, fix=f"{self.prog} --help",
            code="USAGE",
        )


__all__ = ["ARGPARSE_PT", "DaedalusArgumentParser", "DaedalusHelpFormatter", "HELP_TEXT", "translate"]
