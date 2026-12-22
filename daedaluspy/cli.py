"""
Entrypoint do CLI ``daedaluspy``: monta o parser a partir de
``daedaluspy.commands`` e mostra o resultado. Os comandos moram em
``daedaluspy/commands/<grupo>.py``.

Todo erro sai no mesmo formato (o que falhou, onde, como corrigir, o que não
aconteceu), sem traceback, a menos que se passe ``--verbose`` ou
``DAEDALUSPY_DEBUG=1``. Ctrl-C sai com 130.
"""
import argparse
import contextlib
import os
import re
import sys
import traceback
from typing import Any, List, Optional

from daedaluspy import __version__
from daedaluspy._console import ascii_of, make_safe
from daedaluspy._validation import DaedalusError, describe_exception, scrub, storage_error
from daedaluspy.commands import register_all
from daedaluspy.commands.base import (
    EXIT_FAILURE,
    EXIT_INTERRUPTED,
    EXIT_USAGE,
    CommandResult,
    ErrorInfo,
    combine_exit_codes,
)
from daedaluspy.commands.parser import ARGPARSE_PT as _ARGPARSE_PT  # noqa: F401  (compatível com quem importava daqui)
from daedaluspy.commands.parser import DaedalusArgumentParser
from daedaluspy.project.artifacts import new_invocation
from daedaluspy.project.reader import undeclared_warnings

DEBUG_ENV = "DAEDALUSPY_DEBUG"
_UNDERSCORE_FLAG = re.compile(r"^--([a-z0-9]+(?:_[a-z0-9]+)+)(=.*)?$")


def build_parser() -> argparse.ArgumentParser:
    parser = DaedalusArgumentParser(
        prog="daedaluspy",
        description="DaedalusPy: bibliotecas de dados, entidades e pipelines com contrato e governança.",
        epilog=(
            "Exemplos:\n"
            "  daedaluspy create-lib corp_data\n"
            "  daedaluspy check\n"
            "  daedaluspy run vendas_venda_cliente_clear --date 2026-12-18\n"
            "  daedaluspy ls --select tier:clear\n"
            "  daedaluspy -q build --select tier:clear --date 2026-12-18\n"
            "  daedaluspy <comando> --help"
        ),
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}", help="Mostra a versão e sai")
    parser.add_argument("-q", "--quiet", dest="quiet_global", action="store_true",
                        help="Só erros: vale para qualquer comando (o mesmo que -q depois do comando)")
    subparsers = parser.add_subparsers(dest="command_name", required=True, metavar="<comando>",
                                       title="comandos")
    register_all(subparsers)
    return parser


def _wants_json(argv: List[str]) -> bool:
    if "--json" in argv:
        return True
    return any(a == "--format=json" or (a == "--format" and argv[i + 1: i + 2] == ["json"]) for i, a in enumerate(argv))


def _deprecated_flags(argv: List[str]) -> List[str]:
    """Flags com '_' (forma antiga): continuam aceitas por uma versão, com aviso."""
    warnings = []
    for item in argv:
        match = _UNDERSCORE_FLAG.match(item)
        if match:
            warnings.append(f"--{match.group(1)} está descontinuada; use --{match.group(1).replace('_', '-')}.")
    return warnings


def _quiet(args: Optional[argparse.Namespace], argv: List[str]) -> bool:
    if args is None:  # erro de uso antes de montar os argumentos: o erro sai de qualquer jeito
        return "-q" in argv or "--quiet" in argv
    return bool(getattr(args, "quiet", False) or getattr(args, "quiet_global", False))


def _debug(args: Optional[argparse.Namespace]) -> bool:
    return bool(os.environ.get(DEBUG_ENV)) or bool(getattr(args, "verbose", False))


def _verbose_log(enabled: bool) -> Any:
    """
    ``--verbose``: durante o comando, o log ``daedalus.verbose`` da lib vai para o stderr de agora.
    É onde sai, limpo e truncado, o texto da exceção de um step que leu o arquivo de origem aberto
    (AUD-37), de leitura do arquivo de origem (AUD-45) e de tipo (AUD-44); nunca é gravado. O log
    não propaga para o root (AUD-46), e no fim do comando o handler sai.
    """
    from daedaluspy.lib_template.tools.logger.redact import verbose_to_stderr

    return verbose_to_stderr(enabled)


def run(argv: Optional[List[str]] = None) -> CommandResult:
    """Roda um comando e devolve o resultado (sem sair do processo)."""
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = build_parser()
    if not argv:
        new_invocation("")
        commands = "create-lib, create-domain, create-data, create-pipeline, check, seed, run, show, ..."
        return CommandResult.from_error(ErrorInfo(
            message=f"informe um comando ({commands}).", exit_code=EXIT_USAGE,
            fix="daedaluspy --help", code="USAGE",
        ))
    args: Optional[argparse.Namespace] = None
    bytecode = sys.dont_write_bytecode
    hidden: List[str] = []
    try:
        args = parser.parse_args(argv)
        new_invocation(args.command_name)
        if getattr(args, "dry_run", False):
            sys.dont_write_bytecode = True  # dry-run não toca em nada: nem o __pycache__ da lib e dos pipelines
        with _verbose_log(_debug(args)), undeclared_warnings(hidden):  # coluna fora do contrato: AVISO no
            result: CommandResult = args.command.execute(args)  # stderr e no --json, nunca o aviso cru (AUD-20)
    except DaedalusError as exc:
        if args is None:
            new_invocation(argv[0] if argv and not argv[0].startswith("-") else "")
        result = CommandResult.from_error(ErrorInfo.from_exception(exc))
    except KeyboardInterrupt:
        result = CommandResult.from_error(ErrorInfo(
            message="interrompido (Ctrl-C).", exit_code=EXIT_INTERRUPTED, code="INTERRUPTED",
            not_done="O que estava em andamento foi abandonado; o run_results.json registra até onde foi.",
        ))
    except Exception as exc:  # erro inesperado: mensagem curta; traceback só com --verbose
        storage = storage_error(exc, not_done="O comando parou no primeiro erro de storage.")
        if storage is not None:  # container, permissão ou rede: erro de domínio, não "erro interno"
            result = CommandResult.from_error(ErrorInfo.from_exception(storage))
        else:
            result = CommandResult.from_error(ErrorInfo(
                message=f"erro interno: {describe_exception(exc)}", exit_code=EXIT_FAILURE, code="INTERNAL",
                fix="rode de novo com --verbose (ou DAEDALUSPY_DEBUG=1) para ver o traceback",
                traceback=scrub(traceback.format_exc()) if _debug(args) else None,
            ))
    finally:
        sys.dont_write_bytecode = bytecode
    result.warnings = _deprecated_flags(argv) + result.warnings + [w for w in hidden if w not in result.warnings]
    result.quiet = _quiet(args, argv)
    if args is not None:
        result.command = args.command_name
    return result


def _write_failed(exc: Exception, result: CommandResult) -> int:
    """A escrita da saída quebrou (codificação, disco cheio): erro no formato único, sem traceback."""
    error = ErrorInfo(
        message=f"não consegui escrever a saída: {describe_exception(exc)}", exit_code=EXIT_FAILURE,
        code="OUTPUT_FAILED", where="stdout/stderr", fix="redirecione a saída para um arquivo ou use --json",
        not_done="O comando terminou; só a saída ficou incompleta.",
    )
    text = ascii_of(error.format()) + "\n"
    with contextlib.suppress(Exception):  # stderr também quebrado: só resta o código de saída
        sys.stderr.write(text)
        sys.stderr.flush()
    return combine_exit_codes([result.exit_code, EXIT_FAILURE])


def main(argv: Optional[List[str]] = None) -> int:
    """Roda um comando. Sai com o código do resultado quando ele não é 0."""
    argv = list(sys.argv[1:] if argv is None else argv)
    make_safe(sys.stdout, sys.stderr)  # cp1252 ou ascii: símbolo que falta cai para ASCII (UX-12)
    result = run(argv)
    as_json = _wants_json(argv)
    code = result.exit_code
    try:
        result.emit(as_json)
    except BrokenPipeError:  # saída cortada por quem lê (ex.: `| head`)
        sys.stderr.close()
    except Exception as exc:  # noqa: BLE001  (qualquer falha de escrita sai no formato único)
        code = _write_failed(exc, result)
    if code:
        sys.exit(code)
    return 0


if __name__ == "__main__":  # pragma: no cover
    main()

__all__ = ["DaedalusArgumentParser", "build_parser", "main", "run"]
