"""
Saída do CLI: codificação fora de UTF-8 (AUD-10, UX-12, UX-14), ajuda em português com
"Exemplos:" em todo comando e grupo, e ``--quiet`` (AUD-16, UX-03, UX-17).
"""
import argparse
import contextlib
import io
import os
import shlex
import subprocess
import sys

import pytest

from daedaluspy._console import ascii_of, make_safe
from daedaluspy._validation import DaedalusError
from daedaluspy.cli import build_parser, main
from tests.governance_helpers import copy_example
from tests.test_example_vendas import MASK_KEY

ENGLISH = ("usage:", "options:", "positional arguments", "optional arguments", "show this help",
           "show program's version")


@pytest.fixture
def example(tmp_path, monkeypatch):
    return copy_example(tmp_path, monkeypatch, MASK_KEY)


def _cli(args, cwd, encoding):
    env = {**os.environ, "PYTHONIOENCODING": encoding}
    return subprocess.run([sys.executable, "-m", "daedaluspy", *args], cwd=cwd, env=env, capture_output=True,
                          timeout=300)


# ---------------------------------------------------------------------------
# AUD-10: cp1252 e ascii não quebram
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("encoding", ["cp1252", "ascii"])
def test_lineage_and_check_survive_non_utf8_stdout(example, encoding):
    lineage = _cli(["lineage", "VendaCliente"], example, encoding)
    assert lineage.returncode == 0, lineage.stderr.decode(encoding, "replace")
    assert b"<- vendas_venda_cliente_clear" in lineage.stdout
    check = _cli(["check"], example, encoding)
    assert check.returncode == 0, check.stderr.decode(encoding, "replace")
    assert b"vendas_venda_cliente_clear -> VendaCliente" in check.stdout
    for result in (lineage, check):
        both = result.stdout + result.stderr
        assert b"Traceback" not in both and b"UnicodeEncodeError" not in both


def test_cp1252_keeps_accents_it_has(example):
    """Acento que o cp1252 tem continua acento; só o símbolo que falta vira ASCII."""
    result = _cli(["lineage", "VendaCliente"], example, "cp1252")
    assert "consumidores: nenhum".encode("cp1252") in result.stdout
    text = _cli(["--help"], example, "cp1252").stdout.decode("cp1252")
    assert "Exemplos:" in text and "governança" in text


def test_ascii_of_and_make_safe():
    assert ascii_of("a → b ← c · ✓ é 中") == "a -> b <- c - OK e ?"
    stream = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", newline="\n")
    make_safe(stream)
    stream.write("→ ação ✓\n")
    stream.flush()
    assert stream.buffer.getvalue().decode("cp1252") == "-> ação OK\n"
    utf8 = io.TextIOWrapper(io.BytesIO(), encoding="utf-8")
    make_safe(utf8, io.StringIO())  # UTF-8 e StringIO ficam como estão
    assert utf8.errors == "strict"


def test_write_failure_goes_through_error_format(example, monkeypatch, capsys):
    """Erro inesperado na escrita da saída: exit 1 no formato único, sem traceback."""
    class Broken(io.StringIO):
        def write(self, text):
            raise OSError("disco cheio")

    monkeypatch.chdir(example)
    with contextlib.redirect_stdout(Broken()), pytest.raises(SystemExit) as info:
        main(["ls"])
    assert info.value.code == 1
    err = capsys.readouterr().err
    assert "ERRO [execucao] nao consegui escrever a saida" in err and "OUTPUT_FAILED" not in err
    assert "Traceback" not in err and "exit 1" in err


# ---------------------------------------------------------------------------
# AUD-16: ajuda em português, "Exemplos:" em tudo e exemplos que o parser aceita
# ---------------------------------------------------------------------------
def _parsers(parser, path=("daedaluspy",)):
    yield path, parser
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                yield from _parsers(child, (*path, name))


ALL_PARSERS = list(_parsers(build_parser()))


@pytest.mark.parametrize("path, parser", ALL_PARSERS, ids=[" ".join(p) for p, _ in ALL_PARSERS])
def test_every_help_is_portuguese_with_examples(path, parser):
    text = parser.format_help()
    assert "Exemplos:" in text, " ".join(path)
    assert text.startswith("uso: ") and "-h, --help" in text and "Mostra esta ajuda e sai" in text
    for english in ENGLISH:
        assert english not in text, (path, english)


def test_help_groups_every_command_once():
    """O --help separa os comandos por seção; comando novo sem seção quebra aqui."""
    from daedaluspy.commands import SECTIONS

    listed = [name for _, names in SECTIONS for name in names]
    commands = next(a for a in build_parser()._actions if isinstance(a, argparse._SubParsersAction)).choices
    names = {command.prog: name for name, command in reversed(commands.items())}.values()  # sem os nomes antigos (lgpd)
    assert sorted(listed) == sorted(names)
    text = build_parser().format_help()
    positions = [text.index(f"  {title}:\n") for title, _ in SECTIONS]
    assert positions == sorted(positions)


def _example_argv(line):
    """Comando do exemplo sem comentário, sem o que vem antes do pipe e sem o 'daedaluspy'."""
    command = line.split("#", 1)[0].split("|")[-1].split(">", 1)[0].split("&&", 1)[0].strip()
    parts = shlex.split(command)
    return parts[1:] if parts and parts[0] == "daedaluspy" else None


def test_every_example_parses():
    """Os exemplos do --help são comandos reais: o parser aceita todos."""
    checked = 0
    for path, parser in ALL_PARSERS:
        epilog = parser.epilog or ""
        for line in epilog.splitlines()[1:]:
            argv = _example_argv(line)
            if not argv or any("<" in part for part in argv):
                continue
            try:
                build_parser().parse_args(argv)
            except SystemExit as exc:  # --help
                assert exc.code == 0, line
            except DaedalusError as exc:  # pragma: no cover - mensagem do assert
                pytest.fail(f"{' '.join(path)}: exemplo não parseia: {line!r}: {exc.message}")
            checked += 1
    assert checked > 60


def test_argparse_errors_in_portuguese(cli_runner):
    result = cli_runner(["create-data"])
    assert result["returncode"] == 2
    err = result["stderr"]
    assert "faltam os argumentos obrigatórios" in err and "onde:     daedaluspy create-data" in err
    result = cli_runner(["ls", "--depth", "x"])
    assert result["returncode"] == 2 and "argumentos não reconhecidos" in result["stderr"]


# ---------------------------------------------------------------------------
# --quiet / -q
# ---------------------------------------------------------------------------
def test_quiet_hides_result_and_warnings_keeps_errors(example, cli_runner):
    loud = cli_runner(["check"], cwd=example)
    assert loud["returncode"] == 0 and loud["stdout"]
    for argv in (["check", "-q"], ["check", "--quiet"], ["-q", "check"]):
        quiet = cli_runner(argv, cwd=example)
        assert quiet["returncode"] == 0 and quiet["stdout"] == "" and quiet["stderr"] == "", argv
    error = cli_runner(["-q", "show", "Clinete", "--date", "2026-12-18"], cwd=example)
    assert error["returncode"] == 2 and "Você quis dizer 'Cliente'?" in error["stderr"]
    as_json = cli_runner(["check", "-q", "--json"], cwd=example)
    assert as_json["returncode"] == 0 and '"command": "check"' in as_json["stdout"]
