"""A documentação funciona: links e âncoras existem, todo comando parseia e os guias rodam inteiros."""
import os
import re
import shlex
import shutil
import subprocess
import sys
import unicodedata
from pathlib import Path

import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.cli import build_parser

ROOT = Path(__file__).resolve().parent.parent
GUIDES = ["ai_agents.md", "getting_started.md", "overview.md", "personal_data.md", "privacy_laws.md", "tables.md"]
# o que as páginas de assunto já esperam pronto: a lib e o domínio dos Primeiros passos
_LIB = ("daedaluspy create-lib corp_data\n"
        'daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br '
        '--steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br\n')
READMES = {"README.md": "## Quick start", "README.pt-BR.md": "## Início rápido"}
PAGES = sorted([*(ROOT / "docs").glob("*.md"), *(ROOT / name for name in READMES), ROOT / "CONTRIBUTING.md",
                ROOT / "examples" / "vendas" / "README.md"])
_FENCE = re.compile(r"^```(\w*)\n(.*?)^```", re.MULTILINE | re.DOTALL)
_END = ("&&", "|", ">", ";", "&")
_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
_REPO_LINK = re.compile(r"^https://github\.com/Golden-Valley-Consulting/DaedalusPy/(?:blob|tree)/main/")
_DOC_TEST = re.compile(r"(?:<!-- doc-test: (?P<kind>arquivo|diff|saída|exemplo) (?P<arg>.+?) -->\n)?"
                       r"^```(?P<lang>\w*)\n(?P<body>.*?)^```", re.MULTILINE | re.DOTALL)


def _slug(heading):
    """A âncora que o GitHub gera: minúsculas, sem pontuação, espaço vira hífen."""
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading).replace("`", "").strip().lower()
    kept = "".join(c for c in text if c in " -_" or unicodedata.category(c)[0] in "LN")
    return kept.replace(" ", "-")


def _anchors(path):
    text = _FENCE.sub("", path.read_text(encoding="utf-8"))
    return {_slug(m) for m in re.findall(r"^#{1,6} (.+)$", text, re.MULTILINE)}


def _commands(path):
    """Cada ``daedaluspy ...`` dos blocos bash e console, já separado em argumentos."""
    for lang, body in _FENCE.findall(path.read_text(encoding="utf-8")):
        if lang not in ("bash", "console"):
            continue
        for line in body.replace("\\\n", " ").splitlines():
            argv = []
            for part in [*shlex.split(line.removeprefix("$ "), comments=True), "&&"]:
                if part not in _END:
                    argv.append(part)
                    continue
                while argv and re.match(r"^\w+=", argv[0]):  # VAR=valor daedaluspy ...
                    argv.pop(0)
                if argv[:1] == ["daedaluspy"]:
                    yield argv[1:]
                argv = []


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.relative_to(ROOT).as_posix())
def test_links_and_anchors_exist(page):
    broken = []
    for link in _LINK.findall(_FENCE.sub("", page.read_text(encoding="utf-8"))):
        path = _REPO_LINK.sub("", link)
        if re.match(r"^[a-z]+:", path):
            continue
        target, _, anchor = path.partition("#")
        base = page.parent if path == link else ROOT  # o endereço completo parte da raiz do repositório
        file = (base / target).resolve() if target else page
        if not file.exists() or (anchor and anchor not in _anchors(file)):
            broken.append(link)
    assert not broken


def test_pypi_page_has_no_relative_link():
    """O README.md é a página do PyPI, que não resolve caminho relativo."""
    links = _LINK.findall(_FENCE.sub("", (ROOT / "README.md").read_text(encoding="utf-8")))
    assert links and not [link for link in links if not link.startswith(("https://", "#"))]


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.relative_to(ROOT).as_posix())
def test_every_command_parses(page):
    for argv in _commands(page):
        try:
            build_parser().parse_args(argv)
        except SystemExit as exc:  # --help e --version
            assert exc.code == 0, argv
        except DaedalusError as exc:
            pytest.fail(f"daedaluspy {' '.join(argv)}: {exc.message}")


def test_every_page_is_in_the_index():
    index = (ROOT / "docs" / "README.md").read_text(encoding="utf-8")
    missing = [p.name for p in (ROOT / "docs").glob("*.md") if p.name != "README.md" and f"({p.name}" not in index]
    assert not missing


def test_cli_reference_covers_every_command():
    import argparse

    reference = _anchors(ROOT / "docs" / "cli.md")
    commands = next(a for a in build_parser()._actions if isinstance(a, argparse._SubParsersAction)).choices
    groups = {"governance": "governance-export", "privacy": "privacy-ropa", "lgpd": "privacy-ropa", "audit": "audit-lake"}
    assert not [c for c in commands if groups.get(c, c) not in reference]


@pytest.fixture
def shell(tmp_path):
    """Roda um bloco bash como o leitor rodaria: pasta vazia, ``daedaluspy`` no PATH, sem variável do projeto."""
    bash = shutil.which("bash")  # pelo caminho: no Windows, só o nome abre o bash do WSL
    if bash is None:  # pragma: no cover
        pytest.skip("precisa de bash")
    tools = tmp_path / "bin"
    tools.mkdir()
    launcher = tools / "daedaluspy"
    launcher.write_text(f'#!/bin/sh\nexec "{sys.executable}" -m daedaluspy.cli "$@"\n', encoding="utf-8")
    launcher.chmod(0o755)
    project = tmp_path / "projeto"
    project.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DAEDALUS", "LAKE_", "DATA_MASK", "PYTEST", "COV_"))}
    env.update(PATH=f"{tools}{os.pathsep}{env['PATH']}", PYTHONPATH=str(ROOT), PYTHONIOENCODING="utf-8")

    def run(script):
        result = subprocess.run([bash, "-e", "-c", script], cwd=project, env=env, capture_output=True, text=True,
                                encoding="utf-8", timeout=300)  # um comando que não termina falha, em vez de travar o CI
        assert result.returncode == 0, f"{script}\n{result.stdout}\n{result.stderr}"
        return result.stdout

    run.project = project
    run.env = env
    return run


def _blocks(name):
    section = (ROOT / name).read_text(encoding="utf-8").split(READMES[name], 1)[1].split("\n## ", 1)[0]
    return [body for lang, body in _FENCE.findall(section) if lang == "bash"]


@pytest.mark.slow
@pytest.mark.parametrize("name", READMES)
def test_readme_quick_start_runs_whole(name, shell):
    """Os blocos do README rodam na ordem, até o dado gravado e o wheel."""
    first, second = _blocks(name)
    out = shell(first)
    lake = shell.project / "lake" / "datalake"
    assert (lake / "clear/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet").is_file()
    assert "10 linha(s)" in out and "GOV-01" not in out
    shell("export LAKE_LOCAL_ROOT=./lake\n" + second)
    assert list((shell.project / "corp_data" / "dist").glob("*.whl"))


def test_both_readmes_have_the_same_commands():
    def commands(name):
        return [[line.split("#", 1)[0].strip() for line in block.splitlines() if line.split("#", 1)[0].strip()]
                for block in _blocks(name)]

    assert commands("README.md") == commands("README.pt-BR.md")


def _apply_diff(path, diff):
    lines = diff.splitlines()
    old = "\n".join(line[1:] for line in lines if line[:1] in (" ", "-", ""))
    new = "\n".join(line[1:] for line in lines if line[:1] in (" ", "+", ""))
    text = path.read_text(encoding="utf-8")
    assert text.count(old) >= 1, f"{path}: o trecho do guia não existe mais:\n{old}"
    head, _, tail = text.rpartition(old)  # o último: o guia sempre edita o que acabou de criar
    path.write_text(head + new + tail, encoding="utf-8")


@pytest.mark.slow
@pytest.mark.parametrize("name", GUIDES)
def test_guide_runs_whole(name, shell):
    """O guia inteiro: arquivos, diffs, comandos e a saída que ele mostra. O bloco ``exemplo`` não roda."""
    if name == "tables.md":
        for package in ("deltalake", "pyiceberg", "sqlalchemy"):
            pytest.importorskip(package)
    if name not in ("ai_agents.md", "getting_started.md", "overview.md"):  # estes criam a própria lib
        shell(_LIB)
    ran = 0
    for block in _DOC_TEST.finditer((ROOT / "docs" / name).read_text(encoding="utf-8")):
        kind, arg, body = block["kind"], block["arg"], block["body"]
        if kind == "arquivo":
            (shell.project / arg).write_text(body, encoding="utf-8")
        elif kind == "diff":
            _apply_diff(shell.project / arg, body)
        elif kind == "saída":
            assert body.strip("\n") in shell(arg), f"a saída de '{arg}' mudou"
        elif block["lang"] == "bash" and kind != "exemplo":
            for variable, value in re.findall(r"^export (\w+)=(\S+)$", body, re.MULTILINE):
                shell.env[variable] = value
            shell(body)
            ran += 1
    assert ran >= 3
