"""
AUD-35: o caso E2E-28 do ``scripts/e2e.sh``. Com ``AZURITE_BLOB_BIN`` definido, teste do Azurite
pulado é falha, com a mensagem do que falta; sem a variável, o caso segue "pulado" com o aviso.

O teste roda o trecho do E2E-28 do próprio script, com as funções ``caso`` e ``registra`` do
script e um python falso no lugar do pytest, para não depender do Azurite nem do node da máquina.
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "e2e.sh"
BASH = shutil.which("bash")

pytestmark = pytest.mark.skipif(BASH is None, reason="bash não instalado")


def _function(text: str, name: str) -> str:
    one_line = re.search(rf"^{name}\(\) \{{.*\}}$", text, re.MULTILINE)
    if one_line:
        return one_line.group(0)
    block = re.search(rf"^{name}\(\) \{{[^\n]*\n.*?^\}}$", text, re.MULTILINE | re.DOTALL)
    assert block, f"função {name} não achada no e2e.sh"
    return block.group(0)


def _e2e28_block(text: str) -> str:
    start = text.index('secao "E2E-28 Azurite"')
    end = text.index("# ====", start)
    return text[start:end]


@pytest.fixture
def harness(tmp_path):
    """Roda o trecho do E2E-28 com um PATH só com o que o teste põe lá."""
    text = SCRIPT.read_text(encoding="utf-8")
    functions = "\n".join(_function(text, name) for name in ("agora_us", "inicia", "duracao", "registra", "caso"))
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for tool in ("grep", "tail", "sed", "cat", "printf", "env"):
        found = shutil.which(tool)
        if found:
            # atalho em shell, e não link: no Windows o programa só abre ao lado das DLLs dele
            (bin_dir / tool).write_text(f"#!/bin/sh\nexec '{Path(found).as_posix()}' \"$@\"\n", encoding="utf-8")
            (bin_dir / tool).chmod(0o755)
    out = tmp_path / "out"
    out.mkdir()

    def run(env_extra, pytest_output="5 passed in 0.10s", with_node=False):
        fake_python = tmp_path / "python"
        fake_python.write_text(f"#!/bin/sh\necho '{pytest_output}'\nexit 0\n", encoding="utf-8")
        fake_python.chmod(0o755)
        node = bin_dir / "node"
        if with_node:
            node.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            node.chmod(0o755)
        elif node.exists():
            node.unlink()
        program = "\n".join([
            "set -u",
            "N=0; PASSED=0; PENDING_PASSED=0; FAILED=(); PENDING_FAILED=(); FAIL_FAST=0; KEEP=0",
            f"OUT='{out}'; REPO='{tmp_path}'; PROJECT='{tmp_path}'; PYTHON='{fake_python}'",
            "secao() { :; }",
            "tem_canario() { return 1; }",
            functions,
            _e2e28_block(text),
            'echo "RESUMO N=$N PASSED=$PASSED FAILED=${#FAILED[@]}"',
            'printf "MOTIVO %s\\n" "${FAILED[@]:-}"',
        ])
        env = {"PATH": str(bin_dir), "LANG": "C.UTF-8", **env_extra}
        done = subprocess.run([BASH, "-c", program], capture_output=True, text=True, encoding="utf-8",
                              env=env, cwd=tmp_path)
        assert done.returncode == 0, done.stderr
        return done.stdout

    return run


def _azurite_bin(tmp_path: Path) -> str:
    binary = tmp_path / "azurite-blob"
    binary.write_text("#!/usr/bin/env node\n", encoding="utf-8")
    binary.chmod(0o755)
    return str(binary)


def test_without_node_in_path_is_a_failure_that_says_what_is_missing(harness, tmp_path):
    stdout = harness({"AZURITE_BLOB_BIN": _azurite_bin(tmp_path)}, with_node=False)
    assert "RESUMO N=1 PASSED=0 FAILED=1" in stdout
    assert "o node não está no PATH" in stdout and "instale o Node.js" in stdout
    assert "FALHOU" in stdout


def test_skipped_azurite_tests_are_a_failure(harness, tmp_path):
    stdout = harness({"AZURITE_BLOB_BIN": _azurite_bin(tmp_path)}, with_node=True,
                     pytest_output="SKIPPED [5] tests/cloud_fixtures.py:90: Azurite saiu ao iniciar\n5 skipped in 0.10s")
    assert "RESUMO N=1 PASSED=0 FAILED=1" in stdout
    assert "mostrou 'skipped'" in stdout and "Azurite saiu ao iniciar" in stdout


def test_passed_azurite_tests_are_ok(harness, tmp_path):
    stdout = harness({"AZURITE_BLOB_BIN": _azurite_bin(tmp_path)}, with_node=True)
    assert "RESUMO N=1 PASSED=1 FAILED=0" in stdout
    assert re.search(r"^ok .*E2E-28 tests/test_cloud_e2e_azurite.py", stdout, re.MULTILINE)


def test_binary_that_does_not_exist_is_a_failure(harness, tmp_path):
    stdout = harness({"AZURITE_BLOB_BIN": str(tmp_path / "nao-existe")}, with_node=True)
    assert "RESUMO N=1 PASSED=0 FAILED=1" in stdout and "não é um executável" in stdout


def test_without_the_variable_it_stays_skipped_with_the_hint(harness):
    stdout = harness({k: v for k, v in os.environ.items() if k == "LANG"})
    assert "pulado  E2E-28 Azurite: AZURITE_BLOB_BIN não definido" in stdout
    assert "RESUMO N=0 PASSED=0 FAILED=0" in stdout


def test_every_azurite_command_disables_telemetry():
    """AUD-43: o Azurite sem --disableTelemetry tenta falar com o Application Insights da Microsoft."""
    root = SCRIPT.parent.parent
    docs = (root / "docs" / "project_tests.md").read_text(encoding="utf-8").replace("\\\n", " ")  # junta o "\" de continuação
    commands = [line for line in docs.splitlines() if line.lstrip().startswith("azurite-blob ")]
    fixture = (root / "tests" / "cloud_fixtures.py").read_text(encoding="utf-8")
    commands += re.findall(r"\[binary, [^\]]*\]", fixture)  # a lista do subprocess que sobe o Azurite nos testes
    assert len(commands) >= 2, commands
    assert [c for c in commands if "--disableTelemetry" not in c] == []
