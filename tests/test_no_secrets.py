"""
Nenhum arquivo versionado traz um texto com formato de credencial, nem fictício.

O gitleaks (pre-commit e security.yml) tem lista de exceções; este teste não tem. Um valor fictício
com formato de token real também gera alerta público no GitHub: monte-o em partes no teste
(``"dapi" + "0123456789abcdef" * 2``).
"""
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

TOKENS = {
    "Databricks": r"\b(?:dapi|dkea|dose|dsapi)[0-9a-f]{32}\b",
    "AWS": r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b",
    "GitHub": r"\b(?:gh[pousr]_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{50,})",
    "PyPI": r"\bpypi-AgEI[A-Za-z0-9_-]{20,}",
    "Google": r"\bAIza[0-9A-Za-z_-]{35}\b",
    "Slack": r"\bxox[abeprs]-[A-Za-z0-9-]{10,}",
    "Anthropic ou OpenAI": r"\bsk-(?:ant-|proj-)[A-Za-z0-9_-]{20,}",
    "chave privada": r"-----BEGIN [A-Z ]*PRIVATE KEY-----(?:\\n|\s)*[A-Za-z0-9+/=]{40,}",
    "SAS do Azure": r"[?&]sig=[A-Za-z0-9%+/]{40,}",
}
SECRET_FILE = re.compile(
    r"(?:^|/)(?:\.env(?:\..+)?|\.pypirc|\.netrc|id_(?:rsa|dsa|ecdsa|ed25519)|credentials\.json|[^/]+\.(?:pem|key|pfx|p12|jks))$",
    re.IGNORECASE,
)


def _found(text):
    return [name for name, pattern in TOKENS.items() if re.search(pattern, text)]


def _tracked():
    if shutil.which("git") is None or not (ROOT / ".git").exists():
        pytest.skip("só roda num clone do git")
    out = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                         cwd=ROOT, capture_output=True, check=True).stdout.decode("utf-8")
    return [name for name in out.split("\0") if name and (ROOT / name).is_file()]


def test_no_file_has_text_shaped_like_a_credential():
    # só arquivo e tipo na mensagem: o log do CI é público
    bad = [f"{name}: {', '.join(kinds)}" for name in _tracked()
           if (kinds := _found((ROOT / name).read_bytes().decode("utf-8", "ignore")))]
    assert not bad, "\n".join(bad)


def test_no_credential_file_is_tracked():
    assert [name for name in _tracked() if SECRET_FILE.search(name) and not name.endswith(".env.example")] == []


@pytest.mark.parametrize("sample", [
    "dapi" + "0123456789abcdef" * 2, "AKIA" + "ABCDEFGHIJKLMNOP", "ghp_" + "a1B2" * 9, "pypi-" + "AgEI" + "x" * 30,
    "AIza" + "x" * 35, "xoxb-" + "1234567890", "sk-ant-" + "x" * 24,
    "-----BEGIN " + "PRIVATE KEY-----\n" + "A" * 64, "https://x.blob/y?sig=" + "a" * 43,
])
def test_the_scan_detects_each_kind(sample):
    assert _found(f'valor = "{sample}"')
