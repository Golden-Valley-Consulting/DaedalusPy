"""
AUD-06: o lint não pode quebrar com release novo de mypy ou ruff.

O extra ``dev`` fixa uma faixa fechada, o job ``lint`` do CI instala as versões exatas
de ``constraints-lint.txt`` (dentro da faixa) e o mypy fica limpo na base da lib.
"""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover - 3.10 não tem tomllib; o teste lê a faixa por regex
    tomllib = None


def _dev_extra():
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    if tomllib is not None:
        return tomllib.loads(text)["project"]["optional-dependencies"]["dev"]
    block = text.split("dev = [", 1)[1].split("]", 1)[0]
    return re.findall(r'"([^"]+)"', block)


def _spec(name):
    return next(item for item in _dev_extra() if re.match(rf"^{name}\b", item))


def _version(text):
    return tuple(int(part) for part in text.split("."))


def _bounds(spec):
    low = re.search(r">=([\d.]+)", spec)
    high = re.search(r"<([\d.]+)", spec)
    assert low and high, f"{spec}: o extra dev precisa de faixa fechada (>=x,<y)"
    return _version(low.group(1)), _version(high.group(1))


def _constraints():
    pins = {}
    for line in (ROOT / "constraints-lint.txt").read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            name, _, version = line.partition("==")
            pins[name.strip()] = version.strip()
    return pins


@pytest.mark.parametrize("tool", ["mypy", "ruff"])
def test_dev_extra_has_closed_range(tool):
    low, high = _bounds(_spec(tool))
    assert low < high


def test_mypy_range_is_the_one_ci_validated():
    low, high = _bounds(_spec("mypy"))
    assert low >= (2, 5) and high <= (2, 6)


@pytest.mark.parametrize("tool", ["mypy", "ruff"])
def test_ci_constraints_pin_exact_version_inside_dev_range(tool):
    pinned = _version(_constraints()[tool])
    low, high = _bounds(_spec(tool))
    assert low <= pinned < high


def test_ci_lint_job_installs_with_constraints():
    workflow = (ROOT / ".github" / "workflows" / "test.yml").read_text(encoding="utf-8")
    lint = workflow.split("  lint:", 1)[1].split("\n  test:", 1)[0]
    assert "--require-hashes -r .github/requirements/ci.txt" in lint
    assert "python -m mypy daedaluspy" in lint
    assert "python -m ruff check ." in lint


def test_mypy_clean_on_pipeline_base():
    """Os dois ``no-any-return`` do mypy 2.5 na base/ do pipeline (entity_for) não voltam."""
    api = pytest.importorskip("mypy.api")
    target = ROOT / "daedaluspy" / "pipeline_template" / "base"
    stdout, stderr, status = api.run([
        "--config-file", str(ROOT / "pyproject.toml"), "--no-incremental", "--follow-imports", "silent", str(target),
    ])
    assert status == 0, stdout + stderr


def test_ci_lock_has_the_same_lint_versions():
    lock = (ROOT / ".github" / "requirements" / "ci.txt").read_text(encoding="utf-8")
    for tool, version in _constraints().items():
        assert re.search(rf"^{tool}=={re.escape(version)} ", lock, re.MULTILINE), f"{tool}: rode scripts/lock_requirements.py"


def test_workflows_install_only_what_is_locked_by_hash():
    """O que o CI instala de fora vem de lista com hash; o próprio pacote entra com ``--no-deps``."""
    for path in (ROOT / ".github" / "workflows").glob("*.yml"):
        for line in path.read_text(encoding="utf-8").splitlines():
            if re.search(r"\bpip install\b", line) and not line.strip().startswith("#"):
                assert "--require-hashes" in line or "--no-deps --no-build-isolation -e ." in line, f"{path.name}: {line.strip()}"
            if "python -m build" in line:  # isolado, ele baixa o setuptools do dia
                assert "--no-isolation" in line, f"{path.name}: {line.strip()}"
            assert not re.search(r"\bnpm (install|i)\b", line), f"{path.name}: use npm ci"
