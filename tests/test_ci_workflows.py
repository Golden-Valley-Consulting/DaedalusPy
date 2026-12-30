"""
Higiene de supply chain dos workflows: toda action fixada por SHA de 40 hex com a tag ao lado.

Os SHAs foram conferidos contra ``git ls-remote https://github.com/<dono>/<action> refs/tags/<tag>``
(tag anotada: vale o commit de ``<tag>^{}``). Este teste roda sem rede: confere o formato e que o
job ``integration`` tem Java (Spark local) e Node (Azurite).
"""
from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"
USES = re.compile(r"^\s*(?:-\s*)?uses:\s*(\S+)(.*)$")
PINNED = re.compile(r"^[\w.-]+/[\w./-]+@[0-9a-f]{40}$")
TAG_COMMENT = re.compile(r"^\s*#\s*v\d+(\.\d+){0,2}\s*$")


def _uses(path: Path):
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        match = USES.match(line)
        if match:
            yield number, match.group(1), match.group(2)


@pytest.mark.parametrize("workflow", sorted(WORKFLOWS.glob("*.yml")), ids=lambda p: p.name)
def test_every_action_is_pinned_by_sha_with_the_tag_beside(workflow):
    found = list(_uses(workflow))
    assert found, f"{workflow.name} sem nenhuma action"
    for number, action, rest in found:
        assert PINNED.match(action), f"{workflow.name}:{number}: '{action}' não está fixada por SHA de 40 hex"
        assert TAG_COMMENT.match(rest), f"{workflow.name}:{number}: falta o comentário '# vX.Y.Z' ao lado do SHA"


def test_integration_job_installs_java_and_node_pinned():
    text = (WORKFLOWS / "test.yml").read_text(encoding="utf-8")
    job = text[text.index("\n  integration:"):]
    assert re.search(r"actions/setup-java@[0-9a-f]{40} # v\d", job)
    assert re.search(r"actions/setup-node@[0-9a-f]{40} # v\d", job)
    assert "AZURITE_BLOB_BIN" in job and "scripts/e2e.sh" in job


def test_rulesets_require_the_gate_jobs_that_exist():
    """Exigir um job que não existe trava todo merge na main."""
    ruleset = json.loads((WORKFLOWS.parent / "rulesets" / "main-checks.json").read_text(encoding="utf-8"))
    rule = next(r for r in ruleset["rules"] if r["type"] == "required_status_checks")
    required = {check["context"] for check in rule["parameters"]["required_status_checks"]}
    gates = set()
    for name in ("test.yml", "security.yml"):
        text = (WORKFLOWS / name).read_text(encoding="utf-8")
        jobs = re.findall(r"^  ([\w-]+):$", text[text.index("\njobs:"):], re.MULTILINE)
        gate = text[text.index("\n  gate:"):]
        gates.add(re.search(r"^    name: (.+)$", gate, re.MULTILINE).group(1))
        needs = re.search(r"needs: \[(.+)\]", gate).group(1).split(", ")
        assert sorted(needs) == sorted(set(jobs) - {"gate"}), f"{name}: job fora do gate"
        assert "if: always()" in gate  # sem isso, job que falha deixa o gate pulado, e pulado conta como aprovado
    assert required == gates
    assert ruleset["bypass_actors"] == []


@pytest.mark.parametrize("name", ["test.yml", "security.yml"])
def test_gate_workflows_never_cancel_a_running_commit(name):
    """Execução cancelada deixa o gate vermelho sem teste ter falhado (15 vezes até 2026-12-28)."""
    assert not re.search(r"^\s*concurrency:", (WORKFLOWS / name).read_text(encoding="utf-8"), re.MULTILINE)
