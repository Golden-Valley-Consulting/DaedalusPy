"""As execuções que os pipelines gravam no lake, lidas pelo job de governança (``monitor --collect``)."""
import json
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from daedaluspy.commands import monitor as command
from daedaluspy.governance import runs
from daedaluspy.governance.runs import gather_runs
from daedaluspy.project.artifacts import run_results_dir
from daedaluspy.project.project import Project
from tests.cli_fixtures import _json, _ok, _seed_lake

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = "2026-12-18"
PIPELINE = "loja_vendas_clear"
NOW = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def art(shop_model, monkeypatch, tmp_path):
    folder = tmp_path / "art"
    folder.mkdir()
    monkeypatch.setenv("DAEDALUSPY_ARTIFACTS_DIR", str(folder))
    monkeypatch.delenv("DAEDALUSPY_RUN_RESULTS_DIR", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "casa")
    return folder


def _logged(project, number=1, day="2026.12.19", pipeline=PIPELINE, name=None, **changes):
    """Um registro como o do ``Logger`` da lib, no lake do pipeline."""
    node, _pipelines = next(v for v in runs._lakes(project).values())
    client, _origin = project.client_for(node)
    run = {"pipeline": PIPELINE, "date_reference": DAY, "status": "failed", "started_at": f"2026-12-19T10:00:{number:02}Z", "error": "FALHOU: x",
           "invocation_id": f"ab{number:02}", "duration_s": 1.0, "target": {"entity": "Vendas", "rows": 0}, "files": [], "results": [], **changes}
    year, month, _ = day.split(".")
    path = f"logs/{pipeline}/{year}/{month}/{day}/{name or f'x_{number}'}.json"
    client.write_bytes(path, json.dumps({"status": "error", "data": run}).encode())
    return client


def _history(root):
    return sorted(p.name for p in (run_results_dir(root) / "pipelines" / PIPELINE / "history").glob("*.json"))


def test_a_run_without_daedaluspy_reaches_the_monitor(shop_model, art, cli_runner, tmp_path, monkeypatch):
    _seed_lake(shop_model)
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    first = _history(shop_model)
    shutil.rmtree(art / "pipelines")  # o disco da função serverless some
    monkeypatch.setattr(command, "measure", lambda *a: [])
    place = str(tmp_path / "lugar")
    result = cli_runner(["monitor", "--collect", "--publish", place, "--env", "prod"])
    _ok(result)
    assert "1 execução" in result["stdout"] and _history(shop_model) == first  # o mesmo nome do run do CLI: nada em dobro
    page = _json(cli_runner(["monitor", "--check", "--from", place, "--json"]))["result"]
    assert [r["status"] for r in next(p for p in page["pipelines"] if p["id"] == PIPELINE)["runs"]] == ["success"]
    published = json.loads((tmp_path / "lugar" / "prod" / "environment.json").read_text(encoding="utf-8"))
    assert published["runs_read_until"]


def test_only_new_runs_of_the_project_come(shop_model, art):
    project = Project.load(shop_model)
    client = _logged(project)
    _logged(project, 2, pipeline="outro_pipeline")
    _logged(project, 3, name="de_outro", pipeline=PIPELINE, invocation_id=None)
    client.write_bytes(f"logs/{PIPELINE}/2026/12/2026.12.19/quebrado.json", b"{")
    assert gather_runs(project, now=NOW) == (1, []) and gather_runs(project, now=NOW) == (0, [])
    _logged(project, 4, day="2026.12.10")  # antes da última leitura
    assert gather_runs(project, now=NOW) == (0, [])
    shutil.rmtree(art)  # job sem disco: continua de onde o lugar diz que parou
    assert gather_runs(project, since=NOW, now=NOW) == (1, [])
    shutil.rmtree(art)
    assert gather_runs(project, now=NOW) == (2, [])


def test_a_lake_that_does_not_open_is_said_and_read_again(shop_model, art, monkeypatch):
    project = Project.load(shop_model)
    _logged(project)
    real = Project.client_for
    monkeypatch.setattr(Project, "client_for", lambda *a: (_ for _ in ()).throw(PermissionError("negado")))
    new, failures = gather_runs(project, now=NOW)
    assert new == 0 and failures and failures[0].startswith("Execuções em") and not (art / runs.RUNS_FILE).exists()
    monkeypatch.setattr(Project, "client_for", real)
    assert gather_runs(project, now=NOW + timedelta(days=1)) == (1, [])


def test_the_months_of_a_period():
    assert list(runs._months(datetime(2026, 11, 30).date(), datetime(2027, 1, 1).date())) == ["2026/11", "2026/12", "2027/01"]
