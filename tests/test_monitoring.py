"""
Monitoramento: histórico de runs (pipelines/<nome>/history/), a seção Monitoramento do painel
(docs generate) e o gov_run com o histórico, não só o último run de cada pipeline.
"""
import json
from pathlib import Path

import pytest

from daedaluspy.project.docs import DocsContext, _monitoring
from daedaluspy.project.monitoring import archive_run, load_monitoring
from tests.cli_fixtures import _json, _ok, _seed_lake

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = "2026-12-18"
PIPELINE = "loja_vendas_clear"


def _artifacts(monkeypatch, tmp_path) -> Path:
    folder = tmp_path / "art"
    monkeypatch.setenv("DAEDALUSPY_ARTIFACTS_DIR", str(folder))
    return folder


def _history(tmp_path: Path, pipeline: str = PIPELINE) -> list:
    folder = tmp_path / "run_results" / "pipelines" / pipeline / "history"
    return sorted(p.name for p in folder.glob("*.json")) if folder.is_dir() else []


def _run(folder: Path, started_at: str, invocation: str, status: str = "success") -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "run_results.json").write_text(json.dumps({
        "pipeline": "p", "date_reference": DAY, "status": status, "started_at": started_at,
        "invocation_id": invocation, "target": {"entity": "X", "rows": 1},
    }), encoding="utf-8")


def test_archive_run_is_idempotent_and_keeps_the_newest(tmp_path):
    folder = tmp_path / "pipelines" / "p"
    assert archive_run(folder) is None  # sem run_results.json: nada a guardar
    _run(folder, "2026-12-18T10:00:00Z", "aaaa1111")
    first = archive_run(folder)
    assert archive_run(folder) == first  # o mesmo run de novo não duplica
    _run(folder, "2026-12-18T11:00:00Z", "bbbb2222")
    archive_run(folder)
    _run(folder, "2026-12-18T12:00:00Z", "cccc3333")
    archive_run(folder, keep=2)
    names = sorted(p.name for p in (folder / "history").glob("*.json"))
    assert names == ["20261218T110000Z_2026-12-18_bbbb2222.json", "20261218T120000Z_2026-12-18_cccc3333.json"]
    assert not list((folder / "history").glob("*.tmp"))


def test_every_run_goes_to_history_and_the_panel_shows_each_pipeline(shop_model, cli_runner, monkeypatch, tmp_path):
    art = _artifacts(monkeypatch, tmp_path)
    _seed_lake(shop_model)
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    assert len(_history(tmp_path)) == 2  # dois runs, duas invocações: o histórico guarda os dois

    data = _json(_ok(cli_runner(["docs", "generate", "--json"])))["result"]
    assert data["sections"][:2] == ["overview", "monitoring"]
    html = (art / "docs" / "index.html").read_text(encoding="utf-8")
    assert "Última execução de cada pipeline" in html
    assert f'<a href="#pipeline-{PIPELINE}">{PIPELINE}</a></td><td>{DAY}</td><td><span class="ok">success</span>' in html
    assert "loja_receita_model" in html and "nunca rodou aqui" in html  # o pipeline do grafo que não rodou aparece
    assert "2 de 2 execução(ões) guardadas" in html
    assert "Sem medição: rode <code>daedaluspy freshness</code>" in html
    assert "Sem auditoria: rode <code>daedaluspy audit lake</code>" in html
    assert "Última chamada do CLI" in html


def test_panel_shows_the_failed_run_and_how_to_rerun_it(shop_model, cli_runner, monkeypatch, tmp_path):
    art = _artifacts(monkeypatch, tmp_path)
    _seed_lake(shop_model)  # só 2026-12-18 tem raw: 2026-12-17 falha
    result = cli_runner(["run", PIPELINE, "--date", "2026-12-17"])
    assert result["returncode"] == 1
    _ok(cli_runner(["docs", "generate"]))
    html = (art / "docs" / "index.html").read_text(encoding="utf-8")
    assert '<span class="sev-error">failed</span>' in html
    assert f"<code>daedaluspy run {PIPELINE} --date 2026-12-17</code>" in html


def test_freshness_and_audit_show_up_after_they_run(shop_model, cli_runner, monkeypatch, tmp_path):
    art = _artifacts(monkeypatch, tmp_path)
    _seed_lake(shop_model)
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    cli_runner(["freshness"])
    cli_runner(["audit", "lake", "--date", DAY])
    _ok(cli_runner(["docs", "generate"]))
    html = (art / "docs" / "index.html").read_text(encoding="utf-8")
    assert "Medido em " in html and 'href="#entity-Vendas">Vendas</a>' in html
    assert "erro(s)" in html and f"data de referência {DAY}" in html
    monitoring = load_monitoring(shop_model)
    assert monitoring["freshness"] is not None and monitoring["audit"] is not None


def test_gov_run_keeps_the_history_not_only_the_last_run(shop_model, cli_runner, monkeypatch, tmp_path):
    import pyarrow.parquet as pq

    _artifacts(monkeypatch, tmp_path)
    _seed_lake(shop_model)
    assert cli_runner(["run", PIPELINE, "--date", "2026-12-17"])["returncode"] == 1
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    target = tmp_path / "gov"
    _ok(cli_runner(["governance", "export", "--to", str(target), "--date", DAY]))
    rows = pq.read_table(target / "gov_run" / f"snapshot_date={DAY}" / "gov_run.parquet").to_pylist()
    days = {(r["date_reference"], r["run_status"]) for r in rows if r["pipeline"] == PIPELINE}
    assert days == {("2026-12-17", "failed"), (DAY, "success")}
    # o run que falhou antes do primeiro step (raw ausente) vira uma linha de run, com o erro
    [failed] = [r for r in rows if r["date_reference"] == "2026-12-17"]
    assert failed["step_kind"] == "run" and failed["step_status"] == "failed" and failed["message"]


def test_monitoring_section_escapes_text_from_the_run():
    run = {"pipeline": "p", "date_reference": DAY, "status": "failed", "started_at": "2026-12-18T10:00:00Z",
           "error": "<script>alert(1)</script>", "files": [{"file": "<b>x</b>.parquet", "status": "failed"}]}
    html = _monitoring(DocsContext(manifest={"pipelines": {"p": {}}},
                                   monitoring={"last_runs": {"p": run}, "recent": [run], "history_count": 1}))
    assert "<script>" not in html and "&lt;script&gt;" in html
    assert "--file &lt;b&gt;x&lt;/b&gt;.parquet" in html

