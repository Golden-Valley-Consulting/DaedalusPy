"""O ``daedaluspy monitor``: o retrato da governança, o que pede ação, a página e o servidor."""
import json
import re
import threading
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from daedaluspy.commands import monitor as command
from daedaluspy.governance import records
from daedaluspy.governance.monitor import Monitor, _portable, freshness_now, open_failures, plain_error, plain_rule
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
    return folder


def _run(day, status="success", started="2026-12-18T10:00:00Z", files=None, error=None, rows=5):
    return {"pipeline": PIPELINE, "date_reference": day, "status": status, "started_at": started, "invocation_id": "ab12",
            "duration_s": 1.0, "target": {"entity": "Vendas", "rows": rows}, "files": files or [], "error": error, "results": []}


def _history(tmp_path, *runs):
    folder = tmp_path / "run_results" / "pipelines" / PIPELINE / "history"
    folder.mkdir(parents=True, exist_ok=True)
    for number, run in enumerate(runs):
        (folder / f"{number:03}.json").write_text(json.dumps(run), encoding="utf-8")


def _artifact(folder, name, at=NOW, **payload):
    text = at.isoformat().replace("+00:00", "Z")
    (folder / name).write_text(json.dumps({"metadata": {"generated_at": text}, "generated_at": text, **payload}), encoding="utf-8")


def _snapshot(root, now=NOW):
    return Monitor(root, clock=lambda: now).snapshot()[1]


def _titles(snapshot, severity=None):
    return [i["title"] for i in snapshot["attention"] if severity in (None, i["severity"])]


# --- execuções --------------------------------------------------------------------------------------
def test_a_failure_stays_open_until_the_same_date_runs_again():
    failed, next_day = _run(DAY, "failed"), _run("2026-12-19", started="2026-12-19T10:00:00Z")
    assert open_failures([next_day, failed]) == [failed]  # o dia seguinte deu certo e não esconde a falha
    assert open_failures([_run(DAY, started="2026-12-19T11:00:00Z"), next_day, failed]) == []


def test_reprocessing_one_file_does_not_close_the_date():
    failed = _run(DAY, "failed", files=[{"file": "a", "status": "failed", "change": "novo"}, {"file": "b", "status": "failed", "change": "novo"}])
    forced = _run(DAY, started="2026-12-18T11:00:00Z", files=[{"file": "c", "status": "success", "change": "forçado"}])
    assert open_failures([forced, failed]) == [failed]


def test_the_snapshot_shows_the_old_failure_with_the_command_and_without_the_machine_path(shop_model, art, tmp_path):
    error = f"SourceNotFound: dado não encontrado em {shop_model.as_posix()}/lake/x.csv, contato ana@empresa.com.br"
    _history(tmp_path, _run(DAY, "failed", error=error), _run("2026-12-19", started="2026-12-19T10:00:00Z"))
    snapshot = _snapshot(shop_model)
    [item] = [i for i in snapshot["attention"] if i["area"] == "Execuções"]
    assert item["severity"] == "critical" and item["action"] == f"daedaluspy run {PIPELINE} --date {DAY}"
    assert item["title"] == f"{PIPELINE} falhou para 18/12/2026" and item["target"] == {"kind": "pipeline", "id": PIPELINE}
    text = json.dumps(snapshot, ensure_ascii=False)
    assert "./lake/x.csv" in text and shop_model.as_posix() not in text and "ana@empresa" not in text
    assert snapshot["summary"]["pipelines_failing"] == 1


def test_a_folder_reached_by_a_shortcut_is_hidden_by_both_names(tmp_path, monkeypatch):
    real, link = tmp_path / "real", tmp_path / "atalho"
    real.mkdir()
    try:
        link.symlink_to(real, target_is_directory=True)
    except OSError:
        pytest.skip("este Windows não deixa criar atalho")
    monkeypatch.setenv("PWD", str(link))
    text = f"{link.as_posix()}/lake/x.csv e {real.as_posix()}/lake/y.csv"
    assert _portable({"erro": [text]}, real) == {"erro": ["./lake/x.csv e ./lake/y.csv"]}
    monkeypatch.delenv("PWD")
    assert _portable("/private/var/p/x e /var/p/x", Path("/private/var/p")) == "./x e ./x"


def test_a_redone_failure_is_marked_in_the_history(shop_model, art, tmp_path):
    _history(tmp_path, _run(DAY, "failed"), _run(DAY, started="2026-12-18T12:00:00Z"))
    snapshot = _snapshot(shop_model)
    [pipeline] = [p for p in snapshot["pipelines"] if p["id"] == PIPELINE]
    assert [(r["ok"], r["redone"]) for r in pipeline["runs"]] == [(True, False), (False, True)] and pipeline["open_failures"] == 0


@pytest.mark.parametrize("text, plain", [
    ("FALHOU: SourceNotFound: Fonte Cliente: dado não encontrado em ./lake/x.csv. Confira", "O dado de Cliente não estava no lake nesta data."),
    ("FALHOU no step 1/2 CriaItens: ParseError no arquivo x (steps.py:55)", "O passo CriaItens parou com ParseError."),
    ("FALHOU: sem permissão no storage. Rode de novo", "FALHOU: sem permissão no storage."),
    (None, None),
])
def test_the_list_says_the_error_in_one_sentence(text, plain):
    assert plain_error(text) == plain


@pytest.mark.parametrize("text, plain", [
    ("email email: 1 de 3 linha(s)", "email: 1 de 3 linhas com e-mail inválido"),
    ("primary_key unique: 2 de 1 linha(s)", "chave: 2 de 1 linha com valor repetido"),
    ("idade between: 2 de 9 linha(s)", "idade: 2 de 9 linhas fora da regra between"),
    ("min_rows(5): 1 de 3 linha(s)", "1 de 3 linhas fora da regra min_rows(5)"),
    ("frescor: warn", "frescor: warn"),
])
def test_a_failed_rule_is_said_in_plain_words(text, plain):
    assert plain_rule(text) == plain


# --- frescor e medições --------------------------------------------------------------------------------
def test_freshness_ages_after_the_measurement():
    item = {"entity": "Vendas", "status": "ok", "written_at": "2026-12-20T10:00:00Z", "warn_after_hours": 26, "error_after_hours": 50}

    def status(hours):
        return freshness_now({"entities": [item]}, NOW + timedelta(hours=hours))["Vendas"]["status"]

    assert [status(0), status(30), status(60)] == ["ok", "warn", "error"]
    assert freshness_now(None, NOW) == {}
    none = freshness_now({"entities": [{"entity": "X", "status": "none"}]}, NOW)["X"]
    assert none["status"] == "none" and none["age_hours"] is None


def test_freshness_late_when_measured_is_critical_and_aged_asks_for_a_new_measurement(shop_model, art):
    limits = {"warn_after_hours": 26, "error_after_hours": 50, "partition": DAY}
    _artifact(art, "freshness.json", entities=[
        {"entity": "Vendas", "status": "error", "written_at": "2026-12-16T00:00:00Z", **limits},
        {"entity": "Pedido", "status": "ok", "written_at": "2026-12-16T00:00:00Z", **limits}])
    snapshot = _snapshot(shop_model)
    assert "Vendas atrasada" in _titles(snapshot, "critical") and "Pedido pode estar atrasada" in _titles(snapshot, "warning")
    assert snapshot["summary"]["fresh_late"] == 2


def test_old_and_missing_measurements_are_said(shop_model, art):
    _artifact(art, "freshness.json", at=NOW - timedelta(days=3), entities=[])
    states = {e["id"]: e["state"] for e in _snapshot(shop_model)["evidence"]}
    assert states["freshness"] == "velha" and states["audit_cloud"] == "ausente"
    assert "Atualização dos dados: medição antiga" in _titles(_snapshot(shop_model), "warning")


# --- qualidade, nuvem e guarda ----------------------------------------------------------------------------
def test_quality_cloud_and_retention_feed_the_attention_list(shop_model, art, tmp_path):
    (tmp_path / "run_results").mkdir(exist_ok=True)
    report = {"entity": "Vendas", "rows": 10, "results": [
        {"rule": "not_null", "column": "id_pedido", "severity": "error", "failed_rows": 1, "total_rows": 10}]}
    _artifact(tmp_path / "run_results", "quality.json", entities={"Vendas": {"measured_at": "2026-12-20T10:00:00Z", "date_reference": DAY, "report": report}})
    _artifact(art, "audit_cloud.json", entities=[{"lib": "shop", "entity": "Vendas", "status": "não conforme"}],
              findings=[{"severity": "error", "code": "CLOUD-09", "entity": "Vendas", "message": "coluna a mais", "fix": "rever"}])
    due = {"action": "apagar linhas", "status": "não feito", "rows": 4}
    keep = {"action": "manter", "status": "não feito", "rows": 0}
    plans = [{"entity": "Vendas", "rule": "5 anos", "items": [due, keep]}, {"entity": "Pedido", "rule": "5 anos", "items": [keep]}]
    _artifact(art, "retention.json", date_reference="2026-12-20", plans=plans)
    snapshot = _snapshot(shop_model)
    assert {"Vendas reprovada no contrato", "CLOUD-09 em Vendas"} <= set(_titles(snapshot, "critical"))
    guard = [i for i in snapshot["attention"] if i["area"] == "Guarda"]
    assert [i["title"] for i in guard] == ["Vendas tem dado com a guarda vencida"] and "4 linhas em 1 partição" in guard[0]["detail"]
    [domain] = [d for d in snapshot["domains"] if d["failed_quality"]]
    assert domain["findings"] == 1 and domain == snapshot["domains"][0]  # o pior domínio vem primeiro
    _artifact(art, "retention.json", date_reference="2033-01-01", plans=plans)  # data futura é simulação
    assert not [i for i in _snapshot(shop_model)["attention"] if i["area"] == "Guarda"]


# --- privacidade ------------------------------------------------------------------------------------------
def test_incidents_ripd_and_erasures(shop_model, art):
    folder = shop_model / "privacy" / "incidents"
    folder.mkdir(parents=True)
    record = {"id": "INC-1", "ciencia_em": "2026-12-10T10:00-03:00", "dados": [], "respostas": dict(records.INCIDENT_ANSWERS)}
    (folder / "INC-1.json").write_text(json.dumps(record), encoding="utf-8")
    (folder / "INC-2.json").write_text("{quebrado", encoding="utf-8")
    ripd = shop_model / "privacy" / "ripd"
    ripd.mkdir()
    (ripd / "shop_vendas.json").write_text(json.dumps({
        "id": "shop_vendas", "versao_do_tratamento": "x", "respostas": dict(records.RIPD_ANSWERS)}), encoding="utf-8")
    (art / "erase").mkdir()
    _artifact(art / "erase", "P-1.json", request="P-1", status="interrompido",
              libs_result={"shop": {"ok": False, "items": [{"entity": "Vendas", "rows": 2}]}})
    snapshot = _snapshot(shop_model)
    states = {i["id"]: i["state"] for i in snapshot["privacy"]["incidents"]}
    assert states["INC-1"] in ("prazo vencido", "em aberto") and states["INC-2"] == "ilegível"  # um arquivo ruim não derruba a página
    assert "Eliminação P-1 não terminou" in _titles(snapshot, "critical")
    assert "Relatório de impacto shop_vendas incompleto" in _titles(snapshot, "warning")


# --- o monitor vivo ------------------------------------------------------------------------------------------
def test_the_version_changes_with_the_data_and_not_with_the_clock(shop_model, art, tmp_path):
    clock = [NOW]
    monitor = Monitor(shop_model, live=True, clock=lambda: clock[0])
    first, _ = monitor.snapshot()
    clock[0] += timedelta(minutes=5)
    again, snapshot = monitor.snapshot()
    assert again == first and snapshot["meta"]["generated_at"] == "2026-12-20T12:05:00Z" and snapshot["meta"]["live"]
    _history(tmp_path, _run(DAY, "failed"))
    assert monitor.snapshot()[0] != first


def test_code_changes_show_up_and_broken_code_keeps_the_last_good_view(shop_model, art):
    monitor = Monitor(shop_model, clock=lambda: NOW)
    entities = {e["id"] for e in monitor.snapshot()[1]["entities"]}
    path = next(shop_model.glob("shop/data/raw/pedido.py"))
    source = path.read_text(encoding="utf-8")
    path.write_text(source.replace("class Pedido(", "class PedidoNovo(") + "\n", encoding="utf-8")
    assert "PedidoNovo" in {e["id"] for e in monitor.snapshot()[1]["entities"]}
    path.write_text(source + "\n\n", encoding="utf-8")
    assert {e["id"] for e in monitor.snapshot()[1]["entities"]} == entities

    broken = shop_model / "shop" / "governance" / "organization.py"
    broken.write_text("isto não é python (", encoding="utf-8")
    snapshot = monitor.snapshot()[1]
    assert {e["id"] for e in snapshot["entities"]} == entities and snapshot["meta"]["code_error"]


# --- o comando ------------------------------------------------------------------------------------------
def test_check_exits_3_only_with_a_critical_problem(shop_model, art, cli_runner, tmp_path):
    _ok(cli_runner(["monitor", "--check"]))
    _history(tmp_path, _run(DAY, "failed"))
    result = cli_runner(["monitor", "--check"])
    assert result["returncode"] == 3 and f"daedaluspy run {PIPELINE} --date {DAY}" in result["stdout"]
    envelope = _json(cli_runner(["monitor", "--check", "--json"]))
    assert envelope["result"]["summary"]["critical"] == 1


def test_output_writes_a_page_that_opens_alone(shop_model, art, cli_runner, tmp_path):
    _seed_lake(shop_model)
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    folder = tmp_path / "pagina"
    _ok(cli_runner(["monitor", "--output", str(folder)]))
    assert sorted(p.name for p in folder.iterdir()) == ["app.css", "app.js", "data.js", "index.html", "montanhas.svg"]
    page = (folder / "index.html").read_text(encoding="utf-8")
    assert "http://" not in page and "https://" not in page and "<style" not in page  # nada de fora, e o CSP vale
    assert "innerHTML" not in (folder / "app.js").read_text(encoding="utf-8")  # texto do projeto nunca vira HTML
    data = json.loads(re.search(r"window\.DAEDALUSPY_MONITOR = (.*);\n", (folder / "data.js").read_text(encoding="ascii")).group(1))["test"]
    assert data["meta"]["live"] is False and any(r["ok"] for p in data["pipelines"] for r in p["runs"])
    blocked = tmp_path / "arquivo"
    blocked.write_text("x", encoding="utf-8")
    assert cli_runner(["monitor", "--output", str(blocked)])["returncode"] == 2


def test_server_serves_only_the_page_on_loopback(shop_model, art, monkeypatch, capsys):
    monitor = Monitor(shop_model, live=True)
    server = command.make_server(monitor, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    base = f"http://{host}:{port}"
    try:
        assert host == "127.0.0.1"
        for path, kind in (("/", "text/html"), ("/app.js", "text/javascript"), ("/app.css", "text/css"), ("/montanhas.svg", "image/svg+xml"), ("/data.js", "text/javascript")):
            with urllib.request.urlopen(base + path) as response:  # noqa: S310 - loopback do teste
                assert response.headers["Content-Type"].startswith(kind) and "default-src 'self'" in response.headers["Content-Security-Policy"]
        with urllib.request.urlopen(base + "/data.json") as response:  # noqa: S310
            body = json.loads(response.read())
        assert body["version"] and body["data"]["local"]["meta"]["live"] and "collector" not in body

        def status(request):
            with pytest.raises(urllib.error.HTTPError) as error:
                urllib.request.urlopen(request)  # noqa: S310
            error.value.close()
            return error.value.code

        assert [status(base + p) for p in ("/../pyproject.toml", "/%2e%2e/manifest.json", "/shop/__init__.py")] == [404] * 3
        assert status(urllib.request.Request(base + "/data.json", headers={"Host": f"site.example:{port}"})) == 421  # noqa: S310

        def boom():
            raise ValueError("artefato quebrado")

        monkeypatch.setattr(monitor, "page", boom)
        assert status(base + "/data.json") == 500 and "artefato quebrado" in capsys.readouterr().err
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_ctrl_c_exits_130_and_the_network_is_warned(shop_model, art, cli_runner, monkeypatch):
    closed = []

    class Interrupted:
        server_address = ("0.0.0.0", 18090)  # noqa: S104 - só o texto do aviso

        def serve_forever(self):
            raise KeyboardInterrupt

        def server_close(self):
            closed.append(True)

    monkeypatch.setattr(command, "make_server", lambda *a, **k: Interrupted())
    result = cli_runner(["monitor", "--host", "0.0.0.0"])  # noqa: S104
    assert result["returncode"] == 130 and closed == [True]
    assert "sem senha" in result["stderr"] and "Traceback" not in result["stderr"]


def test_port_in_use_says_how_to_fix(shop_model, art, cli_runner, monkeypatch):
    def busy(*args, **kwargs):
        raise OSError(98, "endereço em uso")

    monkeypatch.setattr(command, "make_server", busy)
    result = cli_runner(["monitor", "--port", "8090"])
    assert result["returncode"] == 1 and "daedaluspy monitor --port 8091" in result["stderr"]
