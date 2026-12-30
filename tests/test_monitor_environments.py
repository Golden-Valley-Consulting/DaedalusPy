"""Os ambientes, a coleta e os indicadores do ``daedaluspy monitor``."""
import json
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.commands import monitor as command
from daedaluspy.governance import collect
from daedaluspy.governance.collect import Collector, measure, to_test
from daedaluspy.governance.environments import FolderPlace, LakePlace, environment_name, fetch, open_place, publish
from daedaluspy.governance.indicators import AREAS, INDICATORS, build_indicators, level, load_targets
from daedaluspy.governance.monitor import Monitor, _Attention
from daedaluspy.project.artifacts import artifacts_dir, reading, run_results_dir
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


def _write(path, at=NOW, **payload):
    text = at.isoformat().replace("+00:00", "Z")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"metadata": {"generated_at": text}, "generated_at": text, **payload}), encoding="utf-8")


def _run(art, number, status="success", day=DAY, error=None):
    run = {"pipeline": PIPELINE, "date_reference": day, "status": status, "started_at": f"2026-12-18T10:00:{number:02}Z", "error": error,
           "invocation_id": "ab12", "duration_s": 1.0, "target": {"entity": "Vendas", "rows": 5}, "files": [], "results": []}
    path = art / "pipelines" / PIPELINE / "history" / f"20261218T1000{number:02}Z_{day}_ab12.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(run), encoding="utf-8")


def _note(at="2026-12-20T10:00:00Z", failed=0):
    results = [{"rule": "not_null", "column": "id_pedido", "severity": "error", "failed_rows": failed, "total_rows": 10, "sample": ["ana@empresa.com.br"]}]
    return {"measured_at": at, "date_reference": DAY, "report": {"entity": "Vendas", "rows": 10, "results": results}}


# --- publicar e buscar ------------------------------------------------------------------------------------
def test_each_environment_publishes_and_the_monitor_shows_them_side_by_side(shop_model, art, tmp_path):
    place, cache = FolderPlace(tmp_path / "lugar"), tmp_path / "copia"
    _run(art, 1, "failed", error="contato ana@empresa.com.br")
    _write(art / "quality.json", entities={"Vendas": _note(failed=1)})
    _write(art / "freshness.json", entities=[])
    assert publish(shop_model, place, "dev") == {"medições": 1, "notas": 1, "execuções": 1}
    _run(art, 2)
    _write(art / "quality.json", entities={"Vendas": _note()})
    publish(shop_model, place, "prod")
    sent = "".join(p.read_text(encoding="utf-8") for p in (tmp_path / "lugar").rglob("*.json"))
    assert "ana@empresa" not in sent and "sample" not in sent and shop_model.as_posix() not in sent

    assert fetch(place, cache) == ["dev", "prod"]
    monitor = Monitor(shop_model, clock=lambda: NOW)
    monitor.show({name: cache / name for name in ("dev", "prod")})
    version, page = monitor.page()
    assert list(page) == ["prod", "dev"] and page["prod"]["meta"]["environment"] == "prod" and page["prod"]["meta"]["published_at"]
    assert [len(s["open_failures"]) for s in page.values()] == [0, 1]
    notes = {name: next(e for e in s["entities"] if e["id"] == "Vendas")["quality"]["status"] for name, s in page.items()}
    assert notes == {"prod": "aprovada", "dev": "reprovada"} and monitor.page()[0] == version
    assert artifacts_dir(shop_model) == art  # fora do bloco de leitura, nada mudou


def test_publishing_again_sends_only_what_is_new_and_never_goes_back(shop_model, art, tmp_path):
    place = FolderPlace(tmp_path / "lugar")
    _run(art, 1)
    _write(art / "freshness.json", entities=[])
    _write(art / "quality.json", entities={"Vendas": _note()})
    publish(shop_model, place, "prod")
    assert publish(shop_model, place, "prod") == {"medições": 0, "notas": 0, "execuções": 0}
    (art / "pipelines" / PIPELINE / "history" / f"20261218T100001Z_{DAY}_ab12.json").unlink()  # outro job, em outra máquina
    _run(art, 2)
    _write(art / "freshness.json", at=NOW - timedelta(days=1), entities=[{"entity": "velha"}])
    _write(art / "quality.json", entities={"Vendas": _note("2026-12-01T00:00:00Z", failed=3)})
    assert publish(shop_model, place, "prod") == {"medições": 0, "notas": 0, "execuções": 1}
    assert len(place.list("prod/pipelines")) == 2 and place.document("prod/freshness.json")["entities"] == []


def test_a_notebook_run_and_an_erasure_are_published_without_the_person(shop_model, art, tmp_path):
    place = FolderPlace(tmp_path / "lugar")
    run = {"pipeline": PIPELINE, "date_reference": DAY, "started_at": "2026-12-18T10:00:00Z", "invocation_id": "ab12", "status": "success"}
    _write(art / "pipelines" / PIPELINE / "run_results.json", **run)
    _write(art / "erase" / "P-1.json", request="P-1", status="feito", titular="Ana", libs_result={"shop": {"ok": True, "items": [{"entity": "Vendas", "rows": 2, "path": "x"}]}})
    publish(shop_model, place, "prod")
    assert len(place.list("prod/pipelines")) == 1
    erased = place.document("prod/erase/P-1.json")
    assert erased["libs_result"]["shop"]["items"] == [{"entity": "Vendas", "rows": 2}] and "titular" not in erased


def test_fetch_ignores_what_it_does_not_know_and_drops_an_environment_that_left(shop_model, art, tmp_path):
    base, cache = tmp_path / "lugar", tmp_path / "copia"
    place = FolderPlace(base)
    publish(shop_model, place, "prod")
    publish(shop_model, place, "dev")
    (base / "prod" / "quality.json").write_text("{}", encoding="utf-8")  # nome que o lugar não usa
    (base / "prod" / "freshness.json").write_text("{quebrado", encoding="utf-8")
    (base / "solta").mkdir()
    (base / "solta" / "environment.json").write_text("{}", encoding="utf-8")
    (base / "MAIUSCULA").mkdir()
    (base / "MAIUSCULA" / "environment.json").write_text("{}", encoding="utf-8")
    assert fetch(place, cache) == ["dev", "prod", "solta"]
    assert sorted(p.name for p in (cache / "prod").iterdir()) == ["environment.json"]
    (base / "dev" / "environment.json").unlink()
    assert fetch(place, cache) == ["prod", "solta"] and not (cache / "dev").exists()


def test_lake_is_the_cloud_of_the_first_entity(shop_model, art, tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "nuvem"))
    project = Project.load(shop_model)
    provider = next(i.instance.storage_provider.provider_name for i in project.manifest.entities if i.instance is not None)
    with project.importable():
        place = open_place(project.manifest, "lake:governanca/monitor")
        assert isinstance(place, LakePlace) and place.name == f"{provider}:governanca/monitor"
        publish(shop_model, place, "prod")
        assert place.list() == ["prod/environment.json"] and place.read("prod/nada.json") is None
        assert (tmp_path / "nuvem" / "governanca" / "monitor" / "prod" / "environment.json").is_file()
        assert isinstance(open_place(project.manifest, r"C:\pasta"), FolderPlace)
        for wrong in ("marte:governanca/x", "lake:/", "lake:a/../b", "onelake:so_workspace"):
            with pytest.raises(DaedalusError):
                open_place(project.manifest, wrong)


@pytest.mark.parametrize("name", ["", "../prod", "prod/x", "a b", "-x"])
def test_an_environment_name_is_a_safe_folder(name):
    with pytest.raises(DaedalusError):
        environment_name(name)
    assert environment_name(" PROD ") == "prod"


def test_reading_another_folder_beats_both_variables(shop_model, art, tmp_path, monkeypatch):
    monkeypatch.setenv("DAEDALUSPY_RUN_RESULTS_DIR", str(tmp_path / "runs"))
    with reading(tmp_path / "prod"):
        assert artifacts_dir(shop_model) == run_results_dir(shop_model) == tmp_path / "prod"
    assert run_results_dir(shop_model) == tmp_path / "runs"


# --- medir ------------------------------------------------------------------------------------------------
def test_quality_is_read_again_only_for_a_new_or_rewritten_partition():
    entities = [{"id": n} for n in ("nova", "igual", "regravada", "sem_data")]
    fresh = {"entities": [{"entity": "nova", "partition": "2026-12-19", "written_at": "2026-12-19T06:00:00Z"},
                          {"entity": "igual", "partition": DAY, "written_at": "2026-12-18T06:00:00Z"},
                          {"entity": "regravada", "partition": DAY, "written_at": "2026-12-20T11:00:00Z"},
                          {"entity": "sem_data", "partition": None}]}
    known = {name: {"measured_at": "2026-12-20T10:00:00Z", "date_reference": DAY} for name in ("nova", "igual", "regravada")}
    assert to_test(entities, fresh, known) == [("nova", "2026-12-19"), ("regravada", DAY)]
    assert to_test([{**e, "measurable": False} for e in entities], fresh, {}) == []


def test_measuring_judges_by_the_new_file_and_not_by_the_exit_code(shop_model, art):
    asked = []

    def run(root, argv):
        asked.append(argv)
        if argv[0] == "audit":
            return 1, "ERRO sem permissão no container\nmais texto"
        name = {"freshness": "freshness.json", "test": "quality.json", "retention": "retention.json"}[argv[0]]
        _write(art / name, entities=[{"entity": "Vendas", "partition": DAY, "written_at": "2026-12-18T06:00:00Z"}] if argv[0] == "freshness" else {})
        return 3, "achou problema"  # medição feita: o problema aparece na página, não aqui

    steps = []
    failures = measure(shop_model, [{"id": "Vendas"}], lambda *step: steps.append(step), run=run, now=NOW)
    assert failures == ["Nuvem contra o código: ERRO sem permissão no container"]
    assert asked == [["freshness"], ["test", "Vendas", "--date", DAY], ["audit", "cloud"], ["retention", "--date", "2026-12-20"]]
    assert steps[0] == ("Atualização dos dados", 1, 4) and steps[-1] == ("Prazos de guarda", 4, 4)
    asked.clear()
    measure(shop_model, [], run=run, now=NOW + timedelta(hours=1), everything=False)
    assert [a[0] for a in asked] == ["freshness", "audit"]  # a guarda foi medida há uma hora; a auditoria falhou e tenta de novo


def _wait(check, seconds=10):
    limit = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < limit, "não aconteceu a tempo"
        time.sleep(0.01)


def test_one_collection_at_a_time_and_an_error_does_not_stop_the_next():
    gate, calls = threading.Event(), []

    def work(everything, progress):
        calls.append(everything)
        progress("Qualidade", 2, 4)
        gate.wait(10)
        raise OSError("sem rede")

    collector = Collector(work, "medir")
    assert collector.now() and not collector.now()
    _wait(lambda: (collector.state()["step"] or {}).get("title") == "Qualidade")
    gate.set()
    _wait(lambda: not collector.state()["running"])
    state = collector.state()
    assert "sem rede" in state["errors"][0] and state["last"] and state["next"] is None and calls == [True]
    assert collector.now()


def test_the_automatic_runs_by_the_clock_and_can_be_turned_off():
    clock, calls = [NOW], []
    collector = Collector(lambda everything, progress: calls.append(everything) or [], "buscar", 5, clock=lambda: clock[0])
    assert collector.state()["next"] == "2026-12-20T12:05:00Z" and not calls
    clock[0] += timedelta(minutes=6)
    collector.every(5)  # troca o intervalo: conta de novo a partir de agora
    assert not calls
    clock[0] += timedelta(minutes=6)
    collector._wake.set()
    _wait(lambda: calls == [False] and not collector.state()["running"])
    collector.every(0)
    _wait(lambda: not collector._ticking)
    assert collector.state()["next"] is None
    with pytest.raises(ValueError):
        collector.every(7)


# --- indicadores --------------------------------------------------------------------------------------------
def test_every_indicator_has_an_area_and_every_area_is_measured_or_says_why():
    areas = {key: why for key, _, why in AREAS}
    used = {i.area for i in INDICATORS}
    assert used == {key for key, why in areas.items() if why is None} and len({i.id for i in INDICATORS}) == len(INDICATORS)
    assert all(0 <= i.tolerance <= i.target <= 100 for i in INDICATORS)


def test_what_was_not_measured_stays_out_of_the_count(shop_model, art):
    items = {i["id"]: i for i in Monitor(shop_model, clock=lambda: NOW).snapshot()[1]["indicators"]["items"]}
    assert items["nuvem"]["value"] is None and items["nuvem"]["level"] == "none"  # nunca auditada não é conforme nem não conforme
    assert items["aprovada"]["value"] is None and items["medida"]["value"] == 0 and items["medida"]["level"] == "bad"
    assert set(items["dono"]["ok"]) | set(items["dono"]["bad"]) == {e["id"] for e in Monitor(shop_model).snapshot()[1]["entities"]}


def test_file_without_columns_is_not_charged_for_columns():
    """XML não tem coluna: não conta contra chave, regra, descrição, glossário nem qualidade."""
    xml = {"id": "Nota", "name": "Nota", "tier": "raw", "domain": "fiscal", "owner": "CFO", "steward": "Ana", "produced_by": [], "primary_key": [],
           "columns": [], "freshness": None, "classification": "interna", "cloud": None, "description": "XML da nota", "quality": None,
           "personal": 0, "treatment": None, "retention": None, "measurable": False}
    values = {i["id"]: i["value"] for i in build_indicators([xml], [], {i.id: (100, 90) for i in INDICATORS} | {"nota": (95, 85)})["items"]}
    assert all(values[name] is None for name in ("chave", "regras", "colunas", "termos", "medida")) and values["dono"] == 100


@pytest.mark.parametrize("value, expected", [(None, "none"), (100, "good"), (95, "good"), (94.9, "warn"), (85, "warn"), (84.9, "bad"), (0, "bad")])
def test_the_color_comes_from_the_target_and_the_tolerance(value, expected):
    assert level(value, 95, 85) == expected


def test_a_project_can_change_its_targets_and_a_broken_file_is_said(shop_model, art):
    path = shop_model / "monitor_targets.json"
    monitor = Monitor(shop_model, clock=lambda: NOW)
    monitor.snapshot()
    path.write_text('{"medida": [0, 0]}', encoding="utf-8")
    assert load_targets(shop_model)["medida"] == (0, 0)
    snapshot = monitor.snapshot()[1]  # mudou o arquivo, mudou a página
    assert next(i for i in snapshot["indicators"]["items"] if i["id"] == "medida")["level"] == "good"
    for text in ("{", "[]", '{"medida": [50, 90]}', '{"medida": 90}', '{"medida": ["a", "b"]}', '{"nada": [90, 50]}'):
        path.write_text(text, encoding="utf-8")
        with pytest.raises(DaedalusError):
            load_targets(shop_model)
    assert "indicador desconhecido" in Monitor(shop_model).snapshot()[1]["meta"]["targets_error"]
    assert build_indicators([], [], {i.id: (100, 90) for i in INDICATORS} | {"nota": (95, 85)})["items"][0]["level"] == "none"


# --- o comando e o botão --------------------------------------------------------------------------------------
def test_collect_publish_and_from_work_together(shop_model, art, cli_runner, tmp_path, monkeypatch):
    _seed_lake(shop_model)
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    place = str(tmp_path / "lugar")
    monkeypatch.setattr(command, "measure", lambda root, entities, tell: [tell("Qualidade", 2, 4)] and [])
    result = cli_runner(["monitor", "--collect", "--publish", place, "--env", "Prod"])
    _ok(result)
    assert "medições feitas" in result["stdout"] and "1 execução" in result["stdout"] and "Qualidade (2 de 4)" in result["stderr"]
    _ok(cli_runner(["monitor", "--publish", place, "--env", "dev"]))
    envelope = _json(cli_runner(["monitor", "--check", "--from", place, "--json"]))
    assert set(envelope["result"]) == {"prod", "dev"}
    assert "[prod]" in cli_runner(["monitor", "--check", "--from", place])["stdout"]
    _ok(cli_runner(["monitor", "--output", str(tmp_path / "pagina"), "--from", place]))
    assert '"prod": {' in (tmp_path / "pagina" / "data.js").read_text(encoding="ascii")
    monkeypatch.setattr(command, "measure", lambda *a: ["Nuvem contra o código: sem permissão"])
    failed = cli_runner(["monitor", "--collect"])
    assert failed["returncode"] == 1 and "não mediu: Nuvem contra o código" in failed["stdout"]
    assert cli_runner(["monitor", "--collect", "--from", place])["returncode"] == 2
    empty = cli_runner(["monitor", "--check", "--from", str(tmp_path / "vazio")])
    assert empty["returncode"] == 1 and "nenhum ambiente publicado" in empty["stderr"]


def test_the_button_only_answers_who_read_the_page(shop_model, art):
    done = threading.Event()
    collector = Collector(lambda everything, progress: done.set() or [], "medir")
    server = command.make_server(Monitor(shop_model, live=True), port=0, collector=collector)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"

    def ask(path, body=b"{}", token=None):
        request = urllib.request.Request(base + path, data=body, method="POST", headers={} if token is None else {command.TOKEN_HEADER: token})  # noqa: S310
        try:
            with urllib.request.urlopen(request) as response:  # noqa: S310 - loopback do teste
                return response.status
        except urllib.error.HTTPError as error:
            error.close()
            return error.code

    def read(path):
        with urllib.request.urlopen(base + path) as response:  # noqa: S310
            return response.headers, response.read()

    try:
        headers, body = read("/data.js")
        assert headers["Cross-Origin-Resource-Policy"] == "same-origin" and server.token.encode() not in body  # <script> de outro site não ganha o token
        data = json.loads(read("/data.json")[1])
        token = data["collector"]["token"]
        assert data["data"] and "data" not in json.loads(read(f"/data.json?version={data['version']}")[1])
        assert [ask("/collect"), ask("/collect", token="errado"), ask("/outro", token=token)] == [403, 403, 404] and not done.is_set()
        assert [ask("/every", b'{"minutes": 7}', token), ask("/every", b"[]", token), ask("/every", b"{", token)] == [400] * 3
        assert ask("/every", b'{"minutes": 60}', token) == 204 and collector.state()["minutes"] == 60
        assert ask("/collect", token=token) == 204 and done.wait(10)
    finally:
        collector.every(0)
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    exposed = command.make_server(Monitor(shop_model, live=True), "0.0.0.0", 0, collector)  # noqa: S104
    assert exposed.collector is None  # na rede, sem senha: a página só mostra
    exposed.server_close()


def test_the_collector_measures_here_or_brings_the_environments(shop_model, art, tmp_path, monkeypatch):
    place = FolderPlace(tmp_path / "lugar")
    publish(shop_model, place, "prod")
    monitor = Monitor(shop_model, live=True)
    bring = command.MonitorCommand()._collector(monitor, place, tmp_path / "copia", 0)
    _wait(lambda: list(monitor.environments) == ["prod"] and not bring.state()["running"])
    assert bring.state()["kind"] == "buscar" and bring.state()["errors"] == []
    monkeypatch.setattr(command, "measure", lambda root, entities, progress, everything: ["mediu"])
    gauge = command.MonitorCommand()._collector(monitor, None, None, 0)
    assert gauge.now()
    _wait(lambda: gauge.state()["errors"] == ["mediu"])


def test_the_measuring_process_is_this_daedaluspy(shop_model, monkeypatch):
    code, text = collect._command(shop_model, ["ls"])
    assert code == 0, text

    def slow(*args, **kwargs):
        raise collect.subprocess.TimeoutExpired("x", 1)

    monkeypatch.setattr(collect.subprocess, "run", slow)
    assert collect._command(shop_model, ["ls"]) == (1, "passou de 60 minutos")


def test_inside_databricks_the_measuring_runs_in_the_job_process(shop_model, monkeypatch):
    """A sessão do Spark do job não passa para um processo filho."""
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.4")
    monkeypatch.setattr(collect.subprocess, "run", lambda *a, **k: pytest.fail("abriu outro processo"))
    code, text = collect._command(shop_model, ["ls"])
    assert code == 0, text
    code, text = collect._command(shop_model, ["test", "NaoExiste", "--date", "2026-12-18"])
    assert code != 0 and "NaoExiste" in text


@pytest.mark.parametrize("measured_at, title", [(None, "sem medição de qualidade"), ("2026-12-20T10:00:00Z", "sem regra de qualidade")])
def test_a_measured_entity_without_rules_is_not_called_unmeasured(measured_at, title):
    entity = {"id": "Classe", "measurable": True, "owner": "CFO", "quality": {"status": "sem medição", "measured_at": measured_at, "failing": []}}
    attention = _Attention({"entities": [entity]})
    attention.quality()
    assert [i["title"] for i in attention.items] == [f"1 entidade {title}"]


def test_the_cloud_is_the_one_of_the_environment_that_measured(shop_model, art, tmp_path):
    place, cache = FolderPlace(tmp_path / "lugar"), tmp_path / "copia"
    monitor = Monitor(shop_model)
    key = monitor.snapshot()[1]["entities"][0]["id"]
    publish(shop_model, place, "prod", {key: {"provider": "unity", "container": "main"}})
    monitor.show({"prod": cache / "prod"})
    assert monitor.snapshot()[1]["meta"]["waiting"] is True  # o lugar ainda não respondeu
    fetch(place, cache)
    snapshot = monitor.snapshot()[1]
    assert snapshot["meta"]["waiting"] is False
    assert {e["id"]: e["home"] for e in snapshot["entities"]}[key] == "Databricks"
