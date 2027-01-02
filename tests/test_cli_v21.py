"""Testes dos comandos da 2.1: grafo, seletor, ls, lineage, run com seletor, build, backfill, freshness, show e docs."""
import json
import os
import subprocess
import sys
import threading
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jsonschema
import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.project.artifacts import load_schema
from daedaluspy.project.project import Project
from tests.cli_fixtures import MASK_KEY, _json, _ok, _seed_lake

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = "2026-12-18"


def _artifacts(monkeypatch, tmp_path) -> Path:
    folder = tmp_path / "art"
    monkeypatch.setenv("DAEDALUSPY_ARTIFACTS_DIR", str(folder))
    return folder


def _set(project: Project, *selectors, exclude=None):
    return set(project.select(list(selectors), exclude).nodes)


# ---------------------------------------------------------------------------
# grafo e seletor
# ---------------------------------------------------------------------------
class TestSelector:
    def test_graph_edges_and_order(self, shop_model):
        project = Project.load(shop_model)
        graph = project.graph
        assert graph.producers("Vendas") == ["loja_vendas_clear"]
        assert graph.target_of("loja_receita_model") == "Receita"
        assert graph.pipeline_dependencies("loja_receita_model") == {"loja_vendas_clear"}
        assert graph.order(["loja_receita_model", "loja_vendas_clear"]) == ["loja_vendas_clear", "loja_receita_model"]
        assert graph.cycles() == []

    def test_grammar(self, shop_model):
        project = Project.load(shop_model)
        assert _set(project, "+Receita") == {"Receita", "loja_receita_model", "Vendas", "loja_vendas_clear",
                                              "Pedido", "Cliente"}
        assert _set(project, "Vendas+") == {"Vendas", "loja_receita_model", "Receita"}
        assert _set(project, "1+Receita") == {"Receita", "loja_receita_model"}
        assert _set(project, "tier:raw") == {"Pedido", "Cliente"}
        assert _set(project, "tier:clear,type:entity") == {"Vendas"}
        assert _set(project, "Pedido", "Cliente") == {"Pedido", "Cliente"}
        assert _set(project, "tier:raw", exclude=["Cliente"]) == {"Pedido"}
        assert "loja_vendas_clear" in _set(project, "tag:loja", "type:pipeline")

    @pytest.mark.parametrize("selector, code, hint", [
        ("Vendsa", "NODE_UNKNOWN", "Você quis dizer 'Vendas'?"),
        ("tire:raw", "SELECTOR_METHOD", "Você quis dizer 'tier'?"),
        ("tier:bronze", "SELECTOR_EMPTY", "Camadas: clear, model, raw"),
    ])
    def test_usage_errors_suggest(self, shop_model, selector, code, hint):
        with pytest.raises(DaedalusError) as error:
            Project.load(shop_model).select([selector])
        assert error.value.exit_code == 2 and error.value.code == code and hint in error.value.message

    def test_empty_selection_exits_2(self, shop_model, cli_runner):
        result = cli_runner(["ls", "--select", "tier:raw,type:pipeline"])
        assert result["returncode"] == 2 and "SELECTOR_EMPTY" not in result["stdout"]
        assert "corrigir:" in result["stderr"]


class TestLsAndLineage:
    def test_ls_on_a_project_without_nodes_exits_0_with_next_step(self, temp_workspace, cli_runner):
        """Costura 4: só a lib, sem entidades. Sem seletor é 0 e a dica; seleção explícita vazia é 2."""
        _ok(cli_runner(["create-lib", "corp"]))
        text = _ok(cli_runner(["ls"]))["stdout"]
        assert "nenhum nó no projeto" in text and "daedaluspy create-data" in text
        envelope = _json(_ok(cli_runner(["ls", "--json"])))
        assert envelope["ok"] is True and envelope["result"]["nodes"] == []
        assert "nenhum nó no projeto" in envelope["message"]
        names = _ok(cli_runner(["ls", "--output", "name"]))
        assert names["stdout"].strip() == "" and "nenhum nó no projeto" in names["stderr"]
        for explicit in (["--select", "tier:raw"], ["--exclude", "tier:raw"], ["--select", "Cliente"]):
            assert cli_runner(["ls", *explicit])["returncode"] == 2, explicit

    def test_ls_writes_manifest_without_absolute_paths(self, shop_model, cli_runner, monkeypatch, tmp_path):
        art = _artifacts(monkeypatch, tmp_path)
        result = _ok(cli_runner(["ls", "--select", "Vendas+", "--output", "name"]))
        assert result["stdout"].split() == ["Receita", "Vendas", "loja_receita_model"]
        manifest = json.loads((art / "manifest.json").read_text(encoding="utf-8"))
        jsonschema.validate(manifest, load_schema("manifest"))
        assert str(shop_model) not in json.dumps(manifest)
        assert manifest["pipelines"]["loja_receita_model"]["depends_on"] == ["loja_vendas_clear"]

    def test_ls_json_is_only_json(self, shop_model, cli_runner):
        envelope = _json(_ok(cli_runner(["ls", "--select", "tier:raw", "--json"])))
        assert envelope["schema_version"] == "1" and envelope["ok"] is True
        assert [n["id"] for n in envelope["result"]["nodes"]] == ["Cliente", "Pedido"]

    def test_lineage_text_mermaid_and_json(self, shop_model, cli_runner):
        text = _ok(cli_runner(["lineage", "Receita", "--upstream"]))["stdout"]
        assert "← loja_receita_model" in text and "[fonte vendas]" in text and "Pedido" in text
        mermaid = _ok(cli_runner(["lineage", "Vendas", "--format", "mermaid"]))["stdout"]
        assert mermaid.startswith("graph LR") and "loja_receita_model" in mermaid
        data = _json(_ok(cli_runner(["lineage", "Vendas", "--downstream", "--json"])))["result"]
        assert {n["id"] for n in data["nodes"]} == {"Vendas", "loja_receita_model", "Receita"}

    def test_check_select_limits_objects_not_rules(self, shop_model, cli_runner):
        all_codes = _json(_ok(cli_runner(["check", "--json"])))["result"]["policies"]
        scoped = _json(_ok(cli_runner(["check", "--select", "loja_receita_model", "--json"])))["result"]
        assert scoped["policies"] == all_codes and scoped["summary"] == {"errors": 0, "warnings": 0}

    def test_check_flags_second_producer_and_cycle(self, shop_model, cli_runner):
        _ok(cli_runner(["create-pipeline", "outra", "Vendas", "--tier", "clear", "--sources", "pedidos=Pedido",
                        "--output", "jobs"]))
        job = shop_model / "jobs" / "loja_receita_model"
        _replace(job / "config.py", "        self.vendas = Source(Vendas, client=lake)\n",
                 "        self.vendas = Source(Vendas, client=lake)\n        self.receita = Source(Receita, client=lake)\n")
        _replace(job / "steps.py", "    def __init__(self, vendas: Source) -> None:\n        super().__init__(reads=[vendas])",
                 "    def __init__(self, vendas: Source, receita: Source) -> None:\n        super().__init__(reads=[vendas, receita])")
        _replace(job / "flowbuilder.py", "CriaReceita(vendas=config.vendas)",
                 "CriaReceita(vendas=config.vendas, receita=config.receita)")
        result = cli_runner(["check", "--json"])
        assert result["returncode"] == 3
        codes = {f["code"] for f in _json(result)["result"]["findings"]}
        assert {"DPY010", "DPY011"} <= codes



def _replace(path, old, new):
    """Troca um trecho do código gerado; o trecho tem que existir (o teste não passa por engano)."""
    text = path.read_text(encoding="utf-8")
    assert old in text, f"{path.name}: trecho não encontrado: {old!r}"
    path.write_text(text.replace(old, new), encoding="utf-8")

# ---------------------------------------------------------------------------
# run com seletor, build e backfill
# ---------------------------------------------------------------------------
class TestRunBuildBackfill:
    def test_run_select_runs_in_graph_order(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        result = _ok(cli_runner(["run", "--select", "+Receita", "--date", DAY]))
        session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        jsonschema.validate(session, load_schema("run_results"))
        assert [r["node"] for r in session["results"]] == ["loja_vendas_clear", "loja_receita_model"]
        assert "OK=2" in result["stdout"]
        assert (tmp_path / "lake" / "datalake" / "model" / "receita" / "2026" / "12" / "2026.12.18").is_dir()

    def test_selecting_entity_selects_its_producer(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        _ok(cli_runner(["run", "Vendas", "--date", DAY]))
        session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        assert [r["node"] for r in session["results"]] == ["loja_vendas_clear"]

    def test_failed_producer_skips_dependents(self, shop_model, cli_runner, tmp_path):
        result = cli_runner(["build", "--select", "Vendas+", "loja_vendas_clear", "--date", DAY, "--json"])
        assert result["returncode"] == 1  # sem fonte no lake: falha de execução
        nodes = {(r["node"], r["status"]) for r in _json(result)["result"]["results"]}
        assert ("loja_vendas_clear", "failed") in nodes and ("loja_receita_model", "skipped") in nodes
        session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        skipped = next(r for r in session["results"] if r["node"] == "loja_receita_model")
        assert "loja_vendas_clear" in skipped["reason"]

    def test_build_tests_written_target(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        data = _json(_ok(cli_runner(["build", "--select", "+Receita", "--date", DAY, "--json"])))["result"]
        phases = [(r["node"], r["phase"]) for r in data["results"]]
        assert ("Vendas", "test") in phases and ("Receita", "test") in phases

    def test_build_check_gate_writes_nothing(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        _ok(cli_runner(["create-pipeline", "outra", "Vendas", "--tier", "clear", "--sources", "pedidos=Pedido",
                        "--output", "jobs"]))
        result = cli_runner(["build", "loja_vendas_clear", "--date", DAY])
        assert result["returncode"] == 3 and "DPY011" in result["stdout"]
        assert not (tmp_path / "lake" / "datalake" / "clear").exists()
        session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        assert session["results"][0]["phase"] == "check" and session["exit_code"] == 3

    def test_backfill_continues_and_lists_failed_dates(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        result = cli_runner(["backfill", "loja_vendas_clear", "--from", "2026-12-17", "--to", DAY])
        assert result["returncode"] == 1
        assert "--dates 2026-12-17" in result["stdout"] + result["stderr"]
        assert (tmp_path / "lake" / "datalake" / "clear" / "vendas" / "2026" / "12" / "2026.12.18").is_dir()

    def test_backfill_fail_fast_reports_dates_that_never_ran(self, shop_model, cli_runner, tmp_path):
        """AUD-21 (BKF-02): com --fail-fast, data que não rodou sai como "não executada" e entra no --dates."""
        _seed_lake(shop_model)  # só 2026-12-18 tem raw: 2026-12-17 falha e o --fail-fast para ali
        result = cli_runner(["backfill", "loja_vendas_clear", "--from", "2026-12-17", "--to", "2026-12-19",
                             "--fail-fast"])
        assert result["returncode"] == 1
        out = result["stdout"] + result["stderr"]
        assert "datas: 2026-12-17 FALHOU, 2026-12-18 não executada, 2026-12-19 não executada" in out
        assert "2 data(s) não executada(s) (--fail-fast parou antes): 2026-12-18, 2026-12-19" in out
        assert "--dates 2026-12-17,2026-12-18,2026-12-19" in out
        assert "0 de 3 data(s) rodaram e gravaram." in out
        assert "As não executadas (2026-12-18, 2026-12-19) não rodaram nem gravaram nada." in out
        assert "As outras datas rodaram" not in out
        assert not (tmp_path / "lake" / "datalake" / "clear").exists()
        session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        assert {r["date_reference"] for r in session["results"]} == {"2026-12-17"}
        data = _json(cli_runner(["backfill", "loja_vendas_clear", "--from", "2026-12-17", "--to", "2026-12-19",
                                 "--fail-fast", "--json"]))["result"]
        assert data["dates"] == {"2026-12-17": "FALHOU", "2026-12-18": "não executada", "2026-12-19": "não executada"}
        assert data["failed_dates"] == ["2026-12-17"] and data["not_run_dates"] == ["2026-12-18", "2026-12-19"]
        assert data["retry_dates"] == ["2026-12-17", "2026-12-18", "2026-12-19"]

    def test_backfill_without_fail_fast_runs_every_date(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        data = _json(cli_runner(["backfill", "loja_vendas_clear", "--from", "2026-12-17", "--to", DAY, "--json"]))
        assert data["exit_code"] == 1
        assert data["result"]["dates"] == {"2026-12-17": "FALHOU", DAY: "OK"}
        assert data["result"]["not_run_dates"] == [] and data["result"]["retry_dates"] == ["2026-12-17"]
        error = next(e for e in data["errors"] if e["code"] == "BACKFILL_FAILED")
        assert error["not_done"] == ("1 de 2 data(s) rodaram e gravaram. "
                                     "Nas que falharam, o detalhe de cada pipeline diz o que foi gravado.")

    def test_backfill_dry_run_and_reversed_range(self, shop_model, cli_runner, tmp_path):
        _seed_lake(shop_model)
        dry = _ok(cli_runner(["backfill", "loja_vendas_clear", "--from", "2026-12-16", "--to", DAY, "--dry-run"]))
        assert "2026.12.16" in dry["stdout"] and not (tmp_path / "lake" / "datalake" / "clear").exists()
        assert cli_runner(["backfill", "loja_vendas_clear", "--from", DAY, "--to", "2026-12-16"])["returncode"] == 2

    def test_ctrl_c_exits_130_and_writes_run_results(self, shop_model, cli_runner, tmp_path, monkeypatch):
        from daedaluspy.project import runner

        class Interrupted:
            run_results_dir = invocation_id = ""

            def run(self, *args, **kwargs):
                raise KeyboardInterrupt

        monkeypatch.setattr(runner.Runner, "_flow", lambda self, name: Interrupted())
        result = cli_runner(["run", "loja_vendas_clear", "--date", DAY])
        assert result["returncode"] == 130 and "Traceback" not in result["stderr"]
        session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        assert session["status"] == "interrupted" and session["exit_code"] == 130

    def test_generated_main_requires_the_date(self, shop_model):
        env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(shop_model), str(shop_model / "jobs")])}
        code = ("from loja_vendas_clear.main import main\n"
                "try:\n    main(None, lake=None, mask_key=None, logger=None)\nexcept Exception as exc:\n"
                "    print(type(exc).__name__)\n")
        out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, check=False)
        assert out.stdout.strip() == "MissingDateReference", out.stderr
        cli = subprocess.run([sys.executable, "-m", "loja_vendas_clear.main"], capture_output=True, text=True,
                             env=env, check=False, cwd=shop_model)
        assert cli.returncode == 2 and "--date" in cli.stderr and "Nada foi executado." in cli.stderr


# ---------------------------------------------------------------------------
# freshness e show
# ---------------------------------------------------------------------------
ISO_Z = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z"


@pytest.fixture
def brasilia(monkeypatch):
    """Máquina no horário de Brasília (UTC-3): o horário ingênuo divergiria do UTC em três horas."""
    import time

    if not hasattr(time, "tzset"):
        pytest.skip("o Windows não troca o fuso do processo (time.tzset)")
    monkeypatch.setenv("TZ", "BRT3")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def test_timestamps_are_utc_with_z(shop_model, cli_runner, tmp_path, monkeypatch, brasilia):
    """AUD-27: started_at (run_results do CLI e do pipeline), freshness e o audit lake em UTC com Z."""
    import re

    art = _artifacts(monkeypatch, tmp_path)
    _seed_lake(shop_model)
    _ok(cli_runner(["run", "loja_vendas_clear", "--date", DAY]))
    session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
    jsonschema.validate(session, load_schema("run_results"))  # o schema exige run.started_at com Z
    started = session["results"][0]["run"]["started_at"]
    generated = session["metadata"]["generated_at"]
    assert re.fullmatch(ISO_Z, started) and re.fullmatch(ISO_Z, generated)
    gap = datetime.fromisoformat(generated[:-1]) - datetime.fromisoformat(started[:-1])
    assert timedelta(0) <= gap < timedelta(minutes=5)  # mesmo relógio: sem as três horas do fuso
    own = tmp_path / "run_results" / "pipelines" / "loja_vendas_clear" / "run_results.json"
    assert json.loads(own.read_text(encoding="utf-8"))["started_at"] == started

    fresh = _json(cli_runner(["freshness", "--select", "Vendas", "--json"]))["result"]
    assert re.fullmatch(ISO_Z, fresh["now"]) and fresh["entities"][0]["written_at"].endswith("Z")
    text = cli_runner(["freshness", "--select", "Vendas", "--now", "2026-12-18T21:30:00-03:00"])["stdout"]
    written = fresh["entities"][0]["written_at"][:19] + "Z"
    assert re.search(rf"\b{re.escape(written)}\b", text), text  # a tabela também diz Z, igual ao JSON e ao rodapé
    assert "medido em 2026-12-19T00:30:00Z" in text  # --now com fuso vira UTC antes do Z
    jsonschema.validate(json.loads((art / "freshness.json").read_text(encoding="utf-8")), load_schema("freshness"))
    audit = _json(cli_runner(["audit", "lake", "--date", DAY, "--json"]))
    assert re.fullmatch(ISO_Z, json.loads((art / "audit_lake.json").read_text(encoding="utf-8"))["generated_at"]), audit


class TestFreshness:
    @staticmethod
    def _run(cli_runner, *extra):
        return cli_runner(["freshness", "--select", "Vendas", *extra])

    def test_no_partition_is_error_with_prefix(self, shop_model, cli_runner):
        result = self._run(cli_runner)
        assert result["returncode"] == 4 and "clear/vendas/" in result["stdout"]

    def test_status_by_age(self, shop_model, cli_runner, tmp_path, monkeypatch):
        art = _artifacts(monkeypatch, tmp_path)
        _seed_lake(shop_model)
        _ok(cli_runner(["run", "loja_vendas_clear", "--date", DAY]))
        now = datetime.now(timezone.utc)
        ok = _json(_ok(self._run(cli_runner, "--now", (now + timedelta(minutes=30)).isoformat(), "--json")))
        item = ok["result"]["entities"][0]
        assert item["status"] == "ok" and item["partition"] == DAY and 0.4 < item["age_hours"] < 0.6
        warn = self._run(cli_runner, "--now", (now + timedelta(minutes=90)).isoformat())
        assert warn["returncode"] == 0 and "aviso" in warn["stdout"]
        assert self._run(cli_runner, "--now", (now + timedelta(minutes=90)).isoformat(), "--warn-error")[
            "returncode"] == 4
        assert self._run(cli_runner, "--now", (now + timedelta(hours=3)).isoformat())["returncode"] == 4
        saved = json.loads((art / "freshness.json").read_text(encoding="utf-8"))
        jsonschema.validate(saved, load_schema("freshness"))

    def test_entity_without_freshness_does_not_fail(self, shop_model, cli_runner):
        result = _ok(cli_runner(["freshness", "--select", "tier:raw"]))
        assert result["stdout"].count("sem freshness") >= 2

    def test_entity_without_freshness_still_says_the_newest_partition(self, shop_model, cli_runner):
        """É por ela que o monitor sabe que há dado novo para medir."""
        _seed_lake(shop_model)
        items = _json(_ok(cli_runner(["freshness", "--select", "tier:raw", "--json"])))["result"]["entities"]
        assert {i["status"] for i in items} == {"none"} and all(i["partition"] == DAY and i["written_at"] for i in items)

    def test_an_entity_that_does_not_open_does_not_stop_the_others(self, shop_model, cli_runner, monkeypatch):
        from daedaluspy._validation import DaedalusError
        from daedaluspy.project.project import Project

        _seed_lake(shop_model)
        opens = Project.client_for

        def client_for(self, entity_id):
            if entity_id.endswith("Vendas"):
                raise DaedalusError("não consegui abrir o banco", code="CONNECTION_FAILED", fix="defina DATABRICKS_HOST")
            return opens(self, entity_id)

        monkeypatch.setattr(Project, "client_for", client_for)
        result = cli_runner(["freshness", "--json"])
        items = {i["entity"].split(".")[-1]: i for i in _json(result)["result"]["entities"]}
        assert result["returncode"] == 1 and items["Vendas"]["status"] == "error" and items["Vendas"]["fix"] == "defina DATABRICKS_HOST"
        assert any(i["partition"] == DAY for name, i in items.items() if name != "Vendas")


class TestShow:
    def test_personal_columns_are_redacted(self, shop_model, cli_runner):
        _seed_lake(shop_model)
        _ok(cli_runner(["run", "loja_vendas_clear", "--date", DAY]))
        text = _ok(cli_runner(["show", "Vendas", "--date", DAY, "--limit", "3"]))
        assert "***" in text["stdout"] and "3 linha(s)" in text["stdout"]
        data = _json(_ok(cli_runner(["show", "loja_vendas_clear", "--date", DAY, "--json"])))["result"]
        assert data["masked_columns"] == ["nome_cliente"]
        assert {row["nome_cliente"] for row in data["rows"]} == {"***"}

    def test_raw_is_redacted_too_and_no_unmask_flag(self, shop_model, cli_runner):
        _seed_lake(shop_model)
        rows = _json(_ok(cli_runner(["show", "Cliente", "--date", DAY, "--json"])))["result"]["rows"]
        assert rows and {row["nome"] for row in rows} == {"***"}
        for flag in ("--unmask", "--raw"):
            assert cli_runner(["show", "Cliente", "--date", DAY, flag])["returncode"] == 2
        assert "--unmask" not in cli_runner(["show", "--help"])["stdout"]

    def test_usage_and_missing_partition(self, shop_model, cli_runner):
        _seed_lake(shop_model)
        bad_column = cli_runner(["show", "Cliente", "--date", DAY, "--columns", "nom"])
        assert bad_column["returncode"] == 2 and "Você quis dizer 'nome'?" in bad_column["stderr"]
        assert cli_runner(["show", "Cliente", "--date", DAY, "--limit", "0"])["returncode"] == 2
        missing = cli_runner(["show", "Cliente", "--date", "2026-12-01"])
        assert missing["returncode"] == 1 and "raw/cliente/2026/12/2026.12.01" in missing["stderr"]

    def test_without_mask_key_shows_nothing(self, shop_model, cli_runner, monkeypatch):
        _seed_lake(shop_model)
        monkeypatch.delenv("DATA_MASK_KEY")
        result = cli_runner(["show", "Cliente", "--date", DAY])
        assert result["returncode"] == 1 and result["stdout"] == ""


# ---------------------------------------------------------------------------
# docs
# ---------------------------------------------------------------------------
class TestDocs:
    def test_generate_is_deterministic_escaped_and_valid(self, shop_model, cli_runner, monkeypatch, tmp_path):
        art = _artifacts(monkeypatch, tmp_path)
        vendas = shop_model / "shop" / "data" / "clear" / "vendas.py"
        vendas.write_text(vendas.read_text(encoding="utf-8").replace(
            'class Vendas(BaseEntity):\n    """', 'class Vendas(BaseEntity):\n    """<script>alert(1)</script> ', 1),
            encoding="utf-8")
        _ok(cli_runner(["docs", "generate"]))
        first = (art / "docs" / "index.html").read_bytes()
        _ok(cli_runner(["docs", "generate"]))
        assert (art / "docs" / "index.html").read_bytes() == first
        html = first.decode("utf-8")
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html and "<script>alert(1)" not in html
        assert "não substitui o controle de acesso" in html
        assert str(shop_model) not in html and MASK_KEY not in html
        for section in ("entities", "pipelines", "lineage", "findings", "runs"):
            assert f'id="{section}"' in html
        manifest = json.loads((art / "manifest.json").read_text(encoding="utf-8"))
        jsonschema.validate(manifest, load_schema("manifest"))
        assert {"style.css", "search.js", "index.html"} <= {p.name for p in (art / "docs").iterdir()}

    def test_dry_run_writes_nothing(self, shop_model, cli_runner, monkeypatch, tmp_path):
        art = _artifacts(monkeypatch, tmp_path)
        data = _json(_ok(cli_runner(["docs", "generate", "--dry-run", "--json"])))["result"]
        assert data["dry_run"] and not art.exists()

    def test_extension_point_and_glossary(self, shop_model, cli_runner, monkeypatch, tmp_path):
        """O glossário vem das colunas da entidade: term e definition (daedaluspy.governance.glossary)."""
        from daedaluspy.project import docs

        vendas = shop_model / "shop" / "data" / "clear" / "vendas.py"
        text = vendas.read_text(encoding="utf-8")
        assert 'VALOR = Column("valor", Decimal(18, 2))' in text
        text = text.replace('VALOR = Column("valor", Decimal(18, 2))',
                            'VALOR = Column("valor", Decimal(18, 2), term="Venda <líquida>", '
                            'definition="Valor do pedido depois do desconto.")')
        vendas.write_text(text, encoding="utf-8")

        art = _artifacts(monkeypatch, tmp_path)
        docs.register_docs_section(docs.DocsSection("governanca", "Governança", lambda ctx: "<p>painel</p>", 60))
        try:
            data = _json(_ok(cli_runner(["docs", "generate", "--json"])))["result"]
        finally:
            docs.unregister_docs_section("governanca")
        assert "glossary" in data["sections"] and "governanca" in data["sections"]
        assert data["glossary_terms"] == 1
        html = (art / "docs" / "index.html").read_text(encoding="utf-8")
        assert "Venda &lt;líquida&gt;" in html and "<p>painel</p>" in html
        assert 'href="#entity-Vendas">Vendas</a>.valor' in html
        manifest = json.loads((art / "manifest.json").read_text(encoding="utf-8"))
        jsonschema.validate(manifest, load_schema("manifest"))
        [term] = manifest["glossary"]
        assert term["name"] == "Venda <líquida>" and term["definition"] == "Valor do pedido depois do desconto."
        assert term["usages"] == [{"entity": "Vendas", "column": "valor"}]

    def test_glossary_section_without_terms(self, shop_model, cli_runner, monkeypatch, tmp_path):
        art = _artifacts(monkeypatch, tmp_path)
        data = _json(_ok(cli_runner(["docs", "generate", "--json"])))["result"]
        assert "glossary" in data["sections"] and data["glossary_terms"] == 0
        assert "Nenhum termo declarado" in (art / "docs" / "index.html").read_text(encoding="utf-8")

    def test_serve_without_docs_exits_2(self, shop_model, cli_runner, monkeypatch, tmp_path):
        _artifacts(monkeypatch, tmp_path)
        result = cli_runner(["docs", "serve"])
        assert result["returncode"] == 2 and "daedaluspy docs generate" in result["stderr"]

    def test_serve_binds_loopback_with_security_headers(self, shop_model, cli_runner, monkeypatch, tmp_path):
        from daedaluspy.commands.docs import DEFAULT_HOST, make_server

        art = _artifacts(monkeypatch, tmp_path)
        _ok(cli_runner(["docs", "generate"]))
        assert DEFAULT_HOST == "127.0.0.1"
        server = make_server(art / "docs", port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = server.server_address[:2]
            assert host == "127.0.0.1"
            with urllib.request.urlopen(f"http://{host}:{port}/") as response:  # noqa: S310 - loopback do teste
                assert response.status == 200
                assert "default-src 'self'" in response.headers["Content-Security-Policy"]
                assert response.headers["X-Content-Type-Options"] == "nosniff"
            for path in ("/../manifest.json", "/%2e%2e/manifest.json"):
                with pytest.raises(urllib.error.HTTPError) as error:
                    urllib.request.urlopen(f"http://{host}:{port}{path}")  # noqa: S310
                assert error.value.code == 404
                error.value.close()
            rebound = urllib.request.Request(f"http://{host}:{port}/", headers={"Host": f"site.example:{port}"})  # noqa: S310
            with pytest.raises(urllib.error.HTTPError) as error:  # DNS rebinding: site de fora apontado para 127.0.0.1
                urllib.request.urlopen(rebound)  # noqa: S310
            assert error.value.code == 421
            error.value.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


def test_fmt_utc_always_says_z():
    from daedaluspy.commands.freshness import fmt_utc

    assert fmt_utc("2026-12-18T09:00:00.123456Z") == "2026-12-18T09:00:00Z"
    assert fmt_utc("2026-12-18T06:00:00-03:00") == "2026-12-18T09:00:00Z"
    assert fmt_utc(datetime(2026, 12, 18, 9, 0)) == "2026-12-18T09:00:00Z"
    assert fmt_utc(None) == "" and fmt_utc("") == ""


def test_docs_serve_ctrl_c_exits_130_without_traceback(shop_model, cli_runner, monkeypatch, tmp_path):
    """Ctrl-C no docs serve: servidor fechado, saída 130 como todo comando interrompido, sem traceback."""
    from daedaluspy.commands import docs

    _artifacts(monkeypatch, tmp_path)
    _ok(cli_runner(["docs", "generate"]))
    closed = []

    class Interrupted:
        server_address = ("127.0.0.1", 18080)

        def serve_forever(self):
            raise KeyboardInterrupt

        def server_close(self):
            closed.append(True)

    monkeypatch.setattr(docs, "make_server", lambda *a, **k: Interrupted())
    result = cli_runner(["docs", "serve", "--port", "0"])
    assert result["returncode"] == 130 and closed == [True]
    assert "docs serve interrompido (Ctrl-C)" in result["stderr"] and "Traceback" not in result["stderr"]
    envelope = _json(cli_runner(["docs", "serve", "--port", "0", "--json"]))
    assert envelope["exit_code"] == 130 and [e["code"] for e in envelope["errors"]] == ["INTERRUPTED"]


def test_exclude_also_removes_the_pipeline_of_the_excluded_entity(shop_model):
    """A entidade que ficava na seleção trazia de volta o pipeline excluído, e o run o executava."""
    from daedaluspy._validation import DaedalusError
    from daedaluspy.commands.run import ordered_pipelines

    project = Project.load(shop_model)
    both = ordered_pipelines(project, ["Vendas+"], None)[0]
    assert len(both) == 2
    for excluded in (["loja_receita_model"], ["Receita"]):
        assert ordered_pipelines(project, ["Vendas+"], excluded)[0] == ["loja_vendas_clear"]
    with pytest.raises(DaedalusError) as empty:
        ordered_pipelines(project, ["Receita"], ["loja_receita_model"])
    assert empty.value.exit_code == 2
