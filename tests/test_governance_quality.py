"""``governance quality``, ``governance report`` e ``governance contract`` sobre o exemplo examples/vendas."""
import json
import re
from pathlib import Path

import pytest

from daedaluspy.governance.artifacts import run_results_dir
from daedaluspy.governance.contract import to_yaml
from daedaluspy.governance.quality import (
    CONSISTENCY,
    FAILED,
    NOT_MEASURED,
    VALIDITY,
    EntityScore,
    _apply,
    build_scores,
    dimension_of,
)
from tests.test_example_vendas import PIPELINE
from tests.test_privacy_commands import DATE, _json, _ok, lake, lib, project, stdin  # noqa: F401 - fixtures

SCHEMA = Path(__file__).parent / "data" / "odcs" / "odcs-json-schema-v3.1.0.json"


def _quality(cli_runner, root, *args):
    result = cli_runner(["governance", "quality", *args, "--json"], cwd=root)
    return result["returncode"], {e["entity"]: e for e in _json(result)["result"]["entities"]}


def _blank_a_key(folder):
    """Uma linha a mais sem o id_pedido, que é obrigatório."""
    path = next((folder / "raw").rglob("pedido_venda.csv"))
    lines = path.read_text(encoding="utf-8").splitlines()
    position = lines[0].split(",").index("id_pedido")
    cells = lines[1].split(",")
    cells[position] = ""
    path.write_text("\n".join([*lines, ",".join(cells)]) + "\n", encoding="utf-8")


class TestQuality:
    def test_score_comes_from_the_rules_and_survives_other_commands(self, lake, cli_runner):  # noqa: F811
        _ok(cli_runner(["test", "Cliente", "--date", DATE], cwd=lake["root"]))
        _ok(cli_runner(["test", "VendaCliente", "--date", DATE], cwd=lake["root"]))  # troca o run_results.json
        code, scores = _quality(cli_runner, lake["root"])
        assert code == 0
        for name in ("Cliente", "VendaCliente"):
            assert (scores[name]["status"], scores[name]["score"], scores[name]["date_reference"]) == ("aprovada", 100.0, DATE)
        assert scores["VendaCliente"]["dimensions"]["consistência"] == 100.0
        assert scores["ItemNotaFiscal"]["status"] == "sem medição" and scores["ItemNotaFiscal"]["score"] is None
        saved = (run_results_dir(lake["root"]) / "quality.json").read_text(encoding="utf-8")
        assert '"sample"' not in saved and not any(cpf in saved for cpf in lake["cpfs"])

    def test_failing_error_rule_fails_the_entity_and_the_minimum_gates(self, lake, cli_runner):  # noqa: F811
        _blank_a_key(lake["lake"])
        assert cli_runner(["test", "PedidoVenda", "--date", DATE], cwd=lake["root"])["returncode"] == 3
        code, scores = _quality(cli_runner, lake["root"], "--select", "PedidoVenda", "--min", "1")
        entity = scores["PedidoVenda"]
        assert code == 3 and entity["status"] == "reprovada" and entity["dimensions"]["completude"] < 100
        assert any("not_null" in item for item in entity["failing"])
        assert _quality(cli_runner, lake["root"], "--select", "PedidoVenda")[0] == 0  # sem --min, só mostra
        assert cli_runner(["governance", "quality", "--min", "101"], cwd=lake["root"])["returncode"] == 2

    def test_average_and_freshness(self, project, cli_runner):  # noqa: F811
        from daedaluspy.project.project import Project

        folder = project / ".daedaluspy"
        folder.mkdir(exist_ok=True)
        measured = run_results_dir(project)
        measured.mkdir(parents=True, exist_ok=True)
        results = [{"rule": "not_null", "column": "a", "severity": "warn", "failed_rows": 5, "total_rows": 100},
                   {"rule": "ge(0)", "severity": "error", "failed_rows": 0, "total_rows": 100},
                   {"rule": "regra_nova", "severity": "error", "failed_rows": 0, "total_rows": 0}]
        (measured / "quality.json").write_text(json.dumps({"entities": {"Cliente": {
            "measured_at": "2026-12-18T00:00:00Z", "date_reference": DATE, "report": {"rows": 100, "results": results}}}}), encoding="utf-8")
        (folder / "freshness.json").write_text(json.dumps({"entities": [{"entity": "Cliente", "status": "warn"}]}), encoding="utf-8")
        scores, _ = build_scores(Project.load(project).manifest)
        score = next(s for s in scores if s.entity == "Cliente")
        assert score.dimensions == {"completude": 95.0, "unicidade": None, "validade": 100.0, "consistência": None, "atualidade": 50.0}
        assert score.score == 81.7 and score.status == "aprovada"

    def test_dimension_of(self):
        assert dimension_of("between(1, 2)") == VALIDITY and dimension_of("liquido_nao_passa_bruto") == CONSISTENCY


class TestReport:
    def test_page_with_decisions_and_evolution(self, lake, cli_runner):  # noqa: F811
        root = lake["root"]
        xml = root / "corp_data" / "data" / "raw" / "nota_fiscal_xml.py"
        xml.write_text(re.sub(r"self\.domain = .*", "self.domain = None", xml.read_text(encoding="utf-8")), encoding="utf-8")
        _ok(cli_runner(["test", "PedidoVenda", "--date", DATE], cwd=root))
        _ok(cli_runner(["governance", "export", "--to", "gov", "--date", "2026-12-01"], cwd=root))
        _blank_a_key(lake["lake"])
        cli_runner(["test", "PedidoVenda", "--date", DATE], cwd=root)
        cli_runner(["privacy", "incident", "--id", "INC-1", "--discovered", "2026-01-05T10:00", "--entities", "Cliente"], cwd=root)
        cli_runner(["privacy", "ripd"], cwd=root)
        result = _json(_ok(cli_runner(["governance", "report", "--history", "gov", "--date", "2026-12-20", "--json"], cwd=root)))["result"]
        subjects = " ".join(d["subject"] for d in result["decisions"])
        assert "PedidoVenda reprovada" in subjects and "INC-1" in subjects and "Relatório de impacto" in subjects
        assert "sem dono: NotaFiscalXml" in subjects
        sales = next(d for d in result["domains"] if d["domain"] == "vendas")
        assert result["compared_to"] == "2026-12-01" and sales["score"] < sales["score_before"] == 100.0
        page = Path(result["files"]["html"]).read_text(encoding="utf-8")
        assert "piorou" in page and "<script" not in page and not any(cpf in page for cpf in lake["cpfs"])

    def test_without_history_says_how_to_compare(self, project, cli_runner):  # noqa: F811
        result = _json(_ok(cli_runner(["governance", "report", "--date", "2026-12-20", "--json"], cwd=project)))["result"]
        assert result["compared_to"] is None and any("--history" in note for note in result["notes"])
        assert cli_runner(["governance", "report", "--history", "nada"], cwd=project)["returncode"] == 2

    def test_findings_become_one_subject_per_domain(self, project, cli_runner):  # noqa: F811
        entity = project / "corp_data" / "data" / "clear" / "venda_cliente.py"
        text = entity.read_text(encoding="utf-8")
        entity.write_text(text.replace("self.retention = Retention(years=5, after=self.Columns.DATA_PEDIDO, then=Erasure.ANONYMIZE)",
                                       "self.retention = None"), encoding="utf-8")
        result = _json(_ok(cli_runner(["governance", "report", "--date", "2026-12-20", "--json"], cwd=project)))["result"]
        assert any(d["subject"].startswith("PRIV-06 em 1 ponto(s) de vendas") for d in result["decisions"])


class TestContract:
    def test_valid_odcs_and_check_catches_the_drift(self, project, cli_runner):  # noqa: F811
        import jsonschema
        yaml = pytest.importorskip("yaml")

        run = ["governance", "contract"]
        assert cli_runner([*run, "--check"], cwd=project)["returncode"] == 3 and not (project / "contracts").exists()
        _ok(cli_runner(run, cwd=project))
        files = sorted((project / "contracts").rglob("*.odcs.yaml"))
        assert len(files) == 5
        validator = jsonschema.Draft201909Validator(json.loads(SCHEMA.read_text(encoding="utf-8")))
        contracts = {}
        for path in files:
            contract = yaml.safe_load(path.read_text(encoding="utf-8"))
            assert [e.message for e in validator.iter_errors(contract)] == [], path
            contracts[contract["name"]] = contract
        columns = {c["name"]: c for c in contracts["Cliente"]["schema"][0]["properties"]}
        assert columns["cpf"]["classification"] == "personal"
        sale = contracts["VendaCliente"]
        columns = {c["name"]: c for c in sale["schema"][0]["properties"]}
        target = columns["cliente_id"]["relationships"][0]["to"].split("#")[0]
        assert (project / "contracts" / "corp_data" / "clear" / target).resolve().is_file()
        assert {s["property"] for s in sale["slaProperties"]} == {"latency", "retention"}

        _ok(cli_runner([*run, "--check"], cwd=project))
        entity = project / "corp_data" / "data" / "clear" / "venda_cliente.py"
        entity.write_text(entity.read_text(encoding="utf-8").replace("Retention(years=5", "Retention(years=6"), encoding="utf-8")
        behind = cli_runner([*run, "--check"], cwd=project)
        assert behind["returncode"] == 3 and "desatualizado" in behind["stdout"]

    def test_yaml_keeps_types(self):
        yaml = pytest.importorskip("yaml")
        value = {"a": "no", "b": "1.10", "c": [1, {"d": [], "e": {"f": "x: y\n#z"}}, ["g", None]], "chave com espaço": True, "h": {}}
        assert yaml.safe_load(to_yaml(value)) == value


def test_pipeline_run_alone_is_enough_to_score_the_target(lake, cli_runner):  # noqa: F811
    assert PIPELINE and _quality(cli_runner, lake["root"])[1]["VendaCliente"]["score"] == 100.0


@pytest.mark.parametrize("freshness, status", [("ok", NOT_MEASURED), ("warn", NOT_MEASURED), ("error", FAILED)])
def test_freshness_alone_never_approves(freshness, status):
    score = EntityScore(entity="VendaCliente", lib="corp", tier="clear", domain="vendas")
    _apply(score, {}, freshness)
    assert score.status == status and (score.score is None) == (status == NOT_MEASURED)
