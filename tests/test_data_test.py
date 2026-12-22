"""
``daedaluspy test <Entidade> --date D`` (AUD-04, TST-01..04 e 06): testa o dado gravado
no lake local do exemplo, sem gravar nada, e registra o resultado em run_results.json.
"""
import hashlib
import json
from pathlib import Path

import jsonschema
import pytest

from daedaluspy.project.artifacts import load_schema
from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import copy_example
from tests.test_example_vendas import MASK_KEY, seed

DAY = "2026-12-18"
CLIENTE_CSV = ("datalake", "raw", "meuerp", "cliente", "2026", "12", "2026.12.18", "cliente.csv")
INVALID_CPF = "111.222.333-44"


@pytest.fixture
def project(tmp_path, monkeypatch):
    root = copy_example(tmp_path, monkeypatch, MASK_KEY)
    yield root
    purge_modules("corp_data")
    purge_modules("vendas_venda_cliente_clear")


def _lake_hashes(lake: Path):
    return {str(p.relative_to(lake)): hashlib.sha256(p.read_bytes()).hexdigest() for p in lake.rglob("*") if p.is_file()}


def _session(tmp_path: Path):
    return json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))


def _break_cliente(tmp_path: Path, cpfs):
    """Simula a origem gravando um CPF inválido e uma UF fora do padrão direto no raw (valor aberto)."""
    csv = tmp_path.joinpath("lake", *CLIENTE_CSV)
    text = csv.read_text(encoding="utf-8").replace(cpfs[1], INVALID_CPF).replace(",BA,", ",B4,")
    csv.write_text(text, encoding="utf-8")


def test_passing_rules_exit_0_and_list_every_rule(project, cli_runner, tmp_path):
    seed(project)
    lake = tmp_path / "lake"
    before = _lake_hashes(lake)
    result = cli_runner(["test", "Cliente", "--date", DAY], cwd=project)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    out = result["stdout"]
    assert "só leitura" in out and "Cliente" in out
    for line in ("OK      cpf: cpf", "OK      email: email", "OK      uf: regex", "OK      id_cliente: not_null"):
        assert line in out, out
    assert _lake_hashes(lake) == before  # TST-04: nada gravado no lake
    session = _session(tmp_path)
    jsonschema.validate(session, load_schema("run_results"))
    assert session["command"] == "test" and session["exit_code"] == 0
    assert [(r["node"], r["phase"], r["status"]) for r in session["results"]] == [
        ("Cliente", "test", "success")]


def test_error_rule_exits_3_with_masked_sample(project, cli_runner, tmp_path):
    cpfs = seed(project)
    _break_cliente(tmp_path, cpfs)
    lake = tmp_path / "lake"
    before = _lake_hashes(lake)
    result = cli_runner(["test", "Cliente", "--date", DAY], cwd=project)
    out = result["stdout"] + result["stderr"]
    assert result["returncode"] == 3, out
    # A regra de CPF roda no valor aberto, dentro da leitura; a amostra sai mascarada.
    assert "FALHOU  cpf: cpf" in out and "1 de 3 linha(s) falharam" in out
    # Texto que não cabe na regra pode ser qualquer coisa do raw (até um nome): sai *** (AUD-44).
    assert "FALHOU  uf: regex" in out and "uf=***" in out and "uf=B4" not in out
    assert "cpf=***" in out
    assert INVALID_CPF not in out and "Bruno Lima" not in out and cpfs[0] not in out
    assert "daedaluspy show Cliente --date 2026-12-18" in result["stderr"]
    assert "nada foi gravado no lake" in result["stderr"]
    assert _lake_hashes(lake) == before
    report = _session(tmp_path)["results"][0]["report"]
    assert report["errors"] == 2 and report["rows"] == 3


def test_warning_needs_warn_error_to_fail(project, cli_runner, tmp_path):
    cliente = project / "corp_data" / "data" / "raw" / "cliente.py"
    text = cliente.read_text(encoding="utf-8")
    cliente.write_text(text.replace('rules=[rules.regex(r"^[A-Z]{2}$")]',
                                    'rules=[rules.regex(r"^[A-Z]{2}$", severity="warn")]'), encoding="utf-8")
    cpfs = seed(project)
    csv = tmp_path.joinpath("lake", *CLIENTE_CSV)
    csv.write_text(csv.read_text(encoding="utf-8").replace(",BA,", ",B4,"), encoding="utf-8")
    assert cpfs
    warn = cli_runner(["test", "Cliente", "--date", DAY], cwd=project)
    assert warn["returncode"] == 0 and "AVISO   uf: regex" in warn["stdout"], warn["stdout"] + warn["stderr"]
    strict = cli_runner(["test", "Cliente", "--date", DAY, "--warn-error"], cwd=project)
    assert strict["returncode"] == 3


def test_missing_partition_exits_1_with_the_path(project, cli_runner, tmp_path):
    seed(project)
    result = cli_runner(["test", "Cliente", "--date", "2026-12-01"], cwd=project)
    assert result["returncode"] == 1
    assert "raw/meuerp/cliente/2026/12/2026.12.01" in result["stderr"]
    assert _session(tmp_path)["exit_code"] == 1


@pytest.mark.parametrize("argv, hint", [
    (["test", "Clinete", "--date", DAY], "Você quis dizer 'Cliente'?"),
    (["test", "Cliente"], "precisa de --date"),
    (["test", "Cliente", "--date", "18/12/2026"], "AAAA-MM-DD"),
    (["test", "--unit", "--date", DAY], "--unit roda o pytest"),
    (["test", "--select", "tier:bronze", "--date", DAY], "Camadas:"),
])
def test_usage_errors_exit_2(project, cli_runner, argv, hint):
    result = cli_runner(argv, cwd=project)
    assert result["returncode"] == 2, result["stdout"] + result["stderr"]
    assert hint in result["stderr"] and "corrigir:" in result["stderr"]


def test_select_many_entities(project, cli_runner, tmp_path):
    seed(project)
    result = cli_runner(["test", "--select", "tier:raw", "--exclude", "NotaFiscalXml", "--date", DAY, "--json"],
                        cwd=project)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    data = json.loads(result["stdout"])["result"]
    assert data["entities"] == ["Cliente", "PedidoVenda"]
    assert data["summary"]["ok"] == 2 and all(r["report"]["rows"] > 0 for r in data["results"])
    # Sem o --exclude, a NF-e (arquivo a arquivo) não tem arquivo na data: exit 1 com a pasta; as outras seguem.
    every = cli_runner(["test", "--select", "tier:raw", "--date", DAY], cwd=project)
    assert every["returncode"] == 1 and "raw/sefaz/nfe/2026/12/2026.12.18/" in every["stderr"]
    assert "OK=2" in every["stdout"]


def test_pipeline_name_tests_its_target(project, cli_runner, tmp_path):
    seed(project)
    assert cli_runner(["run", "vendas_venda_cliente_clear", "--date", DAY], cwd=project)["success"]
    result = cli_runner(["test", "vendas_venda_cliente_clear", "--date", DAY], cwd=project)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    assert "VendaCliente" in result["stdout"]


def test_without_mask_key_reads_nothing(project, cli_runner, monkeypatch):
    seed(project)
    monkeypatch.delenv("DATA_MASK_KEY")
    result = cli_runner(["test", "Cliente", "--date", DAY], cwd=project)
    assert result["returncode"] == 1 and "Ana Souza" not in result["stdout"] + result["stderr"]


def test_unit_mode_runs_pytest(project, cli_runner):
    result = cli_runner(["test", "--unit", "--json"], cwd=project)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    assert json.loads(result["stdout"])["result"]["mode"] == "unit"


def test_help_says_it_tests_written_data(cli_runner):
    text = cli_runner(["test", "--help"])["stdout"]
    assert "DADO GRAVADO" in text and "--unit" in text and "Exemplos:" in text


def test_sufix_entity(shop, cli_runner, cli_env):
    """Entidade SaveBySufix: --sufix escolhe a partição; sem ele, erro de uso (2) antes de ler."""
    import sys

    from tests.cli_fixtures import _ok

    _ok(cli_runner(["create-data", "Campanha", "--tier", "raw", "--cloud", "azure", "--save-by", "sufix",
                    "--columns", "id_campanha:int,nome:str", "--primary-key", "id_campanha"]))
    sys.path.insert(0, str(shop))
    try:
        purge_modules("shop")
        from shop.data.raw.campanha import Campanha

        from tests.cli_fixtures import local_lake

        Campanha(path_sufix="black_friday").write_data_by_sufix(Campanha.fake(rows=4, seed=3), *local_lake("shop"))
    finally:
        sys.path.remove(str(shop))
        purge_modules("shop")
    ok = cli_runner(["test", "Campanha", "--sufix", "black_friday"], cwd=shop)
    assert ok["returncode"] == 0, ok["stdout"] + ok["stderr"]
    assert "sufixo black_friday" in ok["stdout"] and "OK      id_campanha: not_null" in ok["stdout"]
    missing = cli_runner(["test", "Campanha", "--sufix", "natal"], cwd=shop)
    assert missing["returncode"] == 1 and "raw/" in missing["stderr"] and "natal" in missing["stderr"]
    usage = cli_runner(["test", "Campanha", "--date", DAY], cwd=shop)
    assert usage["returncode"] == 2 and "--sufix" in usage["stderr"]


# ---------------------------------------------------------------------------
# owner: aceita o slug do papel (sem acento, minúsculo, hífens)
# ---------------------------------------------------------------------------
def test_owner_selector_accepts_role_slug(project, cli_runner, tmp_path):
    from daedaluspy.governance.roles import RoleRef, role_pair, slug

    assert slug("Gerência de relacionamento") == "gerencia-de-relacionamento"
    assert slug("vendas_b2b") == "vendas-b2b" and slug(None) == ""
    assert RoleRef.of({"role": "Gerência comercial", "contact": "x@example.com"}).slug == "gerencia-comercial"
    assert role_pair(None) == (None, None)

    ls = cli_runner(["ls", "--select", "owner:gerencia-comercial", "--json"], cwd=project)
    assert ls["returncode"] == 0, ls["stderr"]
    nodes = json.loads(ls["stdout"])["result"]["nodes"]
    assert {n["id"] for n in nodes} == {"Cliente", "PedidoVenda", "VendaCliente", "vendas_venda_cliente_clear"}
    assert {n["owner_slug"] for n in nodes} == {"gerencia-comercial"}
    table = cli_runner(["ls"], cwd=project)["stdout"]
    assert "dono (owner:)" in table and "gerencia-comercial" in table and "controladoria-fiscal" in table
    # o mesmo dono, escrito de outro jeito, e o domínio continuam valendo
    for value in ("GERENCIA-COMERCIAL", "vendas"):
        again = cli_runner(["ls", "--select", f"owner:{value}", "--output", "name"], cwd=project)
        assert again["returncode"] == 0 and "VendaCliente" in again["stdout"]
    wrong = cli_runner(["ls", "--select", "owner:gerencia-comrcial"], cwd=project)
    assert wrong["returncode"] == 2
    assert "Você quis dizer 'gerencia-comercial'?" in wrong["stderr"] and "controladoria-fiscal" in wrong["stderr"]
    seed(project)
    tested = cli_runner(["test", "--select", "owner:gerencia-comercial", "--exclude", "type:pipeline",
                         "--date", DAY], cwd=project)
    assert "Cliente" in tested["stdout"] and "PedidoVenda" in tested["stdout"]
