"""Do create-data ao retention, pelo CLI, com o alvo em Delta, Iceberg, SQL e T-SQL (lake e bancos locais)."""
import subprocess
import sys
from datetime import datetime

import pytest

from daedaluspy.project.discovery import purge_modules
from tests.cli_fixtures import _json, _ok, local_lake
from tests.governance_helpers import govern_lib, govern_model

pytestmark = pytest.mark.usefixtures("cli_env")
COLUMNS = "id_pedido:int,valor:decimal,data_venda:date,nome_cliente:str"
STORES = {
    "delta": (["--cloud", "azure", "--extension", "delta"], "lake"),
    "sql": (["--cloud", "sql", "--container", "dw", "--schema", "vendas"], "banco"),
    "tsql": (["--cloud", "tsql", "--container", "dw", "--schema", "vendas"], "banco"),
    "iceberg": (["--cloud", "iceberg", "--container", "corp", "--schema", "vendas"], "catalogo"),
}


@pytest.fixture(params=STORES)
def project(request, temp_workspace, cli_runner):
    """raw em CSV no lake → clear na tabela por data → model na tabela inteira."""
    store, client = STORES[request.param]
    pytest.importorskip({"delta": "deltalake", "iceberg": "pyiceberg"}.get(request.param, "sqlalchemy"))
    _ok(cli_runner(["create-lib", "shop"]))
    _ok(cli_runner(["create-data", "Pedido", "--tier", "raw", "--cloud", "azure", "--columns", COLUMNS, "--primary-key", "id_pedido"]))
    _ok(cli_runner(["create-data", "Vendas", "--tier", "clear", *store, "--columns", COLUMNS, "--primary-key", "id_pedido"]))
    _ok(cli_runner(["create-data", "Receita", "--tier", "model", *store, "--columns", "id_pedido:int,valor:decimal",
                    "--primary-key", "id_pedido", "--save-by", "table"]))
    _ok(cli_runner(["create-pipeline", "loja", "Vendas", "--tier", "clear", "--sources", "pedidos=Pedido", "--output", "jobs"]))
    _ok(cli_runner(["create-pipeline", "loja", "Receita", "--tier", "model", "--sources", "vendas=Vendas", "--output", "jobs"]))
    steps = temp_workspace / "jobs" / "loja_receita_model" / "steps.py"
    steps.write_text(steps.read_text(encoding="utf-8").replace(
        "return data.read(self.vendas)", 'return data.read(self.vendas)[["id_pedido", "valor"]]'), encoding="utf-8")
    govern_lib(temp_workspace / "shop", {"raw/pedido": ("NOME_CLIENTE",), "clear/vendas": ("NOME_CLIENTE",)})
    govern_model(temp_workspace / "shop", "receita")
    sys.path.insert(0, str(temp_workspace))
    try:
        purge_modules("shop")
        from shop.data.raw.pedido import Pedido

        lake, key = local_lake("shop")
        for day in (datetime(2016, 12, 18), datetime(2026, 12, 18)):
            Pedido(day).write_data_by_date(Pedido.fake(rows=6, seed=day.year), lake, key)
    finally:
        sys.path.remove(str(temp_workspace))
        purge_modules("shop")
    return temp_workspace, request.param, client


def test_from_run_to_retention(project, cli_runner):
    root, store, client = project
    config = (root / "jobs" / "loja_vendas_clear" / "config.py").read_text(encoding="utf-8")
    assert f"self.target = Target(Vendas, client={client}, mode=WriteMode.OVERWRITE_PARTITION)" in config
    assert "Source(Pedido, client=lake)" in config
    _ok(cli_runner(["check"]))
    _ok(cli_runner(["test", "--unit"]))
    for day in ("2016-12-18", "2026-12-18", "2026-12-18"):
        _ok(cli_runner(["build", "--select", "Pedido+", "--date", day]))
    shown = _json(_ok(cli_runner(["show", "Vendas", "--date", "2026-12-18", "--json"])))["data"]
    assert len(shown["rows"]) == 6 and {r["nome_cliente"] for r in shown["rows"]} == {"***"}
    assert shown["paths"][0].endswith("/_date_reference=2026-12-18")
    assert len(_json(_ok(cli_runner(["show", "Receita", "--json"])))["data"]["rows"]) == 6
    plan = _ok(cli_runner(["backfill", "loja_vendas_clear", "--start", "2026-12-17", "--end", "2026-12-18", "--dry-run", "--json"]))
    assert [p["action"] for p in _json(plan)["data"]["plan"]] == ["criar", "sobrescrever"]
    _ok(cli_runner(["freshness"]))
    _ok(cli_runner(["docs", "generate"]))
    audit = _json(cli_runner(["audit", "lake", "--date", "2026-12-18", "--json"]))
    codes = {(f["code"], f["entity"]) for f in audit["data"]["findings"]}
    assert not {c for c, _ in codes} & {"LAKE-02", "LAKE-03", "LAKE-05"}, codes
    assert ("LAKE-08", "Vendas") in codes
    retention = ["retention", "--select", "Vendas", "--date", "2026-12-18"]
    _ok(cli_runner([*retention, "--json"]))
    _ok(cli_runner([*retention, "--apply"]))
    old = cli_runner(["show", "Vendas", "--date", "2016-12-18"])
    assert not old["success"] and "partição ausente" in old["stderr"], old
    assert len(_json(_ok(cli_runner(["show", "Vendas", "--date", "2026-12-18", "--json"])))["data"]["rows"]) == 6
    lint = subprocess.run([sys.executable, "-m", "ruff", "check", "--select", "E,F,I,B", "--line-length", "120", "jobs"], cwd=root, capture_output=True, text=True, check=False)
    assert lint.returncode == 0, lint.stdout


def test_log_and_control_without_a_lake(project, cli_runner):
    """Fonte e alvo em banco ou catálogo: o log do run vai para .daedaluspy/ na pasta do projeto."""
    root, store, _ = project
    _ok(cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18"]))
    _ok(cli_runner(["run", "loja_receita_model", "--date", "2026-12-18"]))
    local = list((root / ".daedaluspy" / "logs" / "loja_receita_model").rglob("*.json"))
    assert bool(local) == (store != "delta")


def test_one_client_per_database(temp_workspace, cli_runner):
    """Fonte num banco e alvo em outro: um parâmetro por banco, e o run abre os dois."""
    pytest.importorskip("sqlalchemy")
    _ok(cli_runner(["create-lib", "shop"]))
    _ok(cli_runner(["create-domain", "vendas", "--owner", "Comercial", "--owner-contact", "vendas@example.com",
                    "--steward", "Dados", "--steward-contact", "dados@example.com"]))
    common = ["--domain", "vendas", "--columns", "id_pedido:int,valor:decimal", "--primary-key", "id_pedido"]
    _ok(cli_runner(["create-data", "PedidoErp", "--tier", "raw", "--cloud", "tsql", "--container", "ERP-Matriz", "--schema", "dbo", *common]))
    _ok(cli_runner(["create-data", "Venda", "--tier", "clear", "--cloud", "sql", "--container", "dw", "--schema", "vendas", *common]))
    _ok(cli_runner(["create-pipeline", "loja", "Venda", "--tier", "clear", "--sources", "pedidos=PedidoErp"]))
    folder = temp_workspace / "loja_venda_clear"
    config = (folder / "config.py").read_text(encoding="utf-8")
    assert "Source(PedidoErp, client=banco_erp_matriz)" in config and "Target(Venda, client=banco_dw," in config
    readme = (folder / "README.md").read_text(encoding="utf-8")
    assert 'banco_erp_matriz = TSQLConfig.from_env(os.environ, database="ERP-Matriz"' in readme
    assert 'banco_dw = DatabaseConfig.from_env(os.environ, database="dw"' in readme
    _ok(cli_runner(["seed", "PedidoErp", "--date", "2026-12-18", "--rows", "3"]))
    _ok(cli_runner(["run", "loja_venda_clear", "--date", "2026-12-18"]))
    assert len(_json(_ok(cli_runner(["show", "Venda", "--date", "2026-12-18", "--json"])))["data"]["rows"]) == 3


def test_seed_and_path_know_tables(project, cli_runner):
    """seed grava a partição da tabela sem tocar na outra, e o path diz onde ela está em disco."""
    _, store, _ = project
    result = _ok(cli_runner(["seed", "Vendas", "--date", "2026-12-18", "--rows", "3"]))
    assert "3 linha(s)" in result["stdout"]
    refused = cli_runner(["seed", "Vendas", "--date", "2026-12-18"])
    assert refused["returncode"] == 1 and "--force" in refused["stderr"]
    _ok(cli_runner(["seed", "Vendas", "--date", "2026-12-17", "--rows", "2"]))
    _ok(cli_runner(["seed", "Receita", "--rows", "4"]))
    for args, rows in ((["Vendas", "--date", "2026-12-18"], 3), (["Vendas", "--date", "2026-12-17"], 2), (["Receita"], 4)):
        assert len(_json(_ok(cli_runner(["show", *args, "--json"])))["data"]["rows"]) == rows
    place = _json(_ok(cli_runner(["path", "Vendas", "--date", "2026-12-18", "--json"])))["result"]["local_path"]
    assert {"delta": "/datalake/", "iceberg": "/_iceberg "}.get(store, "/_sql ") in place
