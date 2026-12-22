"""
Ponta a ponta do exemplo examples/vendas: lake local (LocalStorageProvider), dado falso,
os 7 steps do pipeline vendas_venda_cliente_clear e o dado pessoal sempre mascarado.
"""
import json
import os
import shutil
import sys
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from daedaluspy.lib_template.governance.masks import is_token
from daedaluspy.project.discovery import purge_modules

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "vendas"
PIPELINE = "vendas_venda_cliente_clear"
MASK_KEY = "chave-do-exemplo-com-mais-de-16"
DAY = datetime(2026, 12, 18)
STEPS = [
    "CriaVendaPorItem", "RemovePedidosCancelados", "RemoveItensDuplicados", "AdicionaCliente",
    "AdicionaRegiao", "CalculaValorLiquido", "PedidoSemCliente",
]


def _token(value: str) -> str:
    from daedaluspy.lib_template.governance.masks import hmac_token

    return hmac_token(value, MASK_KEY.encode())


@pytest.fixture
def project(tmp_path, monkeypatch):
    root = tmp_path / "vendas"
    shutil.copytree(EXAMPLE, root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DATA_MASK_KEY", MASK_KEY)
    monkeypatch.setenv("DAEDALUSPY_RUN_RESULTS_DIR", str(tmp_path / "run_results"))
    yield root
    purge_modules("corp_data")
    purge_modules(PIPELINE)


class Lake:
    """O cliente do lake local e a chave da máscara, como o notebook monta e passa à lib."""

    def __init__(self, client, mask_key):
        self.client = client
        self.mask_key = mask_key


@contextmanager
def lib(root: Path):
    """Importa a corp_data da cópia do exemplo (nunca a de outro lugar)."""
    purge_modules("corp_data")
    sys.path.insert(0, str(root))
    try:
        from corp_data.config.config import LocalConfig
        from corp_data.data.clear.venda_cliente import VendaCliente
        from corp_data.data.raw.cliente import Cliente
        from corp_data.data.raw.pedido_venda import PedidoVenda
        from corp_data.governance.masks import MaskKey

        client = Lake(LocalConfig.from_env(os.environ, "datalake"), MaskKey(MASK_KEY, origin="teste"))
        yield client, PedidoVenda, Cliente, VendaCliente
    finally:
        sys.path.remove(str(root))
        purge_modules("corp_data")


def _pedido(id_pedido, item, cliente_id, quantidade, preco, desconto, status, produto="caneta"):
    return {
        "id_pedido": id_pedido, "item": item, "cliente_id": cliente_id, "produto": produto,
        "quantidade": quantidade, "preco_unitario": Decimal(preco), "desconto": Decimal(desconto),
        "status": status, "data_pedido": date(2026, 12, 18),
    }


def seed(root: Path, day: datetime = DAY, extra_pedidos=()):
    import pandas as pd

    with lib(root) as (client, PedidoVenda, Cliente, _):
        pedidos = pd.DataFrame([
            _pedido(1, 1, 1, 2, "10.00", "0.00", "aberto"),
            _pedido(1, 2, 1, 1, "5.50", "0.50", "aberto", produto="caderno"),
            _pedido(2, 1, 2, 1, "30.00", "0.00", "faturado"),
            _pedido(2, 1, 2, 3, "30.00", "10.00", "faturado"),  # o ERP reenviou o item: fica a última versão
            _pedido(3, 1, 3, 4, "8.00", "0.00", "cancelado"),
            _pedido(4, 1, 1, 1, "100.00", "5.00", "faturado", produto="mochila"),
            *extra_pedidos,
        ])
        PedidoVenda(day).write_data_by_date(pedidos, client.client, client.mask_key)
        clientes = Cliente.fake(rows=3, seed=7)
        clientes["id_cliente"] = [1, 2, 3]
        clientes["nome"] = ["Ana Souza", "Bruno Lima", "Carla Dias"]
        clientes["email"] = ["ana@example.com", "bruno@example.com", "carla@example.com"]
        clientes["uf"] = ["SP", "BA", "RS"]
        Cliente(day).write_data_by_date(clientes, client.client, client.mask_key)
        return list(clientes["cpf"])


def test_check_and_step_tests_pass(project, cli_runner):
    check = cli_runner(["check"], cwd=project)
    assert check["success"], check["stdout"] + check["stderr"]
    plan = check["stdout"]
    for number, step in enumerate(STEPS, start=1):
        assert f"{number}  {step}" in plan
    tests = cli_runner(["test"], cwd=project)
    assert tests["success"], tests["stdout"]


def test_pipeline_runs_end_to_end(project, cli_runner, tmp_path):
    cpfs = seed(project)
    result = cli_runner(["run", PIPELINE, "--date", "2026-12-18"], cwd=project)
    assert result["success"], result["stdout"] + result["stderr"]
    assert "OK em" in result["stdout"]

    session = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
    assert session["status"] == "success" and session["metadata"]["schema_version"] == "1"
    run_results = session["results"][0]["run"]
    assert run_results["status"] == "success"
    assert [r["step"] for r in run_results["results"] if r["kind"] == "step"] == STEPS
    assert run_results["target"] == {
        "entity": "VendaCliente", "path": "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet", "rows": 4,
    }

    with lib(project) as (client, _, Cliente, VendaCliente):
        venda = VendaCliente(DAY).read_data_by_date(client.client, client.mask_key).sort_values(["id_pedido", "item"])
        clientes = Cliente(DAY).read_data_by_date(client.client, client.mask_key)

    assert list(zip(venda["id_pedido"], venda["item"], strict=True)) == [(1, 1), (1, 2), (2, 1), (4, 1)]
    assert list(venda["regiao"]) == ["Sudeste", "Sudeste", "Nordeste", "Sudeste"]
    assert list(venda["valor_bruto"]) == [Decimal("20.00"), Decimal("5.50"), Decimal("90.00"), Decimal("100.00")]
    assert list(venda["valor_liquido"]) == [Decimal("20.00"), Decimal("5.00"), Decimal("80.00"), Decimal("95.00")]
    assert "cancelado" not in set(venda["status"])

    # Dado pessoal: o alvo guarda o HMAC do nome, e a leitura pela lib nunca devolve o valor aberto.
    assert list(venda["nome_cliente"]) == [_token("Ana Souza")] * 2 + [_token("Bruno Lima"), _token("Ana Souza")]
    assert set(clientes["cpf"]).isdisjoint(cpfs)
    assert all(is_token(v, MASK_KEY.encode()) for v in clientes["cpf"])
    assert "Ana Souza" not in set(clientes["nome"])


def test_raw_keeps_open_values_but_lib_reads_are_masked(project, tmp_path):
    seed(project)
    raw = tmp_path / "lake" / "datalake" / "raw" / "meuerp" / "cliente" / "2026" / "12" / "2026.12.18" / "cliente.csv"
    assert "Ana Souza" in raw.read_text(encoding="utf-8")
    with lib(project) as (client, _, Cliente, _venda):
        df = Cliente(DAY).read_data_by_date(client.client, client.mask_key)
    assert _token("Ana Souza") in set(df["nome"])


def test_pedido_sem_cliente_fails_and_writes_nothing(project, cli_runner, tmp_path):
    day = datetime(2026, 12, 19)
    seed(project, day=day, extra_pedidos=[_pedido(5, 1, 99, 1, "1.00", "0.00", "aberto")])
    result = cli_runner(["run", PIPELINE, "--date", "2026-12-19"], cwd=project)
    assert result["returncode"] == 3
    out = result["stdout"]
    assert "FALHOU no step 7/7 PedidoSemCliente: 1 pedido(s) sem cliente no cadastro" in out
    assert "id_pedido=5 cliente_id=99" in out
    assert "Nada foi gravado em VendaCliente." in out
    assert not (tmp_path / "lake" / "datalake" / "clear").exists()


def test_until_shows_masked_preview(project, cli_runner):
    seed(project)
    result = cli_runner(["run", PIPELINE, "--date", "2026-12-18", "--until", "AdicionaCliente"], cwd=project)
    assert result["success"], result["stdout"] + result["stderr"]
    assert "até AdicionaCliente (nada gravado)" in result["stdout"]
    assert "Ana Souza" not in result["stdout"]
    assert _token("Ana Souza") not in result["stdout"]  # a amostra mostra *** no lugar do dado pessoal


def test_missing_mask_key_fails_closed(project, cli_runner, monkeypatch):
    seed(project)
    monkeypatch.delenv("DATA_MASK_KEY")
    result = cli_runner(["run", PIPELINE, "--date", "2026-12-18"], cwd=project)
    assert result["returncode"] != 0
    assert "DATA_MASK_KEY" in result["stdout"] + result["stderr"]


def test_path_command_on_example(project, cli_runner):
    result = cli_runner(["path", "VendaCliente", "--date", "2026-12-18"], cwd=project)
    assert result["success"], result["stderr"]
    assert "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet" in result["stdout"]


def test_docs_site_shows_the_example_glossary(project, cli_runner):
    """Costura 1: o glossário do site vem de daedaluspy.governance.glossary (term e definition das colunas)."""
    result = cli_runner(["docs", "generate", "--json"], cwd=project)
    assert result["returncode"] == 0, result["stderr"]
    html = (project / ".daedaluspy" / "docs" / "index.html").read_text(encoding="utf-8")
    assert 'id="glossary"' in html
    assert "Valor líquido" in html and "Chave da NF-e" in html
    assert 'href="#entity-ItemNotaFiscal">ItemNotaFiscal</a>.chave_nfe' in html
    manifest = json.loads((project / ".daedaluspy" / "manifest.json").read_text(encoding="utf-8"))
    terms = {t["code"]: t for t in manifest["glossary"]}
    assert terms["chave_da_nf_e"]["owner_role"] == "Controladoria fiscal"  # o dono do termo é o domínio da entidade
    assert {"entity": "VendaCliente", "column": "valor_liquido"} in terms["valor_liquido"]["usages"]
    assert json.loads(result["stdout"])["result"]["glossary_terms"] == len(terms)


def test_notebook_builds_the_key_by_mask_config_and_calls_main(project, monkeypatch):
    """
    Como o engenheiro roda no notebook: a chave vem do MaskConfig da lib, no padrão das outras
    configs (DOTENV no dev; SPARK ou VAULT em produção). Ninguém chama a chave pelo nome.
    """
    seed(project)
    env_file = project / ".env"
    env_file.write_text(f"DATA_MASK_KEY={MASK_KEY}\n", encoding="utf-8")
    monkeypatch.delenv("DATA_MASK_KEY")  # a chave vem do .env, não do ambiente do teste
    jobs = str(project / "sparkJobsFiles")
    with lib(project) as (client, _, _, VendaCliente):
        from corp_data.config.config import EnvSource, MaskConfig
        from corp_data.service.api.meuerp.meuerp_service import MeuerpService
        from corp_data.tools.logger import ConsoleDestination, Logger

        sys.path.insert(0, jobs)
        try:
            from vendas_venda_cliente_clear.main import main

            mask_key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=str(env_file)).mask_key()
            result = main("2026-12-18", lake=client.client, meuerp=MeuerpService(), mask_key=mask_key,
                          logger=Logger([ConsoleDestination()]))
        finally:
            sys.path.remove(jobs)
            purge_modules(PIPELINE)
        assert result.ok and result.rows_written == 4
        assert mask_key.origin == "DATA_MASK_KEY no .env"
        assert mask_key.key_id() == client.mask_key.key_id()  # a mesma chave do lake: o dado casa
        saved = VendaCliente(DAY).read_data_by_date(client.client, mask_key)
        assert len(saved) == 4 and saved["nome_cliente"].map(lambda v: is_token(v, MASK_KEY.encode())).all()
