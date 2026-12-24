"""Fixtures dos testes de CLI: o projeto 'shop' (lib, entidades e pipelines) e o lake local."""
import json
import os
import sys
from pathlib import Path

import pytest

from daedaluspy.project.discovery import purge_modules
from tests.frame_helpers import put
from tests.governance_helpers import govern_model, govern_shop

MASK_KEY = "chave-de-teste-com-mais-de-16"


@pytest.fixture
def cli_env(monkeypatch, tmp_path):
    """Chave de máscara de teste, lake local e run_results no tmp_path (use com pytestmark)."""
    monkeypatch.setenv("DATA_MASK_KEY", MASK_KEY)
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DAEDALUSPY_RUN_RESULTS_DIR", str(tmp_path / "run_results"))
    yield
    for name in ("shop", "loja_vendas_clear", "loja_receita_model", "outra_vendas_clear", "rot", "upg"):
        purge_modules(name)


def _ok(result):
    assert result["success"], f"stdout:\n{result['stdout']}\nstderr:\n{result['stderr']}"
    return result


def _json(result):
    return json.loads(result["stdout"])


@pytest.fixture
def shop(temp_workspace, cli_runner):
    """Lib 'shop' com duas entidades raw, uma clear e o pipeline loja_vendas_clear com dois steps."""
    _ok(cli_runner(["create-lib", "shop"]))
    _ok(cli_runner([
        "create-data", "Pedido", "--tier", "raw", "--cloud", "azure",
        "--columns", "id_pedido:int,cliente_id:int,valor:decimal,status:str", "--primary-key", "id_pedido",
    ]))
    _ok(cli_runner([
        "create-data", "Cliente", "--tier", "raw", "--cloud", "azure",
        "--columns", "id_cliente:int,nome:str", "--primary-key", "id_cliente",
    ]))
    _ok(cli_runner([
        "create-data", "Vendas", "--tier", "clear", "--cloud", "azure",
        "--columns", "id_pedido:int,valor:decimal,nome_cliente:str", "--primary-key", "id_pedido",
    ]))
    _ok(cli_runner(["create-pipeline", "loja", "Vendas", "--tier", "clear",
                    "--sources", "pedidos=Pedido", "clientes=Cliente:raw", "--output", "jobs"]))
    _ok(cli_runner(["create-step", "loja_vendas_clear", "AdicionaCliente", "--reads", "clientes"]))
    pipeline = temp_workspace / "jobs" / "loja_vendas_clear"
    steps = pipeline / "steps.py"
    assert "        # Faça uma coisa só e devolva o alvo atualizado.\n        return data.target" in steps.read_text(encoding="utf-8")
    steps.write_text(steps.read_text(encoding="utf-8").replace(
        "        # Faça uma coisa só e devolva o alvo atualizado.\n        return data.target",
        '        clientes = data.read(self.clientes).rename({"id_cliente": "cliente_id", "nome": "nome_cliente"})\n'
        '        return data.target.join(clientes, on="cliente_id", how="left")',
    ), encoding="utf-8")
    test = pipeline / "tests" / "test_adiciona_cliente.py"
    assert "target=Vendas.fake(rows=20, seed=1))" in test.read_text(encoding="utf-8")
    test.write_text(test.read_text(encoding="utf-8").replace(
        "target=Vendas.fake(rows=20, seed=1))", "target=Vendas.fake(rows=20, seed=1).with_columns(cliente_id=1))"
    ), encoding="utf-8")
    return temp_workspace


def local_lake(lib: str, container: str = "datalake"):
    """
    O lake local (``LAKE_LOCAL_ROOT``) e a chave de teste (``DATA_MASK_KEY``), montados pela lib
    ``lib`` como o notebook monta e passa à lib: (cliente, MaskKey).
    """
    import importlib

    config = importlib.import_module(f"{lib}.config.config")
    masks = importlib.import_module(f"{lib}.governance.masks")
    return (config.LocalConfig.from_env(os.environ, container),
            masks.MaskKey(os.environ["DATA_MASK_KEY"], origin="DATA_MASK_KEY do teste"))


_NOTEBOOK = """
import os
import sys

from {lib}.config.config import EnvSource, LocalConfig, MaskConfig
from {pipeline}.base import FlowBuilder, PipelineConfig
from {lib}.tools.logger import ConsoleDestination, Logger
import {pipeline}.config as config_module
import {pipeline}.flowbuilder as flow_module


def declared(module, base):
    return next(c for c in vars(module).values()
                if isinstance(c, type) and issubclass(c, base) and c is not base and c.__module__ == module.__name__)


lake = LocalConfig.from_env(os.environ, "datalake")
mask_key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=sys.argv[1]).mask_key()
logger = Logger([ConsoleDestination()])
config = declared(config_module, PipelineConfig)(lake=lake, mask_key=mask_key, logger=logger{extra})
sys.exit(declared(flow_module, FlowBuilder)(config).cli(sys.argv[2:]))
"""


def run_main(root: Path, lib: str, pipeline: str, *argv: str, extra: str = "", env=None):
    """
    Roda o pipeline gerado como o job do Synapse ou o notebook roda, sem o daedaluspy: o lake
    local, a chave pelo ``MaskConfig`` (DOTENV, com um .env no tmp) e um logger no console, e a
    linha de comando do flow (``--date``, ``--until``, ``--file``). Devolve o processo.
    """
    import subprocess

    env_file = root / ".env.teste"
    env_file.write_text(f"DATA_MASK_KEY={os.environ['DATA_MASK_KEY']}\n", encoding="utf-8")
    script = _NOTEBOOK.format(lib=lib, pipeline=pipeline, extra=extra)
    environ = {**os.environ, "PYTHONPATH": os.pathsep.join([str(root), str(root / "jobs")]), **(env or {})}
    return subprocess.run([sys.executable, "-c", script, str(env_file), *argv], cwd=root, capture_output=True,
                          text=True, env=environ, check=False)


def _seed_lake(root: Path, rows: int = 6):
    """Grava pedidos e clientes no lake local, pela própria lib gerada."""
    from datetime import datetime

    sys.path.insert(0, str(root))
    try:
        purge_modules("shop")
        from shop.data.raw.cliente import Cliente
        from shop.data.raw.pedido import Pedido

        client, mask_key = local_lake("shop")
        day = datetime(2026, 12, 18)
        pedidos = Pedido.fake(rows=rows, seed=1)
        pedidos = put(pedidos, cliente_id=[n % 3 + 1 for n in range(rows)])
        Pedido(day).write_data_by_date(pedidos, client, mask_key)
        Cliente(day).write_data_by_date(Cliente.fake(rows=3, seed=2), client, mask_key)
    finally:
        sys.path.remove(str(root))
        purge_modules("shop")


@pytest.fixture
def shop_model(shop, cli_runner):
    """
    O 'shop' governado (domínio, finalidade, titular e guarda decididos: o check passa sem erro),
    com freshness em Vendas e um segundo pipeline: Vendas → loja_receita_model → Receita.
    """
    govern_shop(shop)
    vendas = shop / "shop" / "data" / "clear" / "vendas.py"
    text = vendas.read_text(encoding="utf-8")
    old_import = "from shop.governance import Category, Domains, Personal, Purposes, Retention"
    assert old_import in text
    text = text.replace(old_import, "from shop.governance import Category, Domains, Freshness, Personal, Purposes, Retention")
    text = text.replace("        self.version = 1\n",
                        "        self.version = 1\n        self.freshness = Freshness(warn_after_hours=1, error_after_hours=2)\n")
    vendas.write_text(text, encoding="utf-8")
    _ok(cli_runner(["create-data", "Receita", "--tier", "model", "--cloud", "azure",
                    "--columns", "id_pedido:int,valor:decimal", "--primary-key", "id_pedido"]))
    _ok(cli_runner(["create-pipeline", "loja", "Receita", "--tier", "model",
                    "--sources", "vendas=Vendas:clear", "--output", "jobs"]))
    steps = shop / "jobs" / "loja_receita_model" / "steps.py"
    steps.write_text(steps.read_text(encoding="utf-8").replace(
        '        return data.read(self.vendas)', '        return data.read(self.vendas).select("id_pedido", "valor")'), encoding="utf-8")
    govern_model(shop / "shop", "receita")
    return shop
