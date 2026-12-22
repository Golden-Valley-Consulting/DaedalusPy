"""
UX-06, RUN-07 e BLD-04: com mais de um problema na mesma chamada, vale o mais forte,
130 > 2 > 1 > 3 > 4 > 0 (falha de infraestrutura antes de contrato, porque o alerta vai para
quem opera). Cada teste combina dois problemas de verdade e confere o código final.
"""
import itertools
import json

import pytest

from daedaluspy._validation import EXIT_PRECEDENCE, combine_exit_codes
from daedaluspy.commands import base as commands_base
from daedaluspy.project.runner import FAILED, SUCCESS, NodeResult, RunSession
from tests.cli_fixtures import _json, _ok, _seed_lake
from tests.governance_helpers import govern_lib

pytestmark = pytest.mark.usefixtures("cli_env")

ORDER = (130, 2, 1, 3, 4, 0)  # UX-06
DAY = "2026-12-18"


def test_the_order_is_the_product_one_and_there_is_only_one():
    assert EXIT_PRECEDENCE == ORDER
    assert commands_base.combine_exit_codes is combine_exit_codes  # um só lugar decide


@pytest.mark.parametrize("stronger, weaker", list(itertools.combinations(ORDER, 2)))
def test_every_pair_keeps_the_stronger(stronger, weaker):
    assert combine_exit_codes([stronger, weaker]) == stronger
    assert combine_exit_codes([weaker, stronger, weaker]) == stronger


def test_interrupted_session_wins_over_every_node():
    session = RunSession(project=None, command="run")  # type: ignore[arg-type]
    for code in (2, 1, 3, 4, 0):
        session.add(NodeResult(f"n{code}", "pipeline", "run", DAY, FAILED if code else SUCCESS, code))
    assert session.exit_code == 2
    session.interrupted = True
    assert session.exit_code == 130


# ---------------------------------------------------------------------------
# dois pipelines independentes: um quebra o contrato (3), o outro levanta exceção (1)
# ---------------------------------------------------------------------------
STEP = '''"""Steps do pipeline loja_cliente_ativo_clear."""
import os

import pandas as pd

from .base import PipelineData, ProcessStep, Source


class CriaClienteAtivo(ProcessStep):
    """Começa o alvo ClienteAtivo a partir dos clientes."""

    def __init__(self, clientes: Source) -> None:
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data: PipelineData) -> pd.DataFrame:
        if os.environ.get("PRECEDENCIA_FALHA"):
            raise RuntimeError("falha injetada pelo teste de precedência")
        return data.read(self.clientes)[["id_cliente"]].assign(ativo=True)
'''


@pytest.fixture
def two_pipelines(shop_model, cli_runner, monkeypatch):
    """shop_model com um segundo pipeline clear independente: Cliente → loja_cliente_ativo_clear → ClienteAtivo."""
    _ok(cli_runner(["create-data", "ClienteAtivo", "--tier", "clear", "--cloud", "azure",
                    "--columns", "id_cliente:int,ativo:bool", "--primary-key", "id_cliente"]))
    _ok(cli_runner(["create-pipeline", "loja", "ClienteAtivo", "--tier", "clear", "--sources", "clientes=Cliente:raw",
                    "--output", "jobs"]))
    govern_lib(shop_model / "shop", {"clear/cliente_ativo": ()})  # run e build cobram o dono (GOV-01)
    (shop_model / "jobs" / "loja_cliente_ativo_clear" / "steps.py").write_text(STEP, encoding="utf-8")
    steps = shop_model / "jobs" / "loja_vendas_clear" / "steps.py"
    text = steps.read_text(encoding="utf-8")
    old = '        return data.target.merge(clientes, on="cliente_id", how="left")'
    assert old in text
    steps.write_text(text.replace(old, (
        '        merged = data.target.merge(clientes, on="cliente_id", how="left")\n'
        '        if __import__("os").environ.get("PRECEDENCIA_CONTRATO"):\n'
        '            return __import__("pandas").concat([merged, merged])  # PK duplicada: ContractError (3)\n'
        '        return merged')), encoding="utf-8")
    _seed_lake(shop_model)
    yield shop_model
    from daedaluspy.project.discovery import purge_modules

    purge_modules("loja_cliente_ativo_clear")


SELECT = ["--select", "loja_vendas_clear", "loja_cliente_ativo_clear", "--date", DAY, "--json"]


def _codes(result):
    return {r["node"]: r["exit_code"] for r in _json(result)["result"]["results"] if r["phase"] == "run"}


@pytest.mark.parametrize("command", ["run", "build"])
def test_failure_beats_contract_across_pipelines(two_pipelines, cli_runner, monkeypatch, command):
    """RUN-07 e BLD-04: contrato (3) num pipeline e exceção (1) no outro: a chamada sai com 1."""
    monkeypatch.setenv("PRECEDENCIA_CONTRATO", "1")
    monkeypatch.setenv("PRECEDENCIA_FALHA", "1")
    both = cli_runner([command, *SELECT])
    assert _codes(both) == {"loja_vendas_clear": 3, "loja_cliente_ativo_clear": 1}
    assert both["returncode"] == 1 and _json(both)["exit_code"] == 1
    monkeypatch.delenv("PRECEDENCIA_FALHA")
    contract_only = cli_runner([command, *SELECT])
    assert _codes(contract_only) == {"loja_vendas_clear": 3, "loja_cliente_ativo_clear": 0}
    assert contract_only["returncode"] == 3  # 3 vence o 0 do pipeline que passou


def test_missing_partition_beats_failed_rule_in_test(two_pipelines, cli_runner, tmp_path):
    """TST com duas entidades: regra error falhando (3) numa e partição ausente (1) na outra: sai com 1."""
    pedido = two_pipelines / "shop" / "data" / "raw" / "pedido.py"
    text = pedido.read_text(encoding="utf-8")
    old = 'STATUS = Column("status", str'
    assert old in text
    text = text.replace(old, 'STATUS = Column("status", str, rules=[rules.accepted("nenhum")]')
    pedido.write_text(text.replace("from shop.data.base import (", "from shop.data.base import (\n    rules,"),
                      encoding="utf-8")
    rule_only = cli_runner(["test", "Pedido", "--date", DAY])
    assert rule_only["returncode"] == 3, rule_only["stdout"] + rule_only["stderr"]
    both = cli_runner(["test", "--select", "Pedido", "ClienteAtivo", "--date", DAY, "--json"])
    codes = {r["node"]: r["exit_code"] for r in _json(both)["result"]["results"]}
    assert codes == {"Pedido": 3, "ClienteAtivo": 1}  # ClienteAtivo nunca rodou: partição ausente
    assert both["returncode"] == 1


def test_usage_error_beats_everything_and_runs_nothing(two_pipelines, cli_runner, monkeypatch, tmp_path):
    """2 vence 1 e 3: seleção com nó inexistente junto de pipelines que falhariam sai com 2 e nada roda."""
    monkeypatch.setenv("PRECEDENCIA_CONTRATO", "1")
    monkeypatch.setenv("PRECEDENCIA_FALHA", "1")
    result = cli_runner(["run", "--select", "loja_vendas_clear", "loja_cliente_ativo_clear", "naoexiste",
                         "--date", DAY])
    assert result["returncode"] == 2
    assert not (tmp_path / "lake" / "datalake" / "clear").exists()


def test_failure_beats_stale_freshness(two_pipelines, cli_runner, monkeypatch):
    """Freshness: uma entidade vencida (4) e outra que nem carrega (1): sai com 1."""
    _ok(cli_runner(["run", "loja_vendas_clear", "--date", DAY]))
    stale = cli_runner(["freshness", "--select", "Vendas", "--now", "2027-01-31T00:00:00Z"])
    assert stale["returncode"] == 4
    broken = two_pipelines / "shop" / "data" / "clear" / "cliente_ativo.py"
    broken.write_text(broken.read_text(encoding="utf-8").replace(
        "        self.version = 1\n", "        self.version = 1\n        raise RuntimeError('entidade quebrada')\n"),
        encoding="utf-8")
    both = cli_runner(["freshness", "--select", "Vendas", "ClienteAtivo", "--now", "2027-01-31T00:00:00Z", "--json"])
    statuses = {e["entity"]: e["exit_code"] for e in json.loads(both["stdout"])["result"]["entities"]}
    assert statuses == {"Vendas": 4, "ClienteAtivo": 1}
    assert both["returncode"] == 1
