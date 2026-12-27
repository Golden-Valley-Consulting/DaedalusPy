"""
AUD-24: o "como corrigir" de um pipeline que falhou vem do tipo do erro, não é sempre
``lineage --upstream``. Cada caso roda o CLI de verdade sobre o ``shop`` governado.
"""
import os
import re
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy.project.failures import FailureAdvisor
from tests.cli_fixtures import _json, _seed_lake
from tests.governance_helpers import cpf, govern_shop

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = "2026-12-18"
PIPELINE = "loja_vendas_clear"
RUN = f"daedaluspy run {PIPELINE} --date {DAY}"


@pytest.fixture
def governed(shop):
    return govern_shop(shop)


def _node(result) -> dict:
    return _json(result)["data"]["results"][-1]


def _break_step(root: Path, body: str) -> int:
    """Troca o corpo do AdicionaCliente; devolve a linha do ``raise``/da instrução que quebra."""
    steps = root / "jobs" / PIPELINE / "steps.py"
    text = steps.read_text(encoding="utf-8")
    old = '        return data.target.join(clientes, on="cliente_id", how="left")'
    assert old in text
    text = text.replace(old, body)
    steps.write_text(text, encoding="utf-8")
    return text[: text.index(body)].count("\n") + 1


def test_step_exception_points_to_file_and_line(governed, cli_runner):
    _seed_lake(governed)
    line = _break_step(governed, '        raise ValueError("coluna errada")')
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 1
    where = f"jobs/{PIPELINE}/steps.py:{line}"
    assert f"  onde:     {where}" in result["stderr"]
    assert (f"corrija o step AdicionaCliente em {where} e confira com {RUN} --until AdicionaCliente "
            "(amostra mascarada, sem gravar)") in result["stderr"]
    assert "lineage" not in result["stderr"]
    node = _node(cli_runner(["run", PIPELINE, "--date", DAY, "--json"]))
    assert node["where"] == where and node["fix"].startswith("corrija o step AdicionaCliente")


def test_until_step_exception_says_to_rerun_the_same_command(governed, cli_runner):
    _seed_lake(governed)
    line = _break_step(governed, '        raise ValueError("coluna errada")')
    result = cli_runner(["run", PIPELINE, "--date", DAY, "--until", "AdicionaCliente"])
    assert result["returncode"] == 1
    assert (f"corrija o step AdicionaCliente em jobs/{PIPELINE}/steps.py:{line} e rode de novo o mesmo comando"
            in result["stderr"])


def test_data_check_in_step_suggests_until_that_step(governed, cli_runner):
    _seed_lake(governed)
    _break_step(governed, '        from .base import DataCheckFailed\n'
                          '        raise DataCheckFailed("valor negativo")')
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 3
    assert f"veja o dado que chegou ao step: {RUN} --until AdicionaCliente (amostra mascarada" in result["stderr"]


def test_contract_on_save_suggests_until_the_last_step(governed, cli_runner):
    _seed_lake(governed)
    _break_step(governed, "        return data.target")  # sem nome_cliente: o contrato falha no save
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 3
    assert (f"veja o alvo antes de gravar: {RUN} --until AdicionaCliente (amostra mascarada, sem gravar)"
            in result["stderr"])


def test_missing_raw_without_producer_says_to_load_it(governed, cli_runner):
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 1
    assert "nenhum pipeline grava Pedido: carregue o dado bruto no caminho " \
           f"(daedaluspy path Pedido --date {DAY})" in result["stderr"]
    assert "optional=True" in result["stderr"]


def test_missing_upstream_partition_says_to_run_the_producer(shop_model, cli_runner):
    """A model lê Vendas, que o loja_vendas_clear grava: a correção é rodar o upstream na data."""
    result = cli_runner(["run", "loja_receita_model", "--date", DAY])
    assert result["returncode"] == 1
    assert f"rode antes o pipeline que grava Vendas: daedaluspy run {PIPELINE} --date {DAY}" in result["stderr"]


def test_mask_key_missing_says_to_configure_the_key(governed, cli_runner, monkeypatch):
    _seed_lake(governed)  # com a chave
    monkeypatch.delenv("DATA_MASK_KEY")
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 1
    fix = re.search(r"  corrigir: (.*)", result["stderr"]).group(1)
    assert fix.startswith("configure a chave de máscara (DATA_MASK_KEY no cofre")
    assert "daedaluspy doctor --connection" in fix and fix.endswith(RUN)


# --- os ramos sem cenário de CLI barato: erros com o nome das classes da lib -------------------
def _error(name: str, *bases: type) -> BaseException:
    return type(name, bases or (RuntimeError,), {})("falhou")


@pytest.fixture
def advisor():
    project = SimpleNamespace(graph=SimpleNamespace(), pipeline=lambda name: SimpleNamespace(flow=None))
    return FailureAdvisor(project, "p_x_clear", date(2026, 12, 18))


def test_secret_and_storage_errors_point_to_doctor(advisor):
    storage = _error("StorageError")
    assert "doctor --connection" in advisor.advise(_error("SecretMissing", type(_error("SecretError")))).fix
    fix = advisor.advise(_error("StoragePermissionError", type(storage))).fix
    assert fix.startswith("dê à identidade em uso permissão para ler e gravar no container")
    assert fix.endswith("depois daedaluspy run p_x_clear --date 2026-12-18")


def test_unknown_error_suggests_verbose_and_lineage(advisor):
    fix = advisor.advise(_error("KeyError")).fix
    assert "--verbose" in fix and "daedaluspy lineage p_x_clear --upstream" in fix


def test_failed_files_keep_the_per_file_command(advisor):
    fix = advisor.advise(_error("FilesFailed"), SimpleNamespace(failed_files=["a.csv", "b.csv"])).fix
    assert fix == ("daedaluspy run p_x_clear --date 2026-12-18 --file a.csv; "
                   "daedaluspy run p_x_clear --date 2026-12-18 --file b.csv")


def test_ownership_uses_the_gap_fix(advisor):
    error = _error("OwnershipMissing")
    error.gaps = (SimpleNamespace(fix="declare o domínio"),)
    assert advisor.advise(error).fix == "declare o domínio"


def test_duplicate_primary_key_shows_the_rows_not_zero(governed, cli_runner):
    """AUD-28 (1): a linha validate mostra a falha e as linhas, não "Vendas 0 linhas"."""
    _seed_lake(governed)  # 6 pedidos
    _break_step(governed, '        merged = data.target.join(clientes, on="cliente_id", how="left")\n'
                          '        return pl.concat([merged, merged.head(2)])')
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 3
    out = result["stdout"]
    line = next(x for x in out.splitlines() if x.startswith("  validate"))
    assert "FALHOU: Vendas.primary_key (id_pedido) duplicada em 2 chaves (4 de 8 linhas)" in line
    assert " 0 linhas" not in line
    assert re.search(r"^  id_pedido=\S+ linhas=2$", out, re.MULTILINE)  # as chaves duplicadas, com as linhas
    err = result["stderr"]
    assert ("FALHOU na validação do contrato: Vendas.primary_key (id_pedido) duplicada em 2 chaves (4 de 8 linhas)"
            in err.splitlines()[0])
    assert "  onde:     clear/vendas/2026/12/2026.12.18/vendas.parquet" in err


CANARY_CPF = cpf("314159265", formatted=True)  # fictício, dígitos calculados
CANARY_NAME = "Canarina Falha-Do-Step"  # nome fictício: só a máscara esconde (o scrub não reconhece nome)


def test_failure_paths_never_print_column_values(governed, cli_runner):
    """
    Costura AUD-20 x AUD-21/AUD-24: o "corrigir" do FailureAdvisor, o resumo do backfill
    --fail-fast e o run_results.json não trazem valor de coluna. A amostra do DataCheckFailed
    oculta a coluna de trabalho (fora do contrato) e a mensagem do step passa pelo scrub.
    """
    _seed_lake(governed)
    _break_step(governed, (
        '        from .base import DataCheckFailed\n'
        f'        merged = data.target.join(clientes, on="cliente_id", how="left").with_columns(anotacao=pl.lit("{CANARY_NAME}"))\n'
        f'        raise DataCheckFailed("documento {CANARY_CPF} inesperado", '
        'sample=merged[["id_pedido", "anotacao"]])'
    ))
    runs = [
        cli_runner(["run", PIPELINE, "--date", DAY]),
        cli_runner(["run", PIPELINE, "--date", DAY, "--json"]),
        cli_runner(["run", PIPELINE, "--date", DAY, "--until", "AdicionaCliente"]),
        cli_runner(["backfill", PIPELINE, "--from", DAY, "--to", "2026-12-19", "--fail-fast"]),
        cli_runner(["backfill", PIPELINE, "--from", DAY, "--to", "2026-12-19", "--fail-fast", "--json"]),
        cli_runner(["build", PIPELINE, "--date", DAY]),
    ]
    for result in runs:
        assert result["returncode"] == 3, result["stderr"]
        text = result["stdout"] + result["stderr"]
        assert CANARY_CPF not in text and CANARY_NAME not in text
        assert CANARY_CPF.replace(".", "").replace("-", "") not in text
    assert "anotacao=***" in runs[0]["stdout"] + runs[0]["stderr"]
    backfill = _json(runs[4])["result"]
    assert backfill["dates"] == {DAY: "FALHOU", "2026-12-19": "não executada"}
    results = Path(os.environ["DAEDALUSPY_RUN_RESULTS_DIR"])
    for path in results.rglob("*.json"):
        text = path.read_text(encoding="utf-8")
        assert CANARY_CPF not in text and CANARY_NAME not in text, path
