"""
Independência: a lib gerada e o pipeline rodam num venv SEM o pacote daedaluspy.

Monta o wheel da corp_data do exemplo, instala num venv limpo e roda o pipeline
vendas_venda_cliente_clear de lá. polars, pyarrow e python-dotenv vêm do Python do teste por um
.pth (o venv não tem rede); esse .pth não processa os .pth do site-packages de
origem, então a instalação editável do daedaluspy não vaza para o venv.
"""
import json
import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

import pytest

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "vendas"
MASK_KEY = "chave-do-exemplo-com-mais-de-16"

RUNNER = r'''
import json, os, sys
from datetime import date, datetime
from decimal import Decimal

import polars as pl

from corp_data.config.config import EnvSource, LocalConfig, MaskConfig
from corp_data.data.clear.venda_cliente import VendaCliente
from corp_data.data.raw.cliente import Cliente
from corp_data.data.raw.pedido_venda import PedidoVenda
from corp_data.service.api.meuerp.meuerp_service import MeuerpService
from corp_data.tools.logger import ConsoleDestination, Logger

jobs, env_file, run_results_dir = sys.argv[1:4]
sys.path.insert(0, jobs)
from vendas_venda_cliente_clear.config import VendaClienteConfig
from vendas_venda_cliente_clear.flowbuilder import VendaClienteFlow
from vendas_venda_cliente_clear.main import main

# Como o notebook monta: o lake, a chave pelo MaskConfig (aqui um .env) e o logger.
day = datetime(2026, 12, 18)
lake = LocalConfig.from_env(os.environ, "datalake")
mask_key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=env_file).mask_key()
logger = Logger([ConsoleDestination()])

pedidos = PedidoVenda.fake(rows=12, seed=3).with_columns(
    cliente_id=pl.Series([n % 4 + 1 for n in range(12)]), status=pl.lit("faturado"), desconto=pl.lit(Decimal("0.00")),
)
PedidoVenda(day).write_data_by_date(pedidos, lake, mask_key)
clientes = Cliente.fake(rows=4, seed=4).with_columns(id_cliente=pl.Series([1, 2, 3, 4]), uf=pl.Series(["SP", "RJ", "PE", "AM"]))
Cliente(day).write_data_by_date(clientes, lake, mask_key)

result = main(date(2026, 12, 18), lake=lake, meuerp=MeuerpService(), mask_key=mask_key, logger=logger)
venda = VendaCliente(day).read_data_by_date(lake, mask_key)
# A linha de comando do flow, como o job do Synapse chama (--date), com o run_results.json.
config = VendaClienteConfig(lake=lake, meuerp=MeuerpService(), mask_key=mask_key, logger=logger)
cli_exit = VendaClienteFlow(config, run_results_dir=run_results_dir).cli(["--date", "2026-12-18"])
print(json.dumps({
    "status": result.status,
    "rows": len(venda),
    "masked": bool(venda["nome_cliente"].str.contains(r"^h1:[0-9a-f]{80}$").all()),
    "cli_exit": cli_exit,
    "daedaluspy_loaded": sorted(m for m in sys.modules if m.split(".")[0] == "daedaluspy"),
    "corp_data_file": sys.modules["corp_data"].__file__,
}))
'''


def _run(cmd, **kwargs):
    result = subprocess.run(cmd, capture_output=True, text=True, **kwargs)
    return result


@pytest.mark.slow
@pytest.mark.integration
def test_generated_lib_runs_without_daedaluspy(tmp_path):
    work = tmp_path / "work"
    shutil.copytree(EXAMPLE, work, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))

    dist = tmp_path / "dist"
    # Mesmo build do 'daedaluspy build-wheel': isolado, com o setuptools atual.
    build = _run([sys.executable, "-m", "build", "--wheel", "--outdir", str(dist), str(work / "corp_data")])
    assert build.returncode == 0, build.stderr
    wheel = next(dist.glob("corp_data-*.whl"))

    venv = tmp_path / "venv"
    assert _run([sys.executable, "-m", "venv", str(venv)]).returncode == 0
    python = venv / ("Scripts" if os.name == "nt" else "bin") / "python"
    purelib = Path(_run([str(python), "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"]).stdout.strip())
    install = _run([str(python), "-m", "pip", "install", "--no-deps", "--no-index", str(wheel)])
    assert install.returncode == 0, install.stderr
    # Só depois de instalar: com o .pth antes, o pip veria outra corp_data no site-packages de origem.
    # Pastas onde polars e pyarrow estão de fato (o venv do teste pode herdá-las do sistema).
    import dotenv  # o extra [dotenv] da lib: o notebook do teste lê a chave de um .env
    import polars
    import pyarrow

    folders = {sysconfig.get_paths()["purelib"]}
    folders.update(str(Path(module.__file__).resolve().parent.parent) for module in (polars, pyarrow, dotenv))
    (purelib / "_dependencias_do_teste.pth").write_text("\n".join(sorted(folders)) + "\n", encoding="utf-8")

    jobs = tmp_path / "jobs"
    shutil.copytree(work / "sparkJobsFiles", jobs)
    env = {
        "PATH": os.environ.get("PATH", ""),
        "LAKE_LOCAL_ROOT": str(tmp_path / "lake"),
    }
    env_file = tmp_path / ".env.teste"
    env_file.write_text(f"DATA_MASK_KEY={MASK_KEY}\n", encoding="utf-8")
    # No Windows o Python precisa destas variáveis para subir; nenhuma traz o daedaluspy.
    env.update({name: os.environ[name] for name in ("SYSTEMROOT", "TEMP", "TMP") if name in os.environ})

    no_daedaluspy = _run([str(python), "-c", "import daedaluspy"], cwd=jobs, env=env)
    assert no_daedaluspy.returncode != 0, "o venv do teste enxerga o daedaluspy; o teste não prova nada"
    assert "No module named 'daedaluspy'" in no_daedaluspy.stderr

    runner = tmp_path / "runner.py"
    runner.write_text(RUNNER, encoding="utf-8")
    run_results = tmp_path / "run_results"
    run = _run([str(python), str(runner), str(jobs), str(env_file), str(run_results)], cwd=tmp_path, env=env)
    assert run.returncode == 0, run.stdout + run.stderr
    summary = json.loads(run.stdout.strip().splitlines()[-1])
    assert summary["status"] == "success"
    assert summary["rows"] == 12
    assert summary["masked"] is True
    assert summary["daedaluspy_loaded"] == []
    assert summary["corp_data_file"].startswith(str(purelib))

    assert summary["cli_exit"] == 0
    assert (run_results / "run_results.json").is_file()

    # O main não roda sozinho: sem os clientes montados por quem chama, ele explica e sai 2.
    module = _run([str(python), "-m", "vendas_venda_cliente_clear.main", "--date", "2026-12-18"], cwd=jobs, env=env)
    assert module.returncode == 2, module.stdout + module.stderr
    assert "Nada foi executado" in module.stderr
