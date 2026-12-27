"""Erros de step que dizem o que corrigir (coluna, Decimal com float, return) sem mostrar dado."""
from decimal import Decimal

import pytest

from tests.cli_fixtures import _json, _ok
from tests.governance_helpers import govern_shop

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = ["--date", "2026-12-18"]
RUN = ["run", "loja_vendas_clear", *DAY]


@pytest.fixture
def broken(shop, cli_runner):
    """Troca o ``execute`` do último step por ``body``; devolve a saída do run e a linha do ``execute``."""
    govern_shop(shop)
    for entity in ("Pedido", "Cliente"):
        _ok(cli_runner(["seed", entity, *DAY]))
    steps = shop / "jobs" / "loja_vendas_clear" / "steps.py"

    def run(body):
        head, _, _ = steps.read_text(encoding="utf-8").rpartition("    def execute(")
        steps.write_text(head + "    def execute(self, data: PipelineData) -> pl.DataFrame:\n" + body, encoding="utf-8")
        result = cli_runner(RUN)
        assert result["returncode"] == 1, result
        return result["stdout"] + result["stderr"], len(head.splitlines()) + 1

    return run


def test_missing_column_lists_the_ones_that_exist(broken):
    text, _ = broken('        return data.target.with_columns(x=data.target["valor-secreto-123"])\n')
    assert "data.target tem: id_pedido, cliente_id, valor, status" in text
    assert "a fonte clientes tem: id_cliente, nome" in text
    assert "valor-secreto-123" not in text


def test_columns_outside_the_contract_are_only_counted(broken):
    text, _ = broken('        alvo = data.target.with_columns(segredo_9=1)\n        data._root._target = alvo\n'
                     '        return alvo.select("nada")\n')
    assert "data.target tem: id_pedido, cliente_id, valor, status (e 1 fora do contrato)" in text
    assert "segredo_9" not in text


@pytest.mark.parametrize("sum_", ['data.target["valor"][0] * 0.9', '0.9 * data.target["valor"][0]'])
def test_decimal_with_float(broken, sum_):
    text, _ = broken(f"        return data.target.with_columns(valor={sum_})\n")
    assert 'Decimal("0.9"), não 0.9' in text


def test_missing_return_points_to_the_step(broken):
    text, line = broken("        data.target\n")
    assert "execute() devolveu NoneType (faltou o return?)" in text
    assert f"onde:     jobs/loja_vendas_clear/steps.py:{line}" in text and "base.py" not in text and "base/" not in text


def test_missing_source_and_path_show_the_whole_path(shop, cli_runner, tmp_path):
    govern_shop(shop)
    full = (tmp_path / "lake" / "datalake" / "raw/pedido/2026/12/2026.12.18/pedido.csv").as_posix()
    result = cli_runner(RUN)
    assert result["returncode"] == 1 and full in result["stderr"]
    assert "daedaluspy seed Pedido --date 2026-12-18" in result["stderr"]
    shown = _ok(cli_runner(["path", "Pedido", *DAY]))
    assert f"no disco: {full}" in shown["stdout"]
    assert _json(_ok(cli_runner(["path", "Pedido", *DAY, "--json"])))["result"]["local_path"] == full


def test_path_without_local_lake_has_no_disk_path(shop, cli_runner, monkeypatch):
    monkeypatch.delenv("LAKE_LOCAL_ROOT")
    result = _json(_ok(cli_runner(["path", "Pedido", *DAY, "--json"])))["result"]
    assert result["local_path"] is None and result["path"].startswith("raw/pedido/")


def test_hint_reads_only_types_of_the_message():
    from daedaluspy.pipeline_template.base.step import _DECIMAL_FLOAT

    for left, right in ((Decimal("1"), 0.9), (0.9, Decimal("1"))):
        with pytest.raises(TypeError) as info:
            left * right
        assert _DECIMAL_FLOAT.search(str(info.value))
    assert not _DECIMAL_FLOAT.search("unsupported operand type(s) for +: 'int' and 'str'")


def test_missing_return_of_an_inherited_execute_points_to_its_own_file(tmp_path, monkeypatch):
    from daedaluspy.pipeline_template.base.step import _return_error

    (tmp_path / "comum_do_time.py").write_text("class Comum:\n    def execute(self, data):\n        data\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    from comum_do_time import Comum  # type: ignore[import-not-found]

    class Ultimo(Comum):
        pass

    error = _return_error(Ultimo(), None, "POLARS")
    assert (error.file, error.line) == (str(tmp_path / "comum_do_time.py"), 2)
