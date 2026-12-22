"""Teste do step CalculaValorLiquido, gerado pelo create-step. Roda sem lake, com dados falsos (Entidade.fake)."""
from corp_data.data.clear.venda_cliente import VendaCliente

from ..base import PipelineData
from ..steps import CalculaValorLiquido


def test_calcula_valor_liquido():
    venda = VendaCliente.fake(rows=20, seed=1).drop(columns=["valor_liquido"])
    data = PipelineData.for_test(target=venda)
    result = CalculaValorLiquido().run(data)
    assert result.success
    out = result.output
    assert (out["valor_liquido"] == out["valor_bruto"] - out["desconto"]).all()
