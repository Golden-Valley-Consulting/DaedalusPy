"""Teste do step RemovePedidosCancelados, gerado pelo create-step. Roda sem lake, com dados falsos (Entidade.fake)."""
from corp_data.data.clear.venda_cliente import VendaCliente

from ..base import PipelineData
from ..steps import RemovePedidosCancelados


def test_remove_pedidos_cancelados():
    venda = VendaCliente.fake(rows=20, seed=1)
    venda[list(range(5)), "status"] = "cancelado"
    data = PipelineData.for_test(target=venda)
    result = RemovePedidosCancelados().run(data)
    assert result.success
    assert result.rows_out == 15
    assert "cancelado" not in set(result.output["status"])
