"""Testes dos steps de vendas_venda_cliente_clear, com dados falsos (Entidade.fake), sem tocar no lake."""
from decimal import Decimal

from corp_data.data.raw.pedido_venda import PedidoVenda

from ..base import PipelineData, Source
from ..steps import CriaVendaPorItem


def test_cria_venda_por_item():
    fonte = Source(PedidoVenda)
    pedidos = PedidoVenda.fake(rows=20, seed=1)
    result = CriaVendaPorItem(pedidos=fonte).run(PipelineData.for_test().add(fonte, pedidos))
    assert result.success
    assert result.rows_out == 20
    assert "valor_bruto" in result.columns_added
    primeiro = pedidos.row(0, named=True)
    assert result.output["valor_bruto"][0] == primeiro["quantidade"] * primeiro["preco_unitario"]
    assert isinstance(result.output["valor_bruto"][0], Decimal)
