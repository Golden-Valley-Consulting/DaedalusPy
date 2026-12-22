"""Teste do step PedidoSemCliente, gerado pelo create-step. Roda sem lake, com dados falsos (Entidade.fake)."""
import pytest

from corp_data.data.clear.venda_cliente import VendaCliente

from ..base import DataCheckFailed, PipelineData, StepFailed
from ..steps import PedidoSemCliente


def test_pedido_sem_cliente_passa_quando_todos_tem_cliente():
    data = PipelineData.for_test(target=VendaCliente.fake(rows=20, seed=1))
    result = PedidoSemCliente().run(data)
    assert result.success
    assert result.rows_out == 20


def test_pedido_sem_cliente_falha_e_mostra_o_pedido():
    venda = VendaCliente.fake(rows=20, seed=1)
    venda.loc[3, "nome_cliente"] = None
    with pytest.raises(StepFailed) as falha:
        PedidoSemCliente().run(PipelineData.for_test(target=venda))
    assert isinstance(falha.value.cause, DataCheckFailed)
    assert "1 pedido(s) sem cliente" in falha.value.result.error
