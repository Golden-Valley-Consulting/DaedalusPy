"""Teste do step AdicionaCliente, gerado pelo create-step. Roda sem lake, com dados falsos (Entidade.fake)."""
import polars as pl

from corp_data.data.clear.venda_cliente import VendaCliente
from corp_data.data.raw.cliente import Cliente

from ..base import PipelineData, Source
from ..steps import AdicionaCliente


def test_adiciona_cliente():
    clientes = Cliente.fake(rows=5, seed=2)
    venda = VendaCliente.fake(rows=20, seed=1).drop("nome_cliente", "uf")
    venda = venda.with_columns(cliente_id=pl.int_range(pl.len()) % 5 + 1)
    fonte = Source(Cliente)
    data = PipelineData.for_test(target=venda).add(fonte, clientes)
    result = AdicionaCliente(clientes=fonte).run(data)
    assert result.success
    assert set(result.columns_added) == {"nome_cliente", "uf"}
    assert result.output["nome_cliente"].null_count() == 0
