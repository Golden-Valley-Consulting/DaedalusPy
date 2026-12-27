"""Teste do step RemoveItensDuplicados, gerado pelo create-step. Roda sem lake, com dados falsos (Entidade.fake)."""
import polars as pl

from corp_data.data.clear.venda_cliente import VendaCliente

from ..base import PipelineData
from ..steps import RemoveItensDuplicados


def test_remove_itens_duplicados():
    venda = VendaCliente.fake(rows=10, seed=1)
    reenviado = venda.head(3).with_columns(produto=pl.lit("versao_nova"))
    data = PipelineData.for_test(target=pl.concat([venda, reenviado]))
    result = RemoveItensDuplicados().run(data)
    assert result.success
    assert result.rows_out == 10
    assert (result.output.tail(3)["produto"] == "versao_nova").all()
