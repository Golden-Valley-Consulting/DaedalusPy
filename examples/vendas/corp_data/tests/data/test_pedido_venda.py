"""Testes gerados pelo create-data para PedidoVenda: travam o caminho e o contrato."""
from datetime import datetime  # noqa: F401  (usado quando a entidade pede date_reference)

from corp_data.data.raw.pedido_venda import PedidoVenda


def test_caminho_date():
    entidade = PedidoVenda(date_reference=datetime(2026, 12, 18))
    assert entidade.path_by_date() == "raw/meuerp/pedido_venda/2026/12/2026.12.18/pedido_venda.csv"


def test_fake_respeita_o_contrato():
    # fake() respeita tipos e regras de coluna; um @check de tabela pode pedir ajuste do df aqui.
    df = PedidoVenda.fake(rows=20, seed=1)
    PedidoVenda(date_reference=datetime(2026, 12, 18)).validate(df).raise_for_errors()
