"""Testes gerados pelo create-data para VendaCliente: travam o caminho e o contrato."""
from datetime import datetime  # noqa: F401  (usado quando a entidade pede date_reference)

from corp_data.data.clear.venda_cliente import VendaCliente


def test_caminho_date():
    entidade = VendaCliente(date_reference=datetime(2026, 12, 18))
    assert entidade.path_by_date() == "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet"


def test_fake_respeita_o_contrato():
    # fake() respeita tipos e regras de coluna; o @check liquido_nao_passa_bruto pede o líquido coerente.
    df = VendaCliente.fake(rows=20, seed=1)
    df = df.with_columns(valor_liquido=df["valor_bruto"] - df["desconto"])
    VendaCliente(date_reference=datetime(2026, 12, 18)).validate(df).raise_for_errors()
