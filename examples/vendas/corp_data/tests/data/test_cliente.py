"""Testes gerados pelo create-data para Cliente: travam o caminho e o contrato."""
from datetime import datetime  # noqa: F401  (usado quando a entidade pede date_reference)

from corp_data.data.raw.cliente import Cliente


def test_caminho_date():
    entidade = Cliente(date_reference=datetime(2026, 12, 18))
    assert entidade.path_by_date() == "raw/meuerp/cliente/2026/12/2026.12.18/cliente.csv"


def test_fake_respeita_o_contrato():
    # fake() respeita tipos e regras de coluna; um @check de tabela pode pedir ajuste do df aqui.
    df = Cliente.fake(rows=20, seed=1)
    Cliente(date_reference=datetime(2026, 12, 18)).validate(df).raise_for_errors()
