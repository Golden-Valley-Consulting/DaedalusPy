"""Testes gerados pelo create-data para ItemNotaFiscal: travam o caminho e o contrato."""
from datetime import datetime  # noqa: F401  (usado quando a entidade pede date_reference)

from corp_data.data.clear.item_nota_fiscal import ItemNotaFiscal


def test_caminho_file():
    entidade = ItemNotaFiscal(date_reference=datetime(2026, 12, 18))
    assert entidade.path_by_file("nfe_000123.parquet") == "clear/fiscal/item_nota_fiscal/2026/12/2026.12.18/nfe_000123.parquet"


def test_fake_respeita_o_contrato():
    # fake() respeita tipos e regras de coluna; um @check de tabela pode pedir ajuste do df aqui.
    df = ItemNotaFiscal.fake(rows=20, seed=1)
    ItemNotaFiscal(date_reference=datetime(2026, 12, 18)).validate(df).raise_for_errors()
