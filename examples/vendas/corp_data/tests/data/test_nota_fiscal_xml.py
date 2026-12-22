"""Testes gerados pelo create-data para NotaFiscalXml: travam o caminho e o contrato."""
from datetime import datetime

from corp_data.data.raw.nota_fiscal_xml import NotaFiscalXml


def test_caminho_file():
    entidade = NotaFiscalXml(date_reference=datetime(2026, 12, 18))
    assert entidade.path_by_file("nfe_000123.xml") == "raw/sefaz/nfe/2026/12/2026.12.18/nfe_000123.xml"


def test_xml_e_binario_sem_contrato_de_colunas():
    # O XML chega como veio: só o pipeline fiscal o abre e monta as colunas em ItemNotaFiscal.
    entidade = NotaFiscalXml(date_reference=datetime(2026, 12, 18))
    assert entidade.columns() == [] and not entidade.is_typed()
