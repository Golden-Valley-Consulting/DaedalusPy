"""Testes dos steps de fiscal_item_nota_fiscal_clear, com XML montado no teste, sem tocar no lake."""
from decimal import Decimal
from io import BytesIO
from xml.etree.ElementTree import ParseError

import polars as pl
import pytest

from corp_data.data.raw.nota_fiscal_xml import NotaFiscalXml

from ..base import DataCheckFailed, PipelineData, Source, StepFailed
from ..steps import ConfereTotalDoItem, CriaItensDaNota
from .nfe_exemplo import nfe_xml

CHAVE = "35261211222333000181550010000001231000001234"


def _itens(xml: bytes):
    notas = Source.each_file(NotaFiscalXml)
    return CriaItensDaNota(notas=notas).run(PipelineData.for_test().add(notas, BytesIO(xml)))


def test_cria_itens_da_nota():
    result = _itens(nfe_xml(CHAVE, [("P1", "Caneta", "2", "1.50", "3.00"), ("P2", "Caderno", "1", "12.00", "12.00")]))
    assert result.success and result.rows_out == 2
    itens = result.output
    assert itens["numero_item"].to_list() == [1, 2]
    assert set(itens["chave_nfe"]) == {CHAVE} and set(itens["cnpj_emitente"]) == {"11222333000181"}
    assert itens["valor_total"].to_list() == [Decimal("3.00"), Decimal("12.00")]
    assert str(itens["data_emissao"][0]) == "2026-12-18"


def test_destinatario_empresa_fica_sem_cpf():
    itens = _itens(nfe_xml(CHAVE, [("P1", "Caneta", "1", "1.50", "1.50")], cpf=None)).output
    assert itens["cpf_destinatario"].is_null().all()


def test_xml_quebrado_falha():
    with pytest.raises(StepFailed) as falha:
        _itens(b"<nfeProc><NFe>")
    assert isinstance(falha.value.__cause__, ParseError)


def test_confere_total_do_item():
    itens = _itens(nfe_xml(CHAVE, [("P1", "Caneta", "2", "1.50", "3.00")])).output
    assert ConfereTotalDoItem().run(PipelineData.for_test(target=itens)).success
    errado = itens.with_columns(valor_total=pl.Series([Decimal("9.99")]))
    with pytest.raises(StepFailed) as falha:
        ConfereTotalDoItem().run(PipelineData.for_test(target=errado))
    assert isinstance(falha.value.__cause__, DataCheckFailed)
