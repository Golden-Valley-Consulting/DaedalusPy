"""Steps do pipeline fiscal_item_nota_fiscal_clear: cada step faz uma coisa só, na ordem do FlowBuilder."""
from datetime import date
from decimal import Decimal
from xml.etree import ElementTree

import polars as pl
from defusedxml import ElementTree as SafeElementTree  # XML de fora: sem entidade externa nem bomba de expansão

from .base import DataCheckFailed, PipelineData, ProcessStep, Source

NFE = {"nfe": "http://www.portalfiscal.inf.br/nfe"}
TOLERANCIA = Decimal("0.01")
COLUNAS = [
    "chave_nfe", "numero_item", "cnpj_emitente", "cpf_destinatario", "codigo_produto", "descricao",
    "quantidade", "valor_unitario", "valor_total", "data_emissao",
]


def _texto(no: ElementTree.Element, caminho: str) -> str | None:
    achado = no.find(caminho, NFE)
    return None if achado is None or achado.text is None else achado.text.strip()


def _cabecalho(nota: ElementTree.Element) -> dict:
    """Campos da nota repetidos em cada item: chave, emitente, destinatário e data de emissão."""
    emissao = _texto(nota, "nfe:ide/nfe:dhEmi") or ""
    return {
        "chave_nfe": (nota.get("Id") or "").removeprefix("NFe"),
        "cnpj_emitente": _texto(nota, "nfe:emit/nfe:CNPJ"),
        "cpf_destinatario": _texto(nota, "nfe:dest/nfe:CPF"),
        "data_emissao": date.fromisoformat(emissao[:10]) if emissao else None,
    }


def _item(det: ElementTree.Element) -> dict:
    """Um item (det) da nota: produto, quantidade e valores."""
    return {
        "numero_item": int(det.get("nItem", "0")),
        "codigo_produto": _texto(det, "nfe:prod/nfe:cProd"),
        "descricao": _texto(det, "nfe:prod/nfe:xProd"),
        "quantidade": Decimal(_texto(det, "nfe:prod/nfe:qCom") or "0"),
        "valor_unitario": Decimal(_texto(det, "nfe:prod/nfe:vUnCom") or "0"),
        "valor_total": Decimal(_texto(det, "nfe:prod/nfe:vProd") or "0"),
    }


class CriaItensDaNota(ProcessStep):
    """Começa o alvo ItemNotaFiscal: uma linha por item (det) do XML da NF-e."""

    def __init__(self, notas: Source) -> None:
        super().__init__(reads=[notas])
        self.notas = notas

    def execute(self, data: PipelineData) -> pl.DataFrame:
        raiz = SafeElementTree.parse(data.read(self.notas)).getroot()  # XML quebrado falha aqui (ParseError)
        nota = raiz.find(".//nfe:infNFe", NFE)
        if nota is None:
            raise DataCheckFailed("o XML não tem infNFe: não é uma NF-e")
        cabecalho = _cabecalho(nota)
        itens = [{**cabecalho, **_item(det)} for det in nota.findall("nfe:det", NFE)]
        return pl.DataFrame(itens, infer_schema_length=None).select(COLUNAS)


class ConfereTotalDoItem(ProcessStep):
    """Para a nota cujo item não fecha: valor_total precisa ser quantidade × valor_unitário."""

    def execute(self, data: PipelineData) -> pl.DataFrame:
        itens = data.target
        esperado = itens["quantidade"] * itens["valor_unitario"]
        diferenca = (itens["valor_total"] - esperado).abs()
        errados = itens.filter(diferenca > TOLERANCIA)["numero_item"].to_list()
        if errados:
            raise DataCheckFailed(f"itens {errados}: valor_total diferente de quantidade × valor_unitario")
        return itens
