from __future__ import annotations

from datetime import date, datetime

from corp_data.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    SaveByFile,
)
from corp_data.governance import Category, Domains, Freshness, Personal, Purposes, Retention, Subjects


class ItemNotaFiscal(BaseEntity):
    """Itens das NF-e, uma linha por item, um parquet por XML recebido.

    Grava por arquivo (SaveByFile) no container datalake:
        clear/fiscal/item_nota_fiscal/AAAA/MM/AAAA.MM.DD/item_nota_fiscal_<timestamp UTC>.parquet
        exemplo 2026-12-18: clear/fiscal/item_nota_fiscal/2026/12/2026.12.18/item_nota_fiscal_20261218T101500123456Z.parquet
    """

    class Columns:
        CHAVE_NFE = Column(
            "chave_nfe",
            str,
            nullable=False,
            description="Chave de acesso da NF-e (44 dígitos)",
            term="Chave da NF-e",
            definition="Chave de acesso de 44 dígitos que identifica a nota fiscal eletrônica na SEFAZ.",
        )
        NUMERO_ITEM = Column(
            "numero_item",
            int,
            nullable=False,
            description="Posição do item na nota",
            term="Número do item da NF-e",
            definition="Posição do item dentro da nota (atributo nItem do XML), começando em 1.",
        )
        CNPJ_EMITENTE = Column(
            "cnpj_emitente",
            str,
            description="CNPJ de quem emitiu a nota",
            term="CNPJ do emitente",
            definition="CNPJ da empresa que emitiu a nota, só com dígitos.",
        )
        CPF_DESTINATARIO = Column(
            "cpf_destinatario",
            str,
            description="CPF do destinatário pessoa física (vazio quando é empresa).",
            personal=Personal(Category.IDENTIFIER, purposes=[Purposes.ESCRITURACAO_FISCAL]),
            term="CPF do destinatário",
            definition="CPF do destinatário pessoa física da nota; dado pessoal, lido sempre mascarado.",
        )
        CODIGO_PRODUTO = Column(
            "codigo_produto",
            str,
            description="Código do produto no emitente",
            term="Código do produto",
            definition="Código do produto no cadastro do emitente (tag cProd do XML).",
        )
        DESCRICAO = Column(
            "descricao",
            str,
            description="Descrição do produto na nota",
            term="Descrição do produto na NF-e",
            definition="Descrição do produto como saiu na nota (tag xProd do XML).",
        )
        QUANTIDADE = Column(
            "quantidade",
            Decimal(18, 2),
            description="Quantidade comercial do item",
            term="Quantidade comercial",
            definition="Quantidade do item na unidade comercial da nota (tag qCom do XML).",
        )
        VALOR_UNITARIO = Column(
            "valor_unitario",
            Decimal(18, 2),
            description="Valor de uma unidade, em reais",
            term="Valor unitário comercial",
            definition="Preço de uma unidade comercial do item na nota, em reais (tag vUnCom do XML).",
        )
        VALOR_TOTAL = Column(
            "valor_total",
            Decimal(18, 2),
            description="Valor bruto do item, em reais",
            term="Valor total do item",
            definition="Valor bruto do item na nota, em reais (tag vProd do XML): quantidade vezes valor unitário.",
        )
        DATA_EMISSAO = Column(
            "data_emissao",
            date,
            description="Dia da emissão da nota",
            term="Data de emissão da NF-e",
            definition="Dia em que a nota foi emitida (tag dhEmi do XML, horário de Brasília).",
        )

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "fiscal/item_nota_fiscal"
        self.filename = "item_nota_fiscal"  # cada XML vira item_nota_fiscal_<timestamp UTC>.parquet
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByFile(date_reference)

        # Contrato e governança
        self.primary_key = (self.Columns.CHAVE_NFE, self.Columns.NUMERO_ITEM)
        self.domain = Domains.FISCAL
        self.freshness = Freshness(warn_after_hours=26, error_after_hours=50)
        self.version = 1

        # LGPD: a entidade tem dado pessoal; leitura pela lib sempre devolve mascarado.
        self.subjects = Subjects.CUSTOMERS  # destinatário pessoa física
        self.subject_key = self.Columns.CPF_DESTINATARIO
        self.retention = Retention(years=5, after=self.Columns.DATA_EMISSAO)  # guarda fiscal: 5 anos
