from __future__ import annotations

from datetime import date, datetime

import polars as pl

from corp_data.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    SaveByDate,
    check,
    rules,
)
from corp_data.data.raw.cliente import Cliente
from corp_data.governance import (
    Category,
    Domains,
    Erasure,
    Freshness,
    Personal,
    Purposes,
    Retention,
    Subjects,
)

REGIOES = ("Norte", "Nordeste", "Centro-Oeste", "Sudeste", "Sul")


class VendaCliente(BaseEntity):
    """Vendas por cliente, uma linha por item de pedido válido.

    Grava por data (SaveByDate) no container datalake:
        clear/vendas/venda_cliente/AAAA/MM/AAAA.MM.DD/venda_cliente.parquet
        exemplo 2026-12-18: clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet
    """

    class Columns:
        ID_PEDIDO = Column(
            "id_pedido",
            int,
            nullable=False,
            description="Número do pedido no ERP",
            term="Pedido",
            definition="Solicitação de compra registrada no ERP, identificada pelo número do pedido.",
        )
        ITEM = Column(
            "item",
            int,
            nullable=False,
            description="Posição do item no pedido",
            term="Item do pedido",
            definition="Posição do produto dentro do pedido, começando em 1.",
        )
        CLIENTE_ID = Column(
            "cliente_id",
            int,
            nullable=False,
            references=Cliente.Columns.ID_CLIENTE,
            description="Cliente que fez o pedido",
            term="Cliente",
            definition="Pessoa que comprou pelo menos uma vez, identificada pelo id do cadastro do ERP.",
        )
        NOME_CLIENTE = Column(
            "nome_cliente",
            str,
            description="Nome do cliente (mascarado na leitura)",
            term="Nome do cliente",
            definition="Nome do cliente como está no cadastro; dado pessoal, lido sempre mascarado.",
            personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO]),
        )
        UF = Column(
            "uf",
            str,
            rules=[rules.regex(r"^[A-Z]{2}$")],
            description="UF do cliente",
            term="UF",
            definition="Sigla da unidade federativa do endereço de cadastro do cliente.",
        )
        REGIAO = Column(
            "regiao",
            str,
            rules=[rules.accepted(*REGIOES)],
            description="Região do IBGE da UF",
            term="Região",
            definition="Região geográfica do IBGE correspondente à UF do cliente.",
        )
        PRODUTO = Column(
            "produto",
            str,
            description="Produto vendido",
            term="Produto",
            definition="Descrição do produto vendido, como está no catálogo do ERP.",
        )
        QUANTIDADE = Column(
            "quantidade",
            int,
            rules=[rules.ge(1)],
            description="Unidades vendidas",
            term="Quantidade",
            definition="Unidades do produto no item do pedido; sempre maior que zero.",
        )
        VALOR_BRUTO = Column(
            "valor_bruto",
            Decimal(14, 2),
            rules=[rules.ge(0)],
            description="Valor antes do desconto",
            term="Valor bruto",
            definition="Valor do item antes do desconto, em reais.",
        )
        DESCONTO = Column(
            "desconto",
            Decimal(14, 2),
            default=0,
            rules=[rules.ge(0)],
            description="Desconto do item",
            term="Desconto",
            definition="Abatimento concedido no item, em reais; zero quando não houve desconto.",
        )
        VALOR_LIQUIDO = Column(
            "valor_liquido",
            Decimal(14, 2),
            description="Valor bruto menos desconto",
            term="Valor líquido",
            definition="Valor bruto do item menos o desconto concedido, em reais.",
        )
        STATUS = Column(
            "status",
            str,
            rules=[rules.accepted("aberto", "faturado")],
            description="Situação do pedido",
            term="Status do pedido",
            definition="Situação do pedido no ERP: aberto ou faturado (cancelado não entra em vendas).",
        )
        DATA_PEDIDO = Column(
            "data_pedido",
            date,
            nullable=False,
            description="Dia do pedido",
            term="Data do pedido",
            definition="Dia em que o pedido foi registrado no ERP (horário de Brasília).",
        )

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "vendas/venda_cliente"
        self.filename = "venda_cliente"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)

        # Contrato e governança
        self.primary_key = (self.Columns.ID_PEDIDO, self.Columns.ITEM)
        self.domain = Domains.VENDAS
        self.freshness = Freshness(warn_after_hours=26, error_after_hours=50)
        self.version = 1

        # LGPD: o titular é achado pelo cliente_id (references → Cliente.id_cliente, que tem o CPF).
        self.subjects = Subjects.CUSTOMERS
        self.subject_key = self.Columns.CLIENTE_ID
        self.retention = Retention(years=5, after=self.Columns.DATA_PEDIDO, then=Erasure.ANONYMIZE)

    @check(severity="error", each_row=True)
    def liquido_nao_passa_bruto(self, df):
        """Valor líquido nunca maior que o valor bruto."""
        return df.filter(pl.col(self.Columns.VALOR_LIQUIDO) > pl.col(self.Columns.VALOR_BRUTO))
