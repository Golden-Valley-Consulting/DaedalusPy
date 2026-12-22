from __future__ import annotations

from datetime import date, datetime

from corp_data.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    SaveByDate,
    rules,
)
from corp_data.governance import Domains


class PedidoVenda(BaseEntity):
    """Itens de pedido de venda como chegam do ERP, um por linha.

    Grava por data (SaveByDate) no container datalake:
        raw/meuerp/pedido_venda/AAAA/MM/AAAA.MM.DD/pedido_venda.csv
        exemplo 2026-12-18: raw/meuerp/pedido_venda/2026/12/2026.12.18/pedido_venda.csv
    """

    class Columns:
        ID_PEDIDO = Column("id_pedido", int, nullable=False)
        ITEM = Column("item", int, nullable=False)
        CLIENTE_ID = Column("cliente_id", int, nullable=False)
        PRODUTO = Column("produto", str)
        QUANTIDADE = Column("quantidade", int, rules=[rules.ge(1)])
        PRECO_UNITARIO = Column("preco_unitario", Decimal(14, 2), rules=[rules.ge(0)])
        DESCONTO = Column("desconto", Decimal(14, 2), default=0, rules=[rules.ge(0)])
        STATUS = Column("status", str, rules=[rules.accepted("aberto", "faturado", "cancelado")])
        DATA_PEDIDO = Column("data_pedido", date, nullable=False)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "meuerp/pedido_venda"
        self.filename = "pedido_venda"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)

        # Contrato e governança. Raw guarda o dado como veio: o ERP repete itens, então sem chave aqui.
        self.primary_key = ()
        self.domain = Domains.VENDAS
        self.version = 1
