from __future__ import annotations

from datetime import date, datetime

from corp_data.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    SaveByDate,
    rules,
)
from corp_data.governance import Category, Domains, Personal, Purposes, Retention, Subjects


class Cliente(BaseEntity):
    """Cadastro de clientes do ERP.

    Grava por data (SaveByDate) no container datalake:
        raw/meuerp/cliente/AAAA/MM/AAAA.MM.DD/cliente.csv
        exemplo 2026-12-18: raw/meuerp/cliente/2026/12/2026.12.18/cliente.csv
    """

    class Columns:
        ID_CLIENTE = Column("id_cliente", int, nullable=False)
        CPF = Column(
            "cpf", str, nullable=False, rules=[rules.cpf()],
            personal=Personal(Category.IDENTIFIER, purposes=[Purposes.FATURAMENTO]),
        )
        NOME = Column(
            "nome", str,
            personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO, Purposes.ATENDIMENTO]),
        )
        EMAIL = Column(
            "email", str, rules=[rules.email()],
            personal=Personal(Category.CONTACT, purposes=[Purposes.ATENDIMENTO]),
        )
        UF = Column("uf", str, rules=[rules.regex(r"^[A-Z]{2}$")])
        DATA_CADASTRO = Column("data_cadastro", date)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "meuerp/cliente"
        self.filename = "cliente"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)

        # Contrato e governança
        self.primary_key = (self.Columns.ID_CLIENTE,)
        self.domain = Domains.VENDAS
        self.version = 1

        # LGPD: a entidade tem dado pessoal; leitura pela lib sempre devolve mascarado.
        self.subjects = Subjects.CUSTOMERS
        self.subject_key = self.Columns.CPF
        self.retention = Retention(years=5, after=self.Columns.DATA_CADASTRO)
