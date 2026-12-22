from __future__ import annotations

from datetime import datetime

from corp_data.data.base import (
    AzureStorageProvider,
    BaseEntity,
    DataLayerOptions,
    HandlerFactory,
    SaveByFile,
)
from corp_data.governance import Domains


class NotaFiscalXml(BaseEntity):
    """XML da NF-e como chega da SEFAZ, um arquivo por nota.

    Grava por arquivo (SaveByFile) no container datalake:
        raw/sefaz/nfe/AAAA/MM/AAAA.MM.DD/<arquivo>
        exemplo 2026-12-18: raw/sefaz/nfe/2026/12/2026.12.18/nome_do_arquivo.ext

    O XML é binário para a lib (sem colunas): só o pipeline fiscal_item_nota_fiscal_clear
    o abre. Ele traz o CPF do destinatário em claro; o acesso a esta pasta fica restrito
    à identidade da ingestão (a máscara da lib não protege quem lê o storage direto).
    """

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "sefaz/nfe"
        self.filename = None
        self.file_handler = HandlerFactory.get_file_handler("xml")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByFile(date_reference)

        # Contrato e governança
        self.primary_key = ()
        self.domain = Domains.FISCAL
        self.version = 1
