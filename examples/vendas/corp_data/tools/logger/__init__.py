# daedaluspy-template: tools/logger/__init__.py v2.2.0 sha256:962c7a01d9335854
"""
Logger da biblioteca: registros sem segredo e sem dado pessoal (SEC-06).

Exemplo (no notebook ou no job, que monta o lake e o cofre e passa ao config do pipeline):

    from corp_data.tools.logger import BlobStorageDestination, EmailDestination, Logger, log

    logger = Logger([
        BlobStorageDestination(lake, prefix="logs/vendas_venda_cliente_clear"),   # todo run
        EmailDestination(tenant_id="<tenant>", client_id="<app>", sender_email="dados@empresa.com",
                         recipient_email="time-dados@empresa.com", secrets=cofre),  # só em erro
    ])
    config = VendaClienteConfig(lake, mask_key, logger)   # o flow entrega o resumo do run ao logger

    @log(logger, "Vendas processadas", "Falha ao processar vendas")   # ou em qualquer função
    def processa(df):
        return df.dropna()

Em erro, o registro guarda o tipo da exceção e o ``correlation_id``; a exceção continua
subindo. O e-mail de alerta (``EmailDestination``) leva só isso.
"""
from .core import LogDeliveryError, Logger, log
from .destinations import (
    BlobStorageDestination,
    ConsoleDestination,
    EmailDestination,
    FileDestination,
    GCSStorageDestination,
    LogDestination,
    S3StorageDestination,
    StorageDestination,
)
from .redact import scrub, scrub_text
from .result import Result, ResultStatus

__all__ = [
    "BlobStorageDestination",
    "ConsoleDestination",
    "EmailDestination",
    "FileDestination",
    "GCSStorageDestination",
    "LogDeliveryError",
    "LogDestination",
    "Logger",
    "Result",
    "ResultStatus",
    "S3StorageDestination",
    "StorageDestination",
    "log",
    "scrub",
    "scrub_text",
]
