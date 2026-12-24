# daedaluspy-template: tools/logger/destinations.py v2.2.0 sha256:e541ef1cb97a8a44
"""
Destinos do Logger. Todos gravam ``result.to_dict()``, que já sai limpo de segredo e
de dado pessoal. Os destinos de storage usam o ``StorageProvider`` da lib (Azure, AWS,
GCP ou local), então o mesmo código roda em qualquer nuvem e em dev.

O e-mail leva só status, tipo do erro, mensagem fixa do desenvolvedor e o
``correlation_id``: o detalhe fica no storage, com acesso controlado.
"""
from __future__ import annotations

import json
import logging
import os
import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Sequence

from .redact import scrub_text
from .result import Result, ResultStatus


class LogDestination(ABC):
    """Destino de log. ``log`` levanta exceção quando não consegue entregar (o Logger reúne e relança)."""

    @abstractmethod
    def log(self, result: Result) -> None:
        """Entrega o resultado."""

    def close(self) -> None:  # noqa: B027  (padrão vazio de propósito: a maioria dos destinos não tem o que liberar)
        """Libera recursos (padrão: nada a liberar)."""


def _log_path(prefix: str, filename: str, when: datetime) -> str:
    return "/".join([
        prefix.strip("/"),
        f"{when:%Y}",
        f"{when:%m}",
        f"{when:%Y.%m.%d}",
        f"{filename}_{when:%H%M%S}_{uuid.uuid4().hex[:8]}.json",
    ])


class StorageDestination(LogDestination):
    """Grava cada resultado como JSON no lake, pelo ``StorageProvider`` da lib: ``<prefix>/AAAA/MM/AAAA.MM.DD/...``."""

    def __init__(self, storage_provider: Any, client: Any, prefix: str = "logs/app", filename: str = "app_logs"):
        if not prefix or ".." in prefix.split("/"):
            raise ValueError("StorageDestination: prefix inválido.")
        storage_provider.validate_client(client)
        self.storage_provider = storage_provider
        self.client = client
        self.prefix = prefix
        self.filename = filename

    def log(self, result: Result) -> None:
        when = datetime.now(timezone.utc)
        payload = json.dumps(result.to_dict(), ensure_ascii=False, indent=2, default=str).encode("utf-8")
        self.storage_provider.save_data_buffer(payload, _log_path(self.prefix, self.filename, when), self.client)


class BlobStorageDestination(StorageDestination):
    """Azure Blob/ADLS: ``BlobStorageDestination(container_client, "logs/app")``."""

    def __init__(self, container_client: Any, prefix: str = "logs/app", filename: str = "app_logs", container: Optional[str] = None):
        from ...data.base import AzureStorageProvider

        super().__init__(AzureStorageProvider(container=container), container_client, prefix, filename)


class S3StorageDestination(StorageDestination):
    """AWS S3: ``S3StorageDestination(bucket, "logs/app")`` (``boto3.resource('s3').Bucket(nome)``)."""

    def __init__(self, bucket: Any, prefix: str = "logs/app", filename: str = "app_logs", container: Optional[str] = None):
        from ...data.base import AWSStorageProvider

        super().__init__(AWSStorageProvider(container=container), bucket, prefix, filename)


class GCSStorageDestination(StorageDestination):
    """Google Cloud Storage: ``GCSStorageDestination(bucket, "logs/app")``."""

    def __init__(self, bucket: Any, prefix: str = "logs/app", filename: str = "app_logs", container: Optional[str] = None):
        from ...data.base import GoogleStorageProvider

        super().__init__(GoogleStorageProvider(container=container), bucket, prefix, filename)


class EmailDestination(LogDestination):
    """Alerta por e-mail (Microsoft Graph)."""

    def __init__(
        self,
        tenant_id: str,
        client_id: str,
        sender_email: str,
        recipient_email: str,
        secrets: Any,
        client_secret_name: str = "GRAPH_CLIENT_SECRET",  # noqa: S107  (nome do segredo no cofre, não o valor)
        log_only_on: Sequence[ResultStatus] = (ResultStatus.ERROR,),
    ):
        getter = getattr(secrets, "get_secret", None) or getattr(secrets, "get", None)
        if getter is None:
            raise TypeError("EmailDestination: secrets deve ser um SecretProvider (get_secret/get).")
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.sender_email = sender_email
        self.recipient_email = recipient_email
        self._secret = lambda: getter(client_secret_name)
        self.log_only_on = tuple(log_only_on)

    def subject(self, result: Result) -> str:
        kind = result.error_type or result.status.value
        return f"[{result.status.value.upper()}] {kind} · {result.correlation_id}"

    def body(self, result: Result) -> str:
        """Só o necessário para achar o registro completo no storage."""
        lines = [
            f"Status: {result.status.value}",
            f"Tipo do erro: {result.error_type or '-'}",
            f"Mensagem: {scrub_text(result.message or '-')}",
            f"Correlation ID: {result.correlation_id}",
            f"Quando (UTC): {result.timestamp:%Y-%m-%d %H:%M:%S}",
            "",
            "O detalhe está no log do storage, pelo correlation ID.",
        ]
        return "\n".join(lines)

    def log(self, result: Result) -> None:
        if result.status not in self.log_only_on:
            return
        self._send(self.subject(result), self.body(result))

    def _send(self, subject: str, body: str) -> None:
        import requests
        from msal import ConfidentialClientApplication  # type: ignore[import-not-found]  # opcional: só com e-mail

        app = ConfidentialClientApplication(
            self.client_id, authority=f"https://login.microsoftonline.com/{self.tenant_id}", client_credential=self._secret(),
        )
        token = app.acquire_token_for_client(scopes=["https://graph.microsoft.com/.default"]).get("access_token")
        if not token:
            raise RuntimeError("Não consegui o token do Microsoft Graph para enviar o alerta.")
        message: Dict[str, Any] = {
            "message": {
                "subject": subject,
                "body": {"contentType": "Text", "content": body},
                "toRecipients": [{"emailAddress": {"address": self.recipient_email}}],
            },
            "saveToSentItems": "false",
        }
        response = requests.post(
            f"https://graph.microsoft.com/v1.0/users/{self.sender_email}/sendMail",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json=message,
            timeout=30,
        )
        if response.status_code >= 400:
            raise RuntimeError(f"Microsoft Graph devolveu HTTP {response.status_code} ao enviar o alerta.")


class ConsoleDestination(LogDestination):
    """Console (dev): uma linha por resultado, limpa de segredo e dado pessoal."""

    _LEVELS = {
        ResultStatus.SUCCESS: logging.INFO,
        ResultStatus.INFO: logging.INFO,
        ResultStatus.WARNING: logging.WARNING,
        ResultStatus.ERROR: logging.ERROR,
        ResultStatus.DEBUG: logging.DEBUG,
    }

    def __init__(self, log_level: str = "INFO", name: str = "daedalus.logger"):
        self.logger = logging.getLogger(name)
        self.logger.setLevel(getattr(logging, log_level.upper()))

    def log(self, result: Result) -> None:
        record = result.to_dict()
        error = f" ({result.error_type})" if result.error_type else ""
        self.logger.log(self._LEVELS[result.status], "[%s] %s%s", result.correlation_id, record["message"] or "-", error)


class FileDestination(LogDestination):
    """Arquivo local em JSON lines (dev), com rotação simples por tamanho."""

    def __init__(self, file_path: str = "app.log", max_file_size: int = 10 * 1024 * 1024):
        self.file_path = file_path
        self.max_file_size = max_file_size

    def log(self, result: Result) -> None:
        self._rotate_if_needed()
        with open(self.file_path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(result.to_dict(), ensure_ascii=False, default=str) + "\n")

    def _rotate_if_needed(self) -> None:
        if os.path.exists(self.file_path) and os.path.getsize(self.file_path) > self.max_file_size:
            os.replace(self.file_path, f"{self.file_path}.1")


__all__ = [
    "BlobStorageDestination",
    "ConsoleDestination",
    "EmailDestination",
    "FileDestination",
    "GCSStorageDestination",
    "LogDestination",
    "S3StorageDestination",
    "StorageDestination",
]
