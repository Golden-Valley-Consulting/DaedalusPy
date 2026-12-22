"""SEC-06: o logger da lib não grava traceback nem ``str(e)`` e limpa segredo e dado pessoal."""
import json
from pathlib import Path

import pytest

from daedaluspy.lib_template.data.base import LocalStorageProvider
from daedaluspy.lib_template.tools.logger import (
    ConsoleDestination,
    EmailDestination,
    FileDestination,
    LogDeliveryError,
    LogDestination,
    Logger,
    Result,
    ResultStatus,
    StorageDestination,
    log,
    scrub,
    scrub_text,
)
from tests.governance_helpers import cpf

SECRET = "DefaultEndpointsProtocol=https;AccountName=conta;AccountKey=c2VncmVkby1kby1jYW5hcmlv;EndpointSuffix=core"
CPF = cpf("529982247", formatted=True)
EMAIL = "fulana.canario@" + "empresa-real.com.br"


class Memory(LogDestination):
    def __init__(self):
        self.records = []

    def log(self, result):
        self.records.append(result.to_dict())


class Broken(LogDestination):
    def log(self, result):
        raise ConnectionError("https://usuario:senha@host.interno/destino caiu")


class Vault:
    def get_secret(self, name):
        return "segredo-do-app"


def test_scrub_removes_secrets_and_personal_data():
    text = scrub_text(f"falhou {SECRET} cliente {CPF} {EMAIL} tel (11) 98765-4321 token Bearer abc.def.ghi")
    for leaked in ("c2VncmVkby1kby1jYW5hcmlv", CPF, EMAIL, "98765-4321", "abc.def.ghi"):
        assert leaked not in text
    cleaned = scrub({"password": "x", "nested": {"api_key": "y", "ok": CPF}, "lista": [EMAIL]})
    assert cleaned == {"password": "***", "nested": {"api_key": "***", "ok": "***"}, "lista": ["***"]}


def test_error_keeps_only_type_and_correlation_id():
    memory = Memory()

    @log(Logger([memory]), "ok", "Falha ao processar vendas")
    def processa():
        raise ValueError(f"conexão {SECRET} falhou para {CPF}")

    with pytest.raises(ValueError):
        processa()
    record = memory.records[0]
    dumped = json.dumps(record, ensure_ascii=False)
    assert record["status"] == "error" and record["context"]["error_type"] == "ValueError"
    assert record["message"] == "Falha ao processar vendas" and record["correlation_id"]
    assert "Traceback" not in dumped and "AccountKey" not in dumped and CPF not in dumped


def test_success_logs_result_type_only():
    memory = Memory()

    @log(Logger([memory]), "Vendas processadas", "falhou")
    def processa():
        return {"cpf": CPF}

    processa()
    assert memory.records[0]["data"] == {"result_type": "dict"}


def test_email_body_has_only_type_message_and_correlation():
    email = EmailDestination("tenant", "client", "alertas@example.com", "dados@example.com", Vault())
    result = Result.from_exception(RuntimeError(f"{SECRET} {CPF}"), f"Falha no pipeline do cliente {EMAIL}")
    body = email.body(result)
    assert "RuntimeError" in body and result.correlation_id in body
    assert "AccountKey" not in body and CPF not in body and EMAIL not in body
    with pytest.raises(TypeError):
        EmailDestination("t", "c", "a@example.com", "b@example.com", secrets="literal")


def test_delivery_failure_is_loud_and_tries_every_destination():
    memory = Memory()
    with pytest.raises(LogDeliveryError) as error:
        Logger([Broken(), memory]).log(Result.info(message="x"))
    assert memory.records  # o segundo destino recebeu mesmo com o primeiro quebrado
    assert "senha" not in str(error.value) and "ConnectionError" in str(error.value)


def test_storage_and_file_destinations_write_clean_records(tmp_path):
    provider = LocalStorageProvider(tmp_path, container="logs")
    client = provider.client()
    Logger([StorageDestination(provider, client, "logs/vendas", "app")]).log(
        Result.error({"conn": SECRET}, message=f"falhou {CPF}"))
    paths = client.list_paths("logs/vendas")
    assert paths
    content = client.read_bytes(paths[0]).decode("utf-8")
    assert "c2VncmVkby1kby1jYW5hcmlv" not in content and CPF not in content
    file = tmp_path / "app.log"
    Logger([FileDestination(str(file))]).log(Result.warning(message=f"aviso {EMAIL}"))
    assert EMAIL not in Path(file).read_text(encoding="utf-8")


def test_console_destination_and_result_validation(caplog):
    with caplog.at_level("INFO"):
        Logger([ConsoleDestination()]).log(Result.success(message=f"ok {CPF}"))
    assert CPF not in caplog.text
    with pytest.raises(TypeError):
        Result(status="error")
    assert Result.debug().status is ResultStatus.DEBUG
    with pytest.raises(ValueError):
        Logger([])
