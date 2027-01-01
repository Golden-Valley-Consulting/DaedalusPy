"""
AUD-02 e AUD-17: a limpeza de mensagens (``tools/logger/redact.py``).

Pega o token HMAC da máscara (inteiro ou cortado), hex longo, JWT, connection string,
segredo carregado pela lib (pelo valor), valor de variável de ambiente com nome de
segredo e valor com cara de chave logo depois de uma palavra de segredo. E não estraga
mensagem que só cita o nome de uma exceção ou de uma variável ("MaskKeyMissing: Chave
de máscara ausente", "SECRETS_PROVIDER=keyvault").
"""
from __future__ import annotations

import hashlib

import pytest

from daedaluspy.lib_template.governance import Category
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.tools.logger import redact as R
from tests.cli_fixtures import _seed_lake
from tests.governance_helpers import cpf

pytestmark = pytest.mark.usefixtures("cli_env")

KEY = b"chave-de-teste-com-mais-de-16"
CPF = cpf("731846290")


def test_mask_token_whole_or_cut_and_long_hex_are_scrubbed():
    token = M.hmac_token(CPF, KEY, Category.IDENTIFIER)
    sha = hashlib.sha256(CPF.encode()).hexdigest()
    text = R.scrub_text(f"ValueError: Unable to parse string '{token}' at position 0; antigo {sha}; corte {token[:30]}...")
    assert token[3:] not in text and sha not in text and token[3:27] not in text
    assert text.startswith("ValueError: Unable to parse string '***' at position 0")


def test_key_id_and_short_hex_survive():
    text = "tokens que não conferem com a chave atual k1:0123456789abcdef; etag 9f8e7d6c"
    assert R.scrub_text(text) == text


@pytest.mark.parametrize("message", [
    "MaskKeyMissing: Chave de máscara ausente (variável de ambiente DATA_MASK_KEY)",
    "defina SECRETS_PROVIDER=keyvault e DATABRICKS_SECRET_SCOPE=dados",
    "SecretMissing: Segredo 'AZURE_STORAGE_CONNECTION_STRING' não existe em variável de ambiente.",
    "chave de máscara curta demais (5 caracteres; mínimo 16)",
    "gravado em clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet",
])
def test_exception_names_and_variable_names_are_not_mangled(message):
    assert R.scrub_text(message) == message


@pytest.mark.parametrize("message, leaked", [
    ("falhou o segredo c2VncmVkby1jYW5hcmlvLTczMTg0Ng==", "c2VncmVkby1jYW5hcmlvLTczMTg0Ng=="),
    ("token do parceiro eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJhLWNhbmFyaW8", "eyJzdWIiOiJ4In0"),
    ("api key AKfycbx1234567890abcdefghijklmnop expirou", "AKfycbx1234567890abcdefghijklmnop"),
    ("Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=root;SharedAccessKey=AbCd0123456789xyZ=",
     "AbCd0123456789xyZ="),
    ("Server=tcp:x;Database=db;User ID=adm;Password=Senh@F0rte!;", "Senh@F0rte!"),
    ("conexão postgresql://etl:SenhaCanario7318x@db.interno/vendas recusada", "SenhaCanario7318x"),
    ("aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "wJalrXUtnFEMI"),
])
def test_secrets_outside_key_value_format(message, leaked):
    assert leaked not in R.scrub_text(message)


def test_loaded_secret_is_scrubbed_by_value_in_any_format(monkeypatch):
    from daedaluspy.lib_template.config.secrets import EnvSecretProvider

    value = "valor-do-cofre-sem-padrao-nenhum"
    EnvSecretProvider(environ={"QUALQUER_COISA": value, "DAEDALUS_ENV": "dev"}).get_secret("QUALQUER_COISA")
    assert value not in R.scrub_text(f"não conectou: {value.upper()} / {value}")
    assert R.scrub_text(f"bruto {value}") == "bruto ***"


def test_environment_secret_value_is_scrubbed(monkeypatch):
    monkeypatch.setenv("SEGREDO_AUDITOR", "solto-sem-chave-igual-valor")
    monkeypatch.setenv("NOME_DO_SISTEMA", "valor-comum-que-nao-e-segredo")
    text = R.scrub_text("RuntimeError: falhou solto-sem-chave-igual-valor em valor-comum-que-nao-e-segredo")
    assert "solto-sem-chave-igual-valor" not in text and "valor-comum-que-nao-e-segredo" in text


def test_mask_key_is_registered_when_built():
    M.MaskKey("uma-chave-que-vai-para-o-registro", origin="teste")  # montada (MaskConfig ou à mão): some pelo registro
    assert "uma-chave-que-vai-para-o-registro" not in R.scrub_text("x uma-chave-que-vai-para-o-registro y")


def test_run_id_that_looks_like_a_phone_or_card_survives():
    """1 em cada 60 UUIDs tem dígitos com forma de telefone ou cartão: cortado, o log não casa com a execução."""
    run_id = "09823553-9385-4123-8123-992e5e179550"
    assert R.scrub_text(run_id) != run_id  # em texto livre continua sendo limpo
    assert R.scrub({"invocation_id": run_id, "files": [{"correlation_id": run_id}]}) == {
        "invocation_id": run_id, "files": [{"correlation_id": run_id}]}


def test_run_id_field_does_not_open_a_way_out():
    """Só a forma exata de UUID passa, e só nesses dois campos."""
    run_id = "09823553-9385-4123-8123-992e5e179550"
    for value in (CPF, "(11) 98765-4321", "ana@example.com", f"{run_id} {CPF}", f"{run_id}\n"):
        assert R.scrub({"invocation_id": value})["invocation_id"] != value
    assert R.scrub({"outro_id": run_id})["outro_id"] != run_id


def test_dict_keys_with_secret_words_but_not_secrets():
    cleaned = R.scrub({"password": "x", "mask_key_id": "k1:abc", "secrets_provider": "keyvault", "api_key": "y"})
    assert cleaned == {"password": "***", "mask_key_id": "k1:abc", "secrets_provider": "keyvault", "api_key": "***"}


def test_show_without_key_keeps_the_message_readable(shop_model, cli_runner, monkeypatch):
    """AUD-17: o scrub virava 'MaskKeyMissing=*** de máscara ausente'."""
    _seed_lake(shop_model)
    monkeypatch.delenv("DATA_MASK_KEY")
    result = cli_runner(["show", "Cliente", "--date", "2026-12-18"])
    assert result["returncode"] == 1 and result["stdout"] == ""
    assert "MaskKeyMissing: Leitura de Cliente (colunas HMAC) sem chave de máscara" in result["stderr"]
    assert "MaskKeyMissing=***" not in result["stderr"]


@pytest.mark.parametrize("message", [
    "XMLSyntaxError: unclosed token: line 1, column 37",
    "ParseError: unclosed token: line 12, column 3 (nfe_002.xml)",
    "ExpatError: not well-formed (invalid token): line 1, column 5",
    "erro no token: linha 4, coluna 9",
    "invalid token: position 17",
    "unexpected token: offset 42",
])
def test_parser_position_after_token_word_survives(message):
    """AUD-34: "token: line 1" virava "token=*** 1" e apagava a posição do erro de XML."""
    assert R.scrub_text(message) == message


@pytest.mark.parametrize("message, leaked", [
    ("token: s3cr3tT0kenCanario99 recusado", "s3cr3tT0kenCanario99"),
    ("token=line1x9QzCanarioSegredo", "line1x9QzCanarioSegredo"),
    ("token: lineNoSpaceSecret42", "lineNoSpaceSecret42"),
    ("password: line", "line"),
    ("senha: column9", "column9"),
    ("api_key=position-77Canario", "position-77Canario"),
    ("token: line 1 e token: abcdEFGH1234segredo", "abcdEFGH1234segredo"),
])
def test_secret_after_token_word_is_still_scrubbed(message, leaked):
    """AUD-34, o outro lado: o ajuste só deixa passar a posição do parser, nunca um valor."""
    assert leaked not in R.scrub_text(message)
