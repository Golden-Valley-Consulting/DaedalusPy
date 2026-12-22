"""
E2E-26 / UX-25: teste canário de vazamento.

Um CPF, um e-mail, um nome, a chave da máscara e um segredo de conexão "canários" são
plantados no exemplo (raw e ambiente). Depois de rodar os comandos do fluxo inteiro,
nenhum deles pode aparecer em stdout/stderr, em ``.daedaluspy/``, no export, no ROPA,
nos logs nem nos arquivos clear/model do lake. O token HMAC do CPF canário também não.
"""
import hashlib
import hmac
import io
import sys
from datetime import datetime
from pathlib import Path

import pytest

from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import copy_example, cpf
from tests.test_example_vendas import MASK_KEY, PIPELINE, lib, seed

CANARY_CPF = cpf("731846290")
CANARY_CPF_FMT = cpf("731846290", formatted=True)
CANARY_EMAIL = "canario.titular.7318@example.com"
CANARY_NAME = "Canarina Titularia"
CANARY_KEY = "chave-canario-9f8e7d6c5b4a-nunca-sai"
CANARY_SECRET = "c2VncmVkby1jYW5hcmlvLTczMTg0Ng=="
# segredos fora do formato chave=valor (AUD-02): valor solto de variável, JWT e senha em URL
CANARY_LOOSE = "Zm9yYS1kby1mb3JtYXRvLTczMTg0Ng9x"
CANARY_JWT = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJjYW5hcmlvNzMxOCJ9.c2lnbmF0dXJhLWNhbmFyaW8tNzMxOA"
CANARY_URL_PASSWORD = "SenhaCanario7318x"


@pytest.fixture
def project(tmp_path, monkeypatch):
    root = copy_example(tmp_path, monkeypatch, MASK_KEY)
    yield root
    purge_modules("corp_data")
    purge_modules(PIPELINE)


@pytest.fixture
def canary(project, monkeypatch):
    monkeypatch.setenv("DATA_MASK_KEY", CANARY_KEY)
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING",
                       f"DefaultEndpointsProtocol=https;AccountName=conta;AccountKey={CANARY_SECRET};EndpointSuffix=x")
    seed(project)
    with lib(project) as (lake, _, Cliente, _vc):
        clientes = Cliente.fake(rows=3, seed=11)
        clientes["id_cliente"] = [1, 2, 3]
        clientes["cpf"] = [CANARY_CPF, cpf("100200300"), cpf("400500600")]
        clientes["nome"] = [CANARY_NAME, "Bruno Lima", "Carla Dias"]
        clientes["email"] = [CANARY_EMAIL, "bruno@example.com", "carla@example.com"]
        clientes["uf"] = ["SP", "BA", "RS"]
        Cliente(datetime(2026, 12, 18)).write_data_by_date(clientes, lake.client, lake.mask_key)
    raw = Path(str(lake.client.root)) / "datalake" / "raw" / "meuerp" / "cliente" / "2026" / "12" / "2026.12.18" / "cliente.csv"
    assert CANARY_CPF in raw.read_text(encoding="utf-8")  # o raw guarda o dado aberto (acesso pelo RBAC do storage)
    return project


def _digest(value: str) -> str:
    """O miolo de 64 hex do token h1 (e o token inteiro do formato anterior)."""
    return hmac.new(CANARY_KEY.encode(), value.encode(), hashlib.sha256).hexdigest()


def _needles():
    return {
        "cpf": CANARY_CPF, "cpf formatado": CANARY_CPF_FMT, "e-mail": CANARY_EMAIL, "nome": CANARY_NAME,
        "chave": CANARY_KEY, "segredo": CANARY_SECRET, "segredo solto": CANARY_LOOSE, "JWT": CANARY_JWT,
        "senha em URL": CANARY_URL_PASSWORD,
        "token do CPF": _digest(CANARY_CPF), "token do nome": _digest(CANARY_NAME),
        "início do token do nome": "h1:" + _digest(CANARY_NAME)[:20],  # repr do pandas corta o texto
    }


def _scan_text(where: str, text: str, leaks: list) -> None:
    for label, needle in _needles().items():
        if needle in text:
            leaks.append(f"{label} em {where}")


def _scan_files(folder: Path, leaks: list, skip_token: bool = False) -> int:
    count = 0
    for path in sorted(folder.rglob("*")):
        if not path.is_file():
            continue
        count += 1
        data = path.read_bytes()
        for label, needle in _needles().items():
            if skip_token and label == "token do CPF":
                continue
            if needle.encode("utf-8") in data:
                leaks.append(f"{label} em {path}")
    return count


def test_no_leak_anywhere(canary, cli_runner, monkeypatch, tmp_path):
    outputs = []

    def run(argv, stdin=None):
        if stdin is not None:
            monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
        result = cli_runner(argv, cwd=canary)
        outputs.append((" ".join(argv), result))
        return result

    assert run(["check"])["returncode"] == 0
    assert run(["check", "--json"])["returncode"] == 0
    assert run(["run", PIPELINE, "--date", "2026-12-18"])["returncode"] == 0
    assert run(["run", PIPELINE, "--date", "2026-12-18", "--until", "AdicionaCliente"])["returncode"] == 0
    assert run(["privacy", "ropa"])["returncode"] == 0
    assert run(["privacy", "ropa", "--json"])["returncode"] == 0
    found = run(["privacy", "subject", "--json"], stdin=CANARY_CPF_FMT)
    assert found["returncode"] == 0 and '"result": "found"' in found["stdout"]
    # o titular do exemplo é por CPF: e-mail sai com 2 sem pesquisar (AUD-22), e o erro também não ecoa
    assert run(["privacy", "subject"], stdin=CANARY_EMAIL + "\n")["returncode"] == 2
    assert run(["privacy", "subject", CANARY_CPF])["returncode"] == 2
    assert run(["privacy", "subject", "--no-data", "--json"])["returncode"] == 0
    assert run(["audit", "lake", "--date", "2026-12-18"])["returncode"] == 0
    assert run(["audit", "lake", "--date", "2026-12-18", "--json"])["returncode"] == 0
    assert run(["retention", "--date", "2032-06-01"])["returncode"] == 0
    assert run(["governance", "export", "--to", str(tmp_path / "gov"), "--date", "2026-12-20"])["returncode"] == 0
    assert run(["retention", "--date", "2032-06-01", "--apply", "--json"])["returncode"] == 0
    assert run(["governance", "export", "--to", str(tmp_path / "gov"), "--date", "2026-12-21", "--json"])["returncode"] == 0

    # log da lib com erro que carrega o canário na mensagem da exceção (SEC-06)
    with lib(canary):
        from corp_data.tools.logger import FileDestination, Logger, log

        logger = Logger([FileDestination(str(tmp_path / "logs" / "app.log"))])

        @log(logger, "ok", "Falha ao carregar clientes")
        def carrega():
            raise ConnectionError(f"AccountKey={CANARY_SECRET} cliente {CANARY_CPF_FMT} {CANARY_EMAIL}")

        (tmp_path / "logs").mkdir()
        with pytest.raises(ConnectionError):
            carrega()
    purge_modules("corp_data")

    leaks: list = []
    for argv, result in outputs:
        _scan_text(f"saída de '{argv}'", result["stdout"] + result["stderr"], leaks)
    scanned = _scan_files(canary / ".daedaluspy", leaks)
    scanned += _scan_files(tmp_path / "run_results", leaks)
    scanned += _scan_files(tmp_path / "gov", leaks)
    scanned += _scan_files(tmp_path / "logs", leaks)
    lake = tmp_path / "lake" / "datalake"
    for tier in ("clear", "model"):
        if (lake / tier).exists():
            scanned += _scan_files(lake / tier, leaks)
    assert scanned >= 20
    assert not leaks, "\n".join(leaks)


def test_step_failure_message_does_not_leak(canary, cli_runner, monkeypatch, tmp_path):
    """
    Costura 4: um step que falha com dado pessoal e segredo na mensagem da exceção.

    A mensagem passa por ``scrub_text`` antes de ir para a saída do CLI, o ``run_results.json``
    (do CLI e do pipeline), o ledger ``_control`` e o ``--verbose`` (traceback).
    """
    steps = canary / "sparkJobsFiles" / PIPELINE / "steps.py"
    source = steps.read_text(encoding="utf-8")
    poisoned = source.replace(
        "        venda = data.target\n        return venda.assign(**{V.VALOR_LIQUIDO:",
        "        raise ConnectionError(\n"
        f"            'AccountKey={CANARY_SECRET}; cliente {CANARY_CPF_FMT} ({CANARY_CPF}) <{CANARY_EMAIL}>'\n"
        "        )\n"
        "        venda = data.target\n        return venda.assign(**{V.VALOR_LIQUIDO:",
        1,
    )
    assert poisoned != source
    steps.write_text(poisoned, encoding="utf-8")
    purge_modules(PIPELINE)

    outputs = []
    for argv, expected in (
        (["run", PIPELINE, "--date", "2026-12-18"], 1),
        (["run", PIPELINE, "--date", "2026-12-18", "--json"], 1),
        (["run", PIPELINE, "--date", "2026-12-18", "--verbose"], 1),
        (["run", PIPELINE, "--date", "2026-12-18", "--until", "CalculaValorLiquido"], 1),
        # o build roda o check antes: o CPF literal no código é PRIV-09 (exit 3), sem repetir o CPF
        (["build", "--select", PIPELINE, "--date", "2026-12-18"], 3),
    ):
        result = cli_runner(argv, cwd=canary)
        purge_modules(PIPELINE)
        outputs.append((" ".join(argv), result))
        assert result["returncode"] == expected, (argv, result["stdout"], result["stderr"])
    first = outputs[0][1]
    assert "CalculaValorLiquido" in first["stdout"] + first["stderr"]  # o erro continua dizendo onde foi
    assert "ConnectionError" in first["stdout"] + first["stderr"]

    leaks: list = []
    for argv, result in outputs:
        _scan_text(f"saída de '{argv}'", result["stdout"] + result["stderr"], leaks)
    scanned = _scan_files(canary / ".daedaluspy", leaks)
    scanned += _scan_files(tmp_path / "run_results", leaks)
    control = tmp_path / "lake" / "datalake" / "_control"
    if control.exists():
        scanned += _scan_files(control, leaks)
    assert scanned >= 1
    assert not leaks, "\n".join(leaks)


@pytest.mark.parametrize("poison", ["token", "segredos"])
def test_step_error_with_token_and_loose_secrets_does_not_leak(canary, cli_runner, monkeypatch, tmp_path, poison):
    """
    AUD-02: o step realista que faz ``pd.to_numeric`` no nome mascarado põe o token HMAC do
    titular na mensagem; outro levanta com segredo fora do formato ``chave=valor`` (valor de
    variável de ambiente, JWT e senha em URL). Nada disso pode sair no CLI, no
    ``run_results.json`` (global e do pipeline) nem no controle do lake.
    """
    monkeypatch.setenv("SEGREDO_CANARIO", CANARY_LOOSE)
    monkeypatch.setenv("JWT_DO_PARCEIRO", CANARY_JWT)
    steps = canary / "sparkJobsFiles" / PIPELINE / "steps.py"
    source = steps.read_text(encoding="utf-8")
    if poison == "token":
        raising = "        pd.to_numeric(data.target[V.NOME_CLIENTE])  # ValueError com o token na mensagem\n"
    else:
        raising = (
            "        import os\n"
            "        raise RuntimeError('falhou o segredo ' + os.environ['SEGREDO_CANARIO'] + ' com o token '\n"
            "                           + os.environ['JWT_DO_PARCEIRO'] + ' em postgresql://etl:"
            + CANARY_URL_PASSWORD + "@db.interno/vendas')\n"
        )
    poisoned = source.replace(
        "        venda = data.target\n        return venda.assign(**{V.VALOR_LIQUIDO:",
        raising + "        venda = data.target\n        return venda.assign(**{V.VALOR_LIQUIDO:",
        1,
    )
    assert poisoned != source
    steps.write_text(poisoned, encoding="utf-8")
    purge_modules(PIPELINE)

    outputs = []
    for argv in (
        ["run", PIPELINE, "--date", "2026-12-18"],
        ["run", PIPELINE, "--date", "2026-12-18", "--json"],
        ["run", PIPELINE, "--date", "2026-12-18", "--verbose"],
    ):
        result = cli_runner(argv, cwd=canary)
        purge_modules(PIPELINE)
        outputs.append((" ".join(argv), result))
        assert result["returncode"] == 1, (argv, result["stdout"], result["stderr"])
    first = outputs[0][1]["stdout"] + outputs[0][1]["stderr"]
    assert "CalculaValorLiquido" in first and ("ValueError" if poison == "token" else "RuntimeError") in first

    leaks: list = []
    for argv, result in outputs:
        _scan_text(f"saída de '{argv}'", result["stdout"] + result["stderr"], leaks)
    scanned = _scan_files(tmp_path / "run_results", leaks)
    scanned += _scan_files(canary / ".daedaluspy", leaks)
    control = tmp_path / "lake" / "datalake" / "_control"
    if control.exists():
        scanned += _scan_files(control, leaks)
    assert scanned >= 2
    assert not leaks, "\n".join(leaks)

