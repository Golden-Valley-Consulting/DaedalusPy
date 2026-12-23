"""
``daedaluspy doctor`` por nuvem: SDK, identidade, cofre e, com ``--connection``, o alcance
do container. Só nomes de variáveis aparecem; valor de segredo nunca (texto e JSON).
"""
from __future__ import annotations

import base64
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy.commands import doctor_cloud
from daedaluspy.commands.doctor_cloud import (
    CLOUDS,
    FAIL,
    OK,
    SKIPPED,
    WARN,
    Check,
    secrets_checks,
    summarize,
)
from daedaluspy.generators.render import stamped
from daedaluspy.lib_template import MANAGED_FILES
from daedaluspy.lib_template.config.config import ConfigError
from daedaluspy.lib_template.data.base import AzureStorageProvider, LocalStorageProvider, StoragePermissionError
from daedaluspy.project.discovery import purge_modules
from tests.cloud_fixtures import AZURITE_KEY, azurite_container

pytest_plugins = ["tests.cloud_fixtures"]

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "vendas"
CANARY = "S3GR3D0-canario-0123456789abcdef"
VARIABLES = (
    "LAKE_LOCAL_ROOT", "DAEDALUS_ENV", "SECRETS_PROVIDER", "AZURE_KEY_VAULT_URL", "AZURE_STORAGE_ACCOUNT_URL",
    "AZURE_STORAGE_CONNECTION_STRING", "AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE", "AWS_ROLE_ARN",
    "AWS_WEB_IDENTITY_TOKEN_FILE", "GOOGLE_CLOUD_PROJECT", "GOOGLE_APPLICATION_CREDENTIALS", "DATABRICKS_RUNTIME_VERSION",
    "DATABRICKS_HOST", "DATABRICKS_CLIENT_ID", "DATABRICKS_CONFIG_PROFILE", "DATABRICKS_SECRET_SCOPE",
    "SNOWFLAKE_ACCOUNT", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER", "ONELAKE_WORKSPACE",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_MASK_KEY", "chave-do-exemplo-com-mais-de-16")


@pytest.fixture
def project(tmp_path):
    """Cópia do exemplo vendas com a base atual da lib."""
    root = tmp_path / "vendas"
    shutil.copytree(EXAMPLE, root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
    for relative in MANAGED_FILES:
        (root / "corp_data" / relative).write_text(stamped(relative), encoding="utf-8")
    yield root
    purge_modules("corp_data")
    purge_modules("vendas_venda_cliente_clear")


def _checks(result):
    return {c["name"]: c for c in json.loads(result["stdout"])["data"]["checks"]}


def test_offline_with_local_lake_is_all_ok(project, cli_runner, monkeypatch, tmp_path):
    pytest.importorskip("azure.storage.blob")  # sem o SDK o doctor falha de propósito; o job de integração tem
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    result = cli_runner(["doctor", "--offline", "--json"], cwd=project)
    assert result["success"], result["stdout"] + result["stderr"]
    checks = _checks(result)
    assert checks["azure: credencial"]["status"] == OK and "LAKE_LOCAL_ROOT" in checks["azure: credencial"]["detail"]
    assert checks["azure: pacote azure-storage-blob"]["status"] in (OK, FAIL)
    assert checks["segredos"]["status"] == OK
    assert checks["conexão"]["status"] == SKIPPED and "--connection" in checks["conexão"]["detail"]
    assert set(checks["azure: entidades"]) == {"name", "status", "detail", "fix"}


def test_connection_opens_each_lake_of_the_pipelines(project, cli_runner, monkeypatch, tmp_path):
    pytest.importorskip("azure.storage.blob")  # sem o SDK o doctor falha de propósito; o job de integração tem
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    result = cli_runner(["doctor", "--connection", "--json"], cwd=project)
    assert result["success"], result["stdout"] + result["stderr"]
    reach = {n: c for n, c in _checks(result).items() if n.startswith("conexão ")}
    assert reach and all(c["status"] == OK for c in reach.values())
    assert any("LocalConfig.from_env(datalake)" in n and "azure:datalake" in n for n in reach)  # LAKE_LOCAL_ROOT: o lake local


def test_without_identity_or_vault_fails_and_says_how_to_fix(project, cli_runner, monkeypatch):
    monkeypatch.setenv("DAEDALUS_ENV", "prod")
    result = cli_runner(["doctor"], cwd=project)
    assert result["returncode"] == 1
    out = result["stdout"] + result["stderr"]
    assert "FALHA azure: credencial: nenhuma identidade nem cofre configurado" in out
    assert "corrigir: defina AZURE_STORAGE_ACCOUNT_URL" in out
    assert "AVISO segredos: SECRETS_PROVIDER ausente" in out


def test_offline_and_connection_are_exclusive(project, cli_runner):
    assert cli_runner(["doctor", "--offline", "--connection"], cwd=project)["returncode"] == 2


def test_secret_values_never_reach_the_output(project, cli_runner, monkeypatch, tmp_path):
    monkeypatch.setenv("DAEDALUS_ENV", "dev")
    monkeypatch.setenv("SECRETS_PROVIDER", "env")
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", f"AccountName=x;AccountKey={CANARY};")
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY", f"-----BEGIN PRIVATE KEY-----{CANARY}-----END PRIVATE KEY-----")
    for flags in (["--offline"], ["--offline", "--json"], ["--connection"], ["--connection", "--json"]):
        result = cli_runner(["doctor", *flags], cwd=project)
        assert CANARY not in result["stdout"] + result["stderr"], flags


def test_failing_factory_and_denied_access_become_items(tmp_path, monkeypatch):
    class Denied(LocalStorageProvider):
        def check_access(self, client):
            raise StoragePermissionError(f"Sem permissão (sig={CANARY})")

    def broken_factory():
        raise ConfigError(f"connection string inválida AccountKey={CANARY}")

    good = LocalStorageProvider(tmp_path, "datalake")
    bad = Denied(tmp_path, "datalake")
    entity = lambda provider: SimpleNamespace(storage_provider=provider)  # noqa: E731
    monkeypatch.setattr(doctor_cloud, "_default_factories", lambda manifest, used, problems: [
        ("AzureConfig.from_env(datalake)", broken_factory, [("Entidade", entity(good))]),
        ("LocalConfig.from_env(datalake)", good.client, [("Negada", entity(bad))]),
    ])
    checks = {c.name: c for c in doctor_cloud.connection_checks(SimpleNamespace(libs=[]), {})}
    opened = checks["conexão AzureConfig.from_env(datalake)"]
    assert opened.status == FAIL and "não abriu" in opened.detail and CANARY not in opened.detail
    denied = [c for n, c in checks.items() if n.startswith("conexão LocalConfig.from_env(datalake) → Negada")]
    assert denied[0].status == FAIL and CANARY not in denied[0].detail and "menor privilégio" in denied[0].fix
    problems, _ = summarize(checks.values())
    assert len(problems) == 2


@pytest.mark.parametrize(
    "cloud, env, status",
    [
        ("azure", {}, FAIL),
        ("azure", {"AZURE_STORAGE_ACCOUNT_URL": "https://x.blob.core.windows.net"}, OK),
        ("azure", {"SECRETS_PROVIDER": "keyvault"}, OK),
        ("azure", {"DAEDALUS_ENV": "dev"}, FAIL),
        ("azure", {"DAEDALUS_ENV": "dev", "AZURE_STORAGE_CONNECTION_STRING": "x"}, OK),
        ("aws", {}, WARN),
        ("aws", {"AWS_ROLE_ARN": "arn", "AWS_WEB_IDENTITY_TOKEN_FILE": "/t"}, OK),
        ("google", {"GOOGLE_CLOUD_PROJECT": "p"}, OK),
        ("databricks", {"DATABRICKS_RUNTIME_VERSION": "16.4"}, OK),
        ("databricks", {"DATABRICKS_HOST": "h"}, FAIL),
        ("snowflake", {"SNOWFLAKE_ACCOUNT": "a", "SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER": "AZURE"}, OK),
        ("onelake", {"ONELAKE_WORKSPACE": "Vendas"}, OK),
    ],
)
def test_identity_check_per_cloud(cloud, env, status, monkeypatch):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    check = doctor_cloud._identity_check(cloud, CLOUDS[cloud])
    assert check.status == status, check
    if status != OK:
        assert check.fix


@pytest.mark.parametrize(
    "env, status, text",
    [
        ({"SECRETS_PROVIDER": "keyvault"}, FAIL, "AZURE_KEY_VAULT_URL"),
        ({"SECRETS_PROVIDER": "keyvault", "AZURE_KEY_VAULT_URL": "https://c.vault.azure.net"}, OK, "keyvault"),
        ({"SECRETS_PROVIDER": "env", "DAEDALUS_ENV": "prod"}, WARN, "fora de dev"),
        ({"SECRETS_PROVIDER": "hashicorp"}, FAIL, "inválido"),
        ({"SECRETS_PROVIDER": "databricks"}, FAIL, "DATABRICKS_SECRET_SCOPE"),
        ({}, WARN, "SECRETS_PROVIDER ausente"),
        ({"LAKE_LOCAL_ROOT": "/tmp/lake"}, OK, "dev"),
    ],
)
def test_secrets_checks(env, status, text, monkeypatch):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    first = secrets_checks()[0]
    assert first.status == status and text in first.detail


def test_missing_sdk_says_which_extra_to_install(monkeypatch):
    monkeypatch.setattr(doctor_cloud, "_installed", lambda dist: None)
    checks = doctor_cloud._package_checks("aws", CLOUDS["aws"], ["corp_data"])
    assert checks == [Check("aws: pacote boto3", FAIL, "não instalado (as entidades usam esta nuvem)", "pip install corp_data[aws]  (ou pip install boto3)")]
    monkeypatch.setenv("SECRETS_PROVIDER", "gcp")
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "p")
    assert [c.status for c in secrets_checks()] == [OK, FAIL]


def test_check_format_shows_the_fix_only_when_needed():
    assert Check("x", OK, "tudo bem", "nada").format() == "  ok    x: tudo bem"
    assert Check("x", FAIL, "quebrou", "conserte").format() == "  FALHA x: quebrou\n         corrigir: conserte"


@pytest.mark.integration
def test_connection_against_azurite_reports_denied_access_without_the_key(project, cli_runner, monkeypatch, azurite):
    container = azurite_container(azurite, "datalake")
    try:
        monkeypatch.setenv("DAEDALUS_ENV", "dev")
        monkeypatch.setenv("SECRETS_PROVIDER", "env")
        monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", azurite)
        result = cli_runner(["doctor", "--connection", "--json"], cwd=project)
        assert result["success"], result["stdout"] + result["stderr"]
        reach = [c for n, c in _checks(result).items() if n.startswith("conexão ")]
        assert reach and all(c["status"] == OK for c in reach)

        wrong_key = base64.b64encode(CANARY.encode() * 2).decode()
        monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", azurite.replace(AZURITE_KEY, wrong_key))
        result = cli_runner(["doctor", "--connection", "--json"], cwd=project)
        assert result["returncode"] == 1
        assert wrong_key not in result["stdout"] + result["stderr"] and AZURITE_KEY not in result["stdout"]
        reach = [c for n, c in _checks(result).items() if n.startswith("conexão ")]
        assert reach and all(c["status"] == FAIL and "Sem permissão" in c["detail"] for c in reach)
        assert AzureStorageProvider(container="datalake").describe()["extra"] == "azure"
    finally:
        container.delete_container()


# ---------------------------------------------------------------------------
# Chave da máscara (DOC-01, DOC-03, E2E-06): com dado pessoal, chave que não carrega é FALHA
# ---------------------------------------------------------------------------
MASK_KEY = "chave-do-exemplo-com-mais-de-16"


@pytest.fixture
def no_network(monkeypatch):
    """Qualquer tentativa de abrir conexão de rede derruba o teste (DOC-02)."""
    import socket

    def refuse(*args, **kwargs):
        raise AssertionError(f"doctor sem --connection tentou usar a rede: {args[:2]}")

    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(socket.socket, "connect", refuse)


def test_personal_entities_come_from_the_columns(project):
    from daedaluspy.commands.doctor_cloud import personal_entities
    from daedaluspy.project.manifest import load_manifest

    found = personal_entities(load_manifest(project))
    assert "Cliente" in found["corp_data"] and "PedidoVenda" not in found["corp_data"]


def test_without_mask_key_and_personal_data_doctor_fails(project, cli_runner, monkeypatch, tmp_path, no_network):
    pytest.importorskip("azure.storage.blob")  # sem o SDK o doctor falha de propósito; o job de integração tem
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.delenv("DATA_MASK_KEY")
    text = cli_runner(["doctor", "--offline"], cwd=project)
    assert text["returncode"] == 1, text["stdout"] + text["stderr"]
    out = text["stdout"] + text["stderr"]
    assert "FALHA máscara: chave de máscara ausente (DATA_MASK_KEY não definida)" in out
    assert "Cliente" in out and "não podem ser lidas nem gravadas" in out
    assert "corrigir: em dev: export DAEDALUS_ENV=dev e DATA_MASK_KEY=" in out

    result = cli_runner(["doctor", "--offline", "--json"], cwd=project)
    assert result["returncode"] == 1
    mask = _checks(result)["máscara"]
    assert mask["status"] == FAIL and "chave de máscara ausente" in mask["detail"] and "DATA_MASK_KEY" in mask["fix"]
    error = json.loads(result["stdout"])["errors"][0]  # a falha também sai em 4 partes
    assert error["where"] == "máscara" and "chave de máscara ausente" in error["message"]
    assert "DATA_MASK_KEY" in error["fix"] and "nada foi alterado" in error["not_done"]


def test_with_mask_key_doctor_passes_and_never_prints_the_key(project, cli_runner, monkeypatch, tmp_path, no_network):
    pytest.importorskip("azure.storage.blob")  # sem o SDK o doctor falha de propósito; o job de integração tem
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DATA_MASK_KEY", MASK_KEY + CANARY)
    for flags in (["--offline"], ["--offline", "--json"], []):
        result = cli_runner(["doctor", *flags], cwd=project)
        assert result["success"], result["stdout"] + result["stderr"]
        assert CANARY not in result["stdout"] + result["stderr"]
    mask = _checks(cli_runner(["doctor", "--json"], cwd=project))["máscara"]
    assert mask["status"] == OK and "chave de máscara disponível" in mask["detail"]


def test_short_mask_key_fails(project, cli_runner, monkeypatch, tmp_path):
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DATA_MASK_KEY", "curta")
    result = cli_runner(["doctor", "--json"], cwd=project)
    assert result["returncode"] == 1
    mask = _checks(result)["máscara"]
    assert mask["status"] == FAIL and "curta demais" in mask["detail"] and "curta" not in result["stdout"].replace("curta demais", "")


def test_doctor_leaves_the_mask_key_of_the_lib_as_it_found(project, cli_runner, monkeypatch, tmp_path):
    pytest.importorskip("azure.storage.blob")  # sem o SDK o doctor falha de propósito; o job de integração tem
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    assert cli_runner(["doctor"], cwd=project)["success"]
    import sys

    mask_key = sys.modules["corp_data.governance.masks"].MaskKey  # sem estado de classe: a chave é do objeto
    assert not any(hasattr(mask_key, name) for name in ("use", "load", "_source", "_cached"))


def test_in_prod_the_mask_key_must_come_from_the_vault(project, cli_runner, monkeypatch, no_network):
    monkeypatch.setenv("DAEDALUS_ENV", "prod")
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_URL", "https://conta.blob.core.windows.net")
    monkeypatch.setenv("DATA_MASK_KEY", MASK_KEY)  # definida, mas variável de ambiente não vale em produção
    result = cli_runner(["doctor", "--json"], cwd=project)
    assert result["returncode"] == 1, result["stdout"]
    mask = _checks(result)["máscara"]
    assert mask["status"] == FAIL and "precisa vir do cofre" in mask["detail"]
    assert "SECRETS_PROVIDER=keyvault" in mask["fix"] and MASK_KEY not in result["stdout"]

    monkeypatch.setenv("SECRETS_PROVIDER", "env")
    assert _checks(cli_runner(["doctor", "--json"], cwd=project))["máscara"]["status"] == FAIL


def test_vault_offline_checks_only_the_configuration(project, cli_runner, monkeypatch, no_network):
    monkeypatch.setenv("DAEDALUS_ENV", "prod")
    monkeypatch.setenv("SECRETS_PROVIDER", "keyvault")
    monkeypatch.delenv("DATA_MASK_KEY")
    result = cli_runner(["doctor", "--offline", "--json"], cwd=project)
    mask = _checks(result)["máscara"]
    assert mask["status"] == FAIL and "sem AZURE_KEY_VAULT_URL" in mask["detail"]

    monkeypatch.setenv("AZURE_KEY_VAULT_URL", "https://cofre.vault.azure.net")
    result = cli_runner(["doctor", "--offline", "--json"], cwd=project)
    mask = _checks(result)["máscara"]
    assert mask["status"] == OK and "não lida sem rede" in mask["detail"] and "--connection" in mask["detail"]


def test_connection_reads_the_mask_key_from_the_vault(project, cli_runner, monkeypatch, tmp_path, aws_env):
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")
    monkeypatch.setenv("DAEDALUS_ENV", "prod")
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("SECRETS_PROVIDER", "aws")
    monkeypatch.delenv("DATA_MASK_KEY")
    with moto.mock_aws():
        missing = cli_runner(["doctor", "--connection", "--json"], cwd=project)
        assert missing["returncode"] == 1
        mask = _checks(missing)["máscara"]
        assert mask["status"] == FAIL and "não carregou" in mask["detail"] and "SECRETS_PROVIDER" in mask["fix"]

        boto3.client("secretsmanager", region_name="us-east-1").create_secret(Name="DATA_MASK_KEY", SecretString=MASK_KEY + CANARY)
        found = cli_runner(["doctor", "--connection", "--json"], cwd=project)
        assert found["success"], found["stdout"] + found["stderr"]
        mask = _checks(found)["máscara"]
        assert mask["status"] == OK and "DATA_MASK_KEY no cofre (AWS Secrets Manager" in mask["detail"]
        assert CANARY not in found["stdout"] + found["stderr"]


def test_without_personal_data_a_missing_key_is_only_a_warning(temp_workspace, cli_runner, monkeypatch, tmp_path):
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.delenv("DATA_MASK_KEY")
    assert cli_runner(["create-lib", "semdado"], cwd=temp_workspace)["success"]
    try:
        result = cli_runner(["doctor", "--json"], cwd=temp_workspace)
        assert result["success"], result["stdout"] + result["stderr"]
        mask = _checks(result)["máscara"]
        assert mask["status"] == WARN and "nenhuma entidade com dado pessoal" in mask["detail"]
    finally:
        purge_modules("semdado")
