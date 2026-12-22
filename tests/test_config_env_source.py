"""Configs da lib no modelo da 1.x: atributo = nome da variável, fonte em EnvSource (SPARK, DOTENV, VAULT)."""
import sys
import types

import pytest

from daedaluspy.generators.render import render
from daedaluspy.generators.service import ServiceGenerator
from daedaluspy.lib_template.config.config import (
    CONFIG_BY_PROVIDER,
    AWSConfig,
    AzureConfig,
    BaseConfig,
    ConfigError,
    DatabaseConfig,
    EnvSource,
    GoogleConfig,
    MaskConfig,
)
from daedaluspy.lib_template.config.secrets import EnvSecretProvider, SecretProvider
from daedaluspy.lib_template.governance.masks import MaskKey
from daedaluspy.lib_template.tools.logger.redact import scrub_text

DB_VARS = {"DB_HOST": "db.local", "DB_PORT": "5432", "DB_NAME": "vendas", "DB_USER": "leitor", "DB_PASSWORD": "senha-ficticia-db-9182"}
AZURE_VARS = {"AZURE_APP_CLIENT_ID": "cliente-ficticio", "AZURE_APP_CLIENT_SECRET": "segredo-ficticio-az-7731", "AZURE_APP_TENANT": "tenant-ficticio"}


class FakeSpark:
    """SparkSession mínima: só o ``sparkContext.environment`` que a config lê."""

    def __init__(self, environment):
        self.sparkContext = types.SimpleNamespace(environment=dict(environment))


def _dotenv(tmp_path, values):
    path = tmp_path / ".env"
    path.write_text("".join(f"{k}={v}\n" for k, v in values.items()), encoding="utf-8")
    return str(path)


@pytest.fixture
def clean_env(monkeypatch):
    """O DOTENV carrega no os.environ (como na 1.x): limpa antes e depois de cada teste."""
    for name in (*DB_VARS, *AZURE_VARS, "DB_DRIVER", "DB_SSLMODE", "DATA_MASK_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DAEDALUS_ENV", "test")
    return monkeypatch


def test_dotenv_carrega_pelo_nome_do_atributo_com_porta_numerica_e_driver_padrao(tmp_path, clean_env):
    config = DatabaseConfig(env_source=EnvSource.DOTENV, env_file_path=_dotenv(tmp_path, DB_VARS))
    assert (config.DB_HOST, config.DB_PORT, config.DB_NAME, config.DB_USER) == ("db.local", 5432, "vendas", "leitor")
    assert config.DB_PASSWORD == DB_VARS["DB_PASSWORD"]
    assert config.DB_DRIVER == "postgresql"
    assert DatabaseConfig.variable_names() == ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD", "DB_DRIVER",
                                               "DB_SSLMODE")


def test_segredo_fica_fora_do_repr_e_some_dos_logs(tmp_path, clean_env):
    config = DatabaseConfig(env_source=EnvSource.DOTENV, env_file_path=_dotenv(tmp_path, DB_VARS))
    assert DB_VARS["DB_PASSWORD"] not in repr(config)
    assert "DB_HOST='db.local'" in repr(config)
    assert DB_VARS["DB_PASSWORD"] not in scrub_text(f"falhou com {DB_VARS['DB_PASSWORD']}")


def test_spark_le_do_spark_context_e_falta_estoura_com_o_nome(clean_env):
    config = AzureConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark(AZURE_VARS))
    assert config.AZURE_APP_TENANT == "tenant-ficticio"
    assert AZURE_VARS["AZURE_APP_CLIENT_SECRET"] not in repr(config)
    with pytest.raises(ConfigError, match="'AZURE_APP_CLIENT_SECRET' não está definida no Spark"):
        AzureConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark({"AZURE_APP_CLIENT_ID": "x", "AZURE_APP_TENANT": "t"}))


def test_vault_le_os_mesmos_nomes_do_cofre():
    vault = EnvSecretProvider(environ={**DB_VARS, "DAEDALUS_ENV": "test"})
    config = DatabaseConfig(env_source=EnvSource.VAULT, secret_provider=vault)
    assert config.DB_PORT == 5432
    with pytest.raises(ConfigError, match="'AWS_ACCESS_KEY_ID' não está definida no cofre"):
        AWSConfig(env_source=EnvSource.VAULT, secret_provider=vault)


def test_vault_sem_cofre_falha_e_diz_o_que_passar():
    """A lib não procura o cofre no ambiente: quem monta passa secret_provider=."""
    with pytest.raises(ConfigError, match="fonte 'VAULT', é necessário fornecer o cofre: secret_provider="):
        DatabaseConfig(env_source=EnvSource.VAULT)
    with pytest.raises(ConfigError, match="secret_provider="):
        MaskConfig(env_source=EnvSource.VAULT)


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"env_source": EnvSource.SPARK}, "é necessário fornecer uma SparkSession"),
        ({}, "é necessário fornecer o caminho do arquivo .env"),
        ({"env_source": "spark"}, "Fonte de ambiente inválida"),
        ({"env_source": EnvSource.DOTENV, "env_file_path": "/nao/existe/.env"}, "Arquivo .env não encontrado"),
    ],
)
def test_fonte_incompleta_falha_como_value_error(kwargs, message):
    with pytest.raises(ValueError, match=message):
        GoogleConfig(**kwargs)


def test_porta_invalida_nao_mostra_o_valor(tmp_path, clean_env):
    path = _dotenv(tmp_path, {**DB_VARS, "DB_PORT": "porta-errada-123"})
    with pytest.raises(ConfigError) as info:
        DatabaseConfig(env_source=EnvSource.DOTENV, env_file_path=path)
    assert "DB_PORT" in str(info.value) and "porta-errada-123" not in str(info.value)


def test_azure_credential_usa_o_service_principal(monkeypatch, clean_env):
    calls = {}

    class FakeCredential:
        def __init__(self, **kwargs):
            calls.update(kwargs)

    identity = types.ModuleType("azure.identity")
    identity.ClientSecretCredential = FakeCredential
    monkeypatch.setitem(sys.modules, "azure.identity", identity)
    config = AzureConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark(AZURE_VARS))
    assert isinstance(config.credential(), FakeCredential)
    assert calls == {"tenant_id": "tenant-ficticio", "client_id": "cliente-ficticio", "client_secret": AZURE_VARS["AZURE_APP_CLIENT_SECRET"]}


def test_mesmas_classes_sao_as_fabricas_do_lake():
    assert CONFIG_BY_PROVIDER["azure"] is AzureConfig
    assert CONFIG_BY_PROVIDER["aws"] is AWSConfig
    assert CONFIG_BY_PROVIDER["google"] is GoogleConfig
    for config in (AzureConfig, AWSConfig, GoogleConfig):
        assert issubclass(config, BaseConfig)
        assert callable(config.from_env) and callable(config.from_spark)


def test_servico_de_banco_monta_o_auth_pelo_database_config(monkeypatch, tmp_path, clean_env):
    psycopg2 = types.ModuleType("psycopg2")
    extensions = types.ModuleType("psycopg2.extensions")
    extensions.connection = object
    psycopg2.extensions = extensions
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)
    monkeypatch.setitem(sys.modules, "psycopg2.extensions", extensions)
    values = ServiceGenerator.template_values(ServiceGenerator("ErpBanco", "database", output_path=tmp_path).names)
    namespace: dict = {"__name__": "db_auth_gerado"}
    exec(compile(render("service/db_auth.py.tmpl", **values), "db_auth.py", "exec"), namespace)
    auth_class = namespace[values["auth_class"]]
    auth = auth_class.from_config(DatabaseConfig(env_source=EnvSource.DOTENV, env_file_path=_dotenv(tmp_path, DB_VARS)))
    assert (auth.host, auth.port, auth.dbname, auth.user) == ("db.local", 5432, "vendas", "leitor")
    assert auth.sslmode == "require"
    assert DB_VARS["DB_PASSWORD"] not in repr(auth)


MASK_VALUE = "chave-ficticia-da-mascara-0042"


class TestMaskConfig:
    """
    A chave da máscara no padrão das configs: o engenheiro escolhe só a fonte
    (SPARK, DOTENV ou VAULT) e não chama a chave pelo nome; o mesmo código vai do dev à produção.
    """

    def test_dotenv_for_dev_and_tests(self, tmp_path, clean_env):
        key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=_dotenv(tmp_path, {"DATA_MASK_KEY": MASK_VALUE})).mask_key()
        assert isinstance(key, MaskKey) and key.value == MASK_VALUE.encode()
        assert key.origin == "DATA_MASK_KEY no .env"

    def test_spark_for_synapse_and_databricks(self):
        config = MaskConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark({"DATA_MASK_KEY": MASK_VALUE}))
        key = config.mask_key()
        assert key.origin == "DATA_MASK_KEY no Spark"
        assert MASK_VALUE not in repr(config) and MASK_VALUE not in repr(key)
        assert MASK_VALUE not in scrub_text(f"falhou com {MASK_VALUE}")  # registrada como segredo

    def test_vault_reads_the_same_name(self):
        vault = EnvSecretProvider(environ={"DATA_MASK_KEY": MASK_VALUE, "DAEDALUS_ENV": "test"})
        key = MaskConfig(env_source=EnvSource.VAULT, secret_provider=vault).mask_key()
        assert key.value == MASK_VALUE.encode() and key.origin == "DATA_MASK_KEY no cofre (variável de ambiente)"

    def test_same_key_from_any_source(self, tmp_path, clean_env):
        """Dev e produção com a mesma chave mascaram igual: o token do .env bate com o do Spark."""
        dev = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=_dotenv(tmp_path, {"DATA_MASK_KEY": MASK_VALUE}))
        prod = MaskConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark({"DATA_MASK_KEY": MASK_VALUE}))
        assert dev.mask_key().key_id() == prod.mask_key().key_id()

    def test_missing_key_stops_with_the_name_and_the_source(self):
        with pytest.raises(ConfigError, match="'DATA_MASK_KEY' não está definida no Spark"):
            MaskConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark({}))

    def test_short_key_fails_closed(self):
        from daedaluspy.lib_template.governance.masks import MaskKeyMissing

        config = MaskConfig(env_source=EnvSource.SPARK, spark_session=FakeSpark({"DATA_MASK_KEY": "curta"}))
        with pytest.raises(MaskKeyMissing, match="curta demais") as info:
            config.mask_key()
        assert "curta\"" not in str(info.value) and "DATA_MASK_KEY no Spark" in str(info.value)

    def test_vault_sdk_error_does_not_leak_its_message(self):
        class CofreQuebrado(SecretProvider):
            source = "keyvault"

            def _fetch(self, name):
                raise PermissionError("https://cofre-interno.vault.azure.net negou o acesso")

        with pytest.raises(ConfigError) as info:
            MaskConfig(env_source=EnvSource.VAULT, secret_provider=CofreQuebrado())
        text = str(info.value)
        assert "PermissionError" in text and "'DATA_MASK_KEY'" in text
        assert "cofre-interno" not in text and info.value.__cause__ is None
