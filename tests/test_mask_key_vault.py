"""
AUD-03 / SEC-07: a chave da máscara vem do cofre por padrão.

Desde a 2.1 a lib não lê ambiente: a chave chega por parâmetro (``mask_key=``), montada por
quem chama com ``MaskConfig(env_source=EnvSource.SPARK|DOTENV|VAULT).mask_key()``. Quem lê o
ambiente é o CLI (``daedaluspy run``): com ``SECRETS_PROVIDER``, a chave vem do cofre pelo
mesmo ``MaskConfig`` (VAULT); a variável ``DATA_MASK_KEY`` só vale em dev e CI; em produção sem
cofre, o config recebe ``None`` e a coluna pessoal falha fechado com ``MaskKeyMissing`` em quatro
partes, mesmo com ``DATA_MASK_KEY`` no ambiente.
"""
from __future__ import annotations

from typing import Dict, List, Optional

import pandas as pd
import pytest

from daedaluspy.lib_template.config.config import ConfigError, EnvSource, MaskConfig
from daedaluspy.lib_template.config.secrets import SecretAccessError, SecretProvider
from daedaluspy.lib_template.governance import (
    MaskKey,
    MaskKeyMissing,
)
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.governance.masks import apply_masks
from daedaluspy.project.runtime import Runtime
from tests.lib_fixtures import Cliente

KEY = "chave-do-cofre-com-mais-de-16"
ENV_KEY = "chave-do-ambiente-com-mais-16"
LIB = "daedaluspy.lib_template"  # a lib do template faz o papel da lib do usuário


class _Vault(SecretProvider):
    """Cofre falso: um ``SecretProvider`` de verdade, com os segredos num dicionário."""

    source = "Cofre de teste"

    def __init__(self, secrets: Dict[str, str], error: Optional[Exception] = None):
        self.secrets = dict(secrets)
        self.error = error
        self.calls: List[str] = []

    def _fetch(self, name: str) -> Optional[str]:
        self.calls.append(name)
        if self.error is not None:
            raise self.error
        return self.secrets.get(name)


def _four_parts(text: str) -> None:
    assert "Onde:" in text and "Como corrigir:" in text and "Nada foi lido" in text


def _frame() -> pd.DataFrame:
    return pd.DataFrame({"cpf": ["52998224725"]})


def _runtime(environ: Dict[str, str], vault: Optional[SecretProvider] = None, monkeypatch=None) -> Runtime:
    if vault is not None:
        from daedaluspy.lib_template.config import secrets

        monkeypatch.setattr(secrets, "secret_provider_from_env", lambda environ: vault)
    return Runtime(lambda lib: None, environ=environ)


class TestLib:
    def test_lib_never_reads_the_environment(self, monkeypatch):
        monkeypatch.setenv(M.MASK_KEY_ENV, ENV_KEY)  # no ambiente, mas a lib só usa o que recebe
        with pytest.raises(MaskKeyMissing) as caught:
            apply_masks(_frame(), Cliente, None)
        message = str(caught.value)
        _four_parts(message)
        assert "MaskConfig(env_source=EnvSource" in message and ENV_KEY not in message

    def test_vault_key_is_read_once(self):
        vault = _Vault({M.MASK_KEY_ENV: KEY})
        key = MaskConfig(env_source=EnvSource.VAULT, secret_provider=vault).mask_key()
        first = apply_masks(_frame(), Cliente, key)
        second = apply_masks(_frame(), Cliente, key)
        assert vault.calls == [M.MASK_KEY_ENV]  # a chave é lida ao montar; o cofre não é chamado a cada leitura
        assert first["cpf"][0] == second["cpf"][0] and M.is_token(first["cpf"][0], KEY.encode())
        assert "cofre" in key.origin and KEY not in key.origin and KEY not in repr(key)

    def test_vault_failure_fails_closed_without_the_sdk_message(self):
        error = SecretAccessError("negado em https://cofre-teste.vault.azure.net/secrets/data-mask-key")
        with pytest.raises(ConfigError) as caught:
            MaskConfig(env_source=EnvSource.VAULT, secret_provider=_Vault({}, error))
        assert "vault.azure.net" not in str(caught.value) and "DATA_MASK_KEY" in str(caught.value)
        with pytest.raises(MaskKeyMissing) as direct:  # o mesmo pela MaskKey.from_secrets
            MaskKey.from_secrets(_Vault({}, error), M.MASK_KEY_ENV)
        _four_parts(str(direct.value))
        assert "vault.azure.net" not in str(direct.value) and "SecretAccessError" in str(direct.value)

    def test_short_key_from_vault_has_four_parts(self):
        with pytest.raises(MaskKeyMissing, match="curta demais") as caught:
            MaskConfig(env_source=EnvSource.VAULT, secret_provider=_Vault({M.MASK_KEY_ENV: "curta"})).mask_key()
        _four_parts(str(caught.value))
        assert "curta" not in str(caught.value).replace("curta demais", "")


class TestCli:
    """O ``daedaluspy run`` é quem lê o ambiente e monta a chave para o config."""

    def test_env_key_is_ignored_in_prod_and_fails_closed(self):
        runtime = _runtime({"DAEDALUS_ENV": "prod", M.MASK_KEY_ENV: ENV_KEY})
        assert runtime.mask_key(LIB) is None  # o config recebe None ...
        with pytest.raises(MaskKeyMissing) as caught:  # ... e a coluna pessoal falha fechado
            apply_masks(_frame(), Cliente, runtime.mask_key(LIB))
        _four_parts(str(caught.value))
        assert ENV_KEY not in str(caught.value)

    def test_undeclared_environment_is_production(self):
        assert _runtime({M.MASK_KEY_ENV: ENV_KEY}).mask_key(LIB) is None

    def test_default_origin_is_the_vault(self, monkeypatch):
        vault = _Vault({M.MASK_KEY_ENV: KEY})
        environ = {"DAEDALUS_ENV": "prod", "SECRETS_PROVIDER": "keyvault",
                   "AZURE_KEY_VAULT_URL": "https://cofre-teste.vault.azure.net",
                   M.MASK_KEY_ENV: ENV_KEY}  # presente, mas a origem é o cofre
        key = _runtime(environ, vault, monkeypatch).mask_key(LIB)
        assert key.value == KEY.encode() and vault.calls == [M.MASK_KEY_ENV]
        assert "cofre" in key.origin and KEY not in key.origin

    def test_vault_failure_stops_the_run(self, monkeypatch):
        error = SecretAccessError("negado em https://cofre-teste.vault.azure.net/secrets/data-mask-key")
        runtime = _runtime({"DAEDALUS_ENV": "prod", "SECRETS_PROVIDER": "keyvault"}, _Vault({}, error), monkeypatch)
        with pytest.raises(ConfigError) as caught:
            runtime.mask_key(LIB)
        assert "vault.azure.net" not in str(caught.value) and "DATA_MASK_KEY" in str(caught.value)

    @pytest.mark.parametrize("env", [{"DAEDALUS_ENV": "dev"}, {"DAEDALUS_ENV": "test"}, {"LAKE_LOCAL_ROOT": "/tmp/lake"}])
    def test_env_key_only_in_dev_and_ci(self, env):
        key = _runtime({**env, M.MASK_KEY_ENV: ENV_KEY}).mask_key(LIB)
        assert key.value == ENV_KEY.encode()
        assert "variável de ambiente" in key.origin and "dev/CI" in key.origin and ENV_KEY not in key.origin

    def test_missing_key_in_dev_has_four_parts(self):
        key = _runtime({"DAEDALUS_ENV": "dev"}).mask_key(LIB)
        assert key is None
        with pytest.raises(MaskKeyMissing) as caught:
            apply_masks(_frame(), Cliente, key)
        _four_parts(str(caught.value))
        assert "DATA_MASK_KEY" in str(caught.value)
