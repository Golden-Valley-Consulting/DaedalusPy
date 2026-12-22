"""
AUD-25: erro de storage (container ausente, sem permissão, rede) sai em quatro partes, com
exit 1 e a correção pelo tipo, e não como "erro interno". O cenário real (Azurite sem o
container) está em ``test_cloud_e2e_azurite.py``; aqui o writer do lake é trocado por um que
levanta as classes com o nome das da lib.
"""
import pytest

from daedaluspy._validation import storage_error
from daedaluspy.commands import governance
from daedaluspy.governance.export import TABLES, snapshot_path
from tests.cli_fixtures import _json

pytestmark = pytest.mark.usefixtures("cli_env")

StorageError = type("StorageError", (RuntimeError,), {})
StorageContainerMissing = type("StorageContainerMissing", (StorageError,), {})
StoragePermissionError = type("StoragePermissionError", (StorageError, PermissionError), {})
FIRST, SECOND, THIRD = (snapshot_path(name, "2026-12-20") for name in list(TABLES)[:3])
EXPORT = ["governance", "export", "--to", "lake:governanca/gov", "--date", "2026-12-20"]


def _writer_failing_after(written: int, error: Exception):
    calls = []

    def write(path: str, data: bytes) -> None:
        if len(calls) == written:
            raise error
        calls.append(path)

    return lambda manifest, target, lib: (write, "azure:governanca/gov")


def test_missing_container_is_a_storage_error_in_four_parts(shop, cli_runner, monkeypatch):
    error = StorageContainerMissing("O container 'governanca' não existe ou não é visível para a identidade em uso.")
    monkeypatch.setattr(governance, "_lake_writer", _writer_failing_after(0, error))
    result = cli_runner(EXPORT)
    assert result["returncode"] == 1
    err = result["stderr"]
    assert "erro interno" not in err and "--verbose" not in err
    assert ("ERRO [execução] governance export não gravou em azure:governanca/gov: StorageContainerMissing: "
            "O container 'governanca' não existe") in err
    assert f"  onde:     azure:governanca/gov/{FIRST}" in err
    assert ("  corrigir: crie o container (ou corrija o destino) e dê à identidade em uso permissão para gravar "
            "nele; confira com daedaluspy doctor --connection") in err
    assert "Nada foi gravado no lake." in err
    payload = _json(cli_runner([*EXPORT, "--json"]))
    assert [e["code"] for e in payload["errors"]] == ["STORAGE"] and payload["exit_code"] == 1


def test_permission_error_mid_export_says_what_was_written(shop, cli_runner, monkeypatch):
    monkeypatch.setattr(governance, "_lake_writer", _writer_failing_after(2, StoragePermissionError("sem permissão")))
    result = cli_runner(EXPORT)
    assert result["returncode"] == 1
    assert f"  onde:     azure:governanca/gov/{THIRD}" in result["stderr"]
    assert "dê à identidade em uso permissão para gravar no container" in result["stderr"]
    assert f"2 de {len(TABLES)} tabela(s) foram gravadas ({FIRST}, {SECOND}); as demais não." in result["stderr"]


def test_storage_error_anywhere_is_not_an_internal_error(shop, cli_runner, monkeypatch):
    """A rede de segurança do CLI: StorageError fora do export também sai como erro de storage."""

    def broken(*args, **kwargs):
        raise StorageError("Sem conexão com o storage ao listar azure:datalake: timeout")

    monkeypatch.setattr(governance, "build_export", broken)
    result = cli_runner(["governance", "export", "--to", "./gov", "--date", "2026-12-20"])
    assert result["returncode"] == 1
    assert "ERRO [execução] erro de storage: StorageError: Sem conexão" in result["stderr"]
    assert "confira a conexão e a credencial do lake; confira com daedaluspy doctor --connection" in result["stderr"]
    assert "erro interno" not in result["stderr"]


def test_storage_error_ignores_other_errors():
    assert storage_error(ValueError("x")) is None
    assert "confira o caminho" in storage_error(type("StorageNotFound", (StorageError,), {})("x")).fix
