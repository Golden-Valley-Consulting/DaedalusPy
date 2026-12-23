"""seed: dado falso no lake local, no caminho que o run lê; nunca na nuvem."""
import pytest

from tests.cli_fixtures import _json, _ok
from tests.governance_helpers import govern_shop

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = ["--date", "2026-12-18"]


def _lake(tmp_path):
    return tmp_path / "lake" / "datalake"


def _files(tmp_path):
    return sorted(p.relative_to(_lake(tmp_path)).as_posix() for p in _lake(tmp_path).rglob("*") if p.is_file())


def test_seed_then_run(shop, cli_runner, tmp_path):
    govern_shop(shop)
    for entity in ("Pedido", "shop.Cliente"):
        result = _ok(cli_runner(["seed", entity, *DAY]))
        assert "dado falso" in result["stdout"] and _lake(tmp_path).as_posix() in result["stdout"]
    assert _files(tmp_path) == ["raw/cliente/2026/12/2026.12.18/cliente.csv", "raw/pedido/2026/12/2026.12.18/pedido.csv"]
    _ok(cli_runner(["run", "loja_vendas_clear", *DAY]))


def test_same_seed_same_data_and_no_silent_overwrite(shop, cli_runner, tmp_path):
    payload = _json(_ok(cli_runner(["seed", "Pedido", *DAY, "--rows", "3", "--json"])))["result"]
    file = _lake(tmp_path) / payload["path"]
    assert payload["rows"] == 3 and payload["local_path"] == file.as_posix()
    first = file.read_bytes()
    refused = cli_runner(["seed", "Pedido", *DAY, "--rows", "5"])
    assert refused["returncode"] == 1 and "--force" in refused["stderr"] and file.read_bytes() == first
    _ok(cli_runner(["seed", "Pedido", *DAY, "--rows", "3", "--force"]))
    assert file.read_bytes() == first
    _ok(cli_runner(["seed", "Pedido", *DAY, "--rows", "3", "--seed", "2", "--force"]))
    assert file.read_bytes() != first


def test_seed_refuses_the_cloud(shop, cli_runner, monkeypatch):
    monkeypatch.delenv("LAKE_LOCAL_ROOT")
    result = cli_runner(["seed", "Pedido", *DAY])
    assert result["returncode"] == 2 and "nunca na nuvem" in result["stderr"] and "LAKE_LOCAL_ROOT" in result["stderr"]


@pytest.mark.parametrize("args, text", [
    (["Pedido"], "--date"),
    (["Pedido", *DAY, "--rows", "0"], "maior que zero"),
    (["Pedido", *DAY, "--rows", "x"], "número inteiro"),
    (["Pedidoo", *DAY], "Você quis dizer"),
])
def test_usage_errors(shop, cli_runner, args, text):
    result = cli_runner(["seed", *args])
    assert result["returncode"] == 2 and text in result["stderr"]


def test_every_layout(shop, cli_runner, tmp_path):
    base = ["--cloud", "azure", "--columns", "id:int,valor:decimal", "--primary-key", "id"]
    _ok(cli_runner(["create-data", "PorHora", "--tier", "clear", *base, "--save-by", "datetime"]))
    _ok(cli_runner(["create-data", "PorSufixo", "--tier", "clear", *base, "--save-by", "sufix"]))
    _ok(cli_runner(["create-data", "Recebido", "--tier", "raw", *base, "--save-by", "file"]))
    _ok(cli_runner(["create-data", "Tratado", "--tier", "clear", *base, "--save-by", "file"]))
    _ok(cli_runner(["create-data", "NotaXml", "--tier", "raw", *base, "--save-by", "file", "--extension", "xml"]))
    _ok(cli_runner(["seed", "PorHora", "--date", "2026-12-18T09:05"]))
    _ok(cli_runner(["seed", "PorSufixo", "--sufix", "loja_1"]))
    _ok(cli_runner(["seed", "Recebido", *DAY]))
    _ok(cli_runner(["seed", "Tratado", *DAY]))
    assert _files(tmp_path) == [
        "clear/por_hora/2026/12/2026.12.18/09.05_por_hora.parquet",
        "clear/por_sufixo/loja_1/por_sufixo.parquet",
        "clear/tratado/2026/12/2026.12.18/tratado_20261218T000000000000Z.parquet",
        "raw/recebido/2026/12/2026.12.18/dado_falso.csv",
    ]
    assert "--sufix" in cli_runner(["seed", "PorSufixo"])["stderr"]
    refused = cli_runner(["seed", "NotaXml", *DAY])
    assert refused["returncode"] == 2 and "não é tabela" in refused["stderr"]


def test_personal_data_needs_the_key_outside_raw(shop, cli_runner, monkeypatch):
    _ok(cli_runner(["create-data", "Pessoa", "--tier", "clear", "--cloud", "azure", "--columns", "id:int,cpf:str",
                    "--primary-key", "id"]))
    monkeypatch.delenv("DATA_MASK_KEY")
    result = cli_runner(["seed", "Pessoa", *DAY])
    assert result["returncode"] == 1 and "sem chave de máscara" in result["stderr"], result


def test_a_sufix_outside_the_pattern_is_a_usage_error(shop, cli_runner, tmp_path):
    entity = shop / "shop" / "data" / "raw" / "pedido.py"
    code = entity.read_text(encoding="utf-8")
    code = code.replace("SaveByDate(date_reference)", "SaveBySufix(path_sufix)").replace(
        "date_reference: datetime", "path_sufix: str").replace("import SaveByDate", "import SaveBySufix")
    entity.write_text(code.replace("    SaveByDate,", "    SaveBySufix,"), encoding="utf-8")
    result = cli_runner(["seed", "Pedido", "--sufix", "../../fora"])
    assert result["returncode"] == 2, result
    assert "path_sufix" in result["stderr"] and not _lake(tmp_path).exists()
