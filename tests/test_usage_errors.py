"""
AUD-07 (CRT-03, UX-07, UX-13, CHK-03) e AUD-19 (UX-15): erro de uso sai com 2, nas quatro
partes (o que, onde, como corrigir, o que não aconteceu), e nada é criado. Código do
usuário que nem importa faz o ``check`` sair com 1 e apontar ``arquivo:linha``.
"""
import json

import pytest

from tests.cli_fixtures import _ok

pytestmark = pytest.mark.usefixtures("cli_env")


def _error(result):
    """O erro do envelope JSON (o mesmo código e as mesmas partes do modo texto)."""
    data = json.loads(result["stdout"])
    assert data["errors"], data
    return data["errors"][0]


def _assert_four_parts(error, not_done="Nada foi criado"):
    assert error["message"] and error["where"] and error["fix"], error
    assert error["not_done"] and not_done in error["not_done"], error


def _tree(root):
    return sorted(str(p.relative_to(root)) for p in root.rglob("*"))


@pytest.mark.parametrize("name", ["../fora", "class", "1lib", "Corp Data", 'com"aspas', "linha\nquebrada"])
def test_create_lib_invalid_name_exits_2_and_creates_nothing(temp_workspace, cli_runner, name):
    result = cli_runner(["create-lib", name, "--json"])
    assert result["returncode"] == 2
    _assert_four_parts(_error(result))
    assert _tree(temp_workspace) == []
    assert not (temp_workspace.parent / "fora").exists()


def test_create_lib_invalid_name_suggests_a_valid_one(temp_workspace, cli_runner):
    result = cli_runner(["create-lib", "Corp Data"])
    assert result["returncode"] == 2
    assert "Você quis dizer 'corp_data'?" in result["stderr"]
    assert "onde:" in result["stderr"] and "corrigir:" in result["stderr"]
    assert "Nada foi criado nem alterado. exit 2" in result["stderr"]


@pytest.fixture
def lib(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "corp"]))
    return temp_workspace


@pytest.mark.parametrize("extra, code", [
    (["--tier", "clear", "--extension", "csv"], "EXTENSION_TIER"),
    (["--tier", "raw", "--columns", "x:tipoinvalido"], "COLUMN_TYPE_INVALID"),
    (["--tier", "raw", "--columns", "id:int,id:str"], "COLUMN_DUPLICATE"),
    (["--tier", "raw", "--columns", "id:int", "--primary-key", "idd"], "PRIMARY_KEY_UNKNOWN"),
])
def test_create_data_bad_flag_exits_2(lib, cli_runner, extra, code):
    before = _tree(lib)
    result = cli_runner(["create-data", "Pessoa", "--cloud", "azure", *extra, "--json"])
    assert result["returncode"] == 2
    error = _error(result)
    assert error["code"] == code
    _assert_four_parts(error)
    assert _tree(lib) == before


def test_create_data_unknown_type_suggests(lib, cli_runner):
    result = cli_runner(["create-data", "Pessoa", "--tier", "raw", "--cloud", "azure", "--columns", "x:inteiro"])
    assert result["returncode"] == 2
    assert "Você quis dizer 'int'?" in result["stderr"] or "Tipos:" in result["stderr"]


@pytest.mark.parametrize("given, suggestion", [
    ("pessoa_ruim", "PessoaRuim"),
    ("pedidoVenda", "PedidoVenda"),
    ("Pedido_Venda", "PedidoVenda"),
])
def test_create_data_snake_case_class_is_refused_not_fixed(lib, cli_runner, given, suggestion):
    """UX-15: nunca corrigir sozinho. Antes, pessoa_ruim virava PessoaRuim em silêncio."""
    before = _tree(lib)
    result = cli_runner(["create-data", given, "--tier", "raw", "--cloud", "azure"])
    assert result["returncode"] == 2
    assert f"Você quis dizer '{suggestion}'?" in result["stderr"]
    assert _tree(lib) == before


def test_create_step_snake_case_and_unknown_reads_exit_2(shop, cli_runner):
    steps = shop / "jobs" / "loja_vendas_clear" / "steps.py"
    before = steps.read_text(encoding="utf-8")
    result = cli_runner(["create-step", "loja_vendas_clear", "Faz", "--reads", "clientez", "--json"])
    assert result["returncode"] == 2
    error = _error(result)
    assert error["code"] == "SOURCE_UNKNOWN"
    assert "Você quis dizer 'clientes'?" in error["message"]
    _assert_four_parts(error)
    result = cli_runner(["create-step", "loja_vendas_clear", "remove_nulos"])
    assert result["returncode"] == 2 and "Você quis dizer 'RemoveNulos'?" in result["stderr"]
    assert steps.read_text(encoding="utf-8") == before


def test_create_pipeline_snake_case_source_entity_exits_2(lib, cli_runner):
    result = cli_runner(["create-pipeline", "vendas", "Resumo", "--tier", "clear", "--sources", "pedidos=pedido_venda"])
    assert result["returncode"] == 2
    assert "Você quis dizer 'PedidoVenda'?" in result["stderr"]
    assert not (lib / "vendas_resumo_clear").exists()


@pytest.mark.parametrize("command", ["build-wheel", "install-library"])
def test_packaging_missing_path_exits_2(lib, cli_runner, command):
    result = cli_runner([command, "naoexiste", "--json"])
    assert result["returncode"] == 2
    error = _error(result)
    assert error["code"] == "LIB_PATH_MISSING"
    _assert_four_parts(error, not_done="Nada foi construído")
    assert "Libs aqui: corp" in error["message"]


def test_create_again_without_force_exits_1_and_suggests_dry_run(lib, cli_runner):
    """CRT-02: rodar de novo sem --force sai com 1 e sugere --force ou --dry-run."""
    result = cli_runner(["create-lib", "corp", "--json"])
    assert result["returncode"] == 1
    error = _error(result)
    assert "--dry-run" in error["fix"] and "--force" in error["fix"]
    _assert_four_parts(error)


def test_check_with_syntax_error_exits_1_and_points_to_file_line(shop, cli_runner):
    """CHK-03: SyntaxError no steps.py é falha de carga (1), não achado de contrato (3)."""
    steps = shop / "jobs" / "loja_vendas_clear" / "steps.py"
    lines = steps.read_text(encoding="utf-8").splitlines()
    steps.write_text("\n".join([*lines, "def quebrado(:"]) + "\n", encoding="utf-8")
    result = cli_runner(["check", "--json"])
    assert result["returncode"] == 1
    data = json.loads(result["stdout"])
    error = data["errors"][0]
    assert error["code"] == "IMPORT_ERROR"
    assert error["where"] == f"jobs/loja_vendas_clear/steps.py:{len(lines) + 1}"
    assert data["result"]["import_errors"][0]["object"] == "loja_vendas_clear"
    text = cli_runner(["check"])
    assert text["returncode"] == 1 and "ERRO [execução]" in text["stderr"]
    assert f"steps.py:{len(lines) + 1}" in text["stdout"]  # o DPY006 aponta o arquivo certo


def test_check_with_import_error_in_entity_exits_1(shop, cli_runner):
    entity = shop / "shop" / "data" / "raw" / "cliente.py"
    lines = entity.read_text(encoding="utf-8").splitlines()
    entity.write_text("\n".join([*lines, "import modulo_que_nao_existe"]) + "\n", encoding="utf-8")
    result = cli_runner(["check", "--json"])
    assert result["returncode"] == 1
    errors = json.loads(result["stdout"])["errors"]
    assert [e["where"] for e in errors] == [f"shop/data/raw/cliente.py:{len(lines) + 1}"]  # um erro por arquivo
    assert "shop.cliente" in errors[0]["message"] and "loja_vendas_clear" in errors[0]["message"]


def test_check_declaration_error_still_exits_3(shop, cli_runner):
    """Erro de declaração (PipelineConfigError) continua sendo contrato: exit 3."""
    config = shop / "jobs" / "loja_vendas_clear" / "config.py"
    config.write_text(config.read_text(encoding="utf-8").replace(
        'name = "loja_vendas_clear"', 'name = "LojaVendas"'), encoding="utf-8")
    assert cli_runner(["check"])["returncode"] == 3
