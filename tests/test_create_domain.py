"""create-domain e create-data --domain: o dono é obrigatório e explícito, sem editar arquivo à mão."""
import ast

import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.generators.domain import DomainRegistry
from tests.cli_fixtures import _json, _ok

OWNER = ["--owner", "Gerência comercial", "--owner-contact", "dados-vendas@example.com"]
STEWARD = ["--steward", "Engenharia de dados", "--steward-contact", "eng-dados@example.com"]
ENTITY = ["--cloud", "azure", "--columns", "id:int,valor:decimal", "--primary-key", "id"]


@pytest.fixture
def lib(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "corp_dom"]))
    return temp_workspace / "corp_dom"


def _domains(lib):
    return lib / "governance" / "domains.py"


def test_domains_accumulate_and_the_company_code_stays(lib, cli_runner):
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD, "--description", "Pedidos e clientes."]))
    before = _domains(lib).read_text(encoding="utf-8")
    payload = _json(_ok(cli_runner(["create-domain", "recursos_humanos", *OWNER, *STEWARD, "--json"])))
    after = _domains(lib).read_text(encoding="utf-8")
    assert payload["result"]["attribute"] == "Domains.RECURSOS_HUMANOS"
    assert after.startswith(before.rstrip("\n"))
    assert DomainRegistry(lib).attributes() == {"vendas": "VENDAS", "recursos_humanos": "RECURSOS_HUMANOS"}
    assert 'owner=Role("Gerência comercial", contact="dados-vendas@example.com")' in after


def test_imports_are_added_when_the_company_removed_them(lib, cli_runner):
    _domains(lib).write_text('"""Domínios."""\nimport os\n\n\nclass Domains:\n    X = os.sep\n\n\nLAST = 1\n', encoding="utf-8")
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD]))
    code = _domains(lib).read_text(encoding="utf-8")
    ast.parse(code)
    assert "import os\nfrom .types import Domain, Role\n" in code and code.endswith("LAST = 1\n")
    assert code.index("VENDAS = Domain(") < code.index("LAST = 1")


def test_dry_run_writes_nothing(lib, cli_runner):
    before = _domains(lib).read_text(encoding="utf-8")
    result = _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD, "--dry-run"]))
    assert "+    VENDAS = Domain(" in result["stdout"]
    assert _domains(lib).read_text(encoding="utf-8") == before


@pytest.mark.parametrize("args, code, text", [
    (["vendas", *OWNER], 2, "--steward"),
    (["vendas", *OWNER, "--steward", "Time", "--steward-contact", "sem-arroba"], 2, "e-mail de grupo"),
    (["Vendas", *OWNER, *STEWARD], 2, "snake_case"),
    (["vendas", "--owner", 'a"b', "--owner-contact", "a@example.com", *STEWARD], 2, "--owner"),
])
def test_owner_and_steward_are_required_and_valid(lib, cli_runner, args, code, text):
    before = _domains(lib).read_text(encoding="utf-8")
    result = cli_runner(["create-domain", *args])
    assert result["returncode"] == code and text in result["stderr"]
    assert _domains(lib).read_text(encoding="utf-8") == before


def test_existing_domain_is_refused(lib, cli_runner):
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD]))
    before = _domains(lib).read_text(encoding="utf-8")
    result = cli_runner(["create-domain", "vendas", *OWNER, *STEWARD])
    assert result["returncode"] == 1 and "já existe" in result["stderr"]
    assert _domains(lib).read_text(encoding="utf-8") == before


def test_create_data_with_domain_has_no_owner_warning(lib, cli_runner):
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD]))
    created = _ok(cli_runner(["create-data", "Venda", "--tier", "clear", *ENTITY, "--domain", "vendas"]))
    _ok(cli_runner(["create-data", "VendaMes", "--tier", "model", *ENTITY, "--domain", "vendas"]))
    assert "dono: domínio vendas" in created["stdout"]
    venda = (lib / "data" / "clear" / "venda.py").read_text(encoding="utf-8")
    model = (lib / "data" / "model" / "venda_mes.py").read_text(encoding="utf-8")
    assert "self.domain = Domains.VENDAS" in venda and "certified_by" not in venda
    assert "self.certified_by = Domains.VENDAS.steward" in model
    codes = {f["code"] for f in _json(_ok(cli_runner(["check", "--json"])))["result"]["findings"]}
    assert not codes & {"GOV-01", "GOV-02"}


def test_unknown_domain_says_how_to_create_it(lib, cli_runner):
    result = cli_runner(["create-data", "Venda", "--tier", "clear", *ENTITY, "--domain", "vendas"])
    assert result["returncode"] == 2 and "daedaluspy create-domain vendas" in result["stderr"]
    assert not (lib / "data" / "clear" / "venda.py").exists()
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD]))
    result = cli_runner(["create-data", "Venda", "--tier", "clear", *ENTITY, "--domain", "venda"])
    assert "Você quis dizer 'vendas'?" in result["stderr"]


def test_registry_reads_other_shapes_and_reports_broken_files(lib):
    path = _domains(lib)
    path.write_text('class Domains:\n    A: object = Domain(name="alfa")\n    B = 1\n', encoding="utf-8")
    assert DomainRegistry(lib).attributes() == {"alfa": "A"}
    for code, expected in (("class Domains(:\n", "SYNTAX_ERROR"), ("X = 1\n", "DOMAINS_INVALID")):
        path.write_text(code, encoding="utf-8")
        with pytest.raises(DaedalusError) as info:
            DomainRegistry(lib)
        assert info.value.code == expected
    path.unlink()
    with pytest.raises(DaedalusError) as info:
        DomainRegistry(lib)
    assert info.value.code == "DOMAINS_MISSING"


IMPORT = "from .types import Domain, Role\n\n\n"


@pytest.mark.parametrize("before", [
    IMPORT + 'class Domains:\n  """Dois espaços."""\n',
    IMPORT + 'class Domains:\n\t"""Tab."""\n',
    'class Domains:\n    """Import depois da classe."""\n\n\nimport os\nLAST = os.sep\n',
    IMPORT + '# pagina\x0c nova\nclass Domains:\n    """Form feed."""\n',
    "\ufeff" + IMPORT + 'class Domains:\n    """BOM."""\n',
])
def test_the_file_stays_valid_python(lib, cli_runner, before):
    _domains(lib).write_text(before, encoding="utf-8")
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD]))
    ast.parse(_domains(lib).read_text(encoding="utf-8-sig"))
    assert DomainRegistry(lib).attributes() == {"vendas": "VENDAS"}


def test_a_shape_it_cannot_extend_is_refused_untouched(lib, cli_runner):
    before = IMPORT + "class Domains: pass\n"
    _domains(lib).write_text(before, encoding="utf-8")
    result = cli_runner(["create-domain", "vendas", *OWNER, *STEWARD])
    assert result["returncode"] == 1 and "DOMAINS_INVALID" not in result["stdout"]
    assert _domains(lib).read_text(encoding="utf-8") == before


def test_windows_line_endings_stay(lib, cli_runner):
    _domains(lib).write_bytes((IMPORT + 'class Domains:\n    """X."""\n').replace("\n", "\r\n").encode())
    _ok(cli_runner(["create-domain", "vendas", *OWNER, *STEWARD]))
    raw = _domains(lib).read_bytes()
    assert raw.count(b"\r\n") == raw.count(b"\n")


def test_empty_domain_is_refused(lib, cli_runner):
    result = cli_runner(["create-data", "Pedido", "--tier", "raw", *ENTITY, "--domain", ""])
    assert result["returncode"] == 2 and not list((lib / "data" / "raw").glob("pedido.py"))
