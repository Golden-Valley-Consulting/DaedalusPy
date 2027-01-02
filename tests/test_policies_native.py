"""
Políticas nativas do check (CHK-05): um projeto-fixture negativo por código.

O projeto base sai do CLI (create-lib, create-data, create-pipeline) e é governado como
uma pessoa faria; cada teste estraga uma coisa e confere o código, a severidade e o exit.
"""
import json
from pathlib import Path

import pytest

from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import cpf, govern_lib

ERROR, WARN = "error", "warn"


def _ok(result):
    assert result["returncode"] == 0, f"stdout:\n{result['stdout']}\nstderr:\n{result['stderr']}"
    return result


@pytest.fixture(autouse=True)
def _purge():
    yield
    for name in ("shop", "loja_venda_clear", "loja_cliente_raw", "loja_resumo_model"):
        purge_modules(name)


@pytest.fixture
def fresh(temp_workspace, cli_runner):
    """Projeto recém-gerado: Cliente (raw, com dado pessoal) e Venda (clear), e o pipeline loja_venda_clear."""
    _ok(cli_runner(["create-lib", "shop"]))
    _ok(cli_runner(["create-data", "Cliente", "--tier", "raw", "--cloud", "azure", "--columns",
                    "id_cliente:int", "cpf:str", "nome:str", "data_cadastro:date", "--primary-key", "id_cliente"]))
    _ok(cli_runner(["create-data", "Venda", "--tier", "clear", "--cloud", "azure", "--columns",
                    "id_venda:int", "cliente_id:int", "valor:decimal", "nome_cliente:str", "--primary-key", "id_venda"]))
    _ok(cli_runner(["create-pipeline", "loja", "Venda", "--tier", "clear", "--sources", "clientes=Cliente:raw",
                    "--output", "jobs"]))
    return temp_workspace


@pytest.fixture
def governed(fresh):
    govern_lib(fresh / "shop", {"raw/cliente": ("CPF",), "clear/venda": ("NOME_CLIENTE",)})
    return fresh


def _check(cli_runner, root=None):
    result = cli_runner(["check", "--json"], cwd=root)
    data = json.loads(result["stdout"])["data"]
    return result["returncode"], data["findings"]


def _check_warn_error(cli_runner):
    result = cli_runner(["check", "--json", "--warn-error"])
    return result["returncode"], json.loads(result["stdout"])["data"]["findings"]


def _codes(findings, severity=None):
    return {f["code"] for f in findings if severity is None or f["severity"] == severity}


def _edit(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text, f"{old!r} não está em {path}"
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


def _append(path: Path, text: str) -> None:
    path.write_text(path.read_text(encoding="utf-8").rstrip("\n") + "\n" + text, encoding="utf-8")


def _entity(root: Path, tier: str, module: str, lib: str = "shop") -> Path:
    return root / lib / "data" / tier / f"{module}.py"


# ---------------------------------------------------------------------------
# primeira experiência e E2E-04
# ---------------------------------------------------------------------------
def test_before_and_after_lgpd_fixtures(fresh, cli_runner):
    code, findings = _check(cli_runner)
    assert code == 3
    assert {"PRIV-01", "PRIV-05", "PRIV-06"} <= _codes(findings, ERROR)
    assert "GOV-01" in _codes(findings, WARN)  # sem dono é aviso no check; build e run cobram (test_owner_gate)
    govern_lib(fresh / "shop", {"raw/cliente": ("CPF",), "clear/venda": ("NOME_CLIENTE",)})
    code, findings = _check(cli_runner)
    assert code == 0, [f for f in findings if f["severity"] == ERROR]
    assert {"GOV-04", "GOV-05", "GLO-01"} <= _codes(findings, WARN)


def test_fresh_pipeline_without_personal_data_has_only_warnings(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "shop"]))
    _ok(cli_runner(["create-data", "Pedido", "--tier", "raw", "--cloud", "azure", "--columns", "id:int", "valor:float"]))
    _ok(cli_runner(["create-data", "Resumo", "--tier", "clear", "--cloud", "azure", "--columns", "id:int", "valor:float"]))
    _ok(cli_runner(["create-pipeline", "loja", "Resumo", "--tier", "clear", "--sources", "pedidos=Pedido:raw",
                    "--output", "jobs"]))
    code, findings = _check(cli_runner)
    assert code == 0 and findings
    assert {f["severity"] for f in findings} == {WARN}
    assert "GOV-01" in _codes(findings, WARN)  # sem domínio: aviso, sem dado pessoal (CRT-05)


def test_findings_point_to_file_and_line(fresh, cli_runner):
    _, findings = _check(cli_runner)
    lgpd05 = next(f for f in findings if f["code"] == "PRIV-05")
    assert lgpd05["file"] == "shop/data/clear/venda.py" and lgpd05["line"]
    assert set(lgpd05) >= {"code", "severity", "entity", "column", "message", "fix", "file", "line"}


def test_open_id_that_references_a_personal_id_is_an_error(temp_workspace, cli_runner):
    """Id pessoal na dona e aberto em outra entidade: o ``privacy subject`` procuraria o token e não acharia as linhas."""
    _ok(cli_runner(["create-lib", "shop"]))
    for name in ("Cliente", "Pedido"):
        _ok(cli_runner(["create-data", name, "--tier", "raw", "--cloud", "azure", "--columns", "id_cliente:int"]))
    owner, other = (Path("shop/data/raw") / f"{name}.py" for name in ("cliente", "pedido"))
    column = 'ID_CLIENTE = Column("id_cliente", int'
    other.write_text(other.read_text(encoding="utf-8")
                     .replace(column, column + ", references=Cliente.Columns.ID_CLIENTE")
                     .replace("\n\nclass Pedido", "\nfrom shop.data.raw.cliente import Cliente\n\n\nclass Pedido"), encoding="utf-8")
    assert "PRIV-05" not in _codes(_check(cli_runner)[1], ERROR)  # aberto nas duas: o caminho do references

    owner.write_text(owner.read_text(encoding="utf-8")
                     .replace(column, column + ", personal=Personal(Category.IDENTIFIER)")
                     .replace("\n\nclass Cliente", "\nfrom shop.governance import Category, Personal\n\n\nclass Cliente"), encoding="utf-8")
    _, findings = _check(cli_runner)
    found = [f for f in findings if f["code"] == "PRIV-05" and f["entity"] == "Pedido"]
    assert [f["column"] for f in found] == ["id_cliente"] and "Cliente.id_cliente" in found[0]["message"]


def test_json_findings_follow_chk09_and_schema(fresh, cli_runner):
    """CHK-09: cada achado traz {code, severity, object, column, message, fix, file, line}, nessa ordem, e valida."""
    import jsonschema

    from daedaluspy.project.artifacts import load_schema

    _, findings = _check(cli_runner)
    manifest = load_schema("manifest")
    schema = {"$defs": manifest["$defs"], "$ref": "#/$defs/finding"}
    head = ["code", "severity", "object", "column", "message", "fix", "file", "line"]
    for finding in findings:
        jsonschema.validate(finding, schema)
        assert list(finding)[:len(head)] == head
    lgpd01 = next(f for f in findings if f["code"] == "PRIV-01" and f["column"] == "cpf")
    assert lgpd01["object"] == "shop.Cliente" and lgpd01["entity"] == "Cliente"
    assert all(f["object"] for f in findings if f["entity"] or f["pipeline"])


# ---------------------------------------------------------------------------
# GOV
# ---------------------------------------------------------------------------
def test_gov01_domain_without_owner_or_outside_registry(governed, cli_runner):
    """GOV-01 é aviso no check, também com dado pessoal: quem cobra é o build e o run (test_owner_gate.py)."""
    _edit(_entity(governed, "raw", "cliente"), "self.domain = Domains.VENDAS", "self.domain = None")
    code, findings = _check(cli_runner)
    assert code == 0 and "GOV-01" in _codes(findings, WARN) and "GOV-01" not in _codes(findings, ERROR)
    _edit(_entity(governed, "raw", "cliente"), "self.domain = None",
          'self.domain = Domain("avulso", description="x", owner=None, steward=None)')
    _edit(_entity(governed, "raw", "cliente"), "from shop.governance import Category,",
          "from shop.governance import Domain\nfrom shop.governance import Category,")
    _, findings = _check(cli_runner)
    messages = [f["message"] for f in findings if f["code"] == "GOV-01"]
    assert any("sem owner e steward" in m for m in messages) and any("fora de governance/domains.py" in m for m in messages)


def test_gov02_model_without_certification(governed, cli_runner):
    _ok(cli_runner(["create-data", "Resumo", "--tier", "model", "--cloud", "azure", "--columns", "id:int", "total:float"]))
    # o create-data não aponta domínio nenhum: sem domínio nem certified_by, GOV-01 e GOV-02 avisam
    code, findings = _check(cli_runner)
    assert code == 0 and {"GOV-02", "GOV-01"} <= _codes(findings, WARN)
    gov02 = next(f for f in findings if f["code"] == "GOV-02")
    assert gov02["object"] == "shop.Resumo" and "certified_by" in gov02["fix"]
    code, findings = _check_warn_error(cli_runner)
    assert code == 3 and {"GOV-02", "GOV-01"} <= _codes(findings, ERROR)  # --warn-error continua valendo


def test_gov03_raw_pipeline_reading_raw(governed, cli_runner):
    _ok(cli_runner(["create-data", "ClienteCopia", "--tier", "raw", "--cloud", "azure", "--columns", "id:int"]))
    _ok(cli_runner(["create-pipeline", "loja", "ClienteCopia", "--tier", "raw", "--sources", "clientes=Cliente:raw",
                    "--output", "jobs"]))
    code, findings = _check(cli_runner)
    assert code == 3 and "GOV-03" in _codes(findings, ERROR)


def test_gov04_gov05_glo01_are_warnings_on_curated(governed, cli_runner):
    code, findings = _check(cli_runner)
    assert code == 0
    assert {"GOV-04", "GOV-05", "GLO-01"} <= _codes(findings, WARN)


def test_gov06_similar_entities(governed, cli_runner):
    _ok(cli_runner(["create-data", "Clientes", "--tier", "raw", "--cloud", "azure", "--columns", "id:int"]))
    _, findings = _check(cli_runner)
    assert "GOV-06" in _codes(findings, WARN)


# ---------------------------------------------------------------------------
# LGPD
# ---------------------------------------------------------------------------
def test_priv01_todo_and_missing_purpose(governed, cli_runner):
    entity = _entity(governed, "raw", "cliente")
    _edit(entity, "NOME = Column(\"nome\", str, personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO]))",
          "NOME = Column(\"nome\", str, personal=Personal(Category.TODO))")
    code, findings = _check(cli_runner)
    assert code == 3 and any(f["code"] == "PRIV-01" and "TODO" in f["message"] for f in findings)
    _edit(entity, "personal=Personal(Category.TODO)", "personal=Personal(Category.IDENTIFICATION, purposes=[])")
    _, findings = _check(cli_runner)
    assert any(f["code"] == "PRIV-01" and f["column"] == "nome" and "sem finalidade" in f["message"] for f in findings)


def _purpose(root: Path, line: str) -> None:
    _append(root / "shop" / "governance" / "purposes.py", f"    {line}\n")


def test_priv02_basis_without_evidence(governed, cli_runner):
    _purpose(governed, 'PREVENCAO = Purpose("Prevenir fraude", legal_basis=LGPD.LEGITIMO_INTERESSE)')
    _purpose(governed, 'OFERTAS = Purpose("Enviar ofertas", legal_basis=LGPD.CONSENTIMENTO)')
    _edit(_entity(governed, "raw", "cliente"), "purposes=[Purposes.FATURAMENTO]))\n        NOME",
          "purposes=[Purposes.FATURAMENTO, Purposes.PREVENCAO, Purposes.OFERTAS]))\n        NOME")
    code, findings = _check(cli_runner)
    messages = [f["message"] for f in findings if f["code"] == "PRIV-02"]
    assert code == 3 and any("balanceamento" in m for m in messages) and any("aceite" in m for m in messages)


def test_priv03_sensitive_with_common_basis(governed, cli_runner):
    _edit(_entity(governed, "raw", "cliente"),
          "NOME = Column(\"nome\", str, personal=Personal(Category.IDENTIFICATION,",
          "NOME = Column(\"nome\", str, personal=Personal(Category.SENSITIVE_HEALTH,")
    code, findings = _check(cli_runner)
    assert code == 3 and "PRIV-03" in _codes(findings, ERROR)


def test_priv04_minors_without_best_interest(governed, cli_runner):
    entity = _entity(governed, "raw", "cliente")
    _edit(entity, "self.retention = Retention(years=5)", "self.retention = Retention(years=5)\n        self.subjects = Subjects.MINORS")
    _edit(entity, "from shop.governance import Category,", "from shop.governance import Subjects\nfrom shop.governance import Category,")
    code, findings = _check(cli_runner)
    assert code == 3 and "PRIV-04" in _codes(findings, ERROR)


def test_priv05_and_priv06(governed, cli_runner):
    entity = _entity(governed, "raw", "cliente")
    _edit(entity, "self.subject_key = self.Columns.CPF", "self.subject_key = None")
    _edit(entity, "self.retention = Retention(years=5)", "self.retention = None")
    code, findings = _check(cli_runner)
    assert code == 3 and {"PRIV-05", "PRIV-06"} <= _codes(findings, ERROR)


def test_priv05_partial_mask_subject_key_cannot_be_found(governed, cli_runner):
    _edit(_entity(governed, "raw", "cliente"), "CPF = Column(\"cpf\", str, personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO]))",
          "CPF = Column(\"cpf\", str, personal=Personal(Category.IDENTIFIER, purposes=[Purposes.FATURAMENTO], mask=Mask.PARTIAL))")
    _edit(_entity(governed, "raw", "cliente"), "from shop.governance import Category,", "from shop.governance import Mask\nfrom shop.governance import Category,")
    _, findings = _check(cli_runner)
    assert any(f["code"] == "PRIV-05" and "partial" in f["message"] for f in findings)


def test_priv07_pipeline_reading_the_lake_directly(governed, cli_runner):
    _append(governed / "jobs" / "loja_venda_clear" / "steps.py",
            '\n\ndef atalho():\n    return pd.read_parquet("abfss://datalake@conta.dfs.core.windows.net/raw/cliente")\n')
    code, findings = _check(cli_runner)
    hit = next(f for f in findings if f["code"] == "PRIV-07")
    assert code == 3 and hit["file"] == "jobs/loja_venda_clear/steps.py" and hit["line"]


def test_priv08_purpose_not_in_lineage(governed, cli_runner):
    _purpose(governed, 'OFERTAS = Purpose("Enviar ofertas", legal_basis=LGPD.CONTRATO)')
    _edit(_entity(governed, "clear", "venda"), "purposes=[Purposes.FATURAMENTO]", "purposes=[Purposes.FATURAMENTO, Purposes.OFERTAS]")
    code, findings = _check(cli_runner)
    assert code == 3 and any(f["code"] == "PRIV-08" and "ofertas" in f["message"] for f in findings)


def test_priv08_lost_personal_marker(governed, cli_runner):
    entity = _entity(governed, "clear", "venda")
    _edit(entity, "NOME_CLIENTE = Column(\"nome_cliente\", str, personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO]))",
          "NOME_CLIENTE = Column(\"nome_cliente\", str)\n        NOME = Column(\"nome\", str)")
    _edit(entity, "self.subject_key = self.Columns.NOME_CLIENTE", "self.subject_key = None")
    _, findings = _check(cli_runner)
    assert any(f["code"] == "PRIV-08" and "perdeu a marca personal" in f["message"] for f in findings)


def test_priv09_real_looking_personal_data_in_versioned_files(governed, cli_runner):
    fixtures = governed / "jobs" / "loja_venda_clear" / "tests" / "dados.csv"
    fixtures.write_text(f"id,cpf\n1,{cpf('529982247', formatted=True)}\n", encoding="utf-8")
    code, findings = _check(cli_runner)
    assert code == 3 and any(f["code"] == "PRIV-09" and f["file"].endswith("dados.csv") for f in findings)
    fixtures.write_text("id,email\n1,fulana@example.com\n", encoding="utf-8")  # domínio reservado: ok
    _, findings = _check(cli_runner)
    assert "PRIV-09" not in _codes(findings)


def test_priv09_declared_contact_in_the_contract_is_not_a_leak(governed, cli_runner):
    """O contrato ODCS leva a caixa de grupo do domínio; outro e-mail no mesmo arquivo continua sendo erro."""
    domains = next(governed.rglob("governance/domains.py"))
    domains.write_text(domains.read_text(encoding="utf-8").replace("@example.com", "@empresa-real.com.br"), encoding="utf-8")
    assert cli_runner(["governance", "contract"])["returncode"] == 0
    contracts = sorted((governed / "contracts").rglob("*.odcs.yaml"))
    assert any("mailto:" in path.read_text(encoding="utf-8") for path in contracts)
    _, findings = _check(cli_runner)
    assert "PRIV-09" not in _codes(findings)
    with open(contracts[0], "a", encoding="utf-8") as handle:
        handle.write("# fulana@empresa-real.com.br\n")
    _, findings = _check(cli_runner)
    assert [f["file"].endswith(contracts[0].name) for f in findings if f["code"] == "PRIV-09"] == [True]


def test_priv09_lake_url_is_not_an_email(governed, cli_runner):
    job = governed / "job.json"
    job.write_text('{"file": "abfss://jobs@contalake.dfs.core.windows.net/job.py"}\n', encoding="utf-8")
    _, findings = _check(cli_runner)
    assert "PRIV-09" not in _codes(findings)
    job.write_text('{"file": "abfss://jobs@contalake.dfs.core.windows.net/fulana@empresa.com.br"}\n', encoding="utf-8")
    _, findings = _check(cli_runner)
    assert any(f["code"] == "PRIV-09" and f["file"].endswith("job.json") for f in findings)


def _laws(root: Path, laws: str) -> None:
    _edit(root / "shop" / "governance" / "organization.py", "laws=(LGPD,))", f"laws={laws})")


def _bases(root: Path, bases: str) -> None:
    path = root / "shop" / "governance" / "purposes.py"
    head, body = path.read_text(encoding="utf-8").split("class Purposes:")
    assert "legal_basis=LGPD.CONTRATO" in body
    path.write_text(head + "class Purposes:" + body.replace("legal_basis=LGPD.CONTRATO", f"legal_basis={bases}"), encoding="utf-8")


def test_priv10_no_law_is_assumed(governed, cli_runner):
    _laws(governed, "()")
    code, findings = _check(cli_runner)
    hits = [f for f in findings if f["code"] == "PRIV-10"]
    assert code == 3 and {f["entity"] for f in hits} == {"Cliente", "Venda"}
    assert all("nenhuma lei" in f["message"] and "laws=(LGPD,)" in f["fix"] for f in hits)


def test_priv10_every_law_needs_its_basis(governed, cli_runner):
    _laws(governed, "(LGPD, GDPR)")
    code, findings = _check(cli_runner)
    assert code == 3 and any("sem base na GDPR" in f["message"] for f in findings if f["code"] == "PRIV-10")
    _bases(governed, "(LGPD.CONTRATO, GDPR.CONTRACT)")
    code, findings = _check(cli_runner)
    assert code == 0 and not _codes(findings, ERROR)


def test_priv10_basis_of_undeclared_law(governed, cli_runner):
    _bases(governed, "(LGPD.CONTRATO, GDPR.CONTRACT)")
    _, findings = _check(cli_runner)
    assert any("lei que a empresa não declara: GDPR.CONTRACT" in f["message"] for f in findings if f["code"] == "PRIV-10")


def test_entity_can_follow_part_of_the_laws(governed, cli_runner):
    _laws(governed, "(LGPD, GDPR)")
    for tier, module in (("raw", "cliente"), ("clear", "venda")):
        _edit(_entity(governed, tier, module), "self.retention = Retention(years=5)",
              "self.retention = Retention(years=5)\n        self.laws = (LGPD,)")
        _edit(_entity(governed, tier, module), "from shop.governance import Category,", "from shop.governance import LGPD, Category,")
    assert _check(cli_runner)[0] == 0
    _edit(_entity(governed, "raw", "cliente"), "self.laws = (LGPD,)", "self.laws = (LGPD, CCPA)")
    _edit(_entity(governed, "raw", "cliente"), "import LGPD,", "import CCPA, LGPD,")
    _, findings = _check(cli_runner)
    assert any("laws usa CCPA, que a empresa não declara" in f["message"] for f in findings if f["code"] == "PRIV-10")


def test_priv03_gdpr_sensitive_needs_both_articles(governed, cli_runner):
    _laws(governed, "(GDPR,)")
    entity = _entity(governed, "raw", "cliente")
    _edit(entity, "NOME = Column(\"nome\", str, personal=Personal(Category.IDENTIFICATION,",
          "NOME = Column(\"nome\", str, personal=Personal(Category.SENSITIVE_HEALTH,")
    _bases(governed, "GDPR.CONTRACT")
    _, findings = _check(cli_runner)
    assert any("não aceita para ele: GDPR.CONTRACT" in f["message"] for f in findings if f["code"] == "PRIV-03")
    _bases_replace(governed, "GDPR.CONTRACT", "GDPR.HEALTH_CARE")
    _, findings = _check(cli_runner)
    assert any("falta a base comum" in f["message"] for f in findings if f["code"] == "PRIV-03")
    _bases_replace(governed, "GDPR.HEALTH_CARE", "(GDPR.CONTRACT, GDPR.HEALTH_CARE)")
    code, findings = _check(cli_runner)
    assert "PRIV-03" not in _codes(findings) and code == 0


def _bases_replace(root: Path, old: str, new: str) -> None:
    path = root / "shop" / "governance" / "purposes.py"
    head, body = path.read_text(encoding="utf-8").split("class Purposes:")
    path.write_text(head + "class Purposes:" + body.replace(f"legal_basis={old})", f"legal_basis={new})"), encoding="utf-8")


def test_priv02_ccpa_sale_needs_opt_out(governed, cli_runner):
    _laws(governed, "(CCPA,)")
    _bases(governed, "CCPA.SALE_OR_SHARING")
    _, findings = _check(cli_runner)
    assert any("opt-out" in f["message"] for f in findings if f["code"] == "PRIV-02")
    _bases_replace(governed, "CCPA.SALE_OR_SHARING", 'CCPA.SALE_OR_SHARING, opt_out="loja.example.com/do-not-sell"')
    assert _check(cli_runner)[0] == 0


def test_company_declares_its_own_law(governed, cli_runner):
    organization = governed / "shop" / "governance" / "organization.py"
    _edit(organization, "class Company:", """class PIPEDA(PrivacyLaw):
    \"\"\"Canadá.\"\"\"

    title = "Personal Information Protection and Electronic Documents Act"
    territory = ("CA",)
    CONSENT = LegalBasis("Consent", article="Principle 3", sensitive_article="Principle 3", requires=[Evidence.CONSENT])


class Company:""")
    _laws(governed, "(PIPEDA,)")
    purposes = governed / "shop" / "governance" / "purposes.py"
    _edit(purposes, "from .types import", "from .organization import PIPEDA\nfrom .types import")
    _bases(governed, "PIPEDA.CONSENT")
    _, findings = _check(cli_runner)
    assert any("PIPEDA.CONSENT" in f["message"] for f in findings if f["code"] == "PRIV-02")
    _bases_replace(governed, "PIPEDA.CONSENT", 'PIPEDA.CONSENT, consent=ConsentRef("Aceite", "vendas"),\n'
                   '                          shared_with=[Recipient("Gateway", country="US")]')
    assert _check(cli_runner)[0] == 0
    ropa = json.loads(cli_runner(["privacy", "ropa", "--json"])["stdout"])["data"]["ropa"]
    assert "PIPEDA" in ropa["title"] and "LGPD" not in ropa["title"]
    assert {(r["lei"], r["base_legal"], r["artigo"], r["transferencia_internacional"]) for r in ropa["rows"]} == {
        ("PIPEDA", "Consent", "Principle 3", True)}


def test_ropa_has_one_row_per_law(governed, cli_runner):
    _laws(governed, "(LGPD, GDPR)")
    _bases(governed, "(LGPD.CONTRATO, GDPR.CONTRACT), shared_with=[Recipient('Hospedagem', country='DE')]")
    ropa = json.loads(cli_runner(["lgpd", "ropa", "--json"])["stdout"])["data"]["ropa"]  # nome antigo do comando
    assert ropa["title"].endswith("(LGPD, art. 37; GDPR, Art. 30)")
    cpf_rows = [r for r in ropa["rows"] if r["entidade"] == "Cliente" and r["coluna"] == "cpf"]
    assert [(r["lei"], r["artigo"], r["transferencia_internacional"]) for r in cpf_rows] == [
        ("LGPD", "art. 7º, V", True), ("GDPR", "Art. 6(1)(b)", False)]


def test_priv09_declared_identifier_in_versioned_files(governed, cli_runner):
    entity = _entity(governed, "raw", "cliente")
    _edit(entity, 'CPF = Column("cpf", str,', 'CPF = Column("cpf", str, rules=[rules.identifier("ssn", r"\\d{3}-\\d{2}-\\d{4}")],')
    _edit(entity, "from shop.governance import Category,", "from shop.data.base import rules\nfrom shop.governance import Category,")
    data = governed / "jobs" / "loja_venda_clear" / "tests" / "dados.csv"
    data.write_text("id,ssn\n1,078-05-1120\n", encoding="utf-8")
    _, findings = _check(cli_runner)
    hit = next(f for f in findings if f["code"] == "PRIV-09")
    assert hit["severity"] == WARN and "ssn" in hit["message"] and "1120" not in json.dumps(findings)


# ---------------------------------------------------------------------------
# glossário
# ---------------------------------------------------------------------------
def test_glossary_policies(governed, cli_runner):
    """O glossário mora na coluna: o mesmo termo com duas definições e termo sem definição são erro."""
    entity = _entity(governed, "clear", "venda")
    _edit(entity, 'Column("id_venda", int, nullable=False)',
          'Column("id_venda", int, nullable=False, term="Venda", definition="Item vendido a um cliente.")')
    _edit(entity, 'Column("valor", Decimal(18, 2))', 'Column("valor", Decimal(18, 2), term="venda", definition="Pedido faturado.")')
    _edit(entity, 'Column("cliente_id", int)', 'Column("cliente_id", int, term="Cliente")')
    code, findings = _check(cli_runner)
    messages = {f["code"]: [] for f in findings}
    for f in findings:
        messages[f["code"]].append(f["message"])
    assert code == 3
    assert any("termo 'venda' com definição diferente" in m for m in messages["GLO-02"])
    assert any("coluna com term e sem definition" in m for m in messages["GLO-03"])
    assert any("sem termo: nome_cliente" in m for m in messages["GLO-01"])


def test_glossary_definition_without_term(governed, cli_runner):
    entity = _entity(governed, "clear", "venda")
    _edit(entity, 'Column("valor", Decimal(18, 2))', 'Column("valor", Decimal(18, 2), definition="Bruto menos desconto.")')
    code, findings = _check(cli_runner)
    assert code == 3
    assert any(f["code"] == "GLO-03" and "coluna com definition e sem term" in f["message"] for f in findings)


def test_every_native_code_is_covered():
    """O auditor confere que todos os códigos nativos têm fixture negativo neste arquivo (CHK-05)."""
    from daedaluspy.policies import default_registry

    source = Path(__file__).read_text(encoding="utf-8")
    native = [p.code for p in default_registry() if p.code.startswith(("GOV-", "PRIV-", "GLO-"))]
    assert len(native) == 19
    missing = [code for code in native if f'"{code}"' not in source]
    assert not missing, missing


def test_company_policy_that_does_not_load_is_an_error(governed, cli_runner):
    """Sem o pacote que a política importa, o check sairia verde sem ter rodado a política."""
    path = governed / "shop" / "governance" / "policies.py"
    path.write_text("import biblioteca_que_falta\n" + path.read_text(encoding="utf-8"), encoding="utf-8")
    result = cli_runner(["check"])
    said = result["stdout"] + result["stderr"]
    assert result["returncode"] != 0 and "policies.py" in said and "biblioteca_que_falta" in said
