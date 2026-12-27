"""
Comandos de LGPD e governança sobre o exemplo examples/vendas, com lake local:
``privacy ropa``, ``privacy subject``, ``retention``, ``audit lake`` e ``governance export``.
"""
import hashlib
import io
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import copy_example, cpf
from tests.test_example_vendas import MASK_KEY, PIPELINE, lib, seed

DATE = "2026-12-18"


@pytest.fixture
def project(tmp_path, monkeypatch):
    root = copy_example(tmp_path, monkeypatch, MASK_KEY)
    yield root
    purge_modules("corp_data")
    purge_modules(PIPELINE)


def _ok(result):
    assert result["returncode"] == 0, f"stdout:\n{result['stdout']}\nstderr:\n{result['stderr']}"
    return result


def _json(result):
    return json.loads(result["stdout"])


@pytest.fixture
def stdin(monkeypatch):
    def feed(text):
        monkeypatch.setattr(sys, "stdin", io.StringIO(text))
    return feed


@pytest.fixture
def lake(project, cli_runner, tmp_path):
    """Exemplo com raw semeado e o pipeline rodado (VendaCliente no clear)."""
    cpfs = seed(project)
    _ok(cli_runner(["run", PIPELINE, "--date", DATE], cwd=project))
    return {"root": project, "lake": tmp_path / "lake" / "datalake", "cpfs": cpfs}


def _listing(folder: Path):
    return {p.relative_to(folder).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(folder.rglob("*")) if p.is_file()}


# ---------------------------------------------------------------------------
# privacy ropa
# ---------------------------------------------------------------------------
class TestRopa:
    def test_complete_ropa_in_html_parquet_and_json(self, project, cli_runner):
        result = _ok(cli_runner(["privacy", "ropa"], cwd=project))
        assert "ROPA COMPLETO: 6 operação(ões)" in result["stdout"]
        folder = project / ".daedaluspy" / "ropa"
        html = (folder / "ropa.html").read_text(encoding="utf-8")
        assert "Rascunho técnico gerado do código; validar com o encarregado" in html
        assert "não parecer jurídico" in html and "Commit:" in html
        table = pq.read_table(folder / "ropa.parquet").to_pylist()
        assert len(table) == 6
        assert {(r["entidade"], r["coluna"], r["atividade"]) for r in table} == {
            ("Cliente", "cpf", "faturamento"), ("Cliente", "nome", "faturamento"), ("Cliente", "nome", "atendimento"),
            ("Cliente", "email", "atendimento"), ("VendaCliente", "nome_cliente", "faturamento"),
            ("ItemNotaFiscal", "cpf_destinatario", "escrituracao_fiscal"),
        }
        row = next(r for r in table if r["coluna"] == "cpf")
        for field in ("organizacao", "encarregado_contato", "categorias_titulares", "categoria_dado", "base_legal",
                      "compartilhamento", "medidas_seguranca", "retencao", "consumidores"):
            assert row[field], field
        assert row["consumidores"] == "VendaCliente, vendas_venda_cliente_clear"
        data = json.loads((folder / "ropa.json").read_text(encoding="utf-8"))
        assert data["status"] == "COMPLETO" and data["notice"].startswith("Rascunho técnico")

    def test_deterministic_rows(self, project, cli_runner):
        first = _json(_ok(cli_runner(["privacy", "ropa", "--json"], cwd=project)))["data"]["ropa"]["rows"]
        second = _json(_ok(cli_runner(["privacy", "ropa", "--json"], cwd=project)))["data"]["ropa"]["rows"]
        assert first == second

    def test_incomplete_with_lgpd_errors_exits_3(self, project, cli_runner):
        org = project / "corp_data" / "governance" / "organization.py"
        org.write_text(org.read_text(encoding="utf-8").split("    ORGANIZATION: Optional")[0]
                       + "    ORGANIZATION: Optional[Organization] = None\n", encoding="utf-8")
        entity = project / "corp_data" / "data" / "clear" / "venda_cliente.py"
        entity.write_text(entity.read_text(encoding="utf-8").replace(
            "self.retention = Retention(years=5, after=self.Columns.DATA_PEDIDO, then=Erasure.ANONYMIZE)",
            "self.retention = None"), encoding="utf-8")
        result = cli_runner(["privacy", "ropa", "--output", "ropa"], cwd=project)
        assert result["returncode"] == 3
        assert "ROPA INCOMPLETO" in result["stdout"] and "PRIV-06 corp_data.VendaCliente" in result["stdout"]
        assert "sem Company.ORGANIZATION" in result["stdout"]
        assert (project / "ropa" / "ropa.html").read_text(encoding="utf-8").count("INCOMPLETO") >= 1


# ---------------------------------------------------------------------------
# privacy subject
# ---------------------------------------------------------------------------
class TestSubject:
    def test_found_in_raw_and_clear_without_value_or_token(self, lake, cli_runner, stdin):
        import hmac

        wanted = lake["cpfs"][0]
        stdin(wanted + "\n")
        result = _ok(cli_runner(["privacy", "subject", "--json"], cwd=lake["root"]))
        data = _json(result)["data"]
        assert data["result"] == "found" and set(data["found"]) == {"Cliente", "VendaCliente"}
        assert data["found"]["VendaCliente"]["rows"] == 3 and data["found"]["Cliente"]["producers"] == []
        assert data["via"]["VendaCliente"] == "cliente_id → Cliente.id_cliente"
        digest = hmac.new(MASK_KEY.encode(), wanted.encode(), hashlib.sha256).hexdigest()  # o miolo do token h1
        for text in (result["stdout"], result["stderr"]):
            assert wanted not in text and digest not in text
        assert "corp_data" in data["libs"] and data["generated_at"] and data["scope"]["partitions_read"]

    def test_text_output_and_not_found(self, lake, cli_runner, stdin):
        stdin(cpf("000000001", formatted=True))
        result = _ok(cli_runner(["privacy", "subject"], cwd=lake["root"]))
        assert "Titular não encontrado" in result["stdout"]

    def test_unreadable_partition_is_incomplete_exit_1(self, lake, cli_runner, stdin):
        bad = lake["lake"] / "clear" / "vendas" / "venda_cliente" / "2026" / "12" / "2026.12.17" / "venda_cliente.parquet"
        bad.parent.mkdir(parents=True)
        bad.write_bytes(b"isto nao e parquet")
        stdin(lake["cpfs"][0])
        result = cli_runner(["privacy", "subject"], cwd=lake["root"])
        assert result["returncode"] == 1
        assert "busca incompleta" in result["stdout"] and "2026.12.17" in result["stdout"]
        assert "não encontrado" not in result["stdout"].replace("NÃO pode ser lido como 'não encontrado'", "")

    def test_without_key_exits_1(self, lake, cli_runner, stdin, monkeypatch):
        monkeypatch.delenv("DATA_MASK_KEY")
        stdin(lake["cpfs"][0])
        result = cli_runner(["privacy", "subject"], cwd=lake["root"])
        assert result["returncode"] == 1 and "chave da máscara" in result["stderr"]

    def test_identifier_only_by_stdin(self, project, cli_runner, stdin):
        value = cpf("123456789")
        for argv in ([value], ["--json", value], [f"--cpf={value}"], ["--cpf", value], ["--email", value]):
            result = cli_runner(["privacy", "subject", *argv], cwd=project)
            assert result["returncode"] == 2 and value not in result["stdout"] + result["stderr"], argv
        stdin("")
        assert cli_runner(["privacy", "subject"], cwd=project)["returncode"] == 2

    def test_no_data_reads_nothing(self, project, cli_runner):
        result = _ok(cli_runner(["privacy", "subject", "--no-data", "--json"], cwd=project))
        rows = {r["entity"]: r for r in _json(result)["data"]["entities"]}
        assert rows["Cliente"]["subject_key"] == "cpf" and rows["VendaCliente"]["subject_key"] == "cliente_id"

    # AUD-22: o identificador é conferido contra o tipo do subject_key antes de qualquer leitura
    @pytest.mark.parametrize("value", ["ana@example.com", "abc", "xyz@exemplo.invalid", "123.456.789-00"])
    def test_identifier_of_no_declared_type_exits_2_without_echo(self, lake, cli_runner, stdin, value):
        for argv in ([], ["--json"]):
            stdin(value)
            result = cli_runner(["privacy", "subject", *argv], cwd=lake["root"])
            assert result["returncode"] == 2, result["stdout"] + result["stderr"]
            text = result["stdout"] + result["stderr"]
            # o invocation_id é um UUID aleatório: "abc" pode cair nele por acaso
            assert value not in re.sub(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "<uuid>", text)
            assert "Titular não encontrado" not in text and "not_found" not in text
            if argv:
                error = _json(result)["errors"][0]
                assert error["code"] == "SUBJECT_IDENTIFIER_INVALID"
                assert "Cliente.cpf (CPF)" in error["where"] and "Nada foi pesquisado" in error["not_done"]
                assert "CPF" in error["fix"]
            elif value == "123.456.789-00":  # malformado (AUD-32): fala do identificador, não do escopo
                assert "parece um CPF, mas o dígito verificador não confere" in text and "Nada foi pesquisado" in text
                assert "confira os dígitos do CPF e mande de novo" in text
                assert "nenhuma entidade do escopo tem subject_key" not in text
            else:
                assert "nenhuma entidade do escopo tem subject_key" in text and "Nada foi pesquisado" in text

    def test_not_found_lists_where_it_searched(self, lake, cli_runner, stdin):
        stdin(cpf("000000001"))
        data = _json(_ok(cli_runner(["privacy", "subject", "--json"], cwd=lake["root"])))["data"]
        assert data["result"] == "not_found" and data["identifier_kind"] == "CPF"
        assert data["searched_in"]["corp_data.Cliente"] == ["cpf"]
        assert data["searched_in"]["corp_data.ItemNotaFiscal"] == ["cpf_destinatario"]
        assert data["searched_in"]["corp_data.VendaCliente"] == ["cliente_id"]
        stdin(cpf("000000001"))
        text = _ok(cli_runner(["privacy", "subject"], cwd=lake["root"]))["stdout"]
        assert "Procurado (CPF) em: corp_data.Cliente (cpf)" in text and "Titular não encontrado: CPF" in text

    def test_subject_by_email_finds_it_where_the_email_is(self, lake, cli_runner, stdin):
        entity = lake["root"] / "corp_data" / "data" / "raw" / "cliente.py"
        entity.write_text(entity.read_text(encoding="utf-8").replace(
            "self.subject_key = self.Columns.CPF", "self.subject_key = self.Columns.EMAIL"), encoding="utf-8")
        stdin("Ana@Example.com")
        result = _ok(cli_runner(["privacy", "subject", "--json"], cwd=lake["root"]))
        assert "ana@example.com" not in result["stdout"].lower()
        data = _json(result)["data"]
        assert data["result"] == "found" and data["identifier_kind"] == "e-mail"
        assert set(data["found"]) == {"Cliente", "VendaCliente"} and data["found"]["Cliente"]["column"] == "email"
        assert data["skipped"] == {
            "corp_data.ItemNotaFiscal": "subject_key cpf_destinatario é CPF; o identificador é e-mail",
            "corp_data.NotaFiscalXml": "arquivo .xml sem coluna pessoal declarada: o conteúdo não é lido"}
        stdin(lake["cpfs"][0])  # o CPF continua valendo: ItemNotaFiscal declara CPF e Cliente tem a coluna cpf
        data = _json(_ok(cli_runner(["privacy", "subject", "--json"], cwd=lake["root"])))["data"]
        assert data["found"]["Cliente"]["column"] == "cpf" and data["via"]["Cliente"] == "token de cpf"

    def test_bad_dates_are_usage_errors(self, project, cli_runner, stdin):
        stdin("x")
        assert cli_runner(["privacy", "subject", "--from", "2026-13-01"], cwd=project)["returncode"] == 2
        stdin("x")
        assert cli_runner(["privacy", "subject", "--from", "2026-12-20", "--to", "2026-12-01"], cwd=project)["returncode"] == 2

    # costura da integração: as mensagens novas em quatro partes e a precedência 2 > 1
    def test_invalid_identifier_beats_missing_key(self, project, cli_runner, stdin, monkeypatch):
        """Identificador que não serve (2) vence a chave ausente (1): ele é conferido antes de ler a chave."""
        monkeypatch.delenv("DATA_MASK_KEY")
        stdin("abc")
        result = cli_runner(["privacy", "subject", "--json"], cwd=project)
        assert result["returncode"] == 2
        error = _json(result)["errors"][0]
        assert error["code"] == "SUBJECT_IDENTIFIER_INVALID"
        assert all(error[part] for part in ("message", "where", "fix", "not_done"))


# ---------------------------------------------------------------------------
# retention
# ---------------------------------------------------------------------------
class TestRetention:
    def test_plan_apply_audit_and_idempotent(self, lake, cli_runner):
        before = _listing(lake["lake"])
        plan = _ok(cli_runner(["retention", "--date", "2032-06-01"], cwd=lake["root"]))
        assert "Plano apenas: nada foi alterado" in plan["stdout"] and _listing(lake["lake"]) == before
        _ok(cli_runner(["retention", "--date", "2032-06-01", "--apply"], cwd=lake["root"]))
        assert _listing(lake["lake"]) != before
        audit = _json(_ok(cli_runner(["audit", "lake", "--date", "2032-06-01", "--json"], cwd=lake["root"])))
        assert not [f for f in audit["data"]["findings"] if f["code"] == "LAKE-04"]
        after = _listing(lake["lake"])
        again = _json(_ok(cli_runner(["retention", "--date", "2032-06-01", "--apply", "--json"], cwd=lake["root"])))
        items = [i for p in again["data"]["plans"] for i in p["items"]]
        changed = [i for i in items if i["action"] not in ("manter", "já anonimizado")]
        assert not changed
        # AUD-29: a partição anonimizada antes aparece como tal no 2º apply (e não é regravada)
        assert {i["status"] for i in items if i["action"] == "já anonimizado"} == {"já estava feito"}
        moved = {k for k in set(after) | set(_listing(lake["lake"])) if not k.startswith("_control/")
                 and after.get(k) != _listing(lake["lake"]).get(k)}
        assert not moved
        saved = json.loads((lake["root"] / ".daedaluspy" / "retention.json").read_text(encoding="utf-8"))
        assert saved["applied"] is True and saved["date_reference"] == "2032-06-01"

    def test_apply_is_recorded_in_run_results(self, lake, cli_runner, monkeypatch):
        """Costura 6: o resultado da retenção vai para o run_results.json (fase retention), por entidade."""
        payload = _json(_ok(cli_runner(["retention", "--select", "tier:clear", "--date", "2032-06-01", "--apply",
                                        "--json"], cwd=lake["root"])))["data"]
        document = json.loads(Path(payload["run_results_path"]).read_text(encoding="utf-8"))
        retention = [r for r in document["results"] if r["phase"] == "retention"]
        assert {r["node"] for r in retention} >= {"VendaCliente"}
        assert "Cliente" not in {r["node"] for r in retention}  # tier:clear não pega o raw
        venda = next(r for r in retention if r["node"] == "VendaCliente")
        assert venda["status"] == "success" and venda["report"]["retention"]["applied"] is True
        assert venda["report"]["retention"]["then"] == "anonymize"
        assert document["metadata"]["invocation_id"]

    def test_selector_grammar_matches_ls(self, project, cli_runner):
        """Costura 2: retention, ropa e audit usam o mesmo seletor do ls (tier:, owner:, interseção)."""
        listed = {n["id"] for n in _json(_ok(cli_runner(["ls", "--select", "tier:raw", "--json"], cwd=project)))["data"]["nodes"]}
        plan = _json(_ok(cli_runner(["retention", "--select", "tier:raw", "--date", "2032-06-01", "--json"],
                                    cwd=project)))["data"]
        planned = {p["entity"] for p in plan["plans"]}
        assert planned == {"Cliente"} and planned <= listed  # só quem declara retenção entra no plano
        both = _json(_ok(cli_runner(["retention", "--select", "tier:raw,Cliente", "--date", "2032-06-01", "--json"],
                                    cwd=project)))["data"]
        assert {p["entity"] for p in both["plans"]} == {"Cliente"}
        none = cli_runner(["privacy", "ropa", "--select", "tier:raw", "--exclude", "tier:raw"], cwd=project)
        assert none["returncode"] == 2

    def test_anonymize_is_redact_never_hmac(self, lake, cli_runner):
        _ok(cli_runner(["retention", "--select", "VendaCliente", "--date", "2032-06-01", "--apply"], cwd=lake["root"]))
        path = next((lake["lake"] / "clear").rglob("*.parquet"))
        assert set(pd.read_parquet(path)["nome_cliente"]) == {"***"}

    def test_legal_hold_keeps_entity_intact(self, lake, cli_runner):
        entity = lake["root"] / "corp_data" / "data" / "clear" / "venda_cliente.py"
        entity.write_text(entity.read_text(encoding="utf-8").replace(
            "then=Erasure.ANONYMIZE)",
            'then=Erasure.ANONYMIZE,\n            legal_hold="Processo 0000000-00.2026 (art. 16, I)")'), encoding="utf-8")
        before = _listing(lake["lake"] / "clear")
        result = _ok(cli_runner(["retention", "--select", "VendaCliente", "--date", "2032-06-01", "--apply"],
                                cwd=lake["root"]))
        assert "RETIDO" in result["stdout"] and "retido" in result["stdout"]
        assert _listing(lake["lake"] / "clear") == before

    def test_unknown_entity_is_usage_error(self, project, cli_runner):
        result = cli_runner(["retention", "--select", "Nada", "--date", "2026-12-20"], cwd=project)
        assert result["returncode"] == 2 and "VendaCliente" in result["stderr"]


# ---------------------------------------------------------------------------
# audit lake
# ---------------------------------------------------------------------------
def _valid_audit(payload):
    """``audit_lake.json`` confere com o schema publicado em ``daedaluspy/schemas/`` (UX-27)."""
    import jsonschema

    from daedaluspy.project.artifacts import load_schema

    jsonschema.validate(payload, load_schema("audit_lake"))
    return payload


class TestAuditLake:
    def test_prefix_says_nothing_about_the_entities_outside_it(self, lake, cli_runner):
        run = ["audit", "lake", "--date", DATE, "--json", "--prefix"]
        inside = _json(cli_runner([*run, "clear/vendas/venda_cliente"], cwd=lake["root"]))["data"]["findings"]
        assert not [f for f in inside if f["code"] == "LAKE-01"]

    def test_clean_lake(self, lake, cli_runner):
        result = _ok(cli_runner(["audit", "lake", "--date", DATE], cwd=lake["root"]))
        assert "audit lake: 0 erro(s)" in result["stdout"]
        saved = json.loads((lake["root"] / ".daedaluspy" / "audit_lake.json").read_text(encoding="utf-8"))
        assert _valid_audit(saved)["metadata"]["command"].startswith("audit")

    def test_orphan_drift_marker_and_read_only(self, lake, cli_runner):
        root = lake["lake"]
        (root / "raw" / "planilhas").mkdir(parents=True)
        (root / "raw" / "planilhas" / "clientes_exportados.csv").write_text("a,b\n1,2\n", encoding="utf-8")
        day = root / "raw" / "meuerp" / "cliente" / "2026" / "12" / "2026.12.17"
        day.mkdir(parents=True)
        (day / "cliente.csv").write_text("id_cliente,cpf,nome,email,uf,data_cadastro,renda\n", encoding="utf-8")
        clear = root / "clear" / "vendas" / "venda_cliente" / "2026" / "12" / "2026.12.16"
        clear.mkdir(parents=True)
        good = next((root / "clear").rglob("2026.12.18/*.parquet"))
        pd.read_parquet(good).to_parquet(clear / "venda_cliente.parquet")  # gravado sem a lib: sem marcador
        before = _listing(root)
        result = cli_runner(["audit", "lake", "--date", DATE, "--json"], cwd=lake["root"])
        assert result["returncode"] == 3
        saved = json.loads((lake["root"] / ".daedaluspy" / "audit_lake.json").read_text(encoding="utf-8"))
        assert _valid_audit(saved)["findings"] == _json(result)["data"]["findings"]
        findings = _json(result)["data"]["findings"]
        codes = {(f["code"], f["severity"]) for f in findings}
        assert {("LAKE-02", "error"), ("LAKE-03", "error"), ("LAKE-05", "error")} <= codes
        assert any(f["code"] == "LAKE-03" and "renda" in f["message"] for f in findings)
        assert _listing(root) == before  # somente leitura (AUD-03)
        for finding in findings:
            assert set(finding) >= {"code", "severity", "path", "entity", "message"}
        lake05 = [f for f in findings if f["code"] == "LAKE-05"]
        assert lake05 and all(f["column"] for f in lake05)  # AUD-28: um achado por coluna, com a coluna
        text = cli_runner(["audit", "lake", "--date", DATE], cwd=lake["root"])["stdout"]
        assert all(f"LAKE-05  corp_data.VendaCliente.{f['column']}: coluna pessoal" in text for f in lake05)

    def test_lake05_text_names_the_column(self):
        """AUD-28: duas colunas pessoais no mesmo arquivo são duas linhas diferentes, cada uma com a coluna."""
        from daedaluspy.governance.audit import ERROR, LakeFinding

        found = [LakeFinding("LAKE-05", ERROR, "coluna pessoal sem o marcador de máscara", path="clear/x.parquet",
                             lib="corp", entity="Cliente", column=column) for column in ("cpf", "nome")]
        lines = [f.format().splitlines()[0] for f in found]
        assert lines == ["ERRO  LAKE-05  corp.Cliente.cpf: coluna pessoal sem o marcador de máscara",
                         "ERRO  LAKE-05  corp.Cliente.nome: coluna pessoal sem o marcador de máscara"]

    def test_mixed_key_ids_warn(self, lake, cli_runner, monkeypatch):
        monkeypatch.setenv("DATA_MASK_KEY", "outra-chave-do-exemplo-com-16")
        seed(lake["root"], day=__import__("datetime").datetime(2026, 12, 19))
        _ok(cli_runner(["run", PIPELINE, "--date", "2026-12-19"], cwd=lake["root"]))
        data = _json(_ok(cli_runner(["audit", "lake", "--date", "2026-12-19", "--json"], cwd=lake["root"])))["data"]
        assert any(f["code"] == "LAKE-06" for f in data["findings"])

    def test_legacy_token_format_warns(self, lake, cli_runner):
        """Parquet com HMAC sem ``daedalus.mask_format`` (token antigo, sem verificador) vira LAKE-07."""
        good = next((lake["lake"] / "clear").rglob("2026.12.18/*.parquet"))
        clean = _json(_ok(cli_runner(["audit", "lake", "--date", DATE, "--json"], cwd=lake["root"])))["data"]
        assert not [f for f in clean["findings"] if f["code"] == "LAKE-07"]
        table = pq.read_table(good)
        metadata = {k: v for k, v in table.schema.metadata.items() if k != b"daedalus.mask_format"}
        pq.write_table(table.replace_schema_metadata(metadata), good)
        data = _json(_ok(cli_runner(["audit", "lake", "--date", DATE, "--json"], cwd=lake["root"])))["data"]
        legacy = [f for f in data["findings"] if f["code"] == "LAKE-07"]
        assert legacy and "formato anterior" in legacy[0]["message"] and legacy[0]["severity"] == "warn"

    def test_max_files_marks_partial(self, lake, cli_runner):
        data = _json(_ok(cli_runner(["audit", "lake", "--max-files", "1", "--json"], cwd=lake["root"])))["data"]
        assert data["summary"]["partial"] is True and any(f["code"] == "LAKE-09" for f in data["findings"])

    def test_selector_never_makes_declared_raw_an_orphan(self, lake, cli_runner):
        """Costura 2: órfão é arquivo sem entidade no projeto inteiro, seja qual for o --select."""
        clear_only = cli_runner(["audit", "lake", "--select", "tier:clear", "--date", DATE, "--json"], cwd=lake["root"])
        data = _json(_ok(clear_only))["data"]
        assert not [f for f in data["findings"] if f["code"] == "LAKE-02"]  # o raw de Cliente e Pedido é declarado
        assert {f["entity"] for f in data["findings"] if f["entity"]} <= {"VendaCliente", "ItemNotaFiscal"}
        orphan = lake["lake"] / "raw" / "planilhas" / "exportada.csv"
        orphan.parent.mkdir(parents=True)
        orphan.write_text("a,b\n1,2\n", encoding="utf-8")
        for select in ("tier:clear", "tier:raw", "VendaCliente"):  # órfão aparece com qualquer seletor
            result = cli_runner(["audit", "lake", "--select", select, "--date", DATE, "--json"], cwd=lake["root"])
            assert result["returncode"] == 3, select
            orphans = [f["path"] for f in _json(result)["data"]["findings"] if f["code"] == "LAKE-02"]
            # o nome do órfão sai *** (pode ser nome de origem com dado pessoal, AUD-36)
            assert orphans == ["raw/planilhas/***.csv"], (select, orphans)

    def test_declared_entities_of_other_libs_are_not_orphans(self, lake):
        """Duas libs no mesmo container: o arquivo da outra lib não é órfão, e o container é listado uma vez."""
        from daedaluspy.governance.audit import LakeAudit
        from daedaluspy.project.discovery import importable

        with importable(lake["root"]):
            from corp_data.data.clear.venda_cliente import VendaCliente
            from corp_data.data.raw.cliente import Cliente

            from tests.cli_fixtures import local_lake

            client, _key = local_lake("corp_data")
            day = datetime(2026, 12, 18)
            selected = [("corp_data", VendaCliente(day))]
            alone = LakeAudit(selected, lambda _entity: client, day.date()).run()
            assert {f.path.split("/")[1] for f in alone.findings if f.code == "LAKE-02"} >= {"meuerp"}
            declared = selected + [("outra_lib", Cliente(day))]
            together = LakeAudit(selected, lambda _entity: client, day.date(), declared=declared).run()
            assert not [f for f in together.findings if f.code == "LAKE-02" and "/meuerp/cliente/" in f"/{f.path}"]
            assert len(together.scanned) == 1

    def test_reference_date_is_explicit(self, lake, cli_runner):
        """Costura 3: sem --date, a data de hoje (UTC) aparece no texto e no JSON, com a origem."""
        today = datetime.now(timezone.utc).date().isoformat()
        text = _ok(cli_runner(["audit", "lake"], cwd=lake["root"]))["stdout"]
        assert f"data de referência: {today} (hoje, UTC: sem --date" in text
        saved = _valid_audit(json.loads((lake["root"] / ".daedaluspy" / "audit_lake.json").read_text(encoding="utf-8")))
        assert saved["date_reference"] == today and saved["date_reference_source"] == "today_utc"
        fixed = _json(_ok(cli_runner(["audit", "lake", "--date", DATE, "--json"], cwd=lake["root"])))["data"]
        assert fixed["date_reference"] == DATE and fixed["date_reference_source"] == "flag"
        text = _ok(cli_runner(["audit", "lake", "--date", DATE], cwd=lake["root"]))["stdout"]
        assert f"data de referência: {DATE} (--date)" in text


# ---------------------------------------------------------------------------
# governance export
# ---------------------------------------------------------------------------
class TestExport:
    def test_eight_tables_counts_and_idempotent(self, lake, cli_runner, tmp_path):
        from daedaluspy.project.project import Project

        _ok(cli_runner(["audit", "lake", "--date", DATE], cwd=lake["root"]))
        _ok(cli_runner(["retention", "--select", "VendaCliente", "--date", "2032-06-01", "--apply"], cwd=lake["root"]))
        target = tmp_path / "gov"
        first = _json(_ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20", "--json"],
                                     cwd=lake["root"])))["data"]
        assert set(first["counts"]) == {"gov_entity", "gov_column", "gov_lineage", "gov_policy_finding", "gov_run",
                                        "gov_quality", "gov_quality_score", "gov_drift", "gov_glossary"}
        graph = Project.load(lake["root"]).graph
        purge_modules("corp_data")
        assert first["counts"]["gov_entity"] == len(graph.entities)
        assert first["counts"]["gov_column"] == sum(len(i.instance.columns()) for i in graph.entities.values())
        assert first["counts"]["gov_run"] > 0
        files = sorted(p.relative_to(target).as_posix() for p in target.rglob("*.parquet"))
        assert len(files) == 9 and all("snapshot_date=2026-12-20" in f for f in files)
        _ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20"], cwd=lake["root"]))
        assert sorted(p.relative_to(target).as_posix() for p in target.rglob("*.parquet")) == files
        column = pq.read_table(target / "gov_column" / "snapshot_date=2026-12-20" / "gov_column.parquet")
        assert set(column.column("schema_version").to_pylist()) == {"1"}
        types = {f.name: str(f.type) for f in column.schema}
        assert types["personal"] == "bool" and types["position"] == "int64"
        glossary = pq.read_table(target / "gov_glossary" / "snapshot_date=2026-12-20" / "gov_glossary.parquet").to_pylist()
        assert any(r["term"] == "Valor líquido" and r["column"] == "valor_liquido" for r in glossary)

        # Costura 3: uma só linhagem, a do grafo do projeto (a mesma do ls/lineage).
        lineage = pq.read_table(target / "gov_lineage" / "snapshot_date=2026-12-20" / "gov_lineage.parquet").to_pylist()
        assert {(r["source"], r["target"], r["kind"], r["source_name"]) for r in lineage} == {
            (e.source, e.target, e.kind, e.name) for e in graph.edges
        }
        # Costura 6: a qualidade vem do ValidationReport gravado no run_results; a retenção também.
        quality = pq.read_table(target / "gov_quality" / "snapshot_date=2026-12-20" / "gov_quality.parquet").to_pylist()
        rules = {r["rule"] for r in quality if r["entity"] == "VendaCliente"}
        assert {"primary_key unique", "liquido_nao_passa_bruto"} <= rules
        assert all(r["status"] == "passed" for r in quality)
        runs = pq.read_table(target / "gov_run" / "snapshot_date=2026-12-20" / "gov_run.parquet").to_pylist()
        assert any(r["source"] == "retention" and r["step"] == "VendaCliente" and "anonimizar" in r["message"]
                   for r in runs)
        assert any(r["source"] == "pipeline" and r["pipeline"] == PIPELINE for r in runs)

    def test_snapshot_date_is_explicit(self, project, cli_runner, tmp_path):
        """Costura 3: sem --date, o snapshot é de hoje (UTC) e a saída diz isso; o JSON grava a origem."""
        today = datetime.now(timezone.utc).date().isoformat()
        text = _ok(cli_runner(["governance", "export", "--to", str(tmp_path / "gov"), "--dry-run"], cwd=project))
        assert f"snapshot {today} (hoje, UTC: sem --date" in text["stdout"]
        data = _json(_ok(cli_runner(["governance", "export", "--to", str(tmp_path / "gov"), "--date", "2026-12-20",
                                     "--dry-run", "--json"], cwd=project)))["data"]
        assert data["date_reference"] == data["snapshot_date"] == "2026-12-20"
        assert data["date_reference_source"] == "flag"
        data = _json(_ok(cli_runner(["governance", "export", "--to", str(tmp_path / "gov"), "--dry-run", "--json"],
                                    cwd=project)))["data"]
        assert data["snapshot_date"] == today and data["date_reference_source"] == "today_utc"

    def test_select_limits_code_tables(self, project, cli_runner, tmp_path):
        target = tmp_path / "gov"
        data = _json(_ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20",
                                     "--select", "tier:raw", "--json"], cwd=project)))["data"]
        entities = pq.read_table(target / "gov_entity" / "snapshot_date=2026-12-20" / "gov_entity.parquet").to_pylist()
        assert {r["tier"] for r in entities} == {"raw"} and data["counts"]["gov_entity"] == len(entities)

    def test_dry_run_and_missing_sources_warn(self, project, cli_runner, tmp_path):
        result = _ok(cli_runner(["governance", "export", "--to", str(tmp_path / "gov"), "--dry-run"], cwd=project))
        assert "Nada foi gravado" in result["stdout"] and not (tmp_path / "gov").exists()
        assert "rode 'daedaluspy audit lake'" in result["stderr"]

    def test_first_seen_survives_snapshots(self, project, cli_runner, tmp_path):
        entity = project / "corp_data" / "data" / "clear" / "venda_cliente.py"
        text = entity.read_text(encoding="utf-8")
        assert '            term="UF",\n' in text
        entity.write_text(text.replace('            term="UF",\n', "", 1), encoding="utf-8")  # GLO-03: definição sem termo
        target = tmp_path / "gov"
        _ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-19"], cwd=project))
        _ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20"], cwd=project))
        rows = pq.read_table(target / "gov_policy_finding" / "snapshot_date=2026-12-20" / "gov_policy_finding.parquet")
        assert "GLO-03" in rows.column("code").to_pylist()
        assert set(rows.column("first_seen").to_pylist()) == {"2026-12-19"}


def test_lake_helper_import(project):
    with lib(project) as (client, *_):
        assert client is not None
