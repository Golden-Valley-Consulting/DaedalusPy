"""``privacy erase``, ``privacy incident`` e ``privacy ripd`` sobre o exemplo examples/vendas."""
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import polars as pl
import pytest

from daedaluspy.governance import records
from daedaluspy.governance.erase import SubjectErasure
from daedaluspy.lib_template.governance.types import CCPA, GDPR, LGPD
from tests.governance_helpers import TEMPLATE_LIB, cpf
from tests.test_privacy_commands import _json, _listing, _ok, lake, lib, project, stdin  # noqa: F401 - fixtures


def _erase(cli_runner, lake, stdin, *args):  # noqa: F811
    stdin(lake["cpfs"][0])
    result = cli_runner(["privacy", "erase", *args], cwd=lake["root"])
    assert lake["cpfs"][0] not in result["stdout"] + result["stderr"]
    return result


def _found(cli_runner, lake, stdin):  # noqa: F811
    stdin(lake["cpfs"][0])
    return set(_json(cli_runner(["privacy", "subject", "--json"], cwd=lake["root"]))["data"]["found"])


def _edit(path, old, new):
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new), encoding="utf-8")


class TestErase:
    def test_plan_changes_nothing_and_shows_the_bases(self, lake, cli_runner, stdin):  # noqa: F811
        before = _listing(lake["lake"])
        result = _ok(_erase(cli_runner, lake, stdin))
        assert "Plano apenas" in result["stdout"] and "LGPD:" in result["stdout"]
        # a entidade derivada vem antes da que ela aponta
        assert result["stdout"].index("corp_data.VendaCliente ") < result["stdout"].index("corp_data.Cliente ")
        assert _listing(lake["lake"]) == before and not (lake["root"] / ".daedaluspy" / "erase").exists()

    def test_apply_removes_only_the_subject_and_records(self, lake, cli_runner, stdin):  # noqa: F811
        path = next((lake["lake"] / "raw").rglob("cliente.*"))
        read = pd.read_csv if path.suffix == ".csv" else pd.read_parquet
        before = len(read(path))
        result = _ok(_erase(cli_runner, lake, stdin, "--apply", "--request", "SAC-1", "--then", "delete"))
        assert "concluído" in result["stdout"] and "sistema de origem" in result["stdout"]
        assert _found(cli_runner, lake, stdin) == set() and len(read(path)) == before - 1
        (control,) = (lake["lake"] / "_control" / "erase" / "SAC-1").glob("*.Cliente.json")
        record = json.loads(control.read_text(encoding="utf-8"))
        assert record["request"] == "SAC-1" and record["rows"] == 1
        (saved,) = (lake["root"] / ".daedaluspy" / "erase").glob("SAC-1_*.json")
        for file in (*(lake["lake"] / "_control").rglob("*.json"), saved):
            text = file.read_text(encoding="utf-8")
            assert lake["cpfs"][0] not in text and "h1:" not in text
        stdin(lake["cpfs"][1])  # os outros titulares continuam lá
        assert _json(cli_runner(["privacy", "subject", "--json"], cwd=lake["root"]))["data"]["result"] == "found"
        assert _ok(cli_runner(["audit", "lake", "--date", "2026-12-18"], cwd=lake["root"]))

    def test_default_action_is_the_retention_one_and_repeats_safely(self, lake, cli_runner, stdin):  # noqa: F811
        first = _json(_ok(_erase(cli_runner, lake, stdin, "--keep", "Cliente=contrato ativo", "--apply", "--request", "A", "--json")))
        items = {i["entity"]: i for i in first["data"]["libs_result"]["corp_data"]["items"]}
        assert items["VendaCliente"]["action"] == "anonimizar linhas" and items["VendaCliente"]["status"] == "feito"
        assert items["Cliente"]["action"] == "retido" and "contrato ativo" in items["Cliente"]["reason"]
        path = next((lake["lake"] / "clear").rglob("*.parquet"))
        names = pd.read_parquet(path)["nome_cliente"]
        assert (names == "***").sum() == items["VendaCliente"]["rows"] < len(names)
        before = path.read_bytes()
        again = _json(_ok(_erase(cli_runner, lake, stdin, "--keep", "Cliente=contrato ativo", "--apply", "--request", "A", "--json")))
        items = {i["entity"]: i for i in again["data"]["libs_result"]["corp_data"]["items"]}
        assert items["VendaCliente"]["status"] == "já estava feito" and path.read_bytes() == before

    def test_legal_hold_is_kept(self, lake, cli_runner, stdin):  # noqa: F811
        _edit(lake["root"] / "corp_data" / "data" / "clear" / "venda_cliente.py", "then=Erasure.ANONYMIZE)",
              'then=Erasure.ANONYMIZE, legal_hold="Processo 1")')
        before = _listing(lake["lake"] / "clear")
        result = _ok(_erase(cli_runner, lake, stdin, "--apply", "--request", "A"))
        assert "legal_hold: Processo 1" in result["stdout"] and _listing(lake["lake"] / "clear") == before

    def test_unreadable_partition_ends_incomplete(self, lake, cli_runner, stdin):  # noqa: F811
        bad = lake["lake"] / "clear" / "vendas" / "venda_cliente" / "2026" / "12" / "2026.12.17" / "venda_cliente.parquet"
        bad.parent.mkdir(parents=True)
        bad.write_bytes(b"isto nao e parquet")
        result = _erase(cli_runner, lake, stdin, "--apply", "--request", "A")
        assert result["returncode"] == 1 and "incompleto" in result["stdout"] and "2026.12.17" in result["stdout"]
        # o Cliente espera: sem ele, a partição ilegível nunca mais seria ligada ao titular
        assert "espera VendaCliente" in result["stdout"] and "Cliente" in _found(cli_runner, lake, stdin)

    def test_write_failure_stops_and_says_what_was_done(self, lake, cli_runner, stdin, monkeypatch):  # noqa: F811
        import daedaluspy.governance.erase as erase

        def broken(*_args):
            raise OSError("disco")

        monkeypatch.setattr(erase, "_store", broken)
        before = _listing(lake["lake"])
        result = _erase(cli_runner, lake, stdin, "--apply", "--request", "A")
        assert result["returncode"] == 1 and "FALHOU" in result["stdout"] and "não feito" in result["stdout"]
        assert _listing(lake["lake"]) == before

    def test_not_found(self, lake, cli_runner, stdin):  # noqa: F811
        stdin(cpf("000000001"))
        result = _ok(cli_runner(["privacy", "erase"], cwd=lake["root"]))
        assert "O titular não aparece" in result["stdout"]

    @pytest.mark.parametrize("args", [
        ["--apply"], ["--apply", "--request", cpf("123456789")], ["--apply", "--request", "../x"], ["--keep", "Cliente"],
        ["--keep", "Nada=motivo"], [cpf("123456789")], ["--cpf", cpf("123456789")],
    ])
    def test_usage_errors_do_not_echo(self, project, cli_runner, stdin, args):  # noqa: F811
        stdin(cpf("987654321"))
        result = cli_runner(["privacy", "erase", *args], cwd=project)
        assert result["returncode"] == 2 and cpf("123456789") not in result["stdout"] + result["stderr"]


def _delta_person():
    pytest.importorskip("deltalake")
    from daedaluspy.lib_template.data import base
    from daedaluspy.lib_template.governance import Category, Personal

    class Pessoa(base.BaseEntity):
        class Columns:
            ID = base.Column("id", int)
            CPF = base.Column("cpf", str, personal=Personal(Category.IDENTIFIER))

        def __init__(self):
            self.data_layer = base.DataLayerOptions.RAW
            self.path_prefix, self.filename = "erp", "pessoa"
            self.file_handler = base.HandlerFactory.get_file_handler("delta")
            self.storage_provider = base.AzureStorageProvider(container="datalake")
            self.save_by = base.SaveByTable()
            self.primary_key = (self.Columns.ID,)
            self.subject_key = self.Columns.CPF

    return base, Pessoa


def test_erase_in_a_delta_table_also_purges_the_history(tmp_path):
    from daedaluspy.lib_template.governance import MaskKey

    base, Pessoa = _delta_person()
    client = base.LocalContainer(tmp_path, "datalake") if hasattr(base, "LocalContainer") else pytest.skip("sem LocalContainer")
    key = MaskKey("chave-de-teste-0123456789", origin="teste")
    people = [cpf("123456789"), cpf("987654321")]
    Pessoa().write_data_by_table(pl.DataFrame({"id": [1, 2], "cpf": people}), client, key)
    job = SubjectErasure([Pessoa()], lambda _e: client, key, TEMPLATE_LIB)
    report = job.apply(people[0], "A")
    assert report.ok, report.error
    assert Pessoa().read_data_by_table(client, key)["id"].to_list() == [2]
    files = [f for f in (tmp_path / "datalake").rglob("*.parquet")]
    assert files and all(people[0] not in pl.read_parquet(f)["cpf"].to_list() for f in files)


def test_table_of_another_system_is_only_read(tmp_path):
    from daedaluspy.lib_template.governance import MaskKey

    base, Pessoa = _delta_person()
    folder = tmp_path / "datalake" / "raw" / "erp" / "pessoa"
    folder.mkdir(parents=True)
    people = [cpf("123456789"), cpf("987654321")]
    pl.DataFrame({"id": [1, 2], "cpf": people}).write_delta(str(folder))
    client, key = base.LocalContainer(tmp_path, "datalake"), MaskKey("chave-de-teste-0123456789", origin="teste")
    report = SubjectErasure([Pessoa()], lambda _e: client, key, TEMPLATE_LIB).apply(people[0], "A")
    assert not report.ok and "outro sistema" in report.items[0].reason
    assert pl.read_delta(str(folder)).height == 2


class TestIncident:
    OPEN = ("privacy", "incident", "--id", "INC-1", "--entities", "Cliente")

    def _path(self, project):  # noqa: F811
        return project / "privacy" / "incidents" / "INC-1.json"

    def _answer(self, path, **answers):
        record = json.loads(path.read_text(encoding="utf-8"))
        record["respostas"].update(answers)
        path.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")

    def test_open_answer_and_close(self, project, cli_runner):  # noqa: F811
        now = datetime.now().astimezone()
        opened = cli_runner([*self.OPEN, "--downstream", "--discovered", (now - timedelta(hours=1)).isoformat()], cwd=project)
        assert opened["returncode"] == 0 and "em aberto" in opened["stdout"] and "ANPD até" in opened["stdout"]
        path = self._path(project)
        record = json.loads(path.read_text(encoding="utf-8"))
        assert {e["entidade"] for e in record["dados"]} == {"Cliente", "VendaCliente"}
        assert "cpf" in record["dados"][0]["colunas"]
        stamp = now.isoformat(timespec="minutes")
        self._answer(path, descricao="Acesso indevido", ocorrido_em=stamp, causa="Senha fraca", titulares_afetados=3,
                     medidas_de_seguranca_antes="Máscara", medidas_tomadas="Troca de senha", riscos_aos_titulares="Fraude",
                     risco_relevante=True, justificativa_do_risco="CPF exposto", comunicado_autoridade_em=stamp,
                     comunicado_titulares_em=stamp, encerrado_em=stamp)
        closed = _ok(cli_runner(["privacy", "incident", "--id", "INC-1"], cwd=project))
        assert "completo" in closed["stdout"]
        text = path.with_suffix(".md").read_text(encoding="utf-8")
        assert "**COMPLETO**" in text and "Acesso indevido" in text and "15/2024" in text
        _ok(cli_runner(["privacy", "incident", "--check"], cwd=project))

    def test_overdue(self, project, cli_runner):  # noqa: F811
        cli_runner([*self.OPEN, "--discovered", "2026-01-05T10:00"], cwd=project)
        result = cli_runner(["privacy", "incident", "--check"], cwd=project)
        assert result["returncode"] == 3 and "comunicar ANPD venceu em 08/01/2026" in result["stdout"]
        self._answer(self._path(project), risco_relevante=False)
        assert "venceu" not in cli_runner(["privacy", "incident", "--check"], cwd=project)["stdout"]
        self._answer(self._path(project), risco_relevante=True, comunicado_autoridade_em="2026-02-01", comunicado_titulares_em="2026-02-01")
        assert "motivo_da_demora" in cli_runner(["privacy", "incident", "--check"], cwd=project)["stdout"]

    def test_personal_value_in_the_answers_is_refused_without_echo(self, project, cli_runner):  # noqa: F811
        cli_runner([*self.OPEN, "--discovered", "2026-01-05T10:00"], cwd=project)
        self._answer(self._path(project), descricao=f"vazou {cpf('123456789', formatted=True)}")
        result = cli_runner(["privacy", "incident", "--id", "INC-1"], cwd=project)
        assert result["returncode"] == 3 and "respostas.descricao" in result["stderr"]
        assert cpf("123456789", formatted=True) not in result["stdout"] + result["stderr"]

    @pytest.mark.parametrize("args", [
        [], ["--id", "a/b"], ["--id", "N"], ["--id", "N", "--discovered", "ontem", "--entities", "Cliente"],
        ["--id", "N", "--discovered", "2999-01-01", "--entities", "Cliente"], ["--check", "--id", "N"],
        ["--id", "N", "--discovered", "2026-01-01", "--entities", "NotaFiscalXml"],
    ])
    def test_usage_errors(self, project, cli_runner, args):  # noqa: F811
        assert cli_runner(["privacy", "incident", *args], cwd=project)["returncode"] == 2
        assert not (project / "privacy").exists()

    def test_discovery_date_does_not_move(self, project, cli_runner):  # noqa: F811
        cli_runner([*self.OPEN, "--discovered", "2026-01-05T10:00"], cwd=project)
        assert cli_runner([*self.OPEN, "--discovered", "2026-01-09T10:00"], cwd=project)["returncode"] == 2


def test_deadlines_by_law():
    friday = datetime(2026, 12, 18, 9, 0, tzinfo=timezone.utc).astimezone()
    found = records.incident_deadlines([LGPD, GDPR, CCPA], friday)
    by = {(d.law, d.to): d.until for d in found}
    assert by[("LGPD", "ANPD")].date().isoformat() == "2026-12-23"  # seg, ter, qua
    assert by[("GDPR", "autoridade")] == friday + timedelta(hours=72)
    assert by[("GDPR", "titulares")] is None and by[("CCPA", "autoridade e titulares")] is None


class TestRipd:
    ANSWERS = {
        "descricao_do_tratamento": "Venda", "metodologia_de_coleta": "Cadastro", "necessidade_e_proporcionalidade": "Mínimo",
        "partes_consultadas": "Comercial", "parecer_do_encarregado": "Favorável", "aprovado_por_papel": "Diretoria",
        "aprovado_em": "2026-12-20",
        "riscos": [{"risco": "Acesso indevido", "probabilidade": "baixa", "impacto": "alta", "medidas": "Máscara",
                    "risco_residual": "baixa"}],
    }

    def test_draft_answer_complete_and_review_when_the_code_changes(self, project, cli_runner):  # noqa: F811
        first = cli_runner(["privacy", "ripd"], cwd=project)
        assert first["returncode"] == 0 and "incompleto" in first["stdout"]
        assert cli_runner(["privacy", "ripd", "--check"], cwd=project)["returncode"] == 3
        paths = sorted((project / "privacy" / "ripd").glob("*.json"))
        assert paths
        for path in paths:
            record = json.loads(path.read_text(encoding="utf-8"))
            record["respostas"] = {**self.ANSWERS, "versao_aprovada": record["versao_do_tratamento"]}
            path.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
        done = _ok(cli_runner(["privacy", "ripd"], cwd=project))
        assert "incompleto" not in done["stdout"]
        assert "Acesso indevido" in paths[0].with_suffix(".md").read_text(encoding="utf-8")
        _edit(project / "corp_data" / "data" / "clear" / "venda_cliente.py", "Retention(years=5", "Retention(years=6")
        changed = cli_runner(["privacy", "ripd", "--check"], cwd=project)
        assert changed["returncode"] == 3 and "mudou no código" in changed["stdout"]

    def test_status_lists_each_gap(self):
        record = {"versao_do_tratamento": "x", "respostas": {**self.ANSWERS, "versao_aprovada": "x", "aprovado_em": "ontem",
                                                             "riscos": [{"risco": "R", "probabilidade": "enorme"}, "texto"]}}
        missing = " ".join(records.ripd_status(record).missing)
        for part in ("riscos[1].medidas", "riscos[1].probabilidade", "riscos[2]", "aprovado_em"):
            assert part in missing

    def test_attention_points(self):
        entry = {"entidade": "E", "sensiveis": ["saude"], "transferencia": ["LGPD"], "compartilhamento": ["Banco (US)"],
                 "retencao": None, "bases": []}
        assert len(records.attention_points([entry], ["E"])) == 6


def test_broken_json_says_the_line(tmp_path):
    path = tmp_path / "x.json"
    path.write_text("{\n nada", encoding="utf-8")
    with pytest.raises(Exception, match="linha 2"):
        records.load_record(path)


def test_erase_refuses_when_the_two_reads_differ():
    entity = SimpleNamespace(name="E", retention=None)
    job = SubjectErasure.__new__(SubjectErasure)
    job.then, job.keep = None, {}
    job._rows = lambda *_: (pd.DataFrame({"a": [1, 2]}), b"", pd.Series([True, True]))
    item = job._item(entity, SimpleNamespace(entity="E", path="p", rows=1, source="p", wanted={}))
    assert item.action == "impossível" and "contagem" in item.reason
