"""
AUD-29: ``Erasure.ANONYMIZE`` falha fechado, como a leitura (AUD-20).

A retenção dizia "[feito]" e saía com 0, mas só apagava as colunas pessoais declaradas: telefone
e CPF de colunas fora do contrato continuavam abertos no raw, o ``cpf`` repetido virava ``cpf.1``
aberto e um segundo ``--apply`` respondia "nada vencido". Agora toda coluna fora do contrato vira
``***``, o job relê o que gravou e confere, a partição já anonimizada é "já anonimizado" e arquivo
não tabular falha com a correção (``Erasure.DELETE``) em vez de fingir que fez.
"""
import json
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pytest

from daedaluspy.governance import retention as R
from daedaluspy.governance.retention import RetentionFailed, run_retention
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
)
from daedaluspy.lib_template.governance import (
    LGPD,
    Category,
    Erasure,
    Personal,
    Purpose,
    Retention,
)
from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import TEMPLATE_LIB, copy_example, cpf

KEY = "chave-de-teste-com-mais-de-16"
FATURAMENTO = Purpose("Emitir nota fiscal", legal_basis=LGPD.CONTRATO)
REFERENCE = date(2026, 12, 18)  # corte de 1 ano: 2025-12-18
DAY = datetime(2026, 12, 16)

CPF_OLD = cpf("739182645")
CPF_OLD_FMT = cpf("739182645", formatted=True)
CPF_KEPT = cpf("012345678")  # zero à esquerda: a linha que fica tem de voltar igual
PHONE = "+55 11 98765-4321"
EMAIL = "canario.retencao@example.com"


# a retenção não lê nem grava pela máscara: nenhum teste aqui precisa de chave


class _Pessoa(BaseEntity):
    """Cadastro de pessoas: anonimiza a linha 1 ano depois do cadastro."""

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
        NOME = Column("nome", str, personal=Personal(Category.IDENTIFICATION, purposes=[FATURAMENTO]))
        UF = Column("uf", str)
        DATA_CADASTRO = Column("data_cadastro", date)

    root = "."

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "pessoa"
        self.filename = "pessoa"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = LocalStorageProvider(_Pessoa.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.subject_key = self.Columns.CPF
        self.retention = Retention(years=1, after=self.Columns.DATA_CADASTRO, then=Erasure.ANONYMIZE)


class _PessoaArquivo(_Pessoa):
    """A mesma entidade, mas o prazo conta pela data da partição (o arquivo inteiro vence)."""

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.path_prefix = "pessoa_arquivo"
        self.retention = Retention(years=1, then=Erasure.ANONYMIZE)


class _PessoaParquet(_Pessoa):
    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.path_prefix = "pessoa_parquet"
        self.file_handler = HandlerFactory.get_file_handler("parquet")


class _NotaJson(_Pessoa):
    """Arquivo não tabular: não dá para anonimizar coluna a coluna."""

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.path_prefix = "nota_json"
        self.filename = "nota"
        self.file_handler = HandlerFactory.get_file_handler("json")
        self.retention = Retention(years=1, then=Erasure.ANONYMIZE)


class _NotaXmlPorLinha(_NotaJson):
    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.path_prefix = "nota_xml"
        self.file_handler = HandlerFactory.get_file_handler("xml")
        self.retention = Retention(years=1, after=self.Columns.DATA_CADASTRO, then=Erasure.ANONYMIZE)


ROWS = (
    f"1,{CPF_OLD},Maria Canario,SP,2024-01-10,{PHONE},cliente {CPF_OLD_FMT} pediu troca\n"
    f"2,{CPF_KEPT},Joana Dias,BA,2026-12-01,(11) 3265-4321,NA\n"
)


@pytest.fixture
def lake(tmp_path):
    _Pessoa.root = str(tmp_path)
    client = _Pessoa.sample().storage_provider.client()
    return client


def _put(client, entity_cls, text, day=DAY) -> str:
    entity = entity_cls(day)
    path = entity.path_by_date()
    entity.storage_provider.save_data_buffer(text.encode("utf-8"), path, client)
    return path


def _get(client, path) -> str:
    return _Pessoa.sample().storage_provider.get_data_buffer(path, client).getvalue().decode("utf-8")


def _canaries(text: str):
    return [value for value in (CPF_OLD, CPF_OLD_FMT, PHONE, EMAIL, "Maria Canario") if value in text]


class TestAnonymizeClosesUndeclared:
    def test_undeclared_columns_become_redacted_and_kept_row_is_untouched(self, lake):
        path = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro,telefone,observacao\n" + ROWS)
        plan = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        item = next(i for i in plan.items if i.action != R.KEEP)
        assert (item.action, item.rows, item.undeclared) == (R.ANONYMIZE_ROWS, 1, ["telefone", "observacao"])
        assert "fora do contrato, tratadas como ***: telefone, observacao" in plan.format()
        assert plan.to_dict()["entities"][0]["items"][0]["undeclared_columns"] == ["telefone", "observacao"]

        applied = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        assert applied.ok and next(i for i in applied.items if i.action != R.KEEP).status == R.DONE
        text = _get(lake, path)
        assert not _canaries(text), text
        lines = text.splitlines()
        assert lines[0] == "id,cpf,nome,uf,data_cadastro,telefone,observacao"
        assert lines[1] == "1,***,***,SP,2024-01-10,***,***"
        assert lines[2] == f"2,{CPF_KEPT},Joana Dias,BA,2026-12-01,(11) 3265-4321,NA"  # zero à esquerda e "NA"

    def test_repeated_header_keeps_the_original_name_and_closes_the_copy(self, lake):
        path = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro,cpf\n"
                    f"1,{CPF_OLD},Maria Canario,SP,2024-01-10,{CPF_OLD_FMT}\n")
        plan = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        assert next(i for i in plan.items if i.action != R.KEEP).undeclared == ["cpf.1"]
        run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        lines = _get(lake, path).splitlines()
        assert lines == ["id,cpf,nome,uf,data_cadastro,cpf", "1,***,***,SP,2024-01-10,***"]

    def test_second_apply_says_already_anonymized_and_writes_nothing(self, lake):
        path = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro,telefone\n"
                    f"1,{CPF_OLD},Maria Canario,SP,2024-01-10,{PHONE}\n")
        run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        before = _get(lake, path)
        again = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        item = next(i for i in again.items if i.action != R.KEEP)
        assert (item.action, item.status, item.rows) == (R.ALREADY, R.ALREADY_DONE, 1)
        text = again.format()
        assert "já anonimizado" in text and "nada vencido" not in text and "[já estava feito]" in text
        assert not item.changes and _get(lake, path) == before

    def test_partition_left_open_by_the_old_job_is_pending_again(self, lake):
        """Anonimizada pela versão anterior (só as declaradas): o 2º apply trata, não diz 'nada vencido'."""
        path = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro,telefone\n"
                    f"1,***,***,SP,2024-01-10,{PHONE}\n")
        plan = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        item = next(i for i in plan.items if i.action != R.KEEP)
        assert (item.action, item.rows) == (R.ANONYMIZE_ROWS, 1)
        run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        assert PHONE not in _get(lake, path)

    def test_whole_partition_anonymize_closes_undeclared_too(self, lake):
        path = _put(lake, _PessoaArquivo, "id,cpf,nome,uf,data_cadastro,email_contato\n"
                    f"1,{CPF_OLD},Maria Canario,SP,2024-01-10,{EMAIL}\n", day=datetime(2025, 1, 10))
        applied = run_retention([_PessoaArquivo], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        item = next(i for i in applied.items if i.action != R.KEEP)
        assert (item.action, item.status, item.undeclared) == (R.ANONYMIZE_FILE, R.DONE, ["email_contato"])
        assert not _canaries(_get(lake, path))

    def test_parquet_undeclared_numeric_becomes_null(self, lake):
        entity = _PessoaParquet(DAY)
        frame = pd.DataFrame({"id": [1], "cpf": [CPF_OLD], "nome": ["Maria Canario"], "uf": ["SP"],
                              "data_cadastro": ["2024-01-10"], "telefone_num": [11987654321]})
        buffer = __import__("io").BytesIO()
        entity.file_handler.write_data(frame, buffer)
        path = entity.path_by_date()
        entity.storage_provider.save_data_buffer(buffer, path, lake)
        run_retention([_PessoaParquet], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        back = pd.read_parquet(Path(_Pessoa.root) / "datalake" / path)
        assert back["cpf"].tolist() == ["***"] and back["telefone_num"].isna().all()

    def test_header_that_is_personal_data_is_redacted(self, lake):
        """CSV sem cabeçalho: a 1ª linha vira nome de coluna; o nome com CPF não pode sobrar."""
        path = _put(lake, _PessoaArquivo, f"id,cpf,nome,uf,data_cadastro,{CPF_OLD}\n1,x,y,SP,2024-01-10,z\n",
                    day=datetime(2025, 1, 10))
        run_retention([_PessoaArquivo], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        text = _get(lake, path)
        assert CPF_OLD not in text and text.splitlines()[0] == "id,cpf,nome,uf,data_cadastro,***"


class TestVerifyAfterWrite:
    def test_what_was_written_is_reread_and_a_leftover_fails(self, lake, monkeypatch):
        """Se o que foi gravado ainda tem valor aberto, falha (1), não marca feito nem grava o registro."""
        path = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro,telefone\n"
                    f"1,{CPF_OLD},Maria Canario,SP,2024-01-10,{PHONE}\n")
        original = _get(lake, path).encode("utf-8")
        monkeypatch.setattr(R, "_serialize", lambda entity, frame, header=None: original)  # handler que "não grava"
        with pytest.raises(RetentionFailed) as caught:
            run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        report = caught.value.report
        item = next(i for i in report.items if i.action != R.KEEP)
        assert item.status == R.FAILED and not report.ok
        assert "anonimização ficou incompleta" in report.error and "não foi marcada como feita" in report.error
        assert PHONE not in report.format() and CPF_OLD not in report.format()
        assert not lake.list_paths("_control/retention")


class TestNotTabular:
    def test_json_anonymize_fails_with_the_fix_instead_of_pretending(self, lake):
        path = _NotaJson(datetime(2025, 1, 10)).path_by_date()
        _NotaJson.sample().storage_provider.save_data_buffer(json.dumps({"cpf": CPF_OLD}).encode(), path, lake)
        kept = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro\n" f"1,{CPF_OLD},Maria Canario,SP,2024-01-10\n")
        plan = run_retention([_NotaJson, _Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        item = next(i for i in plan.items if i.entity == "_NotaJson" and i.action != R.KEEP)
        assert item.action == R.IMPOSSIBLE and "não é tabular" in item.reason and "Erasure.DELETE" in item.fix
        assert "corrigir:" in plan.format()
        with pytest.raises(RetentionFailed) as caught:
            run_retention([_NotaJson, _Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        report = caught.value.report
        item = next(i for i in report.items if i.entity == "_NotaJson" and i.action != R.KEEP)
        assert item.status == R.FAILED
        message = report.error
        for part in ("não é tabular", "Onde:", "Como corrigir:", "Erasure.DELETE", "ficaram como estavam"):
            assert part in message, message
        assert json.loads(_get(lake, path)) == {"cpf": CPF_OLD}  # intacto: nada fingiu que anonimizou
        assert CPF_OLD not in _get(lake, kept)  # a outra entidade foi processada
        controls = lake.list_paths("_control/retention")
        assert len(controls) == 1 and "_Pessoa" in controls[0] and "_NotaJson" not in controls[0]

    def test_xml_with_after_is_impossible_too(self, lake):
        path = _NotaXmlPorLinha(datetime(2025, 1, 10)).path_by_date()
        _NotaXmlPorLinha.sample().storage_provider.save_data_buffer(b"<nota/>", path, lake)
        with pytest.raises(RetentionFailed) as caught:
            run_retention([_NotaXmlPorLinha], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        assert "Erasure.DELETE" in caught.value.report.error

    def test_legal_hold_beats_impossible(self, lake):
        class _Retida(_NotaJson):
            def __init__(self, date_reference: datetime):
                """Configurações da entidade"""
                super().__init__(date_reference)
                self.retention = Retention(years=1, then=Erasure.ANONYMIZE, legal_hold="Processo 0000000-00.2026")

        path = _Retida(datetime(2025, 1, 10)).path_by_date()
        _Retida.sample().storage_provider.save_data_buffer(b"{}", path, lake)
        report = run_retention([_Retida], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        assert report.ok and {i.action for i in report.items} == {R.HOLD}


# ---------------------------------------------------------------------------
# a reprodução do auditor, pelo CLI, no exemplo examples/vendas
# ---------------------------------------------------------------------------
@pytest.fixture
def anonymizing_project(tmp_path, monkeypatch):
    from tests.test_example_vendas import MASK_KEY, PIPELINE

    root = copy_example(tmp_path, monkeypatch, MASK_KEY)
    entity = root / "corp_data" / "data" / "raw" / "cliente.py"
    text = entity.read_text(encoding="utf-8")
    text = text.replace("Personal, Purposes, Retention, Subjects", "Erasure, Personal, Purposes, Retention, Subjects")
    text = text.replace("Retention(years=5, after=self.Columns.DATA_CADASTRO)",
                        "Retention(years=1, after=self.Columns.DATA_CADASTRO, then=Erasure.ANONYMIZE)")
    entity.write_text(text, encoding="utf-8")
    yield {"root": root, "lake": tmp_path / "lake" / "datalake"}
    purge_modules("corp_data")
    purge_modules(PIPELINE)


def test_cli_retention_anonymize_reproduction(anonymizing_project, cli_runner):
    """R02/R03 do auditor: telefone e CPF fora do contrato, cpf repetido, e o segundo --apply."""
    root, lake = anonymizing_project["root"], anonymizing_project["lake"]
    folder = lake / "raw" / "meuerp" / "cliente" / "2026" / "12"
    single = folder / "2026.12.16" / "cliente.csv"
    repeated = folder / "2026.12.17" / "cliente.csv"
    for path in (single, repeated):
        path.parent.mkdir(parents=True, exist_ok=True)
    single.write_text("id_cliente,cpf,nome,email,uf,data_cadastro,telefone,observacao\n"
                      f"1,{CPF_OLD},Maria Canario,{EMAIL},SP,2024-01-10,{PHONE},cliente {CPF_OLD_FMT} pediu troca\n",
                      encoding="utf-8")
    repeated.write_text("id_cliente,cpf,nome,email,uf,data_cadastro,cpf\n"
                        f"2,{CPF_OLD},Maria Canario,{EMAIL},SP,2024-01-10,{CPF_OLD_FMT}\n", encoding="utf-8")

    applied = cli_runner(["retention", "--select", "Cliente", "--date", "2026-12-18", "--apply"], cwd=root)
    out = applied["stdout"] + applied["stderr"]
    assert applied["returncode"] == 0, out
    assert "fora do contrato, tratadas como ***: telefone, observacao" in out and "cpf.1" in out
    assert not _canaries(out)
    for path in (single, repeated):
        assert not _canaries(path.read_text(encoding="utf-8")), path.read_text(encoding="utf-8")
    assert repeated.read_text(encoding="utf-8").splitlines()[0] == "id_cliente,cpf,nome,email,uf,data_cadastro,cpf"

    again = cli_runner(["retention", "--select", "Cliente", "--date", "2026-12-18", "--apply", "--json"], cwd=root)
    assert again["returncode"] == 0, again["stdout"] + again["stderr"]
    items = [i for p in json.loads(again["stdout"])["data"]["plans"] for i in p["items"] if i["action"] != "manter"]
    assert {(i["action"], i["status"]) for i in items} == {("já anonimizado", "já estava feito")}
    text = cli_runner(["retention", "--select", "Cliente", "--date", "2026-12-18"], cwd=root)["stdout"]
    assert "já anonimizado" in text and "nada vencido" not in text


# ---------------------------------------------------------------------------
# AUD-38: Parquet com lista e struct fora do contrato, anonimizado por linha
# ---------------------------------------------------------------------------
def _put_parquet(client, table) -> str:
    import io

    import pyarrow.parquet as pq

    entity = _PessoaParquet(DAY)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    path = entity.path_by_date()
    entity.storage_provider.save_data_buffer(buffer, path, client)
    return path


def _nested_table():
    import pyarrow as pa

    return pa.table({
        "id": [1, 2], "cpf": [CPF_OLD, CPF_KEPT], "nome": ["Maria Canario", "Joana Dias"], "uf": ["SP", "BA"],
        "data_cadastro": ["2024-01-10", "2026-12-01"],
        "tags": [["vip", EMAIL], ["novo"]],
        "extra": [{"telefone": PHONE, "idade": 40}, {"telefone": "(11) 3265-4321", "idade": 30}],
    })


class TestNestedParquet:
    def test_list_and_struct_outside_the_contract_become_null_in_the_expired_rows(self, lake):
        import pyarrow.parquet as pq

        path = _put_parquet(lake, _nested_table())
        plan = run_retention([_PessoaParquet], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        item = next(i for i in plan.items if i.action != R.KEEP)
        assert (item.action, item.rows, item.undeclared) == (R.ANONYMIZE_ROWS, 1, ["tags", "extra"])
        applied = run_retention([_PessoaParquet], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        assert applied.ok and next(i for i in applied.items if i.action != R.KEEP).status == R.DONE
        rows = pq.read_table(Path(_Pessoa.root) / "datalake" / path).to_pylist()
        assert (rows[0]["cpf"], rows[0]["nome"], rows[0]["tags"], rows[0]["extra"]) == ("***", "***", None, None)
        assert rows[1]["tags"] == ["novo"] and rows[1]["extra"] == {"telefone": "(11) 3265-4321", "idade": 30}
        assert not _canaries(str(rows))
        again = run_retention([_PessoaParquet], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        assert next(i for i in again.items if i.action != R.KEEP).action == R.ALREADY

    def test_a_column_the_format_cannot_write_fails_in_four_parts_and_writes_nothing(self, lake, monkeypatch):
        path = _put_parquet(lake, _nested_table())
        before = _Pessoa.sample().storage_provider.get_data_buffer(path, lake).getvalue()
        # o caso que o AUD-38 achou: texto e lista misturados na mesma coluna (o Arrow não grava)
        monkeypatch.setattr(R, "anonymize_frame", lambda df, contract, lib, rows=None: df.assign(tags=["***", ["novo"]]))
        with pytest.raises(RetentionFailed) as caught:
            run_retention([_PessoaParquet], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        message = caught.value.report.error
        for part in ("não pôde ser gravada em parquet", "Onde: _PessoaParquet", "Como corrigir:", "Erasure.DELETE",
                     "nada foi gravado"):
            assert part in message, message
        assert _Pessoa.sample().storage_provider.get_data_buffer(path, lake).getvalue() == before
        assert not lake.list_paths("_control/retention")


# ---------------------------------------------------------------------------
# AUD-40: partição ilegível no plano; AUD-41: linhas sem a data do after
# ---------------------------------------------------------------------------
class TestPlanGaps:
    def test_unreadable_partition_is_impossible_with_its_path_and_the_others_go_on(self, lake):
        broken = _put(lake, _Pessoa, 'id,cpf,nome,uf,data_cadastro\n1,"aberto,x,SP,2024-01-10\n2,y,z,SP,2024-01-10\n',
                      day=datetime(2026, 12, 15))
        good = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro\n" f"1,{CPF_OLD},Maria Canario,SP,2024-01-10\n")
        plan = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        bad = [i for i in plan.items if i.action == R.IMPOSSIBLE]
        assert [i.path for i in bad] == [broken] and bad[0].reason.startswith("partição ilegível (ParserError")
        assert "daedaluspy show _Pessoa --date 2026-12-15" in bad[0].fix
        text = plan.format()
        assert broken in text and "corrigir:" in text and "erro interno" not in text
        with pytest.raises(RetentionFailed) as caught:
            run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
        message = caught.value.report.error
        for part in (broken, "partição ilegível", "Onde:", "Como corrigir:", "ficaram como estavam"):
            assert part in message, message
        assert CPF_OLD not in _get(lake, good)  # a partição legível foi anonimizada

    def test_rows_without_the_after_date_are_counted_in_the_plan(self, lake):
        _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro\n"
             f"1,{CPF_OLD},Maria Canario,SP,2024-01-10\n2,{CPF_KEPT},Joana Dias,BA,\n3,x,y,SP,\n")
        plan = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False)
        item = next(i for i in plan.items if i.undated)
        assert (item.undated, item.action, item.rows) == (2, R.ANONYMIZE_ROWS, 1)
        assert ("AVISO: 2 linhas sem data em data_cadastro: o prazo não conta e essas linhas nunca vencem "
                "(preencha a data na origem)") in plan.format()
        assert plan.to_dict()["entities"][0]["items"][0]["undated_rows"] == 2

    def test_only_undated_rows_still_show_the_warning(self, lake):
        _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro\n" f"2,{CPF_KEPT},Joana Dias,BA,\n")
        text = run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=False).format()
        assert "nada vencido" not in text and "AVISO: 1 linha sem data em data_cadastro" in text


def test_cli_retention_with_unreadable_partition_names_it(anonymizing_project, cli_runner):
    """F01/F09 do auditor: o plano não cai como "erro interno"; diz qual partição e como corrigir."""
    root, lake = anonymizing_project["root"], anonymizing_project["lake"]
    folder = lake / "raw" / "meuerp" / "cliente" / "2026" / "12"
    (folder / "2026.12.15").mkdir(parents=True)
    (folder / "2026.12.15" / "cliente.csv").write_text(
        'id_cliente,cpf,nome,email,uf,data_cadastro\n1,"aberto,x,y,SP,2024-01-10\n', encoding="utf-8")
    plan = cli_runner(["retention", "--select", "Cliente", "--date", "2026-12-18"], cwd=root)
    out = plan["stdout"] + plan["stderr"]
    assert "erro interno" not in out and "partição ilegível" in out
    assert "raw/meuerp/cliente/2026/12/2026.12.15/cliente.csv" in out and "daedaluspy show Cliente" in out
    applied = cli_runner(["retention", "--select", "Cliente", "--date", "2026-12-18", "--apply"], cwd=root)
    out = applied["stdout"] + applied["stderr"]
    assert applied["returncode"] == 1 and "erro interno" not in out
    assert "2026.12.15/cliente.csv" in out and "Como corrigir" in out or "corrigir:" in out


def test_failure_in_the_middle_keeps_what_was_done_and_names_what_was_not(lake, monkeypatch):
    """RET-05: a gravação da 2ª partição cai; a 1ª fica feita, a 2ª intacta, e o relatório diz qual é qual."""
    first = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro\n" f"1,{CPF_OLD},Maria Canario,SP,2024-01-10\n",
                 day=datetime(2026, 12, 15))
    second = _put(lake, _Pessoa, "id,cpf,nome,uf,data_cadastro\n" f"2,{CPF_OLD_FMT},Maria Canario,SP,2024-01-10\n")
    provider = _Pessoa.sample().storage_provider
    original = type(provider).save_data_buffer
    calls = []

    def save_data_buffer(self, buffer, path, storage_client):
        calls.append(path)
        if path == second:
            raise OSError("conexão caiu no meio da gravação")
        return original(self, buffer, path, storage_client)

    monkeypatch.setattr(type(provider), "save_data_buffer", save_data_buffer)
    with pytest.raises(RetentionFailed) as caught:
        run_retention([_Pessoa], lake, REFERENCE, TEMPLATE_LIB, apply=True)
    report = caught.value.report
    status = {i.path: i.status for i in report.items if i.action != R.KEEP}
    assert status == {first: R.DONE, second: R.FAILED}
    assert second in report.error and "OSError" in report.error and CPF_OLD_FMT not in report.error
    text = report.format()
    assert "[feito]" in text and "[falhou]" in text
    assert CPF_OLD not in _get(lake, first) and CPF_OLD_FMT in _get(lake, second)  # a 2ª ficou como estava
    assert not lake.list_paths("_control/retention")  # sem registro: a entidade não terminou


@pytest.mark.parametrize("job", ["retenção", "titular"])
def test_excel_rows_that_stay_are_not_changed(tmp_path, monkeypatch, job):
    """Era: o CPF e o CEP das outras pessoas viravam número, sem o zero à esquerda, e elas sumiam do pedido seguinte."""
    openpyxl = pytest.importorskip("openpyxl")
    from daedaluspy.governance.erase import SubjectErasure
    from daedaluspy.governance.subject import find_subject
    from daedaluspy.lib_template.governance import MaskKey

    class Planilha(_Pessoa):
        """Pessoas em Excel."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.path_prefix = "planilha"
            self.file_handler = HandlerFactory.get_file_handler("xlsx")
            self.retention = Retention(years=1, after=self.Columns.DATA_CADASTRO, then=Erasure.DELETE)

    monkeypatch.setattr(_Pessoa, "root", str(tmp_path))
    path = tmp_path / "datalake" / Planilha(DAY).path_by_date()
    path.parent.mkdir(parents=True)
    book = openpyxl.Workbook()
    kept = [(2, CPF_KEPT, "01310100", "NA", datetime(2026, 6, 1), "123456789012345677"), (3, cpf("111222333"), None, "SP", datetime(2026, 6, 1), None)]
    for row in (["id", "cpf", "nome", "uf", "data_cadastro", "pedido"], [1, CPF_OLD, "x", "SP", datetime(2020, 1, 1), "1"], *map(list, kept)):
        book.active.append(row)
    book.save(path)
    client, key = Planilha(DAY).storage_provider.client(), MaskKey(KEY, origin="teste")
    if job == "retenção":
        report = run_retention([Planilha], client, REFERENCE, TEMPLATE_LIB, apply=True)
    else:
        report = SubjectErasure([Planilha], lambda _e: client, key, TEMPLATE_LIB, then="delete").apply(CPF_OLD, "PROT-1")
    assert report.ok
    assert list(openpyxl.load_workbook(path).active.iter_rows(min_row=2, values_only=True)) == kept
    assert find_subject(CPF_KEPT, [Planilha], lambda _e: client, key, TEMPLATE_LIB).found
