"""
``privacy subject`` confere o identificador contra o tipo do ``subject_key`` (AUD-22; SUB-02, SUB-03, SUB-04).

O identificador vira token com a categoria da coluna; sem conferir o tipo, um e-mail ou
"abc" virava token "de CPF" e a busca respondia "não encontrado", uma resposta falsa para
um pedido do art. 18. Agora: identificador que não vale para nenhum tipo de ``subject_key``
do escopo é recusado antes de qualquer leitura (sem ecoar o valor); se o projeto declara
titular por e-mail, a busca por e-mail procura em toda coluna de e-mail; "não encontrado"
só sai quando a busca cobriu as entidades daquele tipo, e o relatório lista onde procurou.
Dados fictícios: CPF com dígito calculado, e-mail em example.com.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import polars as pl
import pytest

from daedaluspy.governance import subject as S
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
    rules,
)
from daedaluspy.lib_template.governance import LGPD, Category, MaskKey, Personal, Purpose
from daedaluspy.lib_template.governance import masks as M
from tests.governance_helpers import TEMPLATE_LIB, cpf

KEY = "chave-de-teste-com-mais-de-16"
DIA = datetime(2026, 12, 18)
CPF_ANA, CPF_BIA = cpf("141421356"), cpf("173205080", formatted=True)
EMAIL_ANA = "ana.titular@example.com"
COBRANCA = Purpose("Cobrar o cliente", legal_basis=LGPD.CONTRATO)


def _entity(name, tier, prefix, columns, subject_key, extension="csv"):
    """Entidade de teste com ``Columns`` e ``subject_key`` dados."""

    def init(self, date_reference):
        self.data_layer = DataLayerOptions(tier)
        self.path_prefix = prefix
        self.filename = prefix
        self.file_handler = HandlerFactory.get_file_handler(extension)
        self.storage_provider = LocalStorageProvider(_entity.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.primary_key = (self.Columns.ID,)
        self.subject_key = None if subject_key is None else getattr(self.Columns, subject_key)

    init.__doc__ = "Configurações da entidade"
    return type(name, (BaseEntity,), {"Columns": columns, "__init__": init, "__doc__": f"{name} de teste."})


_entity.root = "."


class _PessoaColumns:
    ID = Column("id", int, nullable=False)
    CPF = Column("cpf", str, rules=[rules.cpf()], personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
    EMAIL = Column("email", str, rules=[rules.email()], personal=Personal(Category.CONTACT, purposes=[COBRANCA]))


class _PedidoColumns:  # sem regra: o tipo vem do nome da coluna (cpf_cliente, email_contato)
    ID = Column("id", int, nullable=False)
    CPF_CLIENTE = Column("cpf_cliente", str, personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
    EMAIL_CONTATO = Column("email_contato", str, personal=Personal(Category.CONTACT, purposes=[COBRANCA]))


class _NewsletterColumns:
    ID = Column("id", int, nullable=False)
    EMAIL = Column("email", str, rules=[rules.email()], personal=Personal(Category.CONTACT, purposes=[COBRANCA]))


class _CadastroColumns:  # titular por um texto sem formato conhecido (matrícula)
    ID = Column("id", int, nullable=False)
    MATRICULA = Column("matricula", str, personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))


Pessoa = _entity("Pessoa", "raw", "pessoa", _PessoaColumns, "CPF")
PedidoPessoa = _entity("PedidoPessoa", "clear", "pedido_pessoa", _PedidoColumns, "CPF_CLIENTE", "parquet")
Newsletter = _entity("Newsletter", "raw", "newsletter", _NewsletterColumns, "EMAIL")
Cadastro = _entity("Cadastro", "raw", "cadastro", _CadastroColumns, "MATRICULA")


MASK = MaskKey(KEY, origin="teste")  # recebida por parâmetro (MaskConfig no notebook, Runtime no CLI)


@pytest.fixture
def lake(tmp_path):
    _entity.root = str(tmp_path)
    client = Pessoa.sample().storage_provider.client()
    Pessoa(DIA).write_data_by_date(pd.DataFrame({"id": [1, 2], "cpf": [CPF_ANA, CPF_BIA],
                                                 "email": [EMAIL_ANA, "bia@example.com"]}), client, MASK)
    PedidoPessoa(DIA).write_data_by_date(pd.DataFrame({"id": [10, 11, 12], "cpf_cliente": [CPF_ANA, CPF_ANA, CPF_BIA],
                                                       "email_contato": [EMAIL_ANA.upper(), None, None]}), client, MASK)
    Newsletter(DIA).write_data_by_date(pd.DataFrame({"id": [7], "email": [EMAIL_ANA]}), client, MASK)
    Cadastro(DIA).write_data_by_date(pd.DataFrame({"id": [3], "matricula": ["MAT-0042"]}), client, MASK)
    return client


def _search(*entities, client=None, mask_key=MASK):
    return S.SubjectSearch(list(entities), lambda entity: client, mask_key, TEMPLATE_LIB)


class TestTipoDoIdentificador:
    def test_tipo_da_coluna_pela_regra_ou_pelo_nome(self):
        assert S.identifier_kind(Pessoa.Columns.CPF) == "cpf" and S.identifier_kind(Pessoa.Columns.EMAIL) == "email"
        assert S.identifier_kind(PedidoPessoa.Columns.CPF_CLIENTE) == "cpf"
        assert S.identifier_kind(PedidoPessoa.Columns.EMAIL_CONTATO) == "email"
        assert S.identifier_kind(Cadastro.Columns.MATRICULA) is None

    @pytest.mark.parametrize(("value", "kind"), [
        (CPF_ANA, "cpf"), (CPF_BIA, "cpf"), (EMAIL_ANA, "email"), ("Ana@Example.COM", "email"),
        ("abc", None), ("123.456.789-00", None), ("xyz@exemplo", None), ("MAT-0042", None),
    ])
    def test_tipo_do_identificador(self, value, kind):
        assert S.identifier_type(value) == kind

    def test_descricao_nunca_ecoa_o_valor(self):
        for value in (CPF_ANA[:-1] + str((int(CPF_ANA[-1]) + 1) % 10), "abc", "xyz@exemplo", EMAIL_ANA):
            text = S.describe_identifier(value)
            assert value not in text and value.lower() not in text.lower()
        assert "dígito verificador" in S.describe_identifier(CPF_ANA[:-1] + str((int(CPF_ANA[-1]) + 1) % 10))

    @pytest.mark.parametrize(("value", "what", "fix"), [
        # AUD-32: frase por caso, sem "é não é", "é parece" nem dois "mas"
        ("abc", "O identificador do titular é texto livre (não é CPF nem e-mail), mas nenhuma entidade do escopo "
                "tem subject_key de texto livre.", "declare essa coluna como subject_key da entidade."),
        (CPF_ANA[:-1] + str((int(CPF_ANA[-1]) + 1) % 10),
         "O identificador do titular parece um CPF, mas o dígito verificador não confere.",
         "Como corrigir: confira os dígitos do CPF e mande de novo pelo stdin; o escopo aceita: CPF com dígito"),
        ("xyz@exemplo", "O identificador do titular parece um e-mail, mas o formato não confere (nome@dominio.tld).",
         "Como corrigir: confira o e-mail e mande de novo pelo stdin; o escopo aceita:"),
        ("123456", "O identificador do titular tem só dígitos (6), e um CPF tem 11, com o verificador.",
         "Como corrigir: confira o identificador e mande de novo pelo stdin"),
        (EMAIL_ANA, "O identificador do titular é um e-mail válido, mas nenhuma entidade do escopo tem subject_key "
                    "de e-mail.", "se o titular é identificado por e-mail, declare essa coluna como subject_key da "
                              "entidade, com rules.email()."),
    ])
    def test_frase_da_recusa_por_caso(self, value, what, fix, lake):
        with pytest.raises(S.InvalidIdentifier) as caught:
            _search(Pessoa, client=lake).find(value)
        message = str(caught.value)
        assert message.startswith(what) and fix in message and value not in message
        for wrong in ("é não é", "é parece", "é tem", "é é"):
            assert wrong not in message
        assert message.count(", mas ") <= 1


class TestIdentificadorIncompativel:
    @pytest.mark.parametrize("value", [EMAIL_ANA, "abc", "xyz@exemplo.invalid", "123.456.789-00"])
    def test_so_cpf_no_escopo_recusa_o_resto_sem_ler_nada(self, value, lake, monkeypatch):
        search = _search(Pessoa, PedidoPessoa, client=lake)
        monkeypatch.setattr(Pessoa, "_read", lambda *a, **k: pytest.fail("leu dado"))
        with pytest.raises(S.InvalidIdentifier) as caught:
            search.find(value)
        message = str(caught.value)
        assert value not in message
        for part in ("Onde:", "Como corrigir:", "Nada foi pesquisado"):
            assert part in message
        assert "Pessoa.cpf (CPF)" in message and "PedidoPessoa.cpf_cliente (CPF)" in message

    def test_recusa_vem_antes_da_chave(self, lake):
        with pytest.raises(S.InvalidIdentifier):
            _search(Pessoa, client=lake, mask_key=None).find("abc")
        with pytest.raises(M.MaskKeyMissing):
            _search(Pessoa, client=lake, mask_key=None).find(CPF_ANA)

    def test_plano_nao_le_dado_nem_chave(self):
        plan = _search(Pessoa, Newsletter, mask_key=None).plan(EMAIL_ANA)
        assert plan.compatible and plan.kind == "email"
        assert plan.columns == {"Pessoa": ["email"], "Newsletter": ["email"]}
        assert plan.declared == {"Pessoa": "cpf (CPF)", "Newsletter": "email (e-mail)"}


class TestBusca:
    def test_cpf_acha_e_lista_onde_procurou(self, lake):
        report = _search(Pessoa, PedidoPessoa, Newsletter, client=lake).find(cpf("141421356", formatted=True))
        assert report.complete and report.kind == "cpf"
        assert {name: entry["rows"] for name, entry in report.entities().items()} == {"Pessoa": 1, "PedidoPessoa": 2}
        assert report.columns == {"Pessoa": ["cpf"], "PedidoPessoa": ["cpf_cliente"]}
        assert report.skipped == {"Newsletter": "subject_key email é e-mail; o identificador é CPF"}

    def test_titular_por_email_acha_onde_o_email_existe(self, lake):
        report = _search(Pessoa, PedidoPessoa, Newsletter, client=lake).find(EMAIL_ANA.upper())
        assert report.complete and report.kind == "email"
        found = report.entities()
        assert {name: entry["rows"] for name, entry in found.items()} == {"Pessoa": 1, "PedidoPessoa": 1, "Newsletter": 1}
        assert found["PedidoPessoa"]["column"] == "email_contato" and found["Newsletter"]["column"] == "email"
        assert report.via["Pessoa"] == "token de email" and report.skipped == {}

    def test_nao_encontrado_so_depois_de_procurar_em_todo_o_tipo(self, lake):
        report = _search(Pessoa, PedidoPessoa, Newsletter, client=lake).find("ninguem@example.com")
        assert not report.found and report.complete
        assert report.columns == {"Pessoa": ["email"], "PedidoPessoa": ["email_contato"], "Newsletter": ["email"]}
        assert report.searched == {"Pessoa": 1, "PedidoPessoa": 1, "Newsletter": 1}

    def test_texto_livre_procura_so_onde_o_subject_key_e_texto(self, lake):
        report = _search(Pessoa, Cadastro, client=lake).find("MAT-0042")
        assert report.kind is None and set(report.entities()) == {"Cadastro"}
        assert report.skipped == {"Pessoa": "subject_key cpf é CPF; o identificador é texto livre"}
        with pytest.raises(S.InvalidIdentifier):  # sem subject_key de texto livre, "abc" é recusado
            _search(Pessoa, Newsletter, client=lake).find("abc")


class _PatientColumns:
    ID = Column("id", int, nullable=False)
    SSN = Column("ssn", str, rules=[rules.identifier("ssn", r"\d{3}-?\d{2}-?\d{4}")],
                 personal=Personal(Category.GOVERNMENT_ID, purposes=[COBRANCA]))


class _TaxpayerColumns:
    ID = Column("id", int, nullable=False)
    STEUER_ID = Column("steuer_id", str, rules=[rules.identifier("steuer_id", r"\d{11}")],
                       personal=Personal(Category.GOVERNMENT_ID, purposes=[COBRANCA]))


Patient = _entity("Patient", "raw", "patient", _PatientColumns, "SSN")
Taxpayer = _entity("Taxpayer", "raw", "taxpayer", _TaxpayerColumns, "STEUER_ID")


class TestIdentificadorDeOutroPais:
    def test_acha_pelo_formato_declarado(self, lake):
        Patient(DIA).write_data_by_date(pd.DataFrame({"id": [1, 2], "ssn": ["078-05-1120", "219-09-9999"]}), lake, MASK)
        report = _search(Patient, Pessoa, client=lake).find("078051120")
        assert report.complete and report.kind == "ssn"
        assert [(h.entity, h.column, h.rows) for h in report.hits] == [("Patient", "ssn", 1)]

    def test_onze_digitos_que_passam_no_cpf_sao_procurados_nos_dois(self, lake):
        Taxpayer(DIA).write_data_by_date(pd.DataFrame({"id": [1], "steuer_id": [CPF_ANA]}), lake, MASK)
        assert [h.entity for h in _search(Taxpayer, client=lake).find(CPF_ANA).hits] == ["Taxpayer"]
        both = _search(Taxpayer, Pessoa, client=lake).find(CPF_ANA)
        assert sorted(h.entity for h in both.hits) == ["Pessoa", "Taxpayer"]

    def test_onze_digitos_em_chave_de_texto_livre(self, lake):
        Cadastro(DIA).write_data_by_date(pd.DataFrame({"id": [3], "matricula": [CPF_ANA]}), lake, MASK)
        assert [h.entity for h in _search(Cadastro, client=lake).find(CPF_ANA).hits] == ["Cadastro"]

    def test_fora_do_formato_nao_pesquisa(self, lake):
        with pytest.raises(S.InvalidIdentifier) as error:
            _search(Patient, client=lake).find("12345")
        assert "ssn no formato declarado" in str(error.value) and "12345" not in str(error.value)

    def test_fake_respeita_o_formato_e_o_digito(self):
        rule = rules.identifier("par", r"\d{4}", valid=lambda text: int(text) % 2 == 0)
        column = Column("codigo", str, rules=[rule])
        import numpy as np

        from daedaluspy.lib_template.data.base.columns import _fake_values
        values = _fake_values(column, 5, np.random.default_rng(1), False)
        assert all(int(v) % 2 == 0 for v in values) and not rule.failing(pl.Series(values)).any()
