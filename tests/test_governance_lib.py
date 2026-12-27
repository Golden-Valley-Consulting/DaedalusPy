"""
Governança na lib gerada (``daedaluspy.lib_template.governance``): tipos endurecidos,
glossário, classificação calculada, máscara com chave do cofre e retenção.
"""
import json
import re
import warnings
from datetime import date, datetime
from io import BytesIO

import polars as pl
import pytest

from daedaluspy.governance.retention import anonymize_frame, is_anonymized_row, run_retention
from daedaluspy.governance.subject import find_subject
from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    EntityDeclarationError,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
)
from daedaluspy.lib_template.governance import (
    LGPD,
    Category,
    Classification,
    ConsentRef,
    Domain,
    Erasure,
    LegalHold,
    Mask,
    MaskKey,
    MaskKeyMissing,
    Organization,
    Personal,
    Purpose,
    Recipient,
    Retention,
    Role,
    Subjects,
)
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.governance.masks import MaskKeyRotation, apply_masks
from daedaluspy.lib_template.governance.types import classify
from daedaluspy.lib_template.tools.frames import frame_attrs, to_pandas, with_attrs
from tests.frame_helpers import put
from tests.governance_helpers import TEMPLATE_LIB, cpf

CPF_A, CPF_A_FMT = cpf("529982247"), cpf("529982247", formatted=True)
CPF_B, CPF_ABSENT = cpf("111444777"), cpf("000000001", formatted=True)

KEY = "chave-de-teste-com-mais-de-16"
OTHER_KEY = "outra-chave-de-teste-com-16+"
FATURAMENTO = Purpose("Emitir nota fiscal", legal_basis=LGPD.CONTRATO)
OWNER = Role("Gerência comercial", contact="dados-vendas@example.com")


MASK = MaskKey(KEY, origin="teste")  # recebida por parâmetro, como o MaskConfig entrega


# ---------------------------------------------------------------------------
# tipos
# ---------------------------------------------------------------------------
class TestTypes:
    def test_role_needs_group_mailbox(self):
        assert Role("Encarregado de dados (DPO)", contact="dpo@example.com").contact == "dpo@example.com"
        with pytest.raises(ValueError):
            Role("DPO", contact="não é e-mail")

    def test_domain_name_is_snake_case_and_roles_are_typed(self):
        with pytest.raises(ValueError):
            Domain("Vendas Brasil", description="x", owner=OWNER, steward=OWNER)
        with pytest.raises(TypeError):
            Domain("vendas", description="x", owner="Fulana de Tal", steward=OWNER)

    def test_registry_gives_code_and_registry_name(self):
        class Purposes:
            FATURAMENTO = Purpose("Emitir nota", legal_basis=LGPD.CONTRATO)

        assert (Purposes.FATURAMENTO.code, Purposes.FATURAMENTO.registry) == ("faturamento", "Purposes")

    def test_purpose_rejects_untyped_consent_and_recipient(self):
        with pytest.raises(TypeError):
            Purpose("Ofertas", legal_basis=LGPD.CONSENTIMENTO, consent="tabela de aceite")
        with pytest.raises(TypeError):
            Purpose("Ofertas", legal_basis=LGPD.CONTRATO, shared_with=["parceiro"])
        purpose = Purpose(
            "Ofertas", legal_basis=LGPD.CONSENTIMENTO, consent=ConsentRef("Consentimento", "ofertas"),
            shared_with=(Recipient("Plataforma de e-mail", reason="envio", country="US"),),
        )
        assert LGPD.is_transfer(purpose.shared_with[0].country) and not LGPD.is_transfer("BR")

    def test_legal_basis_articles(self):
        assert LGPD.CONTRATO.article and not LGPD.CONTRATO.sensitive_article
        assert LGPD.PREVENCAO_FRAUDE.sensitive_article and not LGPD.PREVENCAO_FRAUDE.article
        assert LGPD.CONTRATO.label == "LGPD.CONTRATO" and LGPD.LEGITIMO_INTERESSE.article == "art. 7º, IX"

    def test_personal_rules(self):
        with pytest.raises(ValueError):
            Personal(Category.SENSITIVE_HEALTH, purposes=[FATURAMENTO], mask=Mask.PARTIAL)
        assert Personal(Category.SENSITIVE_HEALTH, purposes=[FATURAMENTO]).effective_mask is Mask.REDACT
        assert Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]).effective_mask is Mask.HMAC
        with pytest.raises(TypeError):
            Personal(Category.IDENTIFIER, purposes=["faturamento"])
        assert Category.TODO.is_todo and Category.SENSITIVE_RACIAL.is_sensitive

    def test_retention_cutoff_and_hold(self):
        retention = Retention(years=5, days=10)
        assert retention.cutoff(date(2026, 12, 20)) == date(2021, 12, 10)
        assert Retention(years=1).cutoff(date(2028, 2, 29)) == date(2027, 2, 28)
        with pytest.raises(ValueError):
            Retention()
        hold = LegalHold(LGPD.GUARDA_OBRIGACAO_LEGAL, "Processo 0000000-00.2026")
        held = Retention(years=5, legal_hold=hold, then=Erasure.ANONYMIZE)
        assert held.held and "retido" in held.describe() and "anonimizar" in held.describe()

    def test_organization_uses_roles(self):
        org = Organization("Empresa Exemplo Ltda.", dpo=Role("DPO", contact="dpo@example.com"))
        assert org.country is None and org.laws == ()  # nada forçado: a empresa escolhe
        with pytest.raises(TypeError):
            Organization("Empresa", dpo="Fulano")

    def test_classification_is_computed_and_floor_only_raises(self):
        common = Personal(Category.IDENTIFIER, purposes=[FATURAMENTO])
        sensitive = Personal(Category.SENSITIVE_HEALTH, purposes=[FATURAMENTO])
        assert classify([]) is Classification.INTERNAL
        assert classify([common]) is Classification.CONFIDENTIAL
        assert classify([sensitive]) is Classification.RESTRICTED
        assert classify([common], subjects=Subjects.MINORS) is Classification.RESTRICTED
        assert classify([common], floor=Classification.PUBLIC) is Classification.CONFIDENTIAL
        assert classify([], floor=Classification.RESTRICTED) is Classification.RESTRICTED


class _Paciente(BaseEntity):
    """Entidade de teste com dado sensível e de menores."""

    class Columns:
        ID = Column("id", int, nullable=False)
        DIAGNOSTICO = Column("diagnostico", str, personal=Personal(Category.SENSITIVE_HEALTH, purposes=[FATURAMENTO]))

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "saude/paciente"
        self.filename = "paciente"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.subjects = (Subjects.PATIENTS, Subjects.MINORS)


class TestEntityGovernance:
    def test_entity_classification_and_describe(self):
        entity = _Paciente.sample()
        assert entity.classification is Classification.RESTRICTED
        described = entity.describe()
        assert described["subjects"] == ["pacientes", "criancas_e_adolescentes"]
        assert described["classification"] == "restricted"

    def test_column_term_and_definition_are_text(self):
        column = Column("valor", float, term=" Valor líquido ", definition="Bruto menos desconto.")
        assert (column.term, column.definition) == ("Valor líquido", "Bruto menos desconto.")
        assert column.describe()["definition"] == "Bruto menos desconto."
        with pytest.raises((TypeError, ValueError, EntityDeclarationError)):
            Column("valor", float, term="   ")

    def test_entity_rejects_person_in_certified_by(self):
        class Certificada(_Paciente):
            def __init__(self, date_reference: datetime):
                """Configurações da entidade"""
                super().__init__(date_reference)
                self.certified_by = "Fulana de Tal"

        with pytest.raises(EntityDeclarationError):
            Certificada.sample()


# ---------------------------------------------------------------------------
# máscara
# ---------------------------------------------------------------------------
class _Vault:
    """SecretProvider de teste: expõe get_secret(nome) como o de config/secrets.py."""

    def __init__(self, secrets):
        self.secrets = secrets
        self.calls = []

    def get_secret(self, name):
        self.calls.append(name)
        if name not in self.secrets:
            raise KeyError(f"https://cofre.vault.azure.net/secrets/{name} não existe")
        return self.secrets[name]


class _Cliente(BaseEntity):
    """Cliente de teste."""

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
        EMAIL = Column("email", str, personal=Personal(Category.CONTACT, purposes=[FATURAMENTO], mask=Mask.PARTIAL))
        SAUDE = Column("saude", str, personal=Personal(Category.SENSITIVE_HEALTH, purposes=[FATURAMENTO]))

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "cliente"
        self.filename = "cliente"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.subject_key = self.Columns.CPF


def _frame():
    return pl.DataFrame({"id": [1, 2], "cpf": [CPF_A_FMT, CPF_A],
                         "email": ["Diana@Empresa.com.br", None], "saude": ["asma", "x"]})


class TestMask:
    def test_key_from_vault_with_get_secret(self):
        vault = _Vault({"mask-key": KEY})
        key = MaskKey.from_secrets(vault, "mask-key")
        assert key.value == KEY.encode() and vault.calls == ["mask-key"]
        assert "mask-key" in key.origin and KEY not in key.origin and KEY not in repr(key)

    def test_vault_error_fails_closed_without_leaking(self):
        with pytest.raises(MaskKeyMissing) as error:
            MaskKey.from_secrets(_Vault({}), "mask-key")
        assert "vault.azure.net" not in str(error.value) and "KeyError" in str(error.value)
        with pytest.raises(MaskKeyMissing):
            apply_masks(_frame(), _Cliente, None)

    def test_short_or_missing_key(self):
        with pytest.raises(MaskKeyMissing, match="curta demais"):
            MaskKey("curta", origin="teste")
        with pytest.raises(MaskKeyMissing):
            apply_masks(_frame(), _Cliente, None)

    def test_hmac_partial_redact_and_normalization(self):
        out = apply_masks(_frame(), _Cliente, MASK)
        assert out["cpf"][0] == out["cpf"][1]  # mesmo CPF com e sem pontuação → mesmo token
        assert M.is_token(out["cpf"][0], KEY.encode()) and CPF_A not in out["cpf"][0]
        assert out["email"][0] == "D***@Empresa.com.br" and out["email"][1] is None
        assert list(out["saude"]) == ["***", "***"]  # sensível: REDACT por padrão
        assert frame_attrs(out)[M.MASKED_ATTR] == {"cpf": "hmac", "email": "partial", "saude": "redact"}
        assert frame_attrs(out)[M.KEY_ATTR] == M.key_id(KEY.encode())

    def test_partial_formats_from_proposal(self):
        assert M.partial_mask("123.456.789-01") == "***.456.789-**"
        assert M.partial_mask("diana@empresa.com.br") == "d***@empresa.com.br"
        assert M.partial_mask("12.345.678/0001-95") == "**.***.678/0001-**"
        assert M.partial_mask("(11) 98765-4321") == "*******4321"
        assert M.partial_mask("Maria da Silva") == "M**** d* S****"

    def test_parquet_metadata_carries_marker_and_key_id_never_key(self):
        out = apply_masks(_frame(), _Cliente, MASK)
        metadata = M.parquet_metadata(out)
        assert metadata[M.PARQUET_KEY_ID_METADATA_KEY].decode() == M.key_id(KEY.encode())
        assert KEY.encode() not in b"".join(metadata.values())
        attrs = M.attrs_from_parquet(metadata)
        assert attrs[M.MASKED_ATTR]["cpf"] == "hmac" and attrs[M.KEY_ATTR].startswith("k1:")

    def test_written_parquet_is_not_masked_twice(self, tmp_path):
        entity = _Cliente(datetime(2026, 12, 18))
        entity.storage_provider = LocalStorageProvider(tmp_path, container="datalake")
        client = entity.storage_provider.client()
        entity.write_data_by_date(apply_masks(_frame(), _Cliente, MASK), client, MASK)
        again = entity.read_data_by_date(client, MASK)
        first = apply_masks(_frame(), _Cliente, MASK)
        assert list(again["cpf"]) == list(first["cpf"])
        assert frame_attrs(again)[M.KEY_ATTR] == M.key_id(KEY.encode())

    def test_rotation_warns(self):
        old = apply_masks(_frame(), _Cliente, MASK)
        extra = with_attrs(put(old, cpf2=old["cpf"].to_list(), cpf=[CPF_B, CPF_B]), frame_attrs(old))
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            apply_masks(_drop_marker(extra, "cpf"), _Cliente,
                        MaskKey(OTHER_KEY, origin="chave nova"))
        assert any(issubclass(w.category, MaskKeyRotation) for w in caught)

    def test_todo_column_is_masked_too(self):
        class Rascunho(_Cliente):
            class Columns:
                ID = Column("id", int)
                NOME = Column("nome", str, personal=Personal(Category.TODO))

        out = apply_masks(pl.DataFrame({"id": [1], "nome": ["Maria"]}), Rascunho, MASK)
        assert out["nome"][0] != "Maria"

    def test_anonymize_is_irreversible_and_not_hmac(self):
        masked = apply_masks(_frame(), _Cliente, MASK)
        anonymized = anonymize_frame(to_pandas(masked), _Cliente, TEMPLATE_LIB)
        assert set(anonymized["cpf"]) == {M.REDACTED} and set(anonymized["saude"]) == {M.REDACTED}
        assert all(is_anonymized_row(row, ["cpf", "email", "saude"]) for _, row in anonymized.iterrows())


def _drop_marker(df, column):
    attrs = frame_attrs(df)
    attrs[M.MASKED_ATTR] = {k: v for k, v in attrs.get(M.MASKED_ATTR, {}).items() if k != column}
    return with_attrs(df, attrs)


# ---------------------------------------------------------------------------
# retenção e busca de titular (lake local)
# ---------------------------------------------------------------------------
class _Cadastro(BaseEntity):
    """Cadastro com retenção por partição."""

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "cadastro"
        self.filename = "cadastro"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = LocalStorageProvider(_Cadastro.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.subject_key = self.Columns.CPF
        self.retention = Retention(days=30)

    root = "."


class _CadastroRetido(_Cadastro):
    """Mesma entidade, em legal hold."""

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.path_prefix = "cadastro_retido"
        self.retention = Retention(days=30, legal_hold=LegalHold(LGPD.GUARDA_OBRIGACAO_LEGAL, "Processo 0000000-00.2026"))


@pytest.fixture
def lake(tmp_path):
    _Cadastro.root = str(tmp_path)
    client = _Cadastro.sample().storage_provider.client()
    for entity in (_Cadastro, _CadastroRetido):
        for day in (datetime(2026, 10, 1), datetime(2026, 12, 18)):
            entity(day).write_data_by_date(pl.DataFrame({"id": [1, 2], "cpf": [CPF_A, CPF_B]}), client, MASK)
    return client


class TestRetentionJob:
    def test_apply_is_required(self, lake):
        with pytest.raises(TypeError):
            run_retention([_Cadastro], lake, date(2026, 12, 20), TEMPLATE_LIB)  # sem apply
        with pytest.raises(TypeError):
            run_retention([_Cadastro], lake, date(2026, 12, 20), TEMPLATE_LIB, apply="sim")

    def test_plan_then_apply_then_idempotent_and_hold(self, lake):
        plan = run_retention([_Cadastro, _CadastroRetido], lake, date(2026, 12, 20), TEMPLATE_LIB, apply=False)
        actions = {(i.entity, i.action) for i in plan.items if i.action != "manter"}
        assert actions == {("_Cadastro", "apagar arquivo"), ("_CadastroRetido", "retido")}
        assert len(lake.list_paths("raw/cadastro")) == 2  # plano não grava
        applied = run_retention([_Cadastro, _CadastroRetido], lake, date(2026, 12, 20), TEMPLATE_LIB, apply=True)
        assert applied.ok
        assert lake.list_paths("raw/cadastro") == ["raw/cadastro/2026/12/2026.12.18/cadastro.csv"]
        assert len(lake.list_paths("raw/cadastro_retido")) == 2  # legal hold: intacto
        provider = _Cadastro.sample().storage_provider
        for control in lake.list_paths("_control/retention"):  # AUD-27: UTC com Z
            applied_at = json.loads(provider.get_data_buffer(control, lake).getvalue())["applied_at"]
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", applied_at)
        again = run_retention([_Cadastro], lake, date(2026, 12, 20), TEMPLATE_LIB, apply=True)
        assert not [i for i in again.items if i.changes]


class TestSubjectSearch:
    def test_found_not_found_and_never_the_value(self, lake):
        report = find_subject(CPF_A_FMT, [_Cadastro], lambda e: lake, MASK, TEMPLATE_LIB)
        assert report.found and report.complete
        assert {h.rows for h in report.hits} == {1}
        text = repr(report)
        assert CPF_A not in text and M.hmac_token(CPF_A, KEY.encode()) not in text
        assert not find_subject(CPF_ABSENT, [_Cadastro], lambda e: lake, MASK, TEMPLATE_LIB).found

    def test_unreadable_partition_makes_it_incomplete(self, lake, tmp_path):
        bad = tmp_path / "datalake" / "raw" / "cadastro" / "2026" / "12" / "2026.12.18" / "cadastro.csv"
        bad.write_bytes(b"\xff\xfe\x00 nada de csv")
        report = find_subject(CPF_A, [_Cadastro], lambda e: lake, MASK, TEMPLATE_LIB)
        assert not report.complete

    def test_without_key_fails_closed(self, lake):
        with pytest.raises(MaskKeyMissing):
            find_subject(CPF_A, [_Cadastro], lambda e: lake, None, TEMPLATE_LIB)


def test_handler_roundtrip_keeps_marker():
    handler = HandlerFactory.get_file_handler("parquet")
    buffer = BytesIO()
    handler.write_data(apply_masks(_frame(), _Cliente, MASK), buffer)
    back = handler.read_data(BytesIO(buffer.getvalue()))
    assert frame_attrs(back)[M.MASKED_ATTR]["saude"] == "redact"
