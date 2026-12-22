"""As leis de privacidade da lib: LGPD, GDPR, CCPA, lei derivada e lei própria da empresa."""
import pytest

from daedaluspy.generators.entity import looks_personal
from daedaluspy.generators.upgrade import migrate_seed
from daedaluspy.lib_template.governance import (
    CCPA,
    GDPR,
    LGPD,
    Category,
    LegalBasis,
    LegalHold,
    Mask,
    Organization,
    Personal,
    PrivacyLaw,
    Purpose,
    Recipient,
)


def test_purpose_holds_one_basis_per_law():
    purpose = Purpose("Cobrar", legal_basis=[LGPD.CONTRATO, GDPR.CONTRACT])
    assert purpose.bases_for(GDPR) == (GDPR.CONTRACT,) and purpose.bases_for(CCPA) == ()
    assert hash(purpose) and Personal(Category.CONTACT, [purpose]).legal_bases == (LGPD.CONTRATO, GDPR.CONTRACT)


@pytest.mark.parametrize("value", [(), None, "contrato", LGPD, LegalBasis("Solta", article="art. 1")])
def test_purpose_needs_the_basis_of_a_law(value):
    with pytest.raises(TypeError):
        Purpose("Cobrar", legal_basis=value)


def test_derived_law_owns_its_copy_of_the_bases():
    class UKGDPR(GDPR):
        title = "UK GDPR"
        territory = ("GB",)

    assert UKGDPR.CONTRACT.law is UKGDPR and GDPR.CONTRACT.law is GDPR and UKGDPR.CONTRACT != GDPR.CONTRACT
    assert UKGDPR.HOLD_LEGAL_CLAIMS.describe() == "UKGDPR, Art. 17(3)(e): legal claims"
    assert len(UKGDPR.bases()) == len(GDPR.bases())


def test_law_is_validated_when_declared():
    with pytest.raises(ValueError):
        type("SemTitulo", (PrivacyLaw,), {"BASE": LegalBasis("Base", article="1")})
    with pytest.raises(TypeError):
        type("SemBase", (PrivacyLaw,), {"title": "Lei sem base"})
    with pytest.raises(ValueError):
        type("PaisErrado", (PrivacyLaw,), {"title": "Lei", "territory": ("Brasil",), "BASE": LegalBasis("Base", article="1")})


def test_sensitive_depends_on_the_law():
    under = lambda basis: Personal(Category.GOVERNMENT_ID, [Purpose("Uso", legal_basis=basis)])  # noqa: E731
    assert under(LGPD.CONTRATO).effective_mask is Mask.HMAC
    assert under(CCPA.SERVICES).effective_mask is Mask.REDACT
    assert under((LGPD.CONTRATO, CCPA.SERVICES)).effective_mask is Mask.REDACT  # vale a lei mais rígida


def test_transfer_depends_on_the_law():
    assert GDPR.is_transfer("BR") and not GDPR.is_transfer("NO")
    assert LGPD.is_transfer("PT") and not CCPA.is_transfer("BR")
    with pytest.raises(ValueError):
        Recipient("Parceiro", country="Brasil")


def test_organization_accepts_only_laws():
    assert Organization("Empresa", laws=GDPR).laws == (GDPR,)
    for wrong in (["LGPD"], [PrivacyLaw], [LGPD.CONTRATO]):
        with pytest.raises(TypeError):
            Organization("Empresa", laws=wrong)


def test_legal_hold_needs_the_reason_of_a_law():
    with pytest.raises(TypeError):
        LegalHold("obrigação legal", "Processo 1")
    assert LegalHold(CCPA.HOLD_LEGAL_OBLIGATION, "IRS").describe().startswith("CCPA, § 1798.105(d)(8)")


def test_upgrade_moves_the_old_enum_to_the_lgpd():
    old = 'from .types import ConsentRef, LegalBasis, Purpose\n\nX = Purpose("x", legal_basis=LegalBasis.CONTRATO)\n'
    new = migrate_seed(old)
    assert "import ConsentRef, LGPD, Purpose" in new and "legal_basis=LGPD.CONTRATO" in new
    assert migrate_seed(new) == new


@pytest.mark.parametrize(("column", "personal"), [
    ("customer_name", True), ("ssn", True), ("passport", True), ("name", False), ("product_name", False), ("file_name", False),
])
def test_create_data_marks_english_columns(column, personal):
    assert looks_personal(column) is personal
