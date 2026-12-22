# daedaluspy-template: governance/__init__.py v2.1.0 sha256:becc96b96f89aa71
"""
Governança como código: domínios, leis de privacidade, finalidades e máscaras da biblioteca.

``types.py`` e ``masks.py`` são da base (o ``daedaluspy upgrade`` atualiza). ``domains.py``,
``purposes.py``, ``organization.py`` e ``policies.py`` são da empresa: edite à vontade.
O glossário mora na entidade: ``Column(..., term=..., definition=...)``.
"""
from .domains import Domains
from .masks import MaskKey, MaskKeyMissing
from .purposes import Purposes
from .types import (
    CCPA,
    GDPR,
    LGPD,
    Category,
    Classification,
    ConsentRef,
    Domain,
    Erasure,
    Evidence,
    Freshness,
    HoldReason,
    LegalBasis,
    LegalHold,
    Mask,
    Organization,
    Personal,
    PrivacyLaw,
    Purpose,
    Recipient,
    Retention,
    Role,
    Subjects,
    policy,
)

__all__ = [
    "CCPA",
    "GDPR",
    "LGPD",
    "Category",
    "Classification",
    "ConsentRef",
    "Domain",
    "Domains",
    "Erasure",
    "Evidence",
    "Freshness",
    "HoldReason",
    "LegalBasis",
    "LegalHold",
    "Mask",
    "MaskKey",
    "MaskKeyMissing",
    "Organization",
    "Personal",
    "PrivacyLaw",
    "Purpose",
    "Purposes",
    "Recipient",
    "Retention",
    "Role",
    "Subjects",
    "policy",
]
