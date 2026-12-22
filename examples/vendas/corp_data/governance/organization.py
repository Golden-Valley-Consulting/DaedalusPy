"""
A empresa que trata os dados: as leis de privacidade que ela segue e o encarregado (DPO), para o
registro das operações (ROPA). Arquivo da empresa: o DaedalusPy gera uma vez e não regenera.
Use papéis com caixa de grupo, nunca nomes de pessoas.

Nenhuma lei vale por padrão. Com dado pessoal e sem ``laws``, o ``daedaluspy check`` reprova (PRIV-10).
Prontas: ``LGPD`` (Brasil), ``GDPR`` (Europa) e ``CCPA`` (Califórnia).

Exemplo:

    ORGANIZATION = Organization(
        "Empresa Exemplo Ltda.",
        tax_id="00.000.000/0001-00",
        country="BR",
        laws=(LGPD, GDPR),
        dpo=Role("Encarregado de dados (DPO)", contact="dpo@empresa.com.br"),
        contact=Role("Atendimento ao titular", contact="privacidade@empresa.com.br"),
    )

Outra lei é uma classe declarada aqui, antes de ``Company``. As bases viram ``PIPEDA.CONSENT`` nas
finalidades (``from .organization import PIPEDA`` em purposes.py):

    class PIPEDA(PrivacyLaw):
        title = "Personal Information Protection and Electronic Documents Act"
        territory = ("CA",)
        CONSENT = LegalBasis("Consent", article="Principle 3", sensitive_article="Principle 3",
                             requires=[Evidence.CONSENT])

Lei derivada de uma pronta leva as bases dela: ``class UKGDPR(GDPR)`` com outro ``title`` e ``territory``.
Entidade que segue só parte das leis da empresa declara ``self.laws = (GDPR,)``.
"""
from typing import Optional

from .types import (  # noqa: F401  (usados nas declarações abaixo)
    CCPA,
    GDPR,
    LGPD,
    Evidence,
    LegalBasis,
    Organization,
    PrivacyLaw,
    Role,
)


class Company:
    """A empresa que trata os dados."""

    ORGANIZATION: Optional[Organization] = Organization(
        "Empresa Exemplo Ltda.",
        tax_id="00.000.000/0001-00",
        country="BR",
        laws=(LGPD,),
        dpo=Role("Encarregado de dados (DPO)", contact="dpo@example.com"),
        contact=Role("Atendimento ao titular", contact="privacidade@example.com"),
    )
