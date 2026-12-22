"""
Finalidades de tratamento de dado pessoal, cada uma com a base legal.
Arquivo da empresa: o DaedalusPy gera uma vez e não regenera.

A base vem da lei que a empresa escolheu em ``Company.ORGANIZATION`` (organization.py). Com mais de
uma lei, a finalidade tem a base de cada uma. A mesma finalidade tem as mesmas bases em toda a empresa.
Bases, prazos e finalidades são validados pelo encarregado (DPO); isto é desenho técnico, não parecer jurídico.

- Toda finalidade usada tem base em cada lei da entidade: PRIV-10.
- Legítimo interesse exige ``balancing_test`` (onde está o teste de balanceamento): PRIV-02.
- Consentimento exige ``consent=ConsentRef(entidade, código)`` (onde o aceite fica guardado): PRIV-02.
- Venda ou compartilhamento (CCPA) exige ``opt_out`` (onde o pedido de saída é atendido): PRIV-02.
- Dado sensível só aceita as bases que a lei prevê para ele: PRIV-03.
- ``shared_with`` lista com quem o dado é compartilhado (organização ou categoria, nunca pessoa) e o país.

Exemplo:

    FATURAMENTO = Purpose("Emitir nota fiscal e cobrar o cliente", legal_basis=LGPD.CONTRATO)
    OFERTAS = Purpose(
        "Enviar ofertas por e-mail",
        legal_basis=(LGPD.CONSENTIMENTO, GDPR.CONSENT),
        consent=ConsentRef("Consentimento", purpose_code="ofertas"),
        shared_with=[Recipient("Plataforma de e-mail", reason="envio", country="US")],
    )
"""
from .types import CCPA, GDPR, LGPD, ConsentRef, Purpose, Recipient  # noqa: F401  (usados nas finalidades abaixo)


class Purposes:
    """Registro único de finalidades da empresa."""
