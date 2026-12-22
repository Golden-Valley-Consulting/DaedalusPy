"""
Finalidades de tratamento de dado pessoal, com a base da lei declarada em organization.py.
Arquivo da empresa: o DaedalusPy gera uma vez e não regenera.

A mesma finalidade tem a mesma base em toda a empresa. Bases, prazos e finalidades
são validados pelo encarregado (DPO); isto é desenho técnico, não parecer jurídico.

Exemplo:

    FATURAMENTO = Purpose("Emitir nota fiscal e cobrar o cliente", legal_basis=LGPD.CONTRATO)
"""
from .types import LGPD, ConsentRef, Purpose  # noqa: F401  (usados nas finalidades abaixo)


class Purposes:
    """Registro único de finalidades da empresa."""

    FATURAMENTO = Purpose("Emitir nota fiscal e cobrar o cliente", legal_basis=LGPD.CONTRATO)
    ATENDIMENTO = Purpose("Falar com o cliente sobre o pedido", legal_basis=LGPD.CONTRATO)
    ESCRITURACAO_FISCAL = Purpose(
        "Escriturar a nota fiscal e cumprir as obrigações acessórias", legal_basis=LGPD.OBRIGACAO_LEGAL,
    )
