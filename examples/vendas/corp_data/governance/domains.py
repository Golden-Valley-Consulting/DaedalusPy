"""
Domínios de dados da empresa. Arquivo da empresa: o DaedalusPy gera uma vez e não regenera.

Dono e steward são papéis com caixa de e-mail de grupo, nunca nomes de pessoas.
A entidade aponta o domínio com ``self.domain = Domains.<NOME>``.

Exemplo:

    VENDAS = Domain(
        "vendas",
        description="Pedidos, faturamento e clientes.",
        owner=Role("Gerência comercial", contact="dados-vendas@empresa.com.br"),
        steward=Role("Engenharia de dados de vendas", contact="eng-dados@empresa.com.br"),
    )
"""
from .types import Domain, Role  # noqa: F401  (usados nos domínios declarados abaixo)


class Domains:
    """Registro único de domínios da empresa."""

    VENDAS = Domain(
        "vendas",
        description="Pedidos, faturamento e clientes.",
        owner=Role("Gerência comercial", contact="dados-vendas@example.com"),
        steward=Role("Engenharia de dados de vendas", contact="eng-dados@example.com"),
    )

    FISCAL = Domain(
        "fiscal",
        description="Notas fiscais eletrônicas recebidas e emitidas.",
        owner=Role("Controladoria fiscal", contact="dados-fiscal@example.com"),
        steward=Role("Engenharia de dados fiscal", contact="eng-dados@example.com"),
    )
