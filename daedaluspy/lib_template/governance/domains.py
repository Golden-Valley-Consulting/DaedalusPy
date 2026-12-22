"""
Domínios de dados da empresa. Arquivo da empresa: o DaedalusPy gera uma vez e não regenera.

Dono (negócio) e steward (técnico) são papéis com caixa de e-mail de grupo, nunca
nomes de pessoas: o código vai para o repositório e não deve carregar dado pessoal
de funcionário. A entidade aponta o domínio com ``self.domain = Domains.<NOME>``.

Entidade sem domínio com dono e steward: o ``check`` avisa (GOV-01) e o ``build``, o
``run`` e o ``FlowBuilder.run`` saem com 3 antes de ler qualquer dado. Na camada model,
declare também ``self.certified_by = Domains.<NOME>.steward`` (GOV-02).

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
