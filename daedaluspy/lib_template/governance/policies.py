"""
Políticas próprias da empresa, carregadas pelo ``daedaluspy check`` além das nativas.
Arquivo da empresa: o DaedalusPy gera uma vez e não regenera.

Cada política é uma função decorada com ``@policy(código, severity=...)`` que recebe
a entidade e devolve a mensagem da violação, ou ``None`` quando está tudo certo.
Política que levanta exceção vira achado de erro no check (falha fechado).

Exemplo:

    @policy("ACME-01", severity="error")
    def model_tem_frescor(entity):
        # Entidade model precisa declarar freshness.
        if entity.tier == "model" and entity.freshness is None:
            return "entidade model sem freshness"
"""
from .types import policy  # noqa: F401  (usado pelas políticas declaradas abaixo)
