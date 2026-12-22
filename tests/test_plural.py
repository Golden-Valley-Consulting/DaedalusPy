"""
AUD-32: uma função de plural só (``lib_template/tools/text.py``), usada pela lib gerada e pelo CLI.
Nenhuma mensagem diz "1 chaves" ou "1 linhas".
"""
import re
from pathlib import Path

import pandas as pd
import pytest

from daedaluspy.lib_template.tools.text import plural

ROOT = Path(__file__).resolve().parent.parent / "daedaluspy"

# Número interpolado seguido de substantivo no plural, sem passar pelo plural().
_PATTERN = re.compile(
    r"\{(?P<expr>[^{}]+)\} (?P<word>linhas|chaves|regras|avisos|erros|arquivos|entidades|pipelines|colunas|dias|"
    r"partições|caracteres|nós|novos|alterados|processados|titulares|ocorrências|valores|steps|fontes)\b"
)
# Placeholders que nunca valem 1: constantes e contagens que só aparecem acima de um limite maior que 1.
_NEVER_ONE = {
    "MIN_KEY_LENGTH", "MIN_MASK_KEY", "MAX_EXECUTE_LINES", "s.execute_lines", "len(days)", "len(producers)",
    "len(ids)",
}
@pytest.mark.parametrize(("count", "expected"), [
    (0, "0 linhas"), (1, "1 linha"), (2, "2 linhas"), (-1, "-1 linha"), (1234, "1234 linhas"),
])
def test_plural_concorda_com_o_numero(count, expected):
    assert plural(count, "linha") == expected


def test_plural_irregular_e_numero_formatado():
    assert plural(1, "partição", "partições") == "1 partição"
    assert plural(3, "partição", "partições") == "3 partições"
    assert plural(1234, "linha", number="1.234") == "1.234 linhas"
    assert plural(1, "linha", number="1") == "1 linha"


def test_nenhuma_mensagem_monta_plural_a_mao():
    """O padrão "{n} <plural>" só fica onde n nunca é 1; o resto passa pelo plural(), sem exceção."""
    found = set()
    for path in ROOT.rglob("*.py"):
        relative = path.relative_to(ROOT).as_posix()
        for match in _PATTERN.finditer(path.read_text(encoding="utf-8")):
            expr = match.group("expr").split(":")[0].strip()
            if expr in _NEVER_ONE:
                continue
            found.add((relative, expr, match.group("word")))
    assert found == set()


def test_mensagens_do_contrato_no_singular():
    """G21 da auditoria: "duplicada em 1 chave (2 de 3 linhas)", não "1 chaves"; e "1 regra ok em 1 linha"."""
    from tests.lib_fixtures import PedidoVenda

    df = PedidoVenda.fake(rows=2, seed=1)
    df = pd.concat([df, df.head(1)], ignore_index=True)
    report = PedidoVenda.sample().validate(df)
    assert "duplicada em 1 chave (2 de 3 linhas)" in str(report)
    single = PedidoVenda.sample().validate(PedidoVenda.fake(rows=1, seed=1))
    assert single.ok and re.search(r": \d+ regras? ok em 1 linha$", str(single))


def test_chave_curta_no_singular():
    """masks.py: a chave de 1 caractere diz "1 caractere", não "1 caracteres"."""
    from daedaluspy.lib_template.governance.masks import MaskKey, MaskKeyMissing

    with pytest.raises(MaskKeyMissing, match=r"curta demais \(1 caractere; mínimo"):
        MaskKey("x", origin="teste")
    with pytest.raises(MaskKeyMissing, match=r"curta demais \(5 caracteres; mínimo"):
        MaskKey("curta", origin="teste")
