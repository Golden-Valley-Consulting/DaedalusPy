"""
Saída do CLI segura em qualquer codificação (UX-12).

Com o stdout ou o stderr fora de UTF-8 (cp1252 no Windows com pipe, ``ascii`` num
container), o caractere que a codificação não tem cai para ASCII em vez de estourar
``UnicodeEncodeError``: ``→`` vira ``->``, ``é`` vira ``e`` (só onde a codificação não
tem o ``é``) e o resto vira ``?``. Acento que a codificação tem continua acento.
"""
import codecs
import unicodedata
from typing import Any, Dict, Tuple

ERROR_HANDLER = "daedaluspy-ascii"

ASCII_FALLBACK: Dict[str, str] = {
    "→": "->", "←": "<-", "↑": "^", "↓": "v", "⇒": "=>", "↔": "<->",
    "·": "-", "•": "*", "…": "...", "—": "-", "–": "-", "−": "-",
    "✓": "OK", "✔": "OK", "✗": "X", "✘": "X", "⚠": "!", "×": "x",
    "≥": ">=", "≤": "<=", "≠": "!=",
    "“": '"', "”": '"', "‘": "'", "’": "'", "«": '"', "»": '"',
    "│": "|", "─": "-", "├": "+", "└": "+", "┌": "+", "┐": "+", "┘": "+", "┬": "+", "┴": "+", "┼": "+",
}
_UTF = {"utf-8", "utf-16", "utf-32", "utf-8-sig"}


def ascii_of(text: str) -> str:
    """O texto só com ASCII: símbolos conhecidos pela tabela, letras sem acento, o resto ``?``."""
    out = []
    for char in text:
        if ord(char) < 128:
            out.append(char)
        elif char in ASCII_FALLBACK:
            out.append(ASCII_FALLBACK[char])
        else:
            plain = unicodedata.normalize("NFKD", char).encode("ascii", "ignore").decode("ascii")
            out.append(plain or "?")
    return "".join(out)


def _fallback(error: UnicodeError) -> Tuple[str, int]:
    if not isinstance(error, UnicodeEncodeError):
        raise error
    return ascii_of(error.object[error.start:error.end]), error.end


codecs.register_error(ERROR_HANDLER, _fallback)


def is_utf(stream: Any) -> bool:
    encoding = getattr(stream, "encoding", None)
    if not encoding:
        return True  # StringIO e afins: sem codificação, nada a estourar
    try:
        return codecs.lookup(encoding).name in _UTF
    except LookupError:
        return False


def make_safe(*streams: Any) -> None:
    """Troca o tratamento de erro de codificação dos streams que não são UTF-8 pelo fallback ASCII."""
    for stream in streams:
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is None or is_utf(stream):
            continue
        try:
            reconfigure(errors=ERROR_HANDLER)
        except (AttributeError, OSError, ValueError):  # stream fechado ou que não aceita reconfigurar
            continue


__all__ = ["ASCII_FALLBACK", "ERROR_HANDLER", "ascii_of", "is_utf", "make_safe"]
