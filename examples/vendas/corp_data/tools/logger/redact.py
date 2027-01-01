# daedaluspy-template: tools/logger/redact.py v2.3.0 sha256:e210da8b942ecc78
"""
Limpeza de segredo e dado pessoal antes de qualquer log sair do processo.

``scrub(valor)`` percorre texto, dicionário e lista e troca por ``***``:

- pelo valor: todo segredo que a lib carregou (``SecretProvider.get_secret`` e a chave
  da máscara chamam ``register_secret``) e o valor de toda variável de ambiente com nome
  de segredo (``*_PASSWORD``, ``*_SECRET``, ``SEGREDO_*``, ``DATA_MASK_KEY``...), em
  qualquer formato que a mensagem traga;
- pelo padrão: token HMAC da máscara (``h1:...``) e hex longo (64+), JWT, chave privada,
  connection string, senha em URL, chaves de nuvem, ``nome_de_segredo=valor`` e valor
  com cara de chave (base64 ou hex longo) logo depois de uma palavra de segredo
  ("segredo", "token", "chave", "password"...);
- dado pessoal: CPF, CNPJ, e-mail, telefone e cartão, inclusive colado em letra ou ``_``
  (``nfe_<CPF>.xml``: no nome de arquivo não há borda de palavra antes do número);
- identificador que a empresa declara (``rules.identifier``: SSN, NIF...): quem chama passa os formatos em
  ``identifiers``. Vale só o formato, com ou sem dígito verificador certo, como no CPF.

Nome de arquivo: ``FILE_NAME_PATTERNS`` são os padrões pessoais que a lib procura
no nome de um arquivo (CPF, e-mail e telefone), sempre no nome normalizado (``normalized_name``:
``%XX`` decodificado e Unicode NFKC). O CPF casa com os blocos 3-3-3-2 colados ou separados por
``.``, ``-``, ``_``, espaço ou ``/``; o telefone aceita o ``0`` + operadora na frente.
``redact_file_name`` troca o trecho por ``***`` sem precisar de chave. É defesa extra nas mensagens
e no ``audit lake`` (LAKE-12): o nome de origem não sai do raw porque a lib nunca o usa fora dele
(a saída se chama ``<filename>_<timestamp>``; ``data/base/save_by.py``, ``SaveByFile.output_name``), e
nome de pessoa não tem padrão.

É uma rede de segurança: o certo é não colocar o dado no log. Por isso o ``Logger``
também nunca grava traceback nem a mensagem da exceção, só o tipo do erro.
"""
from __future__ import annotations

import contextlib
import logging
import os
import re
import sys
import unicodedata
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, List, Match, Optional, Pattern, Sequence, Set, Tuple, Union, overload
from urllib.parse import unquote

REDACTED = "***"
VERBOSE_LOGGER = "daedalus.verbose"
MAX_VERBOSE_TEXT = 300
# Texto de exceção que pode ter valor do raw (erro de step, de leitura e de tipo): só no stderr de quem
# pediu --verbose, nunca gravado. Não propaga para o root: com o log do orquestrador
# em DEBUG, o texto iria para o arquivo de log do job. O NullHandler segura o "last resort" do logging;
# quem quer ver põe o próprio handler (o --verbose do CLI e do main gerado, em ``verbose_to_stderr``).
verbose_log = logging.getLogger(VERBOSE_LOGGER)
verbose_log.propagate = False
if not any(isinstance(handler, logging.NullHandler) for handler in verbose_log.handlers):
    verbose_log.addHandler(logging.NullHandler())
MIN_SECRET_LENGTH = 8  # valor menor que isso não é trocado pelo valor (estragaria o texto)
_MAX_REGISTERED = 256

_SECRET_KEY_NAMES = re.compile(
    r"(pass(word|wd)?|senha|secret|segredo|token|api[_-]?key|access[_-]?key|account[_-]?key|"
    r"credential|private[_-]?key|connection[_-]?string|conn[_-]?str|sas|signature|authorization|cookie|mask[_-]?key)",
    re.IGNORECASE,
)
# nome que tem palavra de segredo mas não guarda segredo: classe de exceção, nome, origem, id
_NOT_A_SECRET_NAME = re.compile(
    r"(?i)(provider|name|names|scope|prefix|id|ids|url|uri|path|file|env|type|kind|source|origin|"
    r"missing|error|exception|warning|failed|rotation|config)$"
)
_CONTEXT_WORDS = re.compile(
    r"(?i)\b(secret|secrets|segredo|segredos|senha|password|passwd|token|chave|key|credencial|credential|apikey)\b"
)
# "line 1", "column 37", "linha 4", "position 17": posição de erro de parser (XML, JSON) depois de "token:".
# Só a palavra de posição seguida de espaço e número; "token: line1x9..." continua sendo segredo.
_PARSER_POSITION = r"(?!(?:line|linha|column|coluna|col|position|posi[çc][ãa]o|pos|offset|char|byte)\s+\d)"
_CANDIDATE = re.compile(r"(?<![A-Za-z0-9+/_\-])[A-Za-z0-9+/_\-]{16,}={0,2}")

_registered: Set[str] = set()


def register_secret(value: Union[str, bytes, None]) -> None:
    """Guarda o valor de um segredo carregado para trocá-lo por ``***`` em todo texto limpo por este módulo."""
    if value is None:
        return
    text = value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)
    text = text.strip()
    if len(text) < MIN_SECRET_LENGTH or len(_registered) >= _MAX_REGISTERED:
        return
    _registered.add(text)


def is_secret_name(name: str) -> bool:
    """O nome (chave de dicionário, variável, parâmetro) indica um segredo?"""
    return bool(_SECRET_KEY_NAMES.search(name)) and not _NOT_A_SECRET_NAME.search(name)


def _known_values() -> List[str]:
    """Segredos registrados e valores de variáveis de ambiente com nome de segredo, maiores primeiro."""
    values = set(_registered)
    for name, value in os.environ.items():
        value = value.strip()
        if len(value) >= MIN_SECRET_LENGTH and is_secret_name(name):
            values.add(value)
    return sorted(values, key=len, reverse=True)


def _secret_assignment(match: Match[str]) -> str:
    """``nome=valor`` com nome de segredo vira ``nome=***``; classe de exceção e nome de origem ficam."""
    name = match.group(1)
    if _NOT_A_SECRET_NAME.search(name):
        return match.group(0)
    return f"{name}={REDACTED}"


def _looks_random(blob: str) -> bool:
    """Base64 ou hex com cara de chave (não palavra, não caminho, não nome de variável)."""
    core = blob.rstrip("=")
    has_digit = any(c.isdigit() for c in core)
    has_lower = any(c.islower() for c in core)
    has_upper = any(c.isupper() for c in core)
    if "/" in core or "_" in core:  # caminho e NOME_DE_VARIAVEL: só se tiver as três classes
        return has_digit and has_lower and has_upper
    if re.fullmatch(r"[0-9a-fA-F]+", core):
        return has_digit and len(core) >= 16
    return has_digit and (has_lower or has_upper) or (has_lower and has_upper and len(core) >= 24)


def _secret_after_word(match: Match[str]) -> str:
    """Valor com cara de chave até 40 caracteres depois de "segredo", "token", "chave"..."""
    blob = match.group(0)
    before = match.string[max(0, match.start() - 40):match.start()]
    if before.endswith("k1:") or not _looks_random(blob) or not _CONTEXT_WORDS.search(before):
        return blob
    return REDACTED


_Replacement = Union[str, Callable[[Match[str]], str]]

# Dado pessoal no nome de um arquivo (o trecho antes da extensão), sempre no nome normalizado. Borda
# de dígito, não de palavra: em "nfe_<CPF>" o "_" e a letra são caracteres de palavra, e o \b do texto
# livre não casa. Entre os blocos do CPF vale até três separadores que um sistema põe ao limpar um nome
# de arquivo (".", "-", "_", "/", vírgula e travessões), com espaço em volta ("--",
# "," e "–"; o espaço de largura zero sai antes, no ``normalized_name``).
_NAME_SEPARATOR = r"(?:\s*[._/,\-\u2010-\u2015\u2212]{0,3}\s*)"
_NAME_EMAIL = re.compile(r"[A-Za-z0-9._%+\-]*@[A-Za-z0-9.\-]*")  # qualquer trecho com @ (até sem o domínio)
_NAME_CPF = re.compile(  # 11 dígitos em blocos 3-3-3-2, colados ou com separador
    rf"(?<!\d)\d{{3}}{_NAME_SEPARATOR}\d{{3}}{_NAME_SEPARATOR}\d{{3}}{_NAME_SEPARATOR}\d{{2}}(?!\d)"
)
_NAME_PHONE = re.compile(  # telefone do Brasil: DDD sem zero, fixo 2-5 ou celular 9, com +55 ou 0 + operadora
    r"(?<!\d)(?:\+?55[\s._\-]?)?(?:0[\s._\-]?\d{2}[\s._\-]?)?\(?[1-9]{2}\)?[\s._\-]?(?:9\d{4}|[2-5]\d{3})"
    r"[\s._\-]?\d{4}(?!\d)"
)
FILE_NAME_PATTERNS: Tuple[Pattern[str], ...] = (_NAME_EMAIL, _NAME_CPF, _NAME_PHONE)
_EXTENSION = re.compile(r"\.[A-Za-z0-9]{1,8}$")
_UNSAFE_IN_NAME = re.compile(r"[/\\\x00-\x1f\x7f]")  # "/" e controle que o %XX decodificado traria
_MAX_DECODE = 3  # %2540 → %40 → @: decodifica até estabilizar, no máximo 3 vezes


def split_extension(name: str) -> Tuple[str, str]:
    """``("nfe_001", ".xml")``; sem extensão reconhecível, ``(nome, "")``."""
    match = _EXTENSION.search(name)
    return (name[: match.start()], match.group(0)) if match and match.start() > 0 else (name, "")


_AT_WORD = re.compile(r"\s*[(\[{]\s*(?:at|arroba)\s*[)\]}]\s*", re.IGNORECASE)  # fulano(at)empresa.com


def normalized_name(name: str) -> str:
    """O nome do arquivo (ou o texto) como os padrões o procuram."""
    text = str(name)
    for _ in range(_MAX_DECODE):
        decoded = unquote(text)
        if decoded == text:
            break
        text = decoded
    text = unicodedata.normalize("NFKC", text)
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Cf")
    return _AT_WORD.sub("@", text)


def personal_in_name(name: str) -> bool:
    """O nome do arquivo (normalizado, sem a extensão) tem trecho com forma de CPF, e-mail ou telefone?"""
    stem, _ = split_extension(normalized_name(name))
    return any(pattern.search(stem) for pattern in FILE_NAME_PATTERNS)


def replace_personal_in_name(name: str, replacement: Callable[[str], str]) -> str:
    """O nome com cada trecho pessoal trocado por ``replacement(trecho)``."""
    text = str(name)
    if not personal_in_name(text):
        return text
    stem, extension = split_extension(normalized_name(text))
    for pattern in FILE_NAME_PATTERNS:
        stem = pattern.sub(lambda match: replacement(match.group(0)), stem)
    return _UNSAFE_IN_NAME.sub("_", stem + extension)


def redact_file_name(name: str) -> str:
    """O nome do arquivo com cada trecho pessoal trocado por ``***`` (sem chave; para mostrar)."""
    return replace_personal_in_name(name, lambda _segment: REDACTED)


@overload
def shown_path(path: None) -> None: ...
@overload
def shown_path(path: str) -> str: ...
def shown_path(path: Optional[str]) -> Optional[str]:
    """Caminho para mostrar: o nome do arquivo (último trecho) sem dado pessoal. ``None`` continua ``None``."""
    if path is None:
        return None
    folder, slash, name = str(path).rpartition("/")
    return f"{folder}{slash}{redact_file_name(name)}"


_DASHES = dict.fromkeys([*range(0x2010, 0x2016), 0x2212], "-")  # hífen e travessão que o Word e o PDF trocam
_INLINE_FLAGS = re.compile(r"^\(\?[aiLmsux]+\)")


@dataclass(frozen=True)
class Identifier:
    """Formato de um identificador de pessoa declarado pela empresa, para procurar no meio de um texto."""

    name: str
    pattern: str
    regex: Pattern[str] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        flags = re.compile(self.pattern).flags | re.IGNORECASE
        body = _INLINE_FLAGS.sub("", self.pattern)  # "(?i)" só pode abrir a expressão: já está em flags
        # borda de dígito, não de palavra: colado em letra ou "_" (doc_<SSN>.pdf) também é o identificador
        object.__setattr__(self, "regex", re.compile(rf"(?<!\d)(?:{body})(?!\d)", flags))

    def hide(self, text: str) -> str:
        out, end = [], 0
        for match in self.regex.finditer(text.translate(_DASHES)):  # mesma posição: a troca é de um por um
            if match.group(0):
                out += [text[end:match.start()], REDACTED]
                end = match.end()
        return "".join(out) + text[end:]


_SECRETS: Tuple[Tuple[Pattern[str], _Replacement], ...] = (
    # token da máscara (mesmo truncado) e hex longo (HMAC, hash sem sal): ligam o titular entre sistemas
    (re.compile(r"(?i)\bh1:[0-9a-f]{8,}"), REDACTED),
    (re.compile(r"(?i)(?<![0-9a-f])[0-9a-f]{64,}(?![0-9a-f])"), REDACTED),
    # chave privada e JWT
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.DOTALL), REDACTED),
    (re.compile(r"\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\b"), REDACTED),
    # connection strings (Azure Storage, Service Bus, SQL Server, Postgres em formato chave=valor)
    (re.compile(r"(?i)\b(AccountKey|SharedAccessSignature|SharedAccessKey|AccessKey|Password|Pwd|User ID|Uid)=[^;\s\"']+"),
     r"\1=" + REDACTED),
    (re.compile(r"(?i)([?&](sig|se|sv|sp|st|spr|srt|ss|skoid|sktid|skt|ske|sks|skv)=)[^&\s\"']+"), r"\1" + REDACTED),
    # usuário e senha em URL: scheme://user:senha@host
    (re.compile(r"(?i)\b([a-z][a-z0-9+.\-]*://)[^/\s:@]+:[^/\s@]+@"), r"\1" + REDACTED + "@"),
    # Bearer/Basic e chaves de nuvem
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{8,}"), r"\1 " + REDACTED),
    (re.compile(r"\b(AKIA|ASIA)[A-Z0-9]{16}\b"), REDACTED),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"), REDACTED),
    (re.compile(r"\bxox[baprs]-[A-Za-z0-9\-]{10,}\b"), REDACTED),
    # chave=valor com nome de segredo, em texto livre (não pega "MaskKeyMissing: ..." nem SECRETS_PROVIDER=,
    # nem a posição de erro do parser: "unclosed token: line 1, column 37" fica como está)
    (re.compile(r"(?i)\b([A-Za-z_]*" + _SECRET_KEY_NAMES.pattern + r"[A-Za-z_]*)\s*[:=]\s*"
                + _PARSER_POSITION + r"[\"']?[^\s\"',;]{3,}"),
     _secret_assignment),
    # valor com cara de chave logo depois de uma palavra de segredo ("segredo c2Vn...", "token abc123...")
    (_CANDIDATE, _secret_after_word),
)
_PERSONAL: Tuple[Tuple[Pattern[str], _Replacement], ...] = (
    (re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), REDACTED),
    (re.compile(r"\b\d{2}\.?\d{3}\.?\d{3}/?\d{4}-?\d{2}\b"), REDACTED),  # CNPJ
    (re.compile(r"\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b"), REDACTED),  # CPF
    (re.compile(r"\b(?:\d[ -]?){13,19}\b"), REDACTED),  # cartão e números longos
    (re.compile(r"(?:\+?55\s?)?\(?\b\d{2}\)?\s?9?\d{4}[-\s]?\d{4}\b"), REDACTED),  # telefone BR
    # o mesmo colado em letra ou "_", como no nome de arquivo (nfe_<CPF>.xml, contrato_<CPF formatado>.xml)
    (_NAME_CPF, REDACTED),
    (_NAME_PHONE, REDACTED),
)


def _scrub_once(text: str, identifiers: Sequence[Identifier]) -> str:
    out = text
    for value in _known_values():
        if value in out:
            out = out.replace(value, REDACTED)
    for pattern, replacement in _SECRETS:
        out = pattern.sub(replacement, out)
    for identifier in identifiers:  # antes dos padrões do Brasil: o de telefone levaria só parte de um número de fora
        out = identifier.hide(out)
    for pattern, replacement in _PERSONAL:
        out = pattern.sub(replacement, out)
    return out


def scrub_text(text: str, identifiers: Sequence[Identifier] = ()) -> str:
    """Texto com segredos (pelo valor e pelo padrão) e dado pessoal trocados por ``***``."""
    out = _scrub_once(str(text), identifiers)
    normalized = normalized_name(out)
    if normalized != out:
        cleaned = _scrub_once(normalized, identifiers)
        if cleaned != normalized:
            return cleaned
    return out


def verbose_text(text: str, identifiers: Sequence[Identifier] = ()) -> str:
    """O texto de exceção que vai para o log ``daedalus.verbose``: limpo (``scrub_text``) e cortado."""
    cleaned = scrub_text(str(text), identifiers)
    return cleaned[:MAX_VERBOSE_TEXT] + ("..." if len(cleaned) > MAX_VERBOSE_TEXT else "")


@contextlib.contextmanager
def verbose_to_stderr(enabled: bool) -> Iterator[None]:
    """Liga o log ``daedalus.verbose`` no stderr durante o ``with`` e tira o handler no fim."""
    if not enabled:
        yield
        return
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("verbose: %(message)s"))
    level = verbose_log.level
    verbose_log.addHandler(handler)
    verbose_log.setLevel(logging.DEBUG)
    try:
        yield
    finally:
        verbose_log.removeHandler(handler)
        verbose_log.setLevel(level)


# O id da execução é sorteado, não vem do dado. Sem isto, um UUID com muitos dígitos parecia telefone ou cartão e
# saía cortado, e o log não casava mais com a execução.
_RUN_ID_NAMES = frozenset({"invocation_id", "correlation_id"})
_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def scrub(value: Any, _depth: int = 0) -> Any:
    """Cópia de ``value`` (texto, dicionário, lista) limpa de segredo e dado pessoal."""
    if _depth > 20:
        return REDACTED
    if isinstance(value, str):
        return scrub_text(value)
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            name = str(key)
            if name in _RUN_ID_NAMES and isinstance(item, str) and _UUID.fullmatch(item):
                out[name] = item
            else:
                out[name] = REDACTED if is_secret_name(name) else scrub(item, _depth + 1)
        return out
    if isinstance(value, (list, tuple, set)):
        return [scrub(item, _depth + 1) for item in value]
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return scrub_text(str(value))


__all__ = [
    "FILE_NAME_PATTERNS",
    "MAX_VERBOSE_TEXT",
    "REDACTED",
    "VERBOSE_LOGGER",
    "Identifier",
    "is_secret_name",
    "normalized_name",
    "personal_in_name",
    "redact_file_name",
    "replace_personal_in_name",
    "register_secret",
    "scrub",
    "scrub_text",
    "shown_path",
    "split_extension",
    "verbose_log",
    "verbose_text",
    "verbose_to_stderr",
]
