# daedaluspy-template: governance/masks.py v2.2.0 sha256:2c4abdebc79a8101
"""
Máscara de dado pessoal aplicada em toda leitura pela lib.

``apply_masks(df, entity, mask_key)`` é a última coisa que todo ``read_data_by_*`` faz.
Não existe parâmetro para ler aberto. Sem a chave de HMAC a leitura falha
(``MaskKeyMissing``) em vez de entregar o dado aberto.

Falha fechado: o marcador "já mascarado" (``frame_attrs(df)["daedalus_masked"]`` e o
metadata ``daedalus.masked`` do Parquet) é só uma descrição, nunca prova. O
pandas preserva o marcador quando alguém faz ``df["cpf"] = ...`` e qualquer um
com escrita no lake forja o metadata. Por isso ``apply_masks`` confere o valor:

- HMAC: o token é ``h1:`` + 64 hex do HMAC-SHA256 do valor normalizado + 16 hex
  de um verificador derivado da mesma chave. Só passa sem mascarar de novo o
  token cujo verificador bate com a chave carregada; hash sem sal vindo da
  origem, token forjado, token de outra chave (rotação) e token do formato
  antigo (64 hex sem ``h1:``) são mascarados de novo, com aviso nos três últimos.
- PARTIAL e REDACT são idempotentes: a lib aplica sempre, e o que já estava
  mascarado fica igual.
- ``***`` vale como mascarado em qualquer máscara (não revela nada).

O metadata guarda ainda o identificador da chave (``daedalus.mask_key``, nunca a
chave). O token do raw é o mesmo que chega ao clear (MSK-04), e ler de novo um
token válido devolve o mesmo token (MSK-05).

Coluna fora do contrato também falha fechado: a lib só sabe o que é pessoal pelo
contrato, então coluna que o contrato não declara (coluna nova no raw de origem,
Parquet gravado fora da lib, coluna de trabalho de um step) sai ``***`` em toda
leitura (``apply_masks``) e em toda amostra (``redact_personal``), com o aviso
``UndeclaredColumns``, que diz a coluna e como declará-la. Nulo continua nulo.

A chave é um objeto ``MaskKey`` recebido por parâmetro por quem lê ou grava dado
pessoal (``read_data_by_*(client, mask_key)``, ``Config(lake, mask_key)``): a lib
não lê variável de ambiente nem guarda chave em estado global. Quem monta (o
notebook, o job ou o CLI) monta pelo ``MaskConfig`` da lib, no padrão das outras
configs: ``MaskConfig(env_source=EnvSource.SPARK, spark_session=spark).mask_key()``
(DOTENV em dev e testes, SPARK ou VAULT em produção). Sem a chave, a leitura de
coluna HMAC falha (``MaskKeyMissing``).

Nome de arquivo também é dado (AUD-30, AUD-36): sistema de origem que nomeia o arquivo pelo
titular (``nfe_<CPF>.xml``, ``Curriculo <nome>.pdf``) põe o dado pessoal no nome, e nome de pessoa
não tem padrão que a lib reconheça. Por isso o nome de origem nunca sai do raw: fora dele, todo
arquivo de origem é conhecido pelo nome que o pipeline lhe dá (``SaveByFile.output_name``:
``<filename>_<timestamp UTC>.<extensão>``) e, no controle, pela chave ``source_file_key`` (HMAC do
caminho do raw com a chave da máscara; sem a chave, ``MaskKeyMissing``, como a leitura). Para
mostrar o caminho de um objeto (``audit lake``, retenção, ``privacy subject``, ``show``, ``path``),
``shown_entity_path``: o arquivo de origem do raw sai ``***.<extensão>``, e fora do raw sai o nome
da saída, ou ``***`` se o objeto não tem o padrão (uma saída antiga, que pode ter o nome de origem).

Máscara não é anonimização: HMAC é pseudonimização (art. 13, § 4º) e o dado
continua pessoal. A máscara da lib também não substitui o controle de acesso
do storage: quem tem credencial do container lê o arquivo sem passar pela lib,
então o raw aberto depende do RBAC do container.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import re
import warnings
from dataclasses import fields, is_dataclass
from datetime import date, datetime
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Set, Tuple, Union
from urllib.parse import quote, quote_plus

import polars as pl

from ..config.secrets import SecretError
from ..tools.frames import (
    arrow_batches,
    each_value,
    frame_attrs,
    is_frame,
    is_pandas,
    null_mask,
    text,
    to_polars,
    with_attrs,
)
from ..tools.logger.redact import (
    normalized_name,
    register_secret,
    scrub_text,
    shown_path,
    split_extension,
)
from ..tools.text import plural
from .types import Category, Mask, Personal

MASK_KEY_ENV = "DATA_MASK_KEY"
MIN_KEY_LENGTH = 16
MIN_KEY_SYMBOLS = 5  # caracteres diferentes
MASKED_ATTR = "daedalus_masked"
KEY_ATTR = "daedalus_mask_key"
PARQUET_METADATA_KEY = b"daedalus.masked"
PARQUET_KEY_ID_METADATA_KEY = b"daedalus.mask_key"
_SPARK_SCHEMA_KEY = b"org.apache.spark.sql.parquet.row.metadata"  # onde o Spark guarda o schema, com o metadata das colunas
PARQUET_TOKEN_FORMAT_METADATA_KEY = b"daedalus.mask_format"  # "h1": tokens com verificador (sem ele: formato anterior)
REDACTED = "***"
UNDECLARED_MASK = "redact"  # como a coluna fora do contrato aparece no marcador (df.attrs e metadata do Parquet)
LIB_COLUMNS = ("_arquivo",)  # colunas que a própria lib acrescenta (nome do arquivo): não são dado do arquivo
KEY_ID_PREFIX = "k1:"
TOKEN_PREFIX = "h1:"  # noqa: S105 - versão do formato do token HMAC (h1: + 64 hex do HMAC + 16 do verificador), não segredo

_TOKEN = re.compile(r"^h1:[0-9a-f]{80}$")
_LEGACY_TOKEN = re.compile(r"^[0-9a-f]{64}$")  # formato anterior (sem prefixo nem verificador): nunca aceito
_DIGEST_HEX = 64
_CHECK_HEX = 16
_ONLY_DIGITS_AND_SEPARATORS = re.compile(r"^[\d\s.\-/()+]+$")
_KEY_ID_LABEL = b"daedalus.mask-key-id"
_SOURCE_FILE_LABEL = b"daedalus.source-file\x00"  # rótulo próprio: a chave do arquivo não casa com token de coluna
_TOKEN_CHECK_LABEL = b"daedalus.mask-token-check"
# formas que o partial_mask produz: reaplicar não muda nada (idempotente)
_PARTIAL_CPF = re.compile(r"^\*\*\*\.\d{3}\.\d{3}-\*\*$")
_PARTIAL_CNPJ = re.compile(r"^\*\*\.\*\*\*\.\d{3}/\d{4}-\*\*$")
_PARTIAL_DIGITS = re.compile(r"^\*+\d{0,4}$")
_PARTIAL_EMAIL = re.compile(r"^[^@*\s]?\*\*\*@[^@\s,;:/|<>()\"']+$")
_COLUMN_LIKE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_PARTIAL_WORD = re.compile(r"^(?:\S\*+|\*)$")

logger = logging.getLogger(__name__)


class MaskError(RuntimeError):
    """A máscara não pôde ser aplicada; o dado não é entregue."""


class MaskKeyMissing(MaskError):
    """Sem chave de HMAC: a leitura falha fechado."""


class MaskKeyRotation(UserWarning):
    """Tokens que não conferem com a chave atual (chave rotacionada, ou token no formato anterior, sem ``h1:``)."""


class UndeclaredColumns(UserWarning):
    """Colunas fora do contrato."""


def _missing(what: str, where: str, fix: str) -> MaskKeyMissing:
    """``MaskKeyMissing`` em quatro partes: o que falhou, onde, como corrigir e o que não aconteceu."""
    return MaskKeyMissing(
        f"{what}. Onde: {where}. Como corrigir: {fix}. "
        "Nada foi lido nem gravado: sem a chave, dado pessoal não sai da lib."
    )


_FIX_VAULT = (
    f"defina {MASK_KEY_ENV} (pelo menos {MIN_KEY_LENGTH} caracteres) no Spark, no .env ou no cofre e passe "
    "mask_key=MaskConfig(env_source=EnvSource...).mask_key() para quem lê"
)


class MaskKey:
    """Chave de HMAC da máscara, recebida por parâmetro (``MaskConfig(...).mask_key()``)."""

    __slots__ = ("_key", "origin")

    def __init__(self, key: Union[bytes, str], origin: str) -> None:
        if not isinstance(origin, str) or not origin.strip():
            raise TypeError("MaskKey pede origin: de onde a chave veio (sem o valor), para as mensagens.")
        self.origin = origin
        self._key = _checked(key, origin)

    @classmethod
    def from_secrets(cls, secrets: Any, name: str) -> "MaskKey":
        """A chave guardada no cofre ``secrets`` (``SecretProvider``) com o nome ``name``."""
        getter = getattr(secrets, "get_secret", None)
        if not callable(getter):
            raise TypeError("MaskKey.from_secrets espera um SecretProvider (com get_secret).")
        where = f"segredo '{name}' em {getattr(secrets, 'label', type(secrets).__name__)}"
        try:
            raw = getter(name)
        except SecretError as exc:  # a mensagem do SecretError não traz valor; a do SDK pode trazer URL
            raise _missing(f"Não consegui ler a chave de máscara do cofre ({type(exc).__name__})", where,
                           "confira as variáveis do cofre, a identidade em uso e a permissão de leitura do segredo; "
                           "rode 'daedaluspy doctor'") from None
        except Exception as exc:  # erro do SDK vira MaskKeyMissing sem a mensagem (pode conter URL ou nome interno)
            raise _missing(f"Não consegui ler a chave de máscara do cofre ({type(exc).__name__})", where,
                           "confira a identidade em uso e a permissão de leitura do segredo") from None
        return cls(raw, where)

    @property
    def value(self) -> bytes:
        """Os bytes da chave, para o HMAC. Nunca registre nem mostre."""
        return self._key

    def key_id(self) -> str:
        """Identificador da chave (derivado por HMAC, não revela a chave). Muda quando a chave é rotacionada."""
        return key_id(self._key)

    def __repr__(self) -> str:
        return f"MaskKey({self.key_id()}, origem={self.origin!r})"

    def __reduce__(self) -> Any:  # vai para o executor do Spark junto com a função do mapInPandas
        return (MaskKey, (self._key, self.origin))


def _checked(raw: Any, where: str) -> bytes:
    key = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw or b"")
    if not key:
        raise _missing("Chave de máscara ausente", where, _FIX_VAULT)
    if len(key) < MIN_KEY_LENGTH:
        raise _missing(
            f"Chave de máscara curta demais ({plural(len(key), 'caractere')}; mínimo {MIN_KEY_LENGTH})", where,
            f"gere uma chave aleatória com pelo menos {MIN_KEY_LENGTH} caracteres (ex.: 32 bytes em base64)",
        )
    if len(set(key.strip())) < MIN_KEY_SYMBOLS:
        raise _missing(
            f"Chave de máscara fraca (com poucos caracteres diferentes): quem a adivinha desfaz os tokens", where,
            f"gere uma chave aleatória com pelo menos {MIN_KEY_LENGTH} caracteres (ex.: 32 bytes em base64)",
        )
    register_secret(key)  # a chave some de qualquer log ou mensagem de erro limpa pela lib
    return key


def require_key(mask_key: Optional[MaskKey], what: str, where: str) -> bytes:
    """Os bytes da chave recebida; sem ela, ``MaskKeyMissing`` em quatro partes (falha fechada)."""
    if isinstance(mask_key, MaskKey):
        return mask_key.value
    if mask_key is not None:
        raise TypeError(f"mask_key deve ser um MaskKey; recebeu {type(mask_key).__name__}.")
    raise _missing(what, where, _FIX_VAULT)


def key_id(key: bytes) -> str:
    """``k1:`` + 16 hex do HMAC de um rótulo fixo com a chave."""
    return KEY_ID_PREFIX + hmac.new(key, _KEY_ID_LABEL, hashlib.sha256).hexdigest()[:16]


class _Tokens:
    """Gera e confere tokens HMAC com uma chave carregada."""

    __slots__ = ("key", "_check_key")

    def __init__(self, key: bytes):
        self.key = key
        self._check_key = hmac.new(key, _TOKEN_CHECK_LABEL, hashlib.sha256).digest()

    def _check(self, digest: str) -> str:
        return hmac.new(self._check_key, digest.encode("ascii"), hashlib.sha256).hexdigest()[:_CHECK_HEX]

    def make(self, value: Any, category: Optional[Category] = None) -> str:
        digest = hmac.new(self.key, normalize_value(value, category).encode("utf-8"), hashlib.sha256).hexdigest()
        return f"{TOKEN_PREFIX}{digest}{self._check(digest)}"

    def valid(self, value: Any) -> bool:
        if not isinstance(value, str) or not _TOKEN.match(value):
            return False
        start = len(TOKEN_PREFIX)
        digest, check = value[start:start + _DIGEST_HEX], value[start + _DIGEST_HEX:]
        return hmac.compare_digest(self._check(digest), check)

    def __repr__(self) -> str:
        return "_Tokens(***)"


# ---------------------------------------------------------------------------
# Arquivo de origem fora do raw: chave HMAC e caminho para mostrar
# ---------------------------------------------------------------------------
def source_file_key(path: str, mask_key: Optional[MaskKey]) -> str:
    """A chave de um arquivo de origem no controle (``FileRecord.source_key``)."""
    secret = require_key(
        mask_key,
        "Pipeline que lê arquivos de entidade SaveByFile do raw e sem chave de máscara para a chave do "
        "arquivo de origem no controle",
        "controle do arquivo a arquivo (_control/<pipeline>/arquivos.parquet) e coluna _arquivo",
    )
    return hmac.new(secret, _SOURCE_FILE_LABEL + str(path).encode("utf-8"), hashlib.sha256).hexdigest()


def _is_source_file(entity: Any) -> bool:
    """Entidade ``SaveByFile`` do raw: o nome do objeto é o nome de origem (pode ter dado pessoal)."""
    layer = getattr(getattr(entity, "data_layer", None), "value", None)
    return layer == "raw" and type(getattr(entity, "save_by", None)).__name__ == "SaveByFile"


def hidden_name_path(path: str, extension: str) -> str:
    """O caminho com o nome do arquivo (último trecho) trocado por ``***.<extensão>``."""
    folder, slash, _name = str(path).rpartition("/")
    return f"{folder}{slash}{REDACTED}" + (f".{extension.lstrip('.')}" if extension else "")


def shown_entity_path(entity: Any, path: str) -> str:
    """O caminho de um objeto da entidade para mostrar (relatório, tela, JSON)."""
    if type(getattr(entity, "save_by", None)).__name__ != "SaveByFile":
        return shown_path(str(path))
    extension = getattr(getattr(entity, "file_handler", None), "extension", "") or ""
    name = str(path).rpartition("/")[2]
    if not _is_source_file(entity) and callable(getattr(entity, "is_output_name", None)) and entity.is_output_name(name):
        return str(path)
    return hidden_name_path(str(path), extension)


# Caracteres que o java.net.URI (Path.toUri do Hadoop) deixa como estão no caminho; o resto do ASCII
# sai %XX em UTF-8. É a forma do _metadata.file_name e das mensagens do Spark ("nota 1.csv" → "nota%201.csv").
_URI_PATH_KEEP = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-!.~'()*,;:$&+=@/")
_GLOB_CHARS = re.compile(r"([\[\]{}*?\\])")
_WORD = re.compile(r"[^\W_]{3,}")
# antes do nome, no texto da exceção: começo, "/", espaço, aspas, parêntese, colchete, ":", "=" ou ","
_NAME_START = r"(?<![^/\s'\"(\[:=,])"


def uri_file_name(name: str) -> str:
    """O nome do arquivo como o Spark e o Hadoop o mostram (``java.net.URI``): ``nota 1.csv`` → ``nota%201.csv``."""
    return "".join(
        ch if ch in _URI_PATH_KEEP or (ord(ch) > 127 and ch.isprintable() and not ch.isspace())
        else "".join(f"%{byte:02X}" for byte in ch.encode("utf-8"))
        for ch in name
    )


def _name_forms(name: str) -> List[str]:
    """As formas em que um SDK, o Hadoop ou o Spark escrevem o nome do arquivo na mensagem de erro."""
    import unicodedata

    forms = {name, unicodedata.normalize("NFC", name), unicodedata.normalize("NFD", name)}
    for form in list(forms):
        forms.update({quote(form), quote(form, safe=""), quote_plus(form), uri_file_name(form),
                      _GLOB_CHARS.sub(r"\\\1", form), repr(form)[1:-1]})
    return sorted((f for f in forms if f), key=len, reverse=True)


def _words(text: str) -> Set[str]:
    return set(_WORD.findall(normalized_name(text).casefold()))


def hide_source_names(text: str, paths: Mapping[str, str]) -> Optional[str]:
    """Mensagem de erro de leitura com o nome de cada arquivo de origem trocado pelo nome para mostrar (AUD-45)."""
    out = str(text)
    leftover: Set[str] = set()
    for original, safe in paths.items():
        folder, _, name = str(original).rpartition("/")
        safe_name = str(safe).rpartition("/")[2]
        if not name or name == safe_name:
            continue
        for form in _name_forms(name):
            out = re.sub(_NAME_START + re.escape(form), safe_name.replace("\\", "\\\\"), out)
        stem, extension = split_extension(name)
        leftover |= _words(stem) - _words(safe_name) - _words(folder) - _words(extension)
    if leftover & _words(out):
        return None
    return out


# ---------------------------------------------------------------------------
# Normalização e máscaras de um valor
# ---------------------------------------------------------------------------
def normalize_value(value: Any, category: Optional[Category] = None) -> str:
    """Forma canônica do valor antes do HMAC, para o mesmo titular dar o mesmo token em qualquer entidade."""
    text = str(value).strip()
    if category in (Category.IDENTIFIER, Category.GOVERNMENT_ID, Category.CONTACT, Category.FINANCIAL,
                    Category.ACCOUNT_ACCESS):
        if "@" in text and category is Category.CONTACT:
            return text.lower()
        if _ONLY_DIGITS_AND_SEPARATORS.match(text):
            return re.sub(r"\D", "", text)
    return text


EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")  # nome@dominio.tld: a regra rules.email() e o privacy subject


def cpf_digits_valid(digits: str) -> bool:
    """11 dígitos com os dois verificadores certos (e não todos iguais). Recebe só os dígitos."""
    if len(digits) != 11 or not digits.isdigit() or digits == digits[0] * 11:
        return False
    numbers = [int(d) for d in digits]
    for size in (9, 10):
        total = sum(n * w for n, w in zip(numbers[:size], range(size + 1, 1, -1), strict=True))
        if (total * 10) % 11 % 10 != numbers[size]:
            return False
    return True


def hmac_token(value: Any, key: bytes, category: Optional[Category] = None) -> str:
    """Token HMAC de um valor normalizado."""
    return _Tokens(key).make(value, category)


def is_token(value: Any, key: bytes) -> bool:
    """O valor é um token HMAC desta chave (formato ``h1:`` e verificador que confere)?"""
    return _Tokens(key).valid(value)


def _partial_words(text: str) -> str:
    return " ".join((word[:1] + "*" * (len(word) - 1)) if len(word) > 1 else "*" for word in text.split())


def _is_partial(text: str) -> bool:
    """O texto já tem uma das formas que o ``partial_mask`` produz (não revela mais que a máscara)."""
    if _PARTIAL_CPF.match(text) or _PARTIAL_CNPJ.match(text) or _PARTIAL_DIGITS.match(text):
        return True
    if "@" in text:
        return bool(_PARTIAL_EMAIL.match(text))
    words = text.split()
    return bool(words) and all(_PARTIAL_WORD.match(word) for word in words)


def partial_mask(value: Any) -> str:
    """Mantém só o formato."""
    if not isinstance(value, str) and (isinstance(value, (bytes, bytearray)) or hasattr(value, "__iter__")):
        return REDACTED  # lista, struct e bytes não têm um formato para manter
    text = str(value).strip()
    if _is_partial(text):
        return text
    if "@" in text:
        local, _, domain = text.partition("@")
        masked = f"{local[:1]}***@{domain}"
        # só um e-mail sozinho mantém o domínio: num texto maior, o que vem depois do @ também é dado da pessoa
        return masked if EMAIL_PATTERN.match(text) and _PARTIAL_EMAIL.match(masked) else REDACTED
    if _ONLY_DIGITS_AND_SEPARATORS.match(text):
        digits = re.sub(r"\D", "", text)
        if len(digits) == 11 and not text.startswith(("(", "+")):
            return f"***.{digits[3:6]}.{digits[6:9]}-**"
        if len(digits) == 14:
            return f"**.***.{digits[5:8]}/{digits[8:12]}-**"
        if len(digits) <= 4:
            return "*" * len(digits)
        return "*" * (len(digits) - 4) + digits[-4:]
    if len(text) <= 4:
        return "*" * len(text)
    return _partial_words(text)


def looks_masked(value: Any, mask: Mask) -> bool:
    """O valor tem a forma da máscara (``***``, token ``h1:`` ou forma do PARTIAL), sem conferir a chave."""
    if not isinstance(value, str):
        return False
    if value == REDACTED:
        return True
    if mask is Mask.HMAC:
        return bool(_TOKEN.match(value))
    if mask is Mask.PARTIAL:
        return _is_partial(value)
    return False


def _mask_one(value: Any, mask: Mask, tokens: Optional[_Tokens], category: Optional[Category]) -> Tuple[str, bool]:
    """Valor mascarado e se ele era um token que não confere (outra chave, formato antigo ou forjado)."""
    if isinstance(value, str) and value == REDACTED:
        return REDACTED, False  # não revela nada, em qualquer máscara
    if mask is Mask.HMAC:
        if tokens is None:
            raise MaskKeyMissing("Máscara HMAC sem a chave carregada.")
        if tokens.valid(value):
            return value, False
        stale = isinstance(value, str) and bool(_TOKEN.match(value) or _LEGACY_TOKEN.match(value))
        return tokens.make(value, category), stale
    if mask is Mask.PARTIAL:
        return partial_mask(value), False
    return REDACTED, False


def mask_value(value: Any, mask: Mask, key: Optional[bytes] = None, category: Optional[Category] = None) -> Optional[str]:
    """Máscara de um valor (para UDF de Spark e serviços). ``None`` continua ``None``; token válido fica igual."""
    if value is None:
        return None
    tokens = _Tokens(key) if key is not None else None
    return _mask_one(value, mask, tokens, category)[0]


# ---------------------------------------------------------------------------
# Colunas pessoais do contrato e marcadores
# ---------------------------------------------------------------------------
_SAMPLE_VALUE_TYPES = (bool, int, float, date, datetime)


def sample_shown_columns(contract: Any) -> Set[str]:
    """Colunas que uma amostra de erro (regra do contrato, chave primária, ``DataCheckFailed``) mostra com o valor."""
    shown: Set[str] = set(LIB_COLUMNS)
    personal = personal_columns(contract)
    listed = getattr(contract, "columns", None)
    if callable(listed):
        declared = list(listed())
    else:
        holder = getattr(contract, "Columns", None)
        declared = [attr for attr in vars(holder).values() if isinstance(attr, str)] if holder is not None else []
    for column in declared:
        dtype = getattr(column, "dtype", None)
        is_value = dtype in _SAMPLE_VALUE_TYPES or (hasattr(dtype, "precision") and hasattr(dtype, "scale"))
        if is_value and str(column) not in personal:
            shown.add(str(column))
    return shown


def personal_columns(contract: Any) -> Dict[str, Personal]:
    """Colunas pessoais de uma entidade (``Columns``) ou de uma dataclass de serviço (``metadata['personal']``)."""
    found: Dict[str, Personal] = {}
    columns = getattr(contract, "Columns", None)
    if columns is not None:
        for attr in vars(columns).values():
            personal = getattr(attr, "personal", None)
            if isinstance(attr, str) and isinstance(personal, Personal):
                found[str(attr)] = personal
        return found
    model = contract if isinstance(contract, type) else type(contract)
    if is_dataclass(model):
        for item in fields(model):
            personal = item.metadata.get("personal")
            if isinstance(personal, Personal):
                found[item.name] = personal
    return found


def declared_columns(contract: Any) -> List[str]:
    """Colunas que o contrato declara."""
    holder = getattr(contract, "Columns", None)
    if holder is not None:
        columns = getattr(contract, "columns", None)
        if callable(columns):  # BaseEntity: a mesma lista do contrato (Column e texto solto da 1.x)
            return [str(column) for column in columns()]
        return [str(value) for key, value in vars(holder).items() if not key.startswith("_") and isinstance(value, str)]
    model = contract if isinstance(contract, type) else type(contract)
    if is_dataclass(model):
        return [item.name for item in fields(model)]
    return []


def undeclared_columns(df: Any, contract: Any, allow: Tuple[str, ...] = ()) -> List[str]:
    """Colunas do DataFrame que o contrato não declara (na ordem do DataFrame), tirando ``allow``."""
    declared = set(declared_columns(contract))
    return [str(c) for c in getattr(df, "columns", ()) if str(c) not in declared and str(c) not in allow]


def _contract_name(contract: Any) -> str:
    return str(getattr(contract, "__name__", type(contract).__name__))


def shown_column_names(columns: Sequence[Any]) -> List[str]:
    """
    Os nomes de coluna fora do contrato para uma mensagem ou relatório.

    Num CSV sem cabeçalho, ou depois de um ``pivot``, o nome é um valor: o que não tem forma de nome sai pela posição.
    """
    return [
        str(name) if _COLUMN_LIKE.match(str(name)) and scrub_text(str(name)) == str(name) else f"(nome {n} escondido)"
        for n, name in enumerate(columns, start=1)
    ]


def undeclared_message(contract: Any, columns: List[str]) -> str:
    """Aviso das colunas fora do contrato em quatro partes: o quê, onde, como corrigir, o que não aconteceu."""
    name = _contract_name(contract)
    columns = shown_column_names(columns)
    listed = ", ".join(columns)
    first = next((c for c in columns if _COLUMN_LIKE.match(c)), "coluna")
    constant = re.sub(r"\W+", "_", first).strip("_").upper() or "COLUNA"
    if getattr(contract, "Columns", None) is None and is_dataclass(contract if isinstance(contract, type) else type(contract)):
        where = f"o model {name} (dataclass do Models do serviço) não declara esses campos"
        fix = (f"declare cada campo em {name}, com field(metadata={{'personal': Personal(Category.<CATEGORIA>, "
               "purposes=[...])}) se for dado pessoal, ou sem metadata se não for; ou tire o campo da resposta")
    else:
        where = f"{name}.Columns não declara essas colunas (o 'daedaluspy audit lake' acusa LAKE-03 na partição)"
        fix = (f"declare cada uma em {name}.Columns, com personal=Personal(Category.<CATEGORIA>, purposes=[...]) "
               f"se for dado pessoal (ex.: {constant} = Column(\"{first}\", str, personal=Personal(...))), "
               f"ou Column(\"{first}\", str) se não for; ou tire a coluna da origem")
    return (
        f"{name}: coluna(s) fora do contrato: {listed}; saíram como {REDACTED} porque a lib não sabe se são "
        f"dado pessoal. Onde: {where}. Como corrigir: {fix}. O valor não saiu aberto: nenhuma leitura ou "
        "amostra pela lib mostra coluna fora do contrato."
    )


def _warn_undeclared(contract: Any, columns: List[str]) -> None:
    warnings.warn(undeclared_message(contract, columns), UndeclaredColumns, stacklevel=3)


def _redacted(values: pl.Series) -> pl.Series:
    """``***`` em todo valor não nulo; nulo continua nulo (como o REDACT da máscara)."""
    return pl.select(pl.when(null_mask(values)).then(None).otherwise(pl.lit(REDACTED)).alias(values.name)).to_series()


def _redact_pandas(df: Any, columns: Set[str]) -> Any:
    """O mesmo ``***`` num DataFrame do pandas, por posição: vale com nome repetido."""
    out = df.copy()
    for position, column in enumerate(out.columns):
        if str(column) in columns:
            values = out.iloc[:, position]
            hidden = values.astype(object).copy()
            hidden[values.notna()] = REDACTED
            hidden[values.isna()] = None
            out.isetitem(position, hidden)
    return out


def masked_columns(df: Any) -> Dict[str, str]:
    """Colunas que o marcador do DataFrame diz estarem mascaradas."""
    return dict(frame_attrs(df).get(MASKED_ATTR, {}))


def masked_in_values(df: Any, contract: Any) -> Dict[str, str]:
    """Colunas pessoais em que todo valor não nulo já tem a forma da máscara (``looks_masked``)."""
    found: Dict[str, str] = {}
    frame = to_polars(df)
    for column, info in personal_columns(contract).items():
        if column not in frame.columns:
            continue
        values = frame[column]
        values = values.filter(~null_mask(values))
        if values.is_empty() or values.dtype not in (pl.String, pl.Categorical, pl.Object):
            continue  # valor que não é texto nunca tem a forma de token, ***, nem de PARTIAL
        mask = info.effective_mask
        texts = text(values)
        if mask is Mask.HMAC:
            shaped = texts.str.contains(_TOKEN.pattern) | (texts == REDACTED)
        elif mask is Mask.PARTIAL:
            shaped = each_value(texts, _is_partial, pl.Boolean)
        else:
            shaped = texts == REDACTED
        if shaped.all():
            found[column] = mask.value
    return found


def mask_key_id_of(df: Any) -> Optional[str]:
    """Identificador da chave com que as colunas HMAC do DataFrame foram mascaradas."""
    value = frame_attrs(df).get(KEY_ATTR)
    return str(value) if value else None


def parquet_metadata(df: Any) -> Dict[bytes, bytes]:
    """Metadata do Parquet com as colunas mascaradas e o identificador da chave (nunca a chave)."""
    masked = masked_columns(df)
    metadata = {PARQUET_METADATA_KEY: json.dumps(masked, sort_keys=True).encode("utf-8")}
    kid = mask_key_id_of(df)
    if kid:
        metadata[PARQUET_KEY_ID_METADATA_KEY] = kid.encode("utf-8")
    if Mask.HMAC.value in masked.values():
        metadata[PARQUET_TOKEN_FORMAT_METADATA_KEY] = TOKEN_PREFIX.rstrip(":").encode("utf-8")
    return metadata


def spark_column_marks(mask: str, kid: Optional[str]) -> Dict[str, str]:
    """O metadata de uma coluna mascarada no Spark: ele leva para o Parquet o mesmo que ``parquet_metadata`` grava."""
    marks = {PARQUET_METADATA_KEY.decode(): mask}
    if mask == Mask.HMAC.value:
        marks[PARQUET_TOKEN_FORMAT_METADATA_KEY.decode()] = TOKEN_PREFIX.rstrip(":")
        if kid:
            marks[PARQUET_KEY_ID_METADATA_KEY.decode()] = kid
    return marks


def parquet_marks(metadata: Optional[Dict[bytes, bytes]]) -> Dict[bytes, bytes]:
    """O metadata do Parquet com as marcas da lib; no que o Spark gravou, elas vêm no schema dele, coluna a coluna."""
    found = dict(metadata or {})
    if PARQUET_METADATA_KEY in found or _SPARK_SCHEMA_KEY not in found:
        return found
    try:
        columns = {str(f["name"]): dict(f.get("metadata") or {}) for f in json.loads(found[_SPARK_SCHEMA_KEY])["fields"]}
    except (UnicodeDecodeError, ValueError, KeyError, TypeError):
        return found  # ilegível: conta como sem marca
    key = PARQUET_METADATA_KEY.decode()
    masked = {name: str(marks[key]) for name, marks in columns.items() if key in marks}
    found[PARQUET_METADATA_KEY] = json.dumps(masked, sort_keys=True).encode("utf-8")
    for extra in (PARQUET_KEY_ID_METADATA_KEY, PARQUET_TOKEN_FORMAT_METADATA_KEY):
        values = {str(marks[extra.decode()]) for marks in columns.values() if extra.decode() in marks}
        if len(values) == 1:
            found[extra] = values.pop().encode("utf-8")
    return found


def attrs_from_parquet(metadata: Optional[Dict[bytes, bytes]]) -> Dict[str, Any]:
    """O marcador do DataFrame a partir do metadata do Parquet (o inverso de ``parquet_metadata``). Metadata não é prova."""
    metadata = parquet_marks(metadata)
    attrs: Dict[str, Any] = {}
    masked = metadata.get(PARQUET_METADATA_KEY)
    if masked:
        try:
            loaded = json.loads(masked.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            loaded = {}  # marcador ilegível: tratado como ausente (a leitura mascara tudo de novo)
        attrs[MASKED_ATTR] = {str(k): str(v) for k, v in loaded.items()} if isinstance(loaded, dict) else {}
    kid = metadata.get(PARQUET_KEY_ID_METADATA_KEY)
    if kid:
        attrs[KEY_ATTR] = kid.decode("utf-8", "replace")
    return attrs


def _mask_series(values: pl.Series, info: Personal, tokens: Optional[_Tokens]) -> Tuple[pl.Series, bool, bool]:
    """A coluna mascarada, se algum valor mudou e se algum token não confere com a chave. Cada valor distinto uma vez."""
    changed = stale = False

    def one(value: Any) -> str:
        nonlocal changed, stale
        result, was_stale = _mask_one(value, info.effective_mask, tokens, info.category)
        changed = changed or not (isinstance(value, str) and result == value)
        stale = stale or was_stale
        return result

    if values.dtype.is_float():
        values = values.fill_nan(None)
    return each_value(values, one, pl.String), changed, stale


def _warn_stale(name: str, columns: List[str], old: Optional[str], new: str) -> None:
    rotated = f"; a partição diz {old}" if old and old != new else ""
    where = f" em {', '.join(columns)}" if columns else ""
    message = (
        f"{name}: tokens que não conferem com a chave atual {new}{where} (chave rotacionada{rotated}, "
        "token do formato anterior, sem 'h1:', ou valor forjado). Foram mascarados de novo: não casam em join "
        "com dado novo "
        "nem no 'privacy subject'. Reprocesse as partições antigas (daedaluspy backfill)."
    )
    logger.warning(message)
    warnings.warn(message, MaskKeyRotation, stacklevel=3)


def _hide_undeclared_fields(data: Any, contract: Any) -> Any:
    """JSON lido como veio: nos registros do contrato, o campo que ele não declara sai ``***``, como a coluna de uma tabela."""
    declared = set(declared_columns(contract))
    records = data if isinstance(data, list) else [data]
    extra = list(dict.fromkeys(
        str(key) for record in records if isinstance(record, dict) and declared & record.keys() for key in record
        if key not in declared))
    if not extra:
        return data
    _warn_undeclared(contract, extra)
    hidden = [
        {key: value if key in declared or value is None else REDACTED for key, value in record.items()}
        if isinstance(record, dict) and declared & record.keys() else record for record in records
    ]
    return hidden if isinstance(data, list) else hidden[0]


def apply_masks(df: Any, contract: Any, mask_key: Optional[MaskKey]) -> Any:
    """Mascara toda coluna pessoal do contrato e registra no marcador. Aceita Polars ou pandas; devolve Polars."""
    personal = personal_columns(contract)
    name = getattr(contract, "__name__", type(contract).__name__)
    if not is_frame(df):
        if not personal:
            return _hide_undeclared_fields(df, contract)
        raise MaskError(
            f"{name} tem colunas pessoais ({', '.join(personal)}) mas o dado lido não é tabular (DataFrame); "
            "a leitura foi bloqueada para não entregar dado aberto."
        )
    df = to_polars(df)
    undeclared = undeclared_columns(df, contract)
    if not personal and not undeclared:
        return df
    if undeclared:
        _warn_undeclared(contract, undeclared)
    claimed = masked_columns(df)  # só para avisar quando o marcador mentia
    previous_kid = mask_key_id_of(df)
    present = [column for column in personal if column in df.columns]
    tokens = None
    if any(personal[c].effective_mask is Mask.HMAC for c in present):
        tokens = _Tokens(require_key(mask_key, f"Leitura de {name} (colunas HMAC) sem chave de máscara",
                                     f"quem leu {name} não passou mask_key"))
    masked = [_redacted(df[column]) for column in undeclared]
    stale_columns: List[str] = []
    contradicted: List[str] = []
    for column in present:
        values, changed, stale = _mask_series(df[column], personal[column], tokens)
        masked.append(values)
        if stale and (column in claimed or previous_kid):
            stale_columns.append(column)
        elif changed and column in claimed:
            contradicted.append(column)
    if contradicted:
        logger.warning(
            "%s: o marcador dizia mascarado, mas %s tinha valor fora da máscara; a lib mascarou agora.",
            name, ", ".join(contradicted),
        )
    attrs = {k: v for k, v in frame_attrs(df).items() if k not in (MASKED_ATTR, KEY_ATTR)}
    attrs[MASKED_ATTR] = {
        **{column: UNDECLARED_MASK for column in undeclared},
        **{column: personal[column].effective_mask.value for column in present},
    }
    if tokens is not None:
        current = key_id(tokens.key)
        attrs[KEY_ATTR] = current
        if stale_columns or (previous_kid and previous_kid != current):
            _warn_stale(name, stale_columns, previous_kid, current)
    return with_attrs(df.with_columns(masked), attrs)


def redact_personal(df: Any, contract: Any) -> Any:
    """Cópia para mostrar (amostras de erro, ``show``, ``run --until``, ``main --until``)."""
    personal = personal_columns(contract)
    undeclared = undeclared_columns(df, contract, allow=LIB_COLUMNS)
    if undeclared:
        _warn_undeclared(contract, undeclared)
    if is_pandas(df):
        out = df.reset_index(drop=True)  # o índice também pode ser dado pessoal
        for column in personal:
            if column in out.columns:
                out[column] = REDACTED
        return _redact_pandas(out, set(undeclared)) if undeclared else out
    hidden = [pl.lit(REDACTED).alias(column) for column in personal if column in df.columns]
    return df.with_columns([*hidden, *(_redacted(df[column]) for column in undeclared)])


def require_same_contract(contract: Any, personal: Sequence[str]) -> None:
    """No nó do Spark: as colunas pessoais do contrato têm de ser as que o driver viu; senão nada sai."""
    if sorted(personal_columns(contract)) != sorted(personal):
        name = getattr(contract, "__name__", type(contract).__name__)
        raise RuntimeError(
            f"{name}: o contrato que chegou ao nó do Spark não tem as mesmas colunas pessoais do driver. "
            "Confira se a versão da lib instalada no cluster é a mesma do driver."
        )


class MaskBatches:
    """Mascara cada lote do ``mapInArrow`` do Spark no executor, com a chave do config (a lib está no cluster)."""

    def __init__(self, contract: Any, key: Optional[MaskKey], lib_columns: Sequence[str] = ()):
        self.contract = contract
        self.key = key
        self.lib_columns = tuple(lib_columns)
        self.personal = tuple(personal_columns(contract))

    def __call__(self, batches: Iterator[Any]) -> Iterator[Any]:
        require_same_contract(self.contract, self.personal)
        for batch in batches:
            frame = to_polars(pl.from_arrow(batch))
            kept = [c for c in self.lib_columns if c in frame.columns]
            with warnings.catch_warnings():  # o aviso já saiu no driver
                warnings.simplefilter("ignore", UndeclaredColumns)
                masked = apply_masks(frame.drop(kept), self.contract, self.key)
            yield from arrow_batches(masked.with_columns([frame[c] for c in kept]), batch.schema)

    def __repr__(self) -> str:
        return f"MaskBatches({getattr(self.contract, '__name__', self.contract)!r})"
