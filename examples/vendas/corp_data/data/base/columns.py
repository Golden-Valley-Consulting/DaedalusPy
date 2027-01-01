# daedaluspy-template: data/base/columns.py v2.4.0 sha256:449979eb18ae5349
"""Contrato da entidade: tipos e regras das colunas, validação, conversão e dados de exemplo."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal as _PyDecimal
from decimal import InvalidOperation
from functools import wraps
from numbers import Integral
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import polars as pl

try:  # Python 3.11+
    from re import _parser as _sre_parse  # type: ignore[attr-defined]
except ImportError:  # pragma: no cover - Python 3.10
    import sre_parse as _sre_parse  # type: ignore[no-redef]

from ...governance.masks import (
    EMAIL_PATTERN,
    cpf_digits_valid,
)
from ...governance.types import (
    Personal,
)
from ...tools.frames import bound, each_value, is_null, null_mask, series_of, text, to_pandas
from ...tools.logger.redact import Identifier
from ...tools.text import plural

__all__ = [
    "Column",
    "ContractError",
    "Decimal",
    "EntityDeclarationError",
    "Rule",
    "RuleResult",
    "ValidationReport",
    "check",
    "declared_identifiers",
    "rules",
]


# ---------------------------------------------------------------------------
# Tipos
# ---------------------------------------------------------------------------
SAMPLE_ROWS = 5


_COLUMN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


class EntityDeclarationError(ValueError):
    """A entidade foi declarada fora do padrão (nome, caminho, colunas, layout)."""


class Decimal:
    """Tipo decimal com precisão e escala: ``Decimal(14, 2)``."""

    def __init__(self, precision: int = 18, scale: int = 2):
        if not (0 < precision <= 38) or not (0 <= scale <= precision):
            raise EntityDeclarationError(f"Decimal({precision}, {scale}) inválido.")
        self.precision = precision
        self.scale = scale

    def __repr__(self) -> str:
        return f"Decimal({self.precision}, {self.scale})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Decimal) and (other.precision, other.scale) == (self.precision, self.scale)

    def __hash__(self) -> int:
        return hash((self.precision, self.scale))

    def quantize(self, value: Any) -> _PyDecimal:
        return _PyDecimal(str(value)).quantize(_PyDecimal(1).scaleb(-self.scale))


_SIMPLE_TYPES = (int, float, str, bool, date, datetime)


def dtype_name(dtype: Any) -> str:
    """Nome legível do tipo da coluna (manifest, docs, mensagens)."""
    if dtype is None:
        return "any"
    if isinstance(dtype, Decimal):
        return f"decimal({dtype.precision},{dtype.scale})"
    return str(dtype.__name__)


# ---------------------------------------------------------------------------
# Regras
# ---------------------------------------------------------------------------
# regras que olham uma linha por vez: no Spark cada nó confere a sua parte
ROW_RULES = ("not_null", "ge", "le", "between", "accepted", "regex", "email", "cpf", "identifier")


@dataclass(frozen=True)
class Rule:
    """Regra de qualidade de coluna. ``failing(series)`` devolve True nas linhas que violam (``polars.Series``)."""

    name: str
    kind: str
    func: Callable[[pl.Series], pl.Series] = field(compare=False, repr=False)
    severity: str = "error"
    params: Tuple[Any, ...] = ()
    applies_to_masked: bool = False
    engine: str = "polars"  # "pandas": ``func`` recebe e devolve uma Series do pandas

    def __post_init__(self) -> None:
        if self.engine not in ("polars", "pandas"):
            raise EntityDeclarationError(f"Regra {self.name}: engine deve ser 'polars' ou 'pandas'.")
        if self.severity not in ("error", "warn"):
            raise EntityDeclarationError(f"Regra {self.name}: severity deve ser 'error' ou 'warn'.")

    def failing(self, series: pl.Series) -> pl.Series:
        if self.engine == "pandas":
            func: Callable[[Any], Any] = self.func
            found = func(to_pandas(series.to_frame()).iloc[:, 0])
            return pl.Series(series.name, [not is_null(v) and bool(v) for v in found], dtype=pl.Boolean)
        return self.func(series).cast(pl.Boolean).fill_null(False)


def _each(func: Callable[[Any], bool]) -> Callable[[pl.Series], pl.Series]:
    """Regra que confere valor por valor: falha onde ``func`` é falso (nulo não falha)."""
    return lambda s: ~each_value(s.fill_nan(None) if s.dtype.is_float() else s, func, pl.Boolean).fill_null(True)


def _cpf_ok(value: Any) -> bool:
    return cpf_digits_valid(re.sub(r"\D", "", str(value)))


_EMAIL = EMAIL_PATTERN


def _has_anchor(parsed: Any) -> bool:
    """A expressão tem ``^``, ``$``, ``\\A`` ou ``\\Z``, em qualquer nível?"""
    for item in parsed:
        if isinstance(item, tuple) and len(item) == 2 and str(item[0]) == "AT":
            if "BOUNDARY" not in str(item[1]):
                return True
        elif isinstance(item, (tuple, list, _sre_parse.SubPattern)) and _has_anchor(item):
            return True
    return False


def declared_identifiers(columns: Sequence["Column"]) -> Tuple[Identifier, ...]:
    """Os formatos de ``rules.identifier`` das colunas, sem repetir: a limpeza de texto esconde cada um."""
    return tuple(dict.fromkeys(
        Identifier(rule.params[0], rule.params[1])
        for column in columns for rule in getattr(column, "rules", ()) or () if rule.kind == "identifier"
    ))


class _Rules:
    """Fábrica de regras: ``rules.ge(0)``, ``rules.accepted("a", "b")``, ``rules.cpf()``..."""

    @staticmethod
    def not_null(severity: str = "error") -> Rule:
        return Rule("not_null", "not_null", null_mask, severity, applies_to_masked=True)

    @staticmethod
    def unique(severity: str = "error") -> Rule:
        return Rule("unique", "unique", lambda s: ~null_mask(s) & s.is_duplicated(), severity, applies_to_masked=True)

    @staticmethod
    def ge(value: Any, severity: str = "error") -> Rule:
        return Rule(f"ge({value!r})", "ge", lambda s: ~(s >= bound(s, value)), severity, (value,))

    @staticmethod
    def le(value: Any, severity: str = "error") -> Rule:
        return Rule(f"le({value!r})", "le", lambda s: ~(s <= bound(s, value)), severity, (value,))

    @staticmethod
    def between(low: Any, high: Any, severity: str = "error") -> Rule:
        def func(s: pl.Series) -> pl.Series:
            inside: pl.Series = (s >= bound(s, low)) & (s <= bound(s, high))
            return ~inside

        return Rule(f"between({low!r}, {high!r})", "between", func, severity, (low, high))

    @staticmethod
    def accepted(*values: Any, severity: str = "error") -> Rule:
        if not values:
            raise EntityDeclarationError("rules.accepted() precisa de pelo menos um valor.")
        return Rule(
            f"accepted({', '.join(repr(v) for v in values)})", "accepted",
            _each(lambda v: v in values), severity, tuple(values),
        )

    @staticmethod
    def regex(pattern: str, severity: str = "error") -> Rule:
        compiled = re.compile(pattern)
        return Rule(
            f"regex({pattern!r})", "regex",
            _each(lambda v: bool(compiled.fullmatch(str(v)))),
            severity, (pattern,),
        )

    @staticmethod
    def email(severity: str = "error") -> Rule:
        return Rule(
            "email", "email",
            _each(lambda v: bool(_EMAIL.match(str(v)))),
            severity,
        )

    @staticmethod
    def cpf(severity: str = "error") -> Rule:
        return Rule(
            "cpf", "cpf",
            _each(_cpf_ok),
            severity,
        )

    @staticmethod
    def identifier(name: str, pattern: str, valid: Optional[Callable[[str], bool]] = None, severity: str = "error") -> Rule:
        r"""
        Identificador de pessoa de qualquer país: ``rules.identifier("ssn", r"\d{3}-?\d{2}-?\d{4}")``. ``valid``
        recebe o texto e confere o dígito verificador, quando houver. O ``privacy subject`` acha o titular por ele.
        """
        if not _COLUMN_NAME.match(name):
            raise EntityDeclarationError(f"rules.identifier: nome '{name}' inválido, use letras, números e '_' (ex.: 'ssn').")
        compiled = re.compile(pattern)
        if _has_anchor(_sre_parse.parse(pattern)):  # o mesmo formato é procurado no meio de textos (log, arquivos)
            raise EntityDeclarationError(f"rules.identifier('{name}'): tire ^ e $ do formato; a regra já confere o valor inteiro.")

        def ok(value: Any) -> bool:
            text = str(value).strip()
            return bool(compiled.fullmatch(text)) and (valid is None or bool(valid(text)))

        return Rule(
            f"identifier({name!r})", "identifier",
            _each(ok),
            severity, (name, pattern, valid),
        )


rules = _Rules()


# ---------------------------------------------------------------------------
# Coluna
# ---------------------------------------------------------------------------
class _NoDefault:
    def __repr__(self) -> str:
        return "NO_DEFAULT"

    def __reduce__(self) -> str:  # continua o mesmo objeto do outro lado do pickle
        return "NO_DEFAULT"


NO_DEFAULT: Any = _NoDefault()


def _shipped_column(name: str, state: Dict[str, Any]) -> "Column":
    """A coluna refeita do outro lado do pickle (nó do Spark), com o tipo, as regras e a classificação pessoal."""
    column = Column(name)
    vars(column).update(state)
    return column


class Column(str):
    """Coluna do contrato."""

    dtype: Any
    nullable: bool
    description: Optional[str]
    rules: Tuple[Rule, ...]
    personal: Optional[Personal]
    references: Optional[str]
    default: Any
    term: Optional[str]
    definition: Optional[str]
    date_format: Optional[str]
    owner: Optional[type]
    attr: Optional[str]

    def __new__(
        cls,
        name: str,
        dtype: Any = None,
        nullable: bool = True,
        description: Optional[str] = None,
        rules: Sequence[Rule] = (),
        personal: Optional[Personal] = None,
        references: Optional[str] = None,
        default: Any = NO_DEFAULT,
        term: Optional[str] = None,
        definition: Optional[str] = None,
        date_format: Optional[str] = None,
    ) -> "Column":
        if not isinstance(name, str) or not _COLUMN_NAME.match(name):
            raise EntityDeclarationError(f"Nome de coluna inválido: {name!r}. Use letras, números e '_'.")
        if dtype is not None and dtype not in _SIMPLE_TYPES and not isinstance(dtype, Decimal):
            raise EntityDeclarationError(
                f"Coluna '{name}': tipo {dtype!r} não suportado. Use int, float, str, bool, date, datetime ou Decimal(p, s)."
            )
        for rule in rules:
            if not isinstance(rule, Rule):
                raise EntityDeclarationError(f"Coluna '{name}': {rule!r} não é uma regra (use rules.ge(0), rules.cpf()...).")
        if personal is not None and not isinstance(personal, Personal):
            raise EntityDeclarationError(f"Coluna '{name}': personal deve ser Personal(...).")
        for label, value in (("term", term), ("definition", definition)):
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise EntityDeclarationError(f"Coluna '{name}': {label} deve ser um texto não vazio.")
        if date_format is not None and (dtype not in (date, datetime) or "%" not in str(date_format)):
            raise EntityDeclarationError(
                f"Coluna '{name}': date_format é o formato do texto de uma coluna date ou datetime (ex.: \"%d/%m/%Y\")."
            )
        obj = super().__new__(cls, name)
        obj.dtype = dtype
        obj.nullable = bool(nullable)
        obj.description = description
        obj.rules = tuple(rules)
        obj.personal = personal
        obj.references = references
        obj.default = default
        obj.term = None if term is None else term.strip()
        obj.definition = None if definition is None else definition.strip()
        obj.date_format = date_format
        obj.owner = None
        obj.attr = None
        return obj

    def __set_name__(self, owner: type, attr: str) -> None:
        self.owner = owner
        self.attr = attr

    def __reduce__(self) -> Tuple[Any, ...]:
        # a coluna vai para os nós do Spark com o contrato inteiro
        return (_shipped_column, (str(self), {k: v for k, v in vars(self).items() if k != "owner"}))

    def __repr__(self) -> str:
        return f"Column({str(self)!r}, {dtype_name(self.dtype)})"

    @property
    def name(self) -> str:
        return str(self)

    @property
    def has_default(self) -> bool:
        return self.default is not NO_DEFAULT

    @property
    def entity_name(self) -> Optional[str]:
        """Classe da entidade dona da coluna (``Cliente`` para ``Cliente.Columns.CPF``)."""
        if self.owner is None:
            return None
        qualname = self.owner.__qualname__
        return qualname.rsplit(".", 1)[0] if "." in qualname else None

    def describe(self) -> Dict[str, Any]:
        reference = None
        if self.references is not None:
            ref_entity = getattr(self.references, "entity_name", None)
            reference = {"entity": ref_entity, "column": str(self.references)}
        personal = None
        if self.personal is not None:
            personal = {
                "category": self.personal.category.value,
                "purposes": [p.description for p in self.personal.purposes],
                "legal_bases": [basis.label for basis in self.personal.legal_bases],
                "mask": self.personal.effective_mask.value,
            }
        return {
            "term": self.term,
            "definition": self.definition,
            "name": str(self),
            "dtype": dtype_name(self.dtype),
            "nullable": self.nullable,
            "description": self.description,
            "rules": [rule.name for rule in self.rules],
            "personal": personal,
            "references": reference,
            "default": None if not self.has_default else repr(self.default),
            "date_format": self.date_format,
        }


# ---------------------------------------------------------------------------
# Validação
# ---------------------------------------------------------------------------
_CHECK_ATTR = "__daedalus_check__"


@dataclass(frozen=True)
class CheckOptions:
    """Como a regra ``@check`` roda."""

    severity: str
    each_row: bool
    engine: str


def check(severity: str = "error", each_row: bool = False, engine: str = "polars") -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """
    Regra da entidade sobre a linha inteira. O método recebe o DataFrame e devolve as linhas que violam.

    ``each_row=True`` diz que a regra olha uma linha por vez (não soma nem compara linhas): no Spark ela roda no
    cluster. Sem isso o Spark traz o alvo ao driver para conferir. ``engine="pandas"`` entrega um DataFrame do pandas.
    """
    if callable(severity):
        raise EntityDeclarationError("@check precisa de parênteses: escreva @check() acima do método.")
    if severity not in ("error", "warn"):
        raise EntityDeclarationError("@check: severity deve ser 'error' ou 'warn'.")
    if engine not in ("polars", "pandas"):
        raise EntityDeclarationError("@check: engine deve ser 'polars' ou 'pandas'.")

    def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(self: Any, df: Any) -> Any:
            return func(self, df)

        setattr(wrapper, _CHECK_ATTR, CheckOptions(severity, each_row, engine))
        return wrapper

    return decorator


@dataclass(frozen=True)
class RuleResult:
    """Resultado de uma regra: quantas linhas falharam e uma amostra sem valor pessoal."""

    entity: str
    rule: str
    severity: str
    failed_rows: int
    total_rows: int
    column: Optional[str] = None
    message: str = ""
    sample: Tuple[Dict[str, Any], ...] = ()
    skipped: bool = False

    @property
    def passed(self) -> bool:
        return self.skipped or self.failed_rows == 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "entity": self.entity,
            "rule": self.rule,
            "column": self.column,
            "severity": self.severity,
            "failed_rows": self.failed_rows,
            "total_rows": self.total_rows,
            "message": self.message,
            "sample": [dict(row) for row in self.sample],
            "skipped": self.skipped,
        }

    def describe(self) -> str:
        target = f"{self.entity}.{self.column}" if self.column else self.entity
        text = self.message or f"{target}: {self.rule} falhou em {self.failed_rows} de {plural(self.total_rows, 'linha')}"
        lines = [text]
        for row in self.sample:
            lines.append("  " + " ".join(f"{k}={v}" for k, v in row.items()))
        return "\n".join(lines)


def numbered_rules(results: Iterable[RuleResult]) -> List[Tuple[Tuple[str, Optional[str], int], RuleResult]]:
    """Cada resultado com a regra, a coluna e a ordem: duas regras da coluna podem ter o mesmo nome, e nenhuma vale pela outra."""
    seen: Dict[Tuple[str, Optional[str]], int] = {}
    found = []
    for result in results:
        key = (result.rule, result.column)
        seen[key] = seen.get(key, -1) + 1
        found.append(((*key, seen[key]), result))
    return found


@dataclass(frozen=True)
class ValidationReport:
    """Todas as regras de uma validação. ``raise_for_errors()`` falha alto."""

    entity: str
    rows: int
    results: Tuple[RuleResult, ...] = ()

    @property
    def errors(self) -> List[RuleResult]:
        return [r for r in self.results if not r.passed and r.severity == "error"]

    @property
    def warnings(self) -> List[RuleResult]:
        return [r for r in self.results if not r.passed and r.severity == "warn"]

    @property
    def passed(self) -> List[RuleResult]:
        return [r for r in self.results if r.passed and not r.skipped]

    @property
    def ok(self) -> bool:
        return not self.errors

    def raise_for_errors(self) -> "ValidationReport":
        if self.errors:
            raise ContractError(self)
        return self

    def to_dict(self) -> Dict[str, Any]:
        return {
            "entity": self.entity,
            "rows": self.rows,
            "ok": self.ok,
            "errors": len(self.errors),
            "warnings": len(self.warnings),
            "passed": len(self.passed),
            "results": [r.to_dict() for r in self.results],
        }

    def __str__(self) -> str:
        if self.ok and not self.warnings:
            return f"{self.entity}: {plural(len(self.passed), 'regra')} ok em {plural(self.rows, 'linha')}"
        lines = []
        for result in self.errors:
            lines.append(result.describe())
        for result in self.warnings:
            lines.append("aviso: " + result.describe())
        return "\n".join(lines)


class ContractError(ValueError):
    """O DataFrame não cumpre o contrato da entidade; nada foi gravado."""

    def __init__(self, report: "ValidationReport", path: Optional[str] = None):
        self.report = report
        self.path = path
        super().__init__(self._message())

    def _message(self) -> str:
        lines = [str(self.report)]
        if self.path:
            lines.append(f"Nada foi gravado em {self.path}")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Conversão para o tipo declarado
# ---------------------------------------------------------------------------
_BOOLEANS = {"true": True, "false": False, "1": True, "0": False, "sim": True, "nao": False, "não": False}


# AAAA-MM-DD, com hora opcional: o que o Polars lê sem adivinhar. Outro formato vai pelo caminho lento
_ISO_MOMENT = r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?)?$"


def polars_type(dtype: Any) -> Any:
    """O tipo do Polars de um tipo do contrato (``None``: coluna sem tipo)."""
    if isinstance(dtype, Decimal):
        return pl.Decimal(dtype.precision, dtype.scale)
    return {int: pl.Int64, float: pl.Float64, str: pl.String, bool: pl.Boolean, date: pl.Date,
            datetime: pl.Datetime("us")}.get(dtype)


def _moments(values: pl.Series, utc: bool, date_format: Optional[str] = None) -> Optional[pl.Series]:
    """A coluna como data e hora sem fuso (``utc``: no horário UTC, se tinha um); ``None`` se é preciso o caminho lento."""
    kind = values.dtype
    if kind == pl.Date:
        return values.cast(pl.Datetime("us"))
    if isinstance(kind, pl.Datetime):
        if kind.time_zone is not None:
            values = (values.dt.convert_time_zone("UTC") if utc else values).dt.replace_time_zone(None)
        return values.cast(pl.Datetime("us"))
    if kind != pl.String:
        return None
    raw = values.str.strip_chars()
    if not raw.str.contains(_ISO_MOMENT).all():
        if date_format is None or raw.str.contains(_ISO_MOMENT).any():
            return None
        return raw.str.to_datetime(date_format, time_unit="us", strict=False)
    raw = raw.str.replace("T", " ", literal=True)
    size = raw.str.len_bytes()
    full = pl.select(pl.when(size == 10).then(raw + " 00:00:00").when(size == 16).then(raw + ":00").otherwise(raw)).to_series()
    return full.str.to_datetime("%Y-%m-%d %H:%M:%S%.f", time_unit="us", strict=False)


def _convert_columnar(values: pl.Series, column: Column) -> Optional[pl.Series]:
    """A conversão inteira no Polars; ``None`` quando o tipo de origem pede o caminho lento."""
    dtype, kind, target = column.dtype, values.dtype, polars_type(column.dtype)
    if kind == pl.Null:
        return values.cast(target)
    if dtype is str:
        return text(values)
    if kind == pl.Object or kind.is_nested():
        return None
    if dtype in (date, datetime):
        moments = _moments(values, utc=dtype is datetime, date_format=column.date_format)
        return moments if moments is None or dtype is datetime else moments.dt.date()
    if kind == pl.String:
        values = values.str.strip_chars()
        if dtype is bool:
            return values.str.to_lowercase().replace_strict(_BOOLEANS, default=None, return_dtype=pl.Boolean)
        found = values.cast(target, strict=False)
        if dtype is int and found.null_count() > values.null_count():  # "3.0" é inteiro
            found = values.str.replace(r"^([+-]?\d+)\.0*$", "$1").cast(target, strict=False)  # sem passar por real, que arredonda
        return found
    if dtype is bool:
        return values if kind == pl.Boolean else None
    if isinstance(dtype, Decimal):
        if kind.is_float():
            return text(values).cast(target, strict=False)
        return values.cast(target, strict=False) if kind.is_numeric() else None
    if not kind.is_numeric() and kind != pl.Boolean:
        return None
    if dtype is int and (kind.is_float() or kind.is_decimal()):
        if kind.is_decimal():  # comparado em decimal: por real, 90071992547409930.5 pareceria inteiro
            found = values.cast(pl.Int64, strict=False)
            return found if found.cast(kind, strict=False).eq_missing(values).all() else None
        whole = values.fill_nan(None)
        found = whole.cast(pl.Int64, strict=False)
        return found if (found.cast(pl.Float64) == whole.cast(pl.Float64)).all() else None
    return values.cast(target, strict=False)


def _convert_series(values: pl.Series, column: Column) -> pl.Series:
    """Converte a coluna para o tipo declarado; ``ValueError`` se algum valor não converte."""
    if column.dtype is None:
        return values
    nulls = int(null_mask(values).sum())
    found = _convert_columnar(values, column)
    if found is None or found.null_count() > nulls:  # algo o Polars não leu: confere valor a valor
        items = _convert_values(values.to_list(), column)
        try:
            found = pl.Series(values.name, [None if is_null(item) else item for item in items], dtype=polars_type(column.dtype))
        except (pl.exceptions.PolarsError, OverflowError):  # a mensagem do Polars repete o valor
            raise ValueError(f"valor fora do tipo {dtype_name(column.dtype)}") from None
    return found.fill_nan(None) if found.dtype.is_float() else found


def _moment(value: Any, date_format: Optional[str]) -> Any:
    """
    O valor como ``Timestamp``. Número e dia e mês só com algarismos (``05/04/2026``) são recusados: dariam outra data
    sem erro. O texto que não é ISO precisa de ``date_format`` na coluna, ou do mês por extenso (``18-dez-2026``).
    """
    import pandas as pd

    if isinstance(value, bool) or not isinstance(value, (str, date)):
        raise ValueError("número não é data")
    if not isinstance(value, str):
        return pd.Timestamp(value)
    found = value.strip()
    if date_format is not None and not re.match(_ISO_MOMENT, found):
        return pd.Timestamp(datetime.strptime(found, date_format))
    if re.fullmatch(r"\d{8}", found):
        return pd.Timestamp(datetime.strptime(found, "%Y%m%d"))
    if re.match(r"\d{1,2}[/.-]\d{1,2}[/.-]\d", found) or not re.search(r"\d{4}-\d{2}-\d{2}|\d.*[A-Za-z]{3}|[A-Za-z]{3}.*\d", found):
        raise ValueError("data ambígua: declare date_format")
    return pd.to_datetime(found, errors="raise")


def _whole(value: Any) -> Optional[int]:
    """
    O inteiro exato. Um a um, e nunca por número real: um texto vazio na coluna levaria todas as linhas para real, que
    arredonda acima de 2^53 (o id de 17 dígitos mudaria sem erro).
    """
    if is_null(value) or (isinstance(value, str) and value.strip().lower() in ("", "nan")):
        return None
    if isinstance(value, Integral):  # também o np.int64
        return int(value)
    if not isinstance(value, (str, float, _PyDecimal)) or "_" in str(value):
        raise ValueError("valor não é inteiro")
    try:
        number = _PyDecimal(value.strip() if isinstance(value, str) else value)
    except InvalidOperation:
        raise ValueError("valor não é número") from None
    if number.is_nan():
        return None
    if not number.is_finite() or number.adjusted() > 18 or number != number.to_integral_value():
        raise ValueError("valor não é inteiro")
    return int(number)


def _convert_values(values: List[Any], column: Column) -> List[Any]:
    """O caminho lento, valor a valor, com o que o Polars não converte: texto fora do padrão (" 1e3", "18-dez-2026")."""
    import pandas as pd

    dtype = column.dtype
    series = pd.Series(values, dtype=object)
    if dtype is bool:

        def to_bool(value: Any) -> Any:
            if is_null(value):
                return None
            if isinstance(value, bool):
                return value
            found = str(value).strip().lower()
            if found not in _BOOLEANS:
                raise ValueError(f"valor {value!r} não é booleano")
            return _BOOLEANS[found]

        return [to_bool(value) for value in values]
    if dtype is int:
        return [_whole(value) for value in values]
    if dtype is float:
        return list(pd.to_numeric(series, errors="raise").astype("float64"))
    if dtype in (datetime, date):
        moments = [None if is_null(value) else _moment(value, column.date_format) for value in values]
        if dtype is date:
            return [None if m is None else m.date() for m in moments]
        naive = [None if m is None else m.tz_convert("UTC").tz_localize(None) if m.tzinfo else m for m in moments]
        return [None if m is None else m.to_pydatetime(warn=False) for m in naive]
    if isinstance(dtype, Decimal):
        return [None if is_null(value) else dtype.quantize(value) for value in values]
    raise TypeError(f"tipo {dtype!r} não suportado")  # pragma: no cover - Column já recusa


_SHOWN_POSITIONS = 5  # quantas posições de linha a mensagem de tipo mostra


def _fails_alone(value: Any, column: Column) -> bool:
    """O valor sozinho não converte para o tipo da coluna?"""
    if is_null(value):
        return False
    try:
        _convert_series(series_of("", [value]), column)
    except (ValueError, TypeError, InvalidOperation, OverflowError):
        return True
    return False


def unconvertible_rows(values: pl.Series, column: Column) -> pl.Series:
    """``True`` nas linhas cujo valor não converte para o tipo de ``column`` (nulo converte)."""
    present = ~null_mask(values)
    if column.dtype in (int, float) and values.dtype in (pl.String, pl.Float64):
        numbers = (values.str.strip_chars() if values.dtype == pl.String else values).cast(pl.Float64, strict=False)
        failing = present & numbers.is_null()
        if column.dtype is int:
            failing = failing | (numbers % 1 != 0).fill_null(False)
        suspects = failing
    else:
        suspects = present
    if values.dtype != pl.Object and not values.dtype.is_nested():
        return suspects & each_value(values, lambda value: _fails_alone(value, column), pl.Boolean).fill_null(False)
    return pl.Series(values.name, [_fails_alone(value, column) for value in values.to_list()], dtype=pl.Boolean)


def type_problem_message(entity: str, column: str, expected: str, values: pl.Series, failing: pl.Series) -> str:
    """A mensagem de tipo de uma coluna: contagem, tipo encontrado e as primeiras linhas (sem valor)."""
    found = ", ".join(sorted({type(value).__name__ for value in values.filter(failing).to_list()}))
    positions = [int(n) + 1 for n in failing.arg_true()[:_SHOWN_POSITIONS]]
    return type_problem_text(entity, column, expected, int(failing.sum()), len(values), found, positions)


def type_problem_text(entity: str, column: str, expected: str, count: int, total: int, found: str,
                      positions: Sequence[int] = ()) -> str:
    """Mensagem de tipo errado: quantas linhas, quais posições e o tipo achado, nunca o valor."""
    if not count:  # a série inteira não converteu e nenhum valor falha sozinho (estouro, tipo misturado)
        return (f"{entity}.{column}: a coluna não converte para {expected} ({plural(total, 'linha')}; "
                "o valor não é mostrado)")
    verb = "converte" if count == 1 else "convertem"
    where = [f"tipo encontrado: {found or '?'}"]
    if positions:
        shown = [str(n) for n in positions]
        listed = shown[0] if len(shown) == 1 else f"{', '.join(shown[:-1])} e {shown[-1]}"
        rest = f" e mais {count - len(shown)}" if count > len(shown) else ""
        where.append(f"{'linha' if count == 1 else 'linhas'} {listed}{rest}, contando de 1, sem cabeçalho")
    if expected in ("date", "datetime") and "str" in found:
        where.append('data que não é AAAA-MM-DD pede date_format na coluna, ex.: date_format="%d/%m/%Y"')
    where.append("o valor não é mostrado")
    return f"{entity}.{column}: {count} de {plural(total, 'linha')} não {verb} para {expected} ({'; '.join(where)})"


def _arrow_type(column: Column, masked: bool) -> Any:
    import pyarrow as pa

    dtype = column.dtype
    if masked or dtype is str:
        return pa.string()
    if dtype is None:
        return None
    if dtype is int:
        return pa.int64()
    if dtype is float:
        return pa.float64()
    if dtype is bool:
        return pa.bool_()
    if dtype is date:
        return pa.date32()
    if dtype is datetime:
        return pa.timestamp("us")
    if isinstance(dtype, Decimal):
        return pa.decimal128(dtype.precision, dtype.scale)
    return None  # pragma: no cover


# ---------------------------------------------------------------------------
# Dados de exemplo (fake)
# ---------------------------------------------------------------------------
def _fake_cpf(rng: Any) -> str:
    numbers = [int(d) for d in rng.integers(0, 10, size=9)]
    for size in (9, 10):
        total = sum(n * w for n, w in zip(numbers, range(size + 1, 1, -1), strict=True))
        numbers.append((total * 10) % 11 % 10)
    return "".join(str(n) for n in numbers)


def _fake_from_regex(pattern: str, rng: Any) -> str:
    def build(parsed: Any) -> str:
        out = []
        for op, arg in parsed:
            name = str(op)
            if name == "LITERAL":
                out.append(chr(arg))
            elif name == "ANY":
                out.append("x")
            elif name == "IN":
                out.append(pick_in(arg))
            elif name in ("MAX_REPEAT", "MIN_REPEAT"):
                low, high, sub = arg
                high = low + 3 if high > low + 3 else high
                count = int(rng.integers(low, high + 1))
                out.append("".join(build(sub) for _ in range(count)))
            elif name == "SUBPATTERN":
                out.append(build(arg[-1]))
            elif name == "BRANCH":
                options = arg[1]
                out.append(build(options[int(rng.integers(0, len(options)))]))
            elif name == "AT":
                continue
            else:
                raise ValueError(name)
        return "".join(out)

    def pick_in(items: Any) -> str:
        choices: List[str] = []
        for op, arg in items:
            name = str(op)
            if name == "LITERAL":
                choices.append(chr(arg))
            elif name == "RANGE":
                choices.extend(chr(c) for c in range(arg[0], arg[1] + 1))
            elif name == "CATEGORY" and "DIGIT" in str(arg):
                choices.extend("0123456789")
            elif name == "CATEGORY" and "WORD" in str(arg):
                choices.extend("abcxyz_019")
            else:
                raise ValueError(name)
        return choices[int(rng.integers(0, len(choices)))]

    try:
        return build(_sre_parse.parse(pattern))
    except ValueError as exc:
        raise EntityDeclarationError(
            f"fake(): não sei gerar valor para a regex {pattern!r} ({exc}). "
            "Monte esse dado no próprio teste."
        ) from exc


def _fake_identifier(rule: Rule, rng: Any) -> str:
    """Valor do formato declarado que passa no dígito verificador (``valid``)."""
    name, pattern, valid = rule.params
    for _ in range(5000):
        value = _fake_from_regex(pattern, rng)
        if valid is None or valid(value):
            return value
    raise EntityDeclarationError(f"fake(): não achei valor válido para o identificador '{name}'. Monte esse dado no próprio teste.")


def _bounds(column: Column) -> Tuple[float, float]:
    low: Optional[float] = None
    high: Optional[float] = None
    for rule in column.rules:
        if rule.kind == "ge":
            low = float(rule.params[0])
        elif rule.kind == "le":
            high = float(rule.params[0])
        elif rule.kind == "between":
            low, high = float(rule.params[0]), float(rule.params[1])
    if low is None:
        low = (1.0 if column.dtype is int else 0.0) if high is None or high > 1 else high - 1000
    if high is None:
        high = low + 1000
    return low, high


def _fake_values(column: Column, rows: int, rng: Any, unique: bool) -> List[Any]:
    kinds = {rule.kind: rule for rule in column.rules}
    name = str(column)
    dtype = column.dtype
    if "accepted" in kinds:
        values = kinds["accepted"].params
        return [values[int(i)] for i in rng.integers(0, len(values), size=rows)]
    if "cpf" in kinds:
        return [_fake_cpf(rng) for _ in range(rows)]
    if "email" in kinds:
        return [f"pessoa{i + 1}@example.com" for i in range(rows)]
    if "identifier" in kinds:
        return [_fake_identifier(kinds["identifier"], rng) for _ in range(rows)]
    if "regex" in kinds:
        return [_fake_from_regex(kinds["regex"].params[0], rng) for _ in range(rows)]
    low, high = _bounds(column)
    if dtype is int:
        if unique:
            start = int(low) if low > 0 else 1
            return list(range(start, start + rows))
        upper = int(min(high, max(low + 1, low + rows)))
        return [int(v) for v in rng.integers(int(low), upper + 1, size=rows)]
    if dtype is float:
        return [round(float(v), 2) for v in rng.uniform(low, high, size=rows)]
    if isinstance(dtype, Decimal):
        return [dtype.quantize(round(float(v), dtype.scale)) for v in rng.uniform(low, high, size=rows)]
    if dtype is bool:
        return [bool(v) for v in rng.integers(0, 2, size=rows)]
    if dtype is date:
        return [date(2026, 1, 1) + timedelta(days=int(v)) for v in rng.integers(0, 365, size=rows)]
    if dtype is datetime:
        return [datetime(2026, 1, 1) + timedelta(seconds=int(v)) for v in rng.integers(0, 365 * 86400, size=rows)]
    return [f"{name}_{i + 1}" for i in range(rows)]
