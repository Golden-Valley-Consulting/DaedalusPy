# daedaluspy-template: data/base/sql_guard.py v2.4.0 sha256:0c249884a609964a
"""
A proteção do step em SQL. Nenhum texto chega ao motor sem passar por aqui.

- ``SqlQuery``: o texto do step, os valores do Python e as funções próprias que ele declara.
- ``SqlQuery.review``: lê o SQL no dialeto do motor e recusa tudo o que não está na lista do que é permitido.
- ``SqlQuery.render``: confere e só então troca cada ``{nome}`` pela fonte ou pelo valor.

A lista é do que pode, não do que não pode: um comando, uma função ou uma sintaxe nova é recusada até alguém incluir. O
valor do Python entra sempre como literal, e a conferência prova que ele está no lugar de um valor.

Isto não substitui a permissão no banco: o usuário do pipeline deve ler só as fontes e gravar só o alvo.
"""

from __future__ import annotations

import importlib
import math
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Sequence, Tuple

from .storage import StorageError, StorageUnsupported

MAX_CHARS = 100_000
RESERVED = "daedalus_"  # começo dos nomes que só a lib usa dentro do SQL
POLARS_DIALECT = "postgres"  # o SQL do Polars segue a sintaxe do Postgres
SPARK_DIALECT = "spark"

_PLACEHOLDER = re.compile(r"\{([A-Za-z_]\w*)\}")
# texto, nome entre aspas e comentário: o que há dentro deles não é comando
_QUOTED = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`[^`]*`|--[^\n]*|/\*.*?\*/", re.S)

# a estrutura de uma consulta (nomes das classes do sqlglot)
_STRUCTURE: FrozenSet[str] = frozenset("""
    Select Union Intersect Except Subquery With CTE From Join Where Group Having Qualify Order Ordered Limit Offset Fetch Distinct
    Table TableAlias Column Identifier Star Alias Aliases Tuple Paren Literal Null Boolean Var Interval DataType DataTypeParam
    Window WindowSpec Filter WithinGroup IgnoreNulls RespectNulls Lateral Kwarg Bracket Slice Cube Rollup GroupingSets
    And Or Xor Not Neg Add Sub Mul Div IntDiv Mod DPipe EQ NEQ GT GTE LT LTE NullSafeEQ NullSafeNEQ Is In Between Like ILike
    Values JSONPath JSONPathRoot JSONPathKey JSONPathSubscript
    SimilarTo RegexpLike RegexpILike Escape Any All Exists BitwiseAnd BitwiseOr BitwiseXor BitwiseNot
    Year Month Day Week Quarter Hour Minute Second WeekStart
""".split())

# funções que só calculam: não leem arquivo, não abrem conexão, não mudam nada
_FUNCTIONS: FrozenSet[str] = frozenset("""
    Sum Count CountIf Avg Min Max Stddev StddevPop StddevSamp Variance VariancePop Median Quantile ApproxQuantile PercentileCont
    PercentileDisc ApproxDistinct Corr CovarPop CovarSamp GroupConcat ArrayAgg AnyValue LogicalAnd LogicalOr ArgMax ArgMin Mode
    RowNumber Rank DenseRank PercentRank CumeDist Ntile Lag Lead FirstValue LastValue NthValue First Last
    Abs Ceil Floor Round Trunc Sqrt Cbrt Pow Exp Ln Log Sign Greatest Least SafeDivide Sin Cos Tan Asin Acos Atan Atan2 Pi
    Degrees Radians
    Coalesce Nullif If Case Cast TryCast Nvl2 IsNan DecodeCase
    Upper Lower Initcap Trim Length Left Right Substring Replace Concat ConcatWs SplitPart Split Pad Reverse Repeat StrPosition
    Contains StartsWith EndsWith RegexpReplace RegexpExtract RegexpCount Translate Chr Ascii Unicode Space MD5 SHA SHA2 ToChar
    ToNumber
    CurrentDate CurrentTimestamp Extract Dayofweek DayOfWeek DayOfWeekIso DayOfMonth DayOfYear WeekOfYear Date DateAdd DateSub
    DateDiff DateTrunc TimestampAdd TimestampSub TimestampDiff TimestampTrunc AddMonths MonthsBetween LastDay DateFromParts
    StrToDate StrToTime TimeToStr TsOrDsToDate TsOrDsAdd TsOrDsDiff TsOrDsToTimestamp DateStrToDate TimeStrToTime ToDays
    Explode ExplodeOuter Posexplode Unnest Array ArraySize ArrayContains Struct Inline
""".split())
# as mesmas, quando o dialeto não as conhece e o sqlglot só guarda o nome
_FUNCTION_NAMES: FrozenSet[str] = frozenset(
    "iff ifnull nvl listagg dateadd datediff strftime strptime add_months months_between to_date to_char to_number date_part "
    "sign len bit_length octet_length quantile_cont quantile_disc isnull try_to_date try_to_number zeroifnull nullifzero "
    "ratio_to_report percentile_approx div0 square getdate now next_day date_format monthname month_name to_timestamp unix_to_time "
    "to_decimal convert_timezone hash size collect_list collect_set make_date regexp_substr regexp_split parse_json "
    "get_json_object json_extract json_extract_scalar".split())
# leem arquivo, chamam outro programa ou mudam o banco: nem declaradas em ``functions`` passam
_NEVER = re.compile(r"(?i)^(read_|scan_|system\$|pg_|lo_|dblink|java_method|reflect|try_reflect|http|ai_|xp_|openrowset|opendatasource)")


class SqlTextError(StorageError):
    """O texto do step em SQL não é um ``SELECT`` permitido, ou cita algo que o step não recebeu."""


def _sqlglot() -> Any:
    """O leitor de SQL. Sem ele o step não roda: não há caminho sem conferência."""
    try:
        return importlib.import_module("sqlglot")
    except ImportError as exc:
        raise StorageUnsupported("Instale o sqlglot, que confere o SQL do step antes de rodar: "
                                 "pip install <sua_lib>[step-sql].") from exc


def select_only(text: str) -> str:
    """O texto sem o ``;`` do fim. Recusa o que não for um ``SELECT`` (ou ``WITH ... SELECT``) só."""
    bare = _QUOTED.sub(lambda m: " " if m[0].startswith(("-", "/")) else "''", text).strip()
    single = bare.rstrip("; \t\r\n")
    if not re.match(r"(?i)\(*\s*(select|with)\b", single):
        raise SqlTextError("O step em SQL é um SELECT (ou WITH ... SELECT). Quem grava o alvo é o pipeline.")
    if ";" in single:
        raise SqlTextError("O step em SQL é um comando só: tire o ';' do meio do texto.")
    if single == bare:
        return text.strip()
    found = [m.start() for m in re.finditer(";", text)]
    quoted = [m.span() for m in _QUOTED.finditer(text)]
    ends = [n for n in found if not any(start <= n < end for start, end in quoted)]
    return "".join(c for n, c in enumerate(text) if n not in ends).strip()


def value_literal(value: Any, dialect: str, name: str = "valor") -> str:
    """Um valor do Python como literal do dialeto. Tipo sem literal seguro é recusado."""
    if isinstance(value, (list, tuple, set, frozenset)):
        items = sorted(value, key=repr) if isinstance(value, (set, frozenset)) else list(value)
        if not items or any(isinstance(item, (list, tuple, set, frozenset)) for item in items):
            raise SqlTextError(f"{{{name}}}: a lista precisa ter ao menos um valor simples.")
        return f"({', '.join(value_literal(item, dialect, name) for item in items)})"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(int(value))
    if isinstance(value, (float, Decimal)):
        if not math.isfinite(value):
            raise SqlTextError(f"{{{name}}}: número infinito ou NaN não entra no SQL.")
        return format(value, "f") if isinstance(value, Decimal) else repr(float(value))
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise SqlTextError(f"{{{name}}}: passe a data e hora sem fuso, já em UTC.")
        return f"CAST('{value.isoformat(sep=' ')}' AS TIMESTAMP)"
    if isinstance(value, date):
        return f"CAST('{value.isoformat()}' AS DATE)"
    if isinstance(value, str):
        value = str.__str__(value)  # num Enum de texto, str(valor) seria o nome do membro, e não o texto
        # cada banco lê a barra invertida de um jeito; caractere de controle esconde o que o texto é
        if "\\" in value or "${" in value or _hidden(value) or any(c in value for c in "\r\n\t"):
            raise SqlTextError(f"{{{name}}}: texto com barra invertida, ${{, quebra de linha ou caractere invisível não entra no SQL.")
        return str(_sqlglot().exp.Literal.string(value).sql(dialect=dialect))
    raise SqlTextError(f"{{{name}}}: valor do tipo {type(value).__name__} não entra no SQL. Use texto, número, bool, data ou uma "
                       "lista deles.")


def _hidden(text: str) -> bool:
    """Tem caractere de controle ou invisível (como os que invertem a ordem do texto na tela)?"""
    return any(unicodedata.category(c) in ("Cc", "Cf") and c not in "\r\n\t" for c in text)


@dataclass(frozen=True)
class SqlQuery:
    """O ``SELECT`` de um step: ``values`` são os valores do Python; ``functions``, as funções do banco que ele declara."""

    text: str
    values: Mapping[str, Any] = field(default_factory=dict)
    functions: Tuple[str, ...] = ()

    def render(self, dialect: str, names: Mapping[str, str]) -> str:
        """
        O SQL pronto para o motor: ``names`` traz o nome que ele deu a cada fonte.

        Só vai o que foi conferido: o texto é remontado com os pedaços que o leitor viu. Comentário não vai, porque cada motor
        decide de um jeito onde ele termina, e o que é comentário para o leitor pode ser comando para o motor.
        """
        final = {**names, **{name: f" {value_literal(value, dialect, name)} " for name, value in self.values.items()}}
        return "".join(piece if name is None else final[name] for piece, name in self._pieces(dialect, list(names)))

    def used(self, names: Sequence[str]) -> List[str]:
        """As fontes que o texto cita."""
        cited = set(_PLACEHOLDER.findall(self.text))
        return [name for name in names if name in cited]

    def review(self, dialect: str, sources: Sequence[str]) -> None:
        """Lê o SQL sem rodar e levanta ``SqlTextError`` com todos os problemas. Nenhum valor aparece na mensagem."""
        self._pieces(dialect, sources)

    def _pieces(self, dialect: str, sources: Sequence[str]) -> List[Tuple[str, Optional[str]]]:
        """O texto conferido, em pedaços. O que tem nome é o lugar de uma fonte ou de um valor."""
        if len(self.text) > MAX_CHARS:
            raise SqlTextError(f"O SQL do step passa de {MAX_CHARS} caracteres. Divida em mais de um step.")
        if _hidden(self.text):
            raise SqlTextError("O SQL do step tem caractere invisível, que esconde o que o texto faz. Apague e escreva de novo.")
        if "${" in self.text:
            raise SqlTextError("O SQL do step tem ${...}, que o Spark troca por configuração ou variável de ambiente. Passe o valor pelo "
                               "step e cite {nome}.")
        for name in self.functions:
            if not re.fullmatch(r"[A-Za-z_]\w*", name) or _NEVER.match(name):
                raise SqlTextError(f"A função {name} não pode ser declarada em functions.")
        text = select_only(self.text)
        known = [*sources, *self.values]
        unknown = sorted({name for name in _PLACEHOLDER.findall(text) if name not in known})
        if unknown:
            raise SqlTextError(f"O SQL cita {', '.join('{' + n + '}' for n in unknown)}, que o step não recebeu. "
                               f"Ele tem: {', '.join('{' + n + '}' for n in sorted(known)) or '(nenhuma fonte)'}.")
        for name, value in self.values.items():
            value_literal(value, dialect, name)
        glot = _sqlglot()
        marks: Dict[str, str] = {}  # a marca de cada valor citado → o nome dele
        tables = {source_name(name): name for name in sources}

        def mark(found: "re.Match[str]") -> str:
            name = found[1]
            if name not in self.values:
                return str(glot.exp.to_identifier(source_name(name), quoted=True).sql(dialect=dialect))
            label = f"daedalus_valor_{len(marks)}"
            marks[label] = name
            many = isinstance(self.values[name], (list, tuple, set, frozenset))
            return f" ('{label}') " if many else f" '{label}' "

        marked = _PLACEHOLDER.sub(mark, text)
        try:
            tokens = glot.tokenize(marked, read=dialect)
            clean = _rebuilt(marked, tokens)
            if any(piece.upper() == "TABLE" for piece in clean):  # para o banco é uma consulta; o leitor pode ver uma coluna
                raise SqlTextError("O comando TABLE <nome> lê uma tabela inteira. Escreva SELECT * FROM {nome}, com uma fonte do step.")
            trees = glot.parse("".join(clean), read=dialect)
        except glot.errors.SqlglotError as exc:
            first = (getattr(exc, "errors", None) or [{}])[0]
            where = f" na linha {first['line']}" if first.get("line") else ""
            raise SqlTextError(f"Não consegui ler o SQL{where} (dialeto {dialect}), e SQL não conferido não roda.") from None
        except RecursionError:
            raise SqlTextError("O SQL tem níveis demais de parênteses para ser conferido. Divida em mais de um step.") from None
        except SqlTextError:
            raise
        except Exception:  # defeito do leitor num texto fora do comum: sem conferência, não roda
            raise SqlTextError(f"Não consegui ler o SQL (dialeto {dialect}), e SQL não conferido não roda.") from None
        if len(trees) != 1 or not isinstance(trees[0], glot.exp.Query):
            raise SqlTextError("O step em SQL é um SELECT (ou WITH ... SELECT) só.")
        problems = _Review(glot.exp, frozenset(tables), frozenset(name.lower() for name in self.functions), dialect).of(trees[0], marks)
        if problems:
            raise SqlTextError(f"O SQL do step foi recusado: {'; '.join(problems)}.")
        places = {f"'{label}'": name for label, name in marks.items()}
        places.update({f"('{label}')": name for label, name in marks.items()})
        places.update({str(glot.exp.to_identifier(table, quoted=True).sql(dialect=dialect)): name for table, name in tables.items()})
        return [(piece, places.get(piece)) for piece in _joined_lists(clean, places)]


def source_name(name: str) -> str:
    """O nome da fonte dentro do motor. É reservado: um ``WITH`` do usuário não consegue tomar o lugar dela."""
    return f"{RESERVED}fonte_{name}"


def _rebuilt(text: str, tokens: Sequence[Any]) -> List[str]:
    """Os pedaços que o leitor viu, na ordem, e só um espaço ou uma quebra de linha onde havia espaço ou comentário."""
    pieces: List[str] = []
    end = 0
    for token in tokens:
        if token.start < end:  # o leitor divide 10L em 10, :: e BIGINT, os três com o mesmo trecho do texto
            continue
        gap = text[end:token.start]
        if pieces and gap:
            pieces.append("\n" if "\n" in gap else " ")
        pieces.append(text[token.start:token.end + 1])
        end = token.end + 1
    return pieces


def _joined_lists(pieces: Sequence[str], places: Mapping[str, str]) -> List[str]:
    """Junta ``(``, marca e ``)`` quando a marca é de uma lista, para a lista entrar com os parênteses dela."""
    found: List[str] = []
    for piece in pieces:
        found.append(piece)
        whole = "".join(found[-3:])
        if piece == ")" and whole in places:
            found[-3:] = [whole]
    return found


class _Review:
    """Percorre a árvore do ``SELECT`` e junta o que não é permitido."""

    def __init__(self, exp: Any, tables: FrozenSet[str], functions: FrozenSet[str], dialect: str = "") -> None:
        self.exp, self.tables, self.functions, self.dialect = exp, tables, functions, dialect

    def of(self, tree: Any, marks: Mapping[str, str]) -> List[str]:
        found: Dict[str, None] = {}
        seen = set()
        for node in tree.walk():
            if isinstance(node, self.exp.Literal) and node.is_string:
                seen.add(node.this)
            problem = self._problem(node)
            if problem:
                found[problem] = None
        for label, name in marks.items():
            if label not in seen:
                found[f"{{{name}}} é um valor e só entra no lugar de um valor, sem aspas e fora de comentário"] = None
        return list(found)

    def _problem(self, node: Any) -> str:
        exp, kind = self.exp, type(node).__name__
        if isinstance(node, exp.Table):
            return self._table(node)
        if isinstance(node, exp.TableAlias) and node.name.lower().startswith(RESERVED):
            return f"nome que começa com {RESERVED} é da lib"
        if isinstance(node, exp.CTE) and not isinstance(node.this, exp.Query):
            return "o corpo de um WITH é um SELECT"
        if isinstance(node, exp.Lateral) and not isinstance(node.this, (exp.Query, exp.Func)):
            return "LATERAL recebe um SELECT entre parênteses ou uma função, não o nome de uma tabela"
        if self.dialect == "redshift" and isinstance(node, exp.Unnest) and isinstance(node.expressions[0], exp.Column):
            return "FROM apelido.nome pode ser uma tabela de outro schema; use só as fontes do step"
        if isinstance(node, exp.Literal) and node.is_string and f"{RESERVED}fonte_" in node.this:
            return "a fonte {nome} está dentro de aspas, onde é só texto; tire as aspas"
        if isinstance(node, exp.With) and node.args.get("recursive"):
            return "WITH RECURSIVE pode não terminar; faça essa conta num step em Python"
        if isinstance(node, exp.Into):
            return "SELECT ... INTO cria tabela; quem grava é o pipeline"
        if isinstance(node, exp.Lock):
            return "FOR UPDATE trava as linhas da fonte"
        if isinstance(node, exp.Column) and node.name.lower() in ("nextval", "currval") and node.table:
            return "sequência muda o banco"
        if isinstance(node, exp.Dot):
            return "função ou campo com caminho (a.b.c) não é conferido"
        if isinstance(node, exp.Anonymous):
            return self._function(str(node.this))
        if kind in _STRUCTURE or kind in _FUNCTIONS:
            return ""
        if isinstance(node, exp.Func):
            return self._function(node.sql_name(), *node.sql_names())
        return f"{kind} não está na lista do que o step em SQL aceita"

    def _function(self, name: str, *also: str) -> str:
        if _NEVER.match(name):
            return f"a função {name} lê arquivo, chama outro programa ou mexe no banco"
        if any(n.lower() in _FUNCTION_NAMES or n.lower() in self.functions for n in (name, *also)):
            return ""
        return f"a função {name} não é conhecida; se ela é sua e só calcula, declare functions = (\"{name.lower()}\",) no step"

    def _table(self, node: Any) -> str:
        name = node.this
        if not isinstance(name, self.exp.Identifier):
            return "FROM lê só as fontes do step, não arquivo nem função"
        if not node.args.get("db") and not node.args.get("catalog"):
            if name.this in self.tables or self._is_cte(node, name):
                return ""
        shown = ".".join(part.name for part in node.parts)
        return f"a tabela {shown} não é fonte do step: declare um Source no config e cite {{nome}}"

    def _is_cte(self, node: Any, name: Any) -> bool:
        """``name`` é um ``WITH`` que este ponto enxerga? Um ``WITH x AS (SELECT * FROM x)`` lê a tabela de fora, não ele mesmo."""
        inside, above = node, node.parent
        while above is not None:
            if isinstance(above, self.exp.With):
                position = next(n for n, cte in enumerate(above.expressions) if cte is inside)
                visible = above.expressions[:position]
            else:
                own = next((v for v in above.args.values() if isinstance(v, self.exp.With)), None)
                visible = own.expressions if own is not None and own is not inside else []
            if any(self._same(cte.args["alias"].this, name) for cte in visible):
                return True
            inside, above = above, above.parent
        return False

    @staticmethod
    def _same(one: Any, other: Any) -> bool:
        if bool(one.args.get("quoted")) != bool(other.args.get("quoted")):
            return False  # com e sem aspas podem ser nomes diferentes no banco
        same: bool = one.this == other.this if one.args.get("quoted") else one.this.lower() == other.this.lower()
        return same


__all__ = ["POLARS_DIALECT", "SPARK_DIALECT", "SqlQuery", "SqlTextError", "select_only", "source_name", "value_literal"]
