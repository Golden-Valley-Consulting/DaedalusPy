"""
O step em SQL e a gravação sem trazer o dado para esta máquina.

- ``SqlRelation``: uma consulta que ainda não rodou, no banco onde as tabelas moram.
- ``SqlWriter``: guarda o resultado da consulta numa tabela temporária, confere o contrato em SQL e só então troca a
  parte da tabela. Com erro no contrato, o alvo não muda.

O que o SQL não consegue garantir igual ao Python é recusado antes de rodar, nunca pulado: coluna pessoal (a máscara é
aplicada na leitura em Python), regra de texto (regex, e-mail, CPF), regra própria e ``@check``.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal as PyDecimal
from functools import partial
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import polars as pl

from ...governance.masks import personal_columns
from ...tools.frames import rows_frame
from .columns import Column, ContractError, Rule, RuleResult, ValidationReport, rules
from .entity import BaseEntity
from .storage import StorageError, StorageUnsupported
from .tables import WRITTEN_AT, TableRef, _type_kind
from .warehouses import WarehouseHandler

SQL_RULES = ("not_null", "unique", "ge", "le", "between", "accepted")

_PLACEHOLDER = re.compile(r"\{([A-Za-z_]\w*)\}")
# texto, nome entre aspas e comentário: o que há dentro deles não é comando
_QUOTED = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`[^`]*`|--[^\n]*|/\*.*?\*/", re.S)


class SqlTextError(StorageError):
    """O texto do step em SQL não é um ``SELECT`` só, ou cita uma fonte que o step não recebeu."""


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


def with_relations(text: str, names: Mapping[str, str]) -> str:
    """Troca cada ``{fonte}`` pelo nome que o motor deu a ela."""
    unknown = sorted({name for name in _PLACEHOLDER.findall(text) if name not in names})
    if unknown:
        raise SqlTextError(f"O SQL cita {', '.join('{' + n + '}' for n in unknown)}, que o step não recebeu. "
                           f"Ele tem: {', '.join('{' + n + '}' for n in sorted(names)) or '(nenhuma fonte)'}.")
    return _PLACEHOLDER.sub(lambda m: names[m[1]], text)


@dataclass(frozen=True)
class SqlRelation:
    """Uma consulta no banco de ``table``. Só roda quando alguém pede as colunas, a contagem ou a gravação."""

    text: str
    handler: WarehouseHandler
    table: TableRef

    @staticmethod
    def handler_of(entity: BaseEntity, client: Any) -> Tuple[WarehouseHandler, TableRef]:
        """O handler e a tabela da entidade, se a plataforma dela roda o step em SQL."""
        if not entity.is_table:
            raise StorageUnsupported(f"{entity.name} grava {entity.file_handler.extension}: o step em SQL pede uma tabela.")
        handler, table = entity._table(client)
        if not isinstance(handler, WarehouseHandler) or not handler.runs_queries:
            raise StorageUnsupported(
                f"{entity.name}: Engine.SQL roda no Snowflake e no Redshift. No Databricks, no Synapse Spark e no Fabric "
                "Lakehouse, o mesmo step em SQL roda com Engine.SPARK; no computador, com Engine.POLARS.")
        return handler, table

    @classmethod
    def of_table(cls, entity: BaseEntity, client: Any, columns: Sequence[str], parts: Sequence[Any]) -> "SqlRelation":
        """As linhas das partes pedidas de uma tabela, só com as colunas do contrato."""
        handler, table = cls.handler_of(entity, client)
        wanted = list(columns) or list(table.contract)
        personal = [c for c in wanted if c in personal_columns(entity)]
        if personal:
            raise StorageUnsupported(
                f"{entity.name}: a máscara é aplicada na leitura em Python, e o SQL leria {', '.join(personal)} direto da tabela. "
                "Como corrigir: passe só as outras colunas em Source(..., columns=(...)), ou use Engine.POLARS ou Engine.SPARK.")
        where = " OR ".join(handler._where(table, part) for part in parts) or "1 = 1"
        text = f"SELECT {handler._list(wanted)} FROM {handler._name(table)} WHERE {where}"  # noqa: S608 - nomes do contrato
        return cls(text, handler, table)

    def query(self, text: str, relations: Mapping[str, "SqlRelation"]) -> "SqlRelation":
        """A consulta ``text`` sobre outras: cada uma entra como um ``WITH`` com o nome da fonte."""
        used = [name for name in relations if name in _PLACEHOLDER.findall(text)]
        quoted = {name: self.handler._quote(name) for name in relations}
        body = with_relations(select_only(text), quoted)
        heads = ",\n".join(f"{quoted[name]} AS (\n{relations[name].text}\n)" for name in used)
        head = f"WITH {heads}\n" if heads else ""
        # a quebra de linha antes do parêntese: o texto pode terminar num comentário
        return SqlRelation(f"{head}SELECT * FROM (\n{body}\n) resultado", self.handler, self.table)  # noqa: S608

    def pick(self, columns: Sequence[str]) -> "SqlRelation":
        return SqlRelation(f"SELECT {self.handler._list(columns)} FROM (\n{self.text}\n) escolha",  # noqa: S608
                           self.handler, self.table)

    def _ask(self, what: str, ask: Callable[[Any], Any]) -> Any:
        with self.handler._errors(what, self.table), self.handler._session(self.table) as session:
            return ask(session)

    def columns(self) -> List[str]:
        """Os nomes que a consulta devolve, sem ler nenhuma linha."""
        return list(self._ask("conferir o SQL que lê", lambda s: self.handler._query_columns(s, self.text)))

    def count(self) -> int:
        sql = f"SELECT COUNT(*) FROM (\n{self.text}\n) conta"  # noqa: S608
        return int(self._ask("ler", lambda s: self.handler._run(s, sql))[0][0])

    def head(self, rows: int) -> pl.DataFrame:
        sql = f"SELECT * FROM (\n{self.text}\n) amostra LIMIT {int(rows)}"  # noqa: S608
        names = self.columns()
        return rows_frame(self._ask("ler", lambda s: self.handler._run(s, sql)), names)


class SqlContract:
    """O contrato da entidade em SQL: a conversão de tipo, o valor padrão e a contagem de linhas que violam cada regra."""

    def __init__(self, entity: BaseEntity, handler: WarehouseHandler, table: TableRef) -> None:
        self.entity = entity
        self.handler = handler
        self.table = table
        self.kinds = {f.name: f for f in table.schema}

    # --- o que não dá para conferir em SQL --------------------------------------------
    @staticmethod
    def refusals(entity: BaseEntity) -> List[str]:
        """O que impede o alvo de ser gravado por SQL, sem conectar em nada."""
        found = [f"a coluna '{name}' é dado pessoal, e a máscara é aplicada em Python" for name in personal_columns(entity)]
        for column in entity.columns():
            if column.dtype is None:
                found.append(f"a coluna '{column}' não declara o tipo")
            found += [f"a regra {rule.name} de '{column}' só roda em Python" for rule in column.rules if rule.kind not in SQL_RULES]
        found += [f"o @check {attr} só roda em Python" for attr, _ in entity._checks()]
        return found

    @classmethod
    def require(cls, entity: BaseEntity) -> None:
        found = cls.refusals(entity)
        if found:
            raise StorageUnsupported(f"{entity.name} não pode ser gravada com Engine.SQL: {'; '.join(found)}. Como corrigir: use "
                                     "Engine.POLARS ou Engine.SPARK neste pipeline. Nada foi lido nem gravado.")

    # --- literais e conversão -----------------------------------------------------------
    def literal(self, value: Any) -> str:
        """Um valor do contrato (limite, valor aceito, padrão) como literal."""
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, (int, PyDecimal)):
            return format(value, "f") if isinstance(value, PyDecimal) else str(value)
        if isinstance(value, float):
            if not math.isfinite(value):
                raise StorageUnsupported(f"{self.entity.name}: {value!r} não tem literal em SQL.")
            return repr(value)
        if isinstance(value, date):
            return self.handler._literal(value)
        if isinstance(value, str):
            if "\\" in value:  # cada plataforma lê a barra invertida de um jeito
                raise StorageUnsupported(f"{self.entity.name}: a regra tem um texto com barra invertida, que não vale em Engine.SQL.")
            return self.handler._text(value)
        raise StorageUnsupported(f"{self.entity.name}: valor do tipo {type(value).__name__} não vale em Engine.SQL.")

    def typed(self, raw: str, present: Mapping[str, str], part: Any) -> str:
        """As linhas no tipo do contrato, com o valor padrão e as colunas da lib."""
        items = []
        for column in self.entity.columns():
            name = str(column)
            value = f"r.{self.handler._quote_found(present[name])}" if name in present else "NULL"
            if column.has_default and column.default is not None:
                default = self.literal(column.default)
                value = f"COALESCE({value}, {default})" if name in present else default
            items.append(self._cast(value, name))
        if self.table.partition is not None:
            items.append(self._cast(self.handler._literal(part), self.table.partition))
        moment = datetime.now(timezone.utc).isoformat(sep=" ")
        items.append(self._cast(f"'{moment}'", WRITTEN_AT))
        return f"SELECT {', '.join(items)} FROM {raw} r"  # noqa: S608 - nomes do contrato e literais escapados

    def _cast(self, value: str, name: str) -> str:
        return f"CAST({value} AS {self.handler._sql_type(self.kinds[name])}) AS {self.handler._quote(name)}"

    # --- conferência --------------------------------------------------------------------
    def columns(self, found: Sequence[str]) -> Tuple[Dict[str, str], Tuple[RuleResult, ...]]:
        """Coluna do contrato → nome que a consulta devolveu; e os problemas: coluna que falta, sobra ou se repete."""
        entity = self.entity
        names = {self.handler._fold(str(c)): str(c) for c in entity.columns()}
        present: Dict[str, str] = {}
        extra, twice = [], []
        for name in found:
            known = names.get(self.handler._fold(name))
            if known is None:
                extra.append(name)
            elif known in present:
                twice.append(known)
            else:
                present[known] = name
        problems = [self._problem("coluna ausente", f"coluna '{c}' do contrato não veio no SELECT", str(c))
                    for c in entity.columns() if str(c) not in present and not c.has_default]
        if extra:
            problems.append(self._problem("coluna a mais", f"colunas fora do contrato: {', '.join(extra)}"))
        if twice:
            problems.append(self._problem("coluna repetida", f"o SELECT devolve mais de uma vez: {', '.join(twice)}"))
        return present, tuple(problems)

    def _problem(self, rule: str, text: str, column: Optional[str] = None) -> RuleResult:
        return RuleResult(entity=self.entity.name, rule=rule, severity="error", failed_rows=1, total_rows=1, column=column,
                          message=f"{self.entity.name}: {text}")

    def _null(self, column: Column) -> str:
        """Nulo ou, no número real, NaN: o contrato trata os dois como nulo."""
        name = self.handler._quote(str(column))
        real = _type_kind(self.kinds[str(column)].type) == "real"
        return f"({name} IS NULL OR {name} = CAST('NaN' AS {self.handler.TYPES['real']}))" if real else f"{name} IS NULL"

    def _failing(self, rule: Rule, column: Column) -> str:
        """A condição das linhas que violam a regra. Nulo não viola, a não ser no ``not_null``."""
        name = self.handler._quote(str(column))
        if rule.kind == "not_null":
            return self._null(column)
        if rule.kind == "ge":
            return f"{name} < {self.literal(rule.params[0])}"
        if rule.kind == "le":
            return f"{name} > {self.literal(rule.params[0])}"
        if rule.kind == "between":
            return f"({name} < {self.literal(rule.params[0])} OR {name} > {self.literal(rule.params[1])})"
        values = ", ".join(self.literal(v) for v in rule.params if v is not None)  # NOT IN com NULL nunca é verdadeiro
        return f"{name} NOT IN ({values})" if values else f"NOT {self._null(column)}"

    def lossy(self, run: Callable[[str], Any], raw: str, present: Mapping[str, str]) -> List[RuleResult]:
        """Número com casas decimais numa coluna inteira: o banco arredondaria sem avisar, e o contrato recusa."""
        whole = [str(c) for c in self.entity.columns() if str(c) in present and _type_kind(self.kinds[str(c)].type) == "inteiro"]
        if not whole:
            return []
        kind = self.handler.TYPES["inteiro"]
        names = [self.handler._quote_found(present[c]) for c in whole]
        items = ", ".join(self._sum(f"{n} <> CAST({n} AS {kind})") for n in names)
        total, *counts = run(f"SELECT COUNT(*), {items} FROM {raw}")[0]  # noqa: S608
        return [RuleResult(entity=self.entity.name, rule="tipo", severity="error", failed_rows=int(n), total_rows=int(total), column=c,
                           message=f"{self.entity.name}.{c}: {int(n)} linha(s) com casas decimais numa coluna inteira")
                for c, n in zip(whole, counts, strict=True) if n]

    @staticmethod
    def _sum(condition: str) -> str:
        return f"COALESCE(SUM(CASE WHEN {condition} THEN 1 ELSE 0 END), 0)"

    def validate(self, run: Callable[[str], Any], source: str) -> ValidationReport:
        """As regras do contrato sobre a tabela temporária: uma consulta para as de linha, uma para cada chave."""
        entity, results = self.entity, []
        checks: List[Tuple[Rule, Column]] = []
        for column in entity.columns():
            if not column.nullable:
                checks.append((rules.not_null(), column))
            checks += [(rule, column) for rule in column.rules if rule.kind != "unique"]
        keys = [next(c for c in entity.columns() if str(c) == str(k)) for k in entity.primary_key]
        null_key = " OR ".join(self._null(k) for k in keys)
        items = [self._sum(self._failing(rule, column)) for rule, column in checks] + ([self._sum(null_key)] if keys else [])
        total, *counts = (int(v) for v in run(f"SELECT {', '.join(['COUNT(*)', *items])} FROM {source}")[0])  # noqa: S608
        for (rule, column), count in zip(checks, counts, strict=False):
            results.append(RuleResult(entity=entity.name, rule=rule.name, severity=rule.severity, failed_rows=count,
                                      total_rows=total, column=str(column)))
        for column in entity.columns():
            for rule in (r for r in column.rules if r.kind == "unique"):
                _, rows = self._repeated(run, source, [column])
                results.append(RuleResult(entity=entity.name, rule=rule.name, severity=rule.severity, failed_rows=rows,
                                          total_rows=total, column=str(column)))
        if keys:
            results.append(RuleResult(entity=entity.name, rule="primary_key not_null", severity="error", failed_rows=counts[-1],
                                      total_rows=total, message=entity.key_null_message(counts[-1])))
            groups, rows = self._repeated(run, source, keys)
            results.append(entity.repeated_keys(groups, rows, total, ()))
        if entity.min_rows is not None:
            results.append(entity.enough_rows(total))
        return ValidationReport(entity=entity.name, rows=total, results=tuple(results))

    def _repeated(self, run: Callable[[str], Any], source: str, columns: Sequence[Column]) -> Tuple[int, int]:
        """Quantos valores se repetem e em quantas linhas. Nulo não conta."""
        filled = " AND ".join(f"NOT ({self._null(c)})" for c in columns)
        groups = (f"SELECT COUNT(*) AS linhas FROM {source} WHERE {filled} "  # noqa: S608
                  f"GROUP BY {self.handler._list([str(c) for c in columns])} HAVING COUNT(*) > 1")
        found = run(f"SELECT COUNT(*), COALESCE(SUM(linhas), 0) FROM ({groups}) repetidas")[0]  # noqa: S608
        return int(found[0]), int(found[1])

    def already_saved(self, run: Callable[[str], Any], source: str, part: Any) -> int:
        """APPEND: quantas linhas trazem uma chave que já está na parte."""
        same = " AND ".join(f"t.{q} = s.{q}" for q in (self.handler._quote(str(k)) for k in self.entity.primary_key))
        target = f"SELECT 1 FROM {self.handler._name(self.table)} t WHERE {self.handler._where(self.table, part)} AND {same}"  # noqa: S608
        return int(run(f"SELECT COUNT(*) FROM {source} s WHERE EXISTS ({target})")[0][0])  # noqa: S608


class SqlWriter:
    """Grava o resultado de uma ``SqlRelation`` no alvo, sem o dado sair do banco."""

    def write(self, entity: BaseEntity, frame: SqlRelation, path: str, client: Any, mask_key: Any = None,
              mode: str = "overwrite") -> str:
        """Confere o contrato no banco e troca a parte da tabela. Com erro no contrato, ``ContractError`` e nada gravado."""
        SqlContract.require(entity)
        handler, table = SqlRelation.handler_of(entity, client)
        contract, part = SqlContract(entity, handler, table), entity._table_part(path)
        present, problems = contract.columns(frame.columns())
        if problems:
            entity.last_report = ValidationReport(entity.name, 1, problems)
            raise ContractError(entity.last_report, path=path)
        report = handler.save_query(table, frame.text, partial(contract.typed, present=present, part=part), part, mode,
                                    [str(k) for k in entity.primary_key],
                                    partial(self._check, contract, present, path, part, mode))
        entity.last_report = report
        if report.errors:
            raise ContractError(report, path=path)
        return path

    @staticmethod
    def _check(contract: SqlContract, present: Mapping[str, str], path: str, part: Any, mode: str, run: Callable[[str], Any],
               raw: str, typed: Optional[str], exists: bool) -> ValidationReport:
        """Antes da conversão (``typed=None``), os tipos; depois dela, as regras do contrato."""
        entity = contract.entity
        if typed is None:
            lossy = contract.lossy(run, raw, present)
            return ValidationReport(entity.name, lossy[0].total_rows if lossy else 0, tuple(lossy))
        report = contract.validate(run, typed)
        if mode == "append" and entity.primary_key and exists and not report.errors:
            repeated = contract.already_saved(run, typed, part)
            if repeated:
                return ValidationReport(entity.name, report.rows, (entity.keys_already_saved(repeated, report.rows, path),))
        return report


__all__ = ["SQL_RULES", "SqlContract", "SqlRelation", "SqlTextError", "SqlWriter", "select_only", "with_relations"]
