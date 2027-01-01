"""
Onde um titular aparece, sem abrir dado: o ``daedaluspy privacy subject``.

O identificador (CPF, e-mail) entra pelo chamador, é normalizado com a mesma regra
da máscara e vira o token HMAC com a chave e as máscaras da lib do projeto
(``LibGovernance``). A busca compara o token com a
coluna ``subject_key`` lida pela lib (já mascarada) e segue os ``references`` até as
entidades derivadas. O resultado traz entidade, coluna, partição e contagem de
linhas; nunca o valor, o token nem as chaves intermediárias.

O identificador é conferido contra o tipo do ``subject_key`` de cada entidade antes de
qualquer leitura: CPF com dígito verificador, e-mail no formato ``nome@dominio.tld`` e,
para ``subject_key`` sem formato conhecido (matrícula, nome), texto livre. Identificador de
outro país é declarado na coluna: ``rules.identifier("ssn", r"...")``. O tipo da coluna vem da
regra declarada (``rules.cpf()``, ``rules.email()``, ``rules.identifier``) ou, sem regra, do nome
(``cpf``, ``email``). Texto que vale para mais de um tipo do escopo é procurado em todos eles. Identificador que não vale para nenhum tipo de ``subject_key`` do
escopo levanta ``InvalidIdentifier`` (sem o valor na mensagem): nada é pesquisado, porque
um "não encontrado" ali seria falso. Com identificador válido, a busca procura o token no
``subject_key`` das entidades daquele tipo e em toda coluna pessoal HMAC do mesmo tipo
(o e-mail é achado onde existir, também em entidade cujo titular é o CPF). Entidade de
outro tipo entra em ``skipped`` com o motivo; o relatório lista onde procurou.

Falha fechado: entidade com dado pessoal que não pode ser pesquisada, ou partição
que não pôde ser lida, entra em ``incomplete`` e a busca não pode ser lida como
"não encontrado".
"""
from __future__ import annotations

import re
import warnings
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

import polars as pl

from daedaluspy.governance.lake import entity_labels, list_partitions
from daedaluspy.governance.project import LibGovernance
from daedaluspy.lib_template.governance.masks import EMAIL_PATTERN, cpf_digits_valid, shown_entity_path
from daedaluspy.lib_template.tools.frames import to_pandas

CPF = "cpf"
EMAIL = "email"
IDENTIFIER = "identifier"  # rules.identifier(nome, formato): o tipo é o nome
_LABELS = {CPF: "CPF", EMAIL: "e-mail", None: "texto livre"}
_HINTS = {
    CPF: "CPF com dígito verificador (com ou sem pontuação)",
    EMAIL: "e-mail no formato nome@dominio.tld",
    None: "texto livre (matrícula, nome), para subject_key sem formato conhecido",
}
_DECLARE = {
    CPF: "se o titular é identificado por CPF, declare essa coluna como subject_key da entidade, com rules.cpf()",
    EMAIL: "se o titular é identificado por e-mail, declare essa coluna como subject_key da entidade, "
           "com rules.email()",
    None: "se o titular é identificado por texto livre (matrícula, nome), declare essa coluna como subject_key "
          "da entidade",
}
_DIGITS_AND_SEPARATORS = re.compile(r"^[\d\s.\-/]+$")


class InvalidIdentifier(ValueError):
    """O identificador não vale para nenhum tipo de ``subject_key`` do escopo. Nada foi pesquisado."""


def _label(kind: Optional[str]) -> str:
    return _LABELS.get(kind, str(kind))


def identifier_kind(column: Any) -> Optional[str]:
    """Tipo do identificador guardado na coluna."""
    for rule in getattr(column, "rules", ()) or ():
        kind = getattr(rule, "kind", None)
        if kind in (CPF, EMAIL):
            return str(kind)
        if kind == IDENTIFIER:
            return str(rule.params[0])
    name = str(column).lower()
    if CPF in name:
        return CPF
    if EMAIL in name or "e_mail" in name:
        return EMAIL
    return None


def identifier_type(identifier: str) -> Optional[str]:
    """``"cpf"`` (só dígitos e separadores, com verificador), ``"email"`` (nome@dominio.tld) ou ``None``."""
    text = str(identifier).strip()
    if _DIGITS_AND_SEPARATORS.match(text) and cpf_digits_valid(re.sub(r"\D", "", text)):
        return CPF
    if EMAIL_PATTERN.match(text):
        return EMAIL
    return None


def declared_kinds(entities: Sequence[Any], identifier: str) -> Set[str]:
    """Os tipos de ``rules.identifier`` das entidades em que este identificador vale."""
    text = pl.Series([str(identifier).strip()])
    return {
        str(rule.params[0])
        for entity in entities for column in entity.columns() for rule in getattr(column, "rules", ()) or ()
        if getattr(rule, "kind", None) == IDENTIFIER and not bool(rule.failing(text)[0])
    }


_SUBJECT = "o identificador do titular"


def read_identifier(identifier: str) -> Tuple[str, Optional[str]]:
    """``(o que o identificador é, como conferir)``, sem repetir o valor (vai em mensagem de erro)."""
    text = str(identifier).strip()
    kind = identifier_type(text)
    if kind is not None:
        return f"{_SUBJECT} é um {_label(kind)} válido", None
    if "@" in text:
        return (f"{_SUBJECT} parece um e-mail, mas o formato não confere (nome@dominio.tld)",
                "confira o e-mail e mande de novo pelo stdin")
    if _DIGITS_AND_SEPARATORS.match(text):
        digits = re.sub(r"\D", "", text)
        if len(digits) == 11:
            return (f"{_SUBJECT} parece um CPF, mas o dígito verificador não confere",
                    "confira os dígitos do CPF e mande de novo pelo stdin")
        return (f"{_SUBJECT} tem só dígitos ({len(digits)}), e um CPF tem 11, com o verificador",
                "confira o identificador e mande de novo pelo stdin")
    return f"{_SUBJECT} é texto livre (não é CPF nem e-mail)", None


def describe_identifier(identifier: str) -> str:
    """O que o identificador é ou parece ser, como frase, sem repetir o valor (vai em mensagem de erro)."""
    return read_identifier(identifier)[0]


@dataclass
class SubjectPlan:
    """O que a busca vai ler, decidido só pelo código (sem dado e sem chave)."""

    kind: Optional[str]
    matches: Set[Optional[str]] = field(default_factory=set)  # todos os tipos em que o identificador vale
    columns: Dict[str, List[str]] = field(default_factory=dict)  # entidade → colunas com o token
    via: Dict[str, str] = field(default_factory=dict)
    skipped: Dict[str, str] = field(default_factory=dict)  # entidade → por que não foi pesquisada
    declared: Dict[str, str] = field(default_factory=dict)  # entidade → "coluna (tipo)" do subject_key
    key_kinds: Dict[str, Optional[str]] = field(default_factory=dict)  # entidade → tipo do subject_key
    incomplete: List[Tuple[str, str]] = field(default_factory=list)
    pending: List[Any] = field(default_factory=list)  # subject_key não pessoal: alcançadas pelos references
    description: str = ""  # frase do que o identificador é (read_identifier), sem o valor
    retry: Optional[str] = None  # como conferir, quando o identificador está malformado

    @property
    def kinds(self) -> Set[Optional[str]]:
        """Tipos de ``subject_key`` declarados no escopo (só os que dá para pesquisar: HMAC)."""
        return set(self.key_kinds.values())

    @property
    def compatible(self) -> bool:
        """O identificador vale para algum tipo de ``subject_key`` do escopo (ou não há nenhum declarado)."""
        return not self.declared or bool(self.matches & self.kinds)

    def parts(self, keys: Optional[str] = None, kinds: Optional[Set[Optional[str]]] = None) -> Tuple[str, str, str, str]:
        """Por que o identificador foi recusado, em quatro partes e sem o valor."""
        keys = keys or ", ".join(f"{name}.{text}" for name, text in sorted(self.declared.items()))
        kinds = self.kinds if kinds is None else kinds
        accepted = "; ".join(_HINTS.get(kind, f"{kind} no formato declarado em rules.identifier") for kind in sorted(kinds, key=lambda k: _label(k)))
        if self.retry:  # malformado: o problema é o identificador, não o escopo
            what = self.description
            fix = f"{self.retry}; o escopo aceita: {accepted}"
        else:
            what = f"{self.description}, mas nenhuma entidade do escopo tem subject_key de {_label(self.kind)}"
            declare = _DECLARE.get(self.kind, _DECLARE[None])
            fix = f"mande pelo stdin um identificador de um destes tipos: {accepted}; ou {declare}"
        return what, f"subject_key das entidades pesquisáveis: {keys}", fix, (
            "Nada foi pesquisado: um 'não encontrado' aqui seria falso."
        )

    def message(self) -> str:
        """Por que o identificador foi recusado, em quatro partes e sem o valor."""
        what, where, fix, not_done = self.parts()
        return f"{what[:1].upper()}{what[1:]}. Onde: {where}. Como corrigir: {fix}. {not_done}"


@dataclass
class SubjectHit:
    """Ocorrência do titular numa partição de uma entidade (só contagem)."""

    entity: str
    column: str
    path: str
    rows: int
    source: str = field(default="", repr=False)  # o caminho sem máscara e os tokens: só o privacy erase usa, nunca saem
    wanted: Dict[str, Set[str]] = field(default_factory=dict, repr=False)

    def to_dict(self) -> Dict[str, Any]:
        return {"entity": self.entity, "column": self.column, "path": self.path, "rows": self.rows}


@dataclass
class SubjectReport:
    """Resultado da busca: ocorrências, escopo pesquisado e o que não pôde ser pesquisado."""

    hits: List[SubjectHit] = field(default_factory=list)
    searched: Dict[str, int] = field(default_factory=dict)  # entidade → partições lidas
    incomplete: List[Tuple[str, str]] = field(default_factory=list)  # (entidade ou caminho, motivo)
    via: Dict[str, str] = field(default_factory=dict)  # entidade → como foi alcançada
    kind: Optional[str] = None  # "cpf", "email", o nome do rules.identifier ou None (texto livre)
    columns: Dict[str, List[str]] = field(default_factory=dict)  # entidade → colunas onde procurou
    skipped: Dict[str, str] = field(default_factory=dict)  # entidade → por que não foi pesquisada

    @property
    def found(self) -> bool:
        return bool(self.hits)

    @property
    def complete(self) -> bool:
        return not self.incomplete

    def entities(self) -> Dict[str, Dict[str, Any]]:
        out: Dict[str, Dict[str, Any]] = {}
        for hit in self.hits:
            entry = out.setdefault(hit.entity, {"column": hit.column, "rows": 0, "partitions": []})
            if hit.column not in entry["column"].split(", "):
                entry["column"] = ", ".join(sorted({*entry["column"].split(", "), *hit.column.split(", ")}))
            entry["rows"] += hit.rows
            entry["partitions"].append(hit.path)
        return out


def _instance(entity: Any) -> Any:
    """Instância de exemplo quando recebe a classe da entidade."""
    sample = getattr(entity, "sample", None)
    return sample() if isinstance(entity, type) and sample is not None else entity


def _column(entity: Any, name: str) -> Any:
    for column in entity.columns():
        if str(column) == name:
            return column
    return None


class SubjectSearch:
    """Busca um titular nas entidades da lib."""

    def __init__(
        self,
        entities: Sequence[Any],
        client_for: Callable[[Any], Any],
        mask_key: Any,
        lib: LibGovernance,
        start: Optional[date] = None,
        end: Optional[date] = None,
    ):
        self.entities = [_instance(e) for e in entities]
        self._names = entity_labels(self.entities)
        self.client_for = client_for
        self.mask_key = mask_key
        self.lib = lib
        self.start = start
        self.end = end

    def _key(self, entity: Any) -> str:
        """O nome da entidade no relatório."""
        return self._names[id(entity)]

    def _target(self, reference: Any) -> Optional[str]:
        """A entidade dona da coluna de um ``references``, também quando há duas de mesmo nome."""
        owner = getattr(reference, "owner", None)
        for entity in self.entities:
            if owner is not None and type(entity).Columns is owner:
                return self._key(entity)
        name = getattr(reference, "entity_name", None)
        return None if name is None else str(name)

    def _scan(
        self, entity: Any, wanted: Dict[str, Set[str]], report: SubjectReport, collect: Sequence[str] = (),
    ) -> Dict[str, Set[str]]:
        """Conta as linhas com algum valor de ``wanted`` e devolve as colunas ``collect`` delas."""
        collected: Dict[str, Set[str]] = {name: set() for name in collect}
        try:
            client = self.client_for(entity)
            with warnings.catch_warnings(record=True) as raised:
                warnings.simplefilter("always")
                partitions = list_partitions(entity, client, self.start, self.end)
        except Exception as exc:  # sem listar não dá para afirmar nada: busca incompleta
            report.incomplete.append((self._key(entity), f"não consegui listar as partições ({type(exc).__name__})"))
            return collected
        for warning in raised:
            warnings.warn_explicit(warning.message, warning.category, warning.filename, warning.lineno)
        if any(w.category.__name__ == "LooseRowsWarning" for w in raised):  # o titular pode estar na linha que a lib não lê
            report.incomplete.append((self._key(entity), "a tabela tem linha sem valor na coluna de partição, e a busca não chega a "
                                                         "ela: preencha a coluna ou apague a linha"))
        report.searched.setdefault(self._key(entity), 0)
        for partition in partitions:
            shown = shown_entity_path(entity, partition.path)  # arquivo de origem: o nome sai como token
            try:
                with warnings.catch_warnings(record=True) as raised:
                    warnings.simplefilter("always")
                    frame = to_pandas(entity._read(partition.path, client, self.mask_key))  # pela lib: sempre mascarada
            except Exception as exc:  # partição ilegível: busca incompleta, nunca "não encontrado"
                report.incomplete.append((shown, f"não consegui ler ({type(exc).__name__})"))
                continue
            for warning in raised:
                if warning.category.__name__ != "MaskKeyRotation":
                    warnings.warn_explicit(warning.message, warning.category, warning.filename, warning.lineno)
            if any(w.category.__name__ == "MaskKeyRotation" for w in raised):  # o token antigo nunca casa com o de agora
                report.incomplete.append((shown, "tokens de outra chave de máscara: o titular pode estar aqui e não casar; "
                                                 "regrave a partição com a chave atual (backfill)"))
            report.searched[self._key(entity)] += 1
            absent = [column for column in wanted if column not in frame.columns]
            if absent:
                report.incomplete.append((shown, f"coluna '{', '.join(absent)}' ausente no arquivo"))
                continue
            found = {column: frame[column].astype(str).isin(values) for column, values in wanted.items()}
            mask = None
            for flags in found.values():
                mask = flags if mask is None else (mask | flags)
            if mask is None or not bool(mask.any()):
                continue
            matches = frame[mask]
            matched = ", ".join(column for column, flags in found.items() if bool(flags.any()))
            report.hits.append(SubjectHit(self._key(entity), matched, shown, int(len(matches)), partition.path, dict(wanted)))
            for name in collect:
                if name in matches.columns:
                    collected[name].update(str(v) for v in matches[name].dropna())
        return collected

    def _referenced(self) -> Dict[str, Set[str]]:
        """Entidade → colunas dela que outras entidades apontam em ``references``."""
        referenced: Dict[str, Set[str]] = {}
        for entity in self.entities:
            for column in entity.columns():
                ref_entity = self._target(column.references)
                if column.references is not None and ref_entity:
                    referenced.setdefault(ref_entity, set()).add(str(column.references))
        return referenced

    def _same_kind(self, entity: Any, kinds: Set[Optional[str]], skip: str = "") -> List[str]:
        """Colunas pessoais HMAC da entidade que guardam identificador destes tipos (texto livre não conta)."""
        known = kinds - {None}
        return [
            name for name, info in self.lib.masks.personal_columns(entity).items()
            if name != skip and info.effective_mask is self.lib.types.Mask.HMAC and identifier_kind(_column(entity, name)) in known
        ]

    def plan(self, identifier: str) -> SubjectPlan:
        """O que a busca vai ler para este identificador, só pelo código."""
        if not isinstance(identifier, str) or not identifier.strip():
            raise ValueError("Identificador do titular vazio.")
        kind = identifier_type(identifier)
        description, retry = read_identifier(identifier)
        key_kinds = {
            identifier_kind(_column(e, str(e.subject_key))) for e in self.entities
            if e.subject_key is not None and str(e.subject_key) in self.lib.masks.personal_columns(e)
        }
        declared = declared_kinds(self.entities, identifier)
        matches: Set[Optional[str]] = {kind, *declared}
        if declared or (kind == CPF and CPF not in key_kinds):
            retry = None  # 11 dígitos de outro país também passam na conta do CPF
            if None in key_kinds and kind != EMAIL:
                matches.add(None)
        if declared and kind is None:
            kind = sorted(declared)[0]
            description = f"{_SUBJECT} tem o formato de {kind}"
        plan = SubjectPlan(kind=kind, matches=matches, description=description, retry=retry)
        for entity in self.entities:
            personal = self.lib.masks.personal_columns(entity)
            key_column = None if entity.subject_key is None else str(entity.subject_key)
            if key_column is None:
                if personal:
                    plan.incomplete.append((self._key(entity), "tem dado pessoal e não declara subject_key"))
                elif not getattr(entity.file_handler, "tabular", False):
                    plan.skipped[self._key(entity)] = (
                        f"arquivo .{entity.file_handler.extension} sem coluna pessoal declarada: o conteúdo não é lido"
                    )
                continue
            info = personal.get(key_column)
            if info is None:
                plan.pending.append(entity)  # chave não pessoal: alcançada pelos references
                continue
            if info.effective_mask is not self.lib.types.Mask.HMAC:
                plan.incomplete.append((self._key(entity), f"subject_key com máscara {info.effective_mask.value}: não dá para achar"))
                continue
            key_kind = identifier_kind(_column(entity, key_column))
            plan.declared[self._key(entity)] = f"{key_column} ({_label(key_kind)})"
            plan.key_kinds[self._key(entity)] = key_kind
            columns = ([key_column] if key_kind in matches else []) + self._same_kind(entity, matches, skip=key_column)
            if columns:
                plan.columns[self._key(entity)] = columns
                plan.via[self._key(entity)] = f"token de {', '.join(columns)}"
            else:
                plan.skipped[self._key(entity)] = (
                    f"subject_key {key_column} é {_label(key_kind)}; o identificador é {_label(kind)}"
                )
        return plan

    def find(self, identifier: str, plan: Optional[SubjectPlan] = None) -> SubjectReport:
        """Procura o titular."""
        plan = plan or self.plan(identifier)
        if not plan.compatible:
            raise InvalidIdentifier(plan.message())
        report = SubjectReport(kind=plan.kind, skipped=dict(plan.skipped), incomplete=list(plan.incomplete))
        key = self.lib.masks.require_key(self.mask_key, "Busca de titular sem chave de máscara",
                                        "SubjectSearch(..., mask_key=...)")
        referenced = self._referenced()
        values: Dict[Tuple[str, str], Set[str]] = {}  # (entidade, coluna referenciada) → valores nas linhas do titular

        def tokens(entity: Any, columns: Sequence[str]) -> Dict[str, Set[str]]:
            personal = self.lib.masks.personal_columns(entity)
            return {column: {self.lib.masks.hmac_token(identifier, key, personal[column].category)} for column in columns}

        def record(entity: Any, found: Dict[str, Set[str]]) -> None:
            for name, items in found.items():
                values[(self._key(entity), name)] = items

        for entity in self.entities:
            columns = plan.columns.get(self._key(entity))
            if not columns:
                continue
            report.via[self._key(entity)] = plan.via[self._key(entity)]
            report.columns[self._key(entity)] = list(columns)
            record(entity, self._scan(entity, tokens(entity, columns), report, sorted(referenced.get(self._key(entity), set()))))
        pending = list(plan.pending)
        progressed = True
        while pending and progressed:
            progressed = False
            for entity in list(pending):
                key_column = str(entity.subject_key)
                ref = getattr(_column(entity, key_column), "references", None)
                ref_entity = self._target(ref)
                if ref is None or not ref_entity:
                    report.incomplete.append((self._key(entity), f"subject_key '{key_column}' não é pessoal nem tem references"))
                    pending.remove(entity)
                    progressed = True
                    continue
                own = self._same_kind(entity, plan.matches)  # o mesmo tipo do identificador numa coluna dela
                source = values.get((ref_entity, str(ref)))
                if source is None and ref_entity in report.skipped:
                    pending.remove(entity)
                    progressed = True
                    if not own:
                        report.skipped[self._key(entity)] = f"alcançada por {ref_entity}, que não foi pesquisada (tipo diferente)"
                        continue
                    source = set()
                elif source is None:
                    continue  # a entidade referenciada ainda não foi pesquisada
                else:
                    pending.remove(entity)
                    progressed = True
                wanted = tokens(entity, own)
                if source:
                    wanted[key_column] = source
                ways = ([f"{key_column} → {ref_entity}.{ref}"] if ref_entity not in report.skipped else [])
                ways += [f"token de {', '.join(own)}"] if own else []
                report.via[self._key(entity)] = "; ".join(ways)
                report.columns[self._key(entity)] = [*([key_column] if source is not None and ref_entity not in report.skipped else []), *own]
                collect = sorted(referenced.get(self._key(entity), set()))
                if wanted:
                    record(entity, self._scan(entity, wanted, report, collect))
                else:  # o titular não está na entidade referenciada: nada a procurar aqui
                    report.searched.setdefault(self._key(entity), 0)
                    record(entity, {name: set() for name in collect})
        for entity in pending:
            report.incomplete.append((self._key(entity), "a entidade referenciada pelo subject_key não está no escopo"))
        return report


def find_subject(identifier: str, entities: Sequence[Any], client_for: Callable[[Any], Any], mask_key: Any,
                 lib: LibGovernance, start: Optional[date] = None, end: Optional[date] = None) -> SubjectReport:
    """Atalho: ``SubjectSearch(entities, client_for, mask_key, lib, start, end).find(identifier)``."""
    return SubjectSearch(entities, client_for, mask_key, lib, start, end).find(identifier)


__all__ = [
    "InvalidIdentifier", "SubjectHit", "SubjectPlan", "SubjectReport", "SubjectSearch", "declared_kinds", "describe_identifier",
    "find_subject", "identifier_kind", "identifier_type", "read_identifier",
]
