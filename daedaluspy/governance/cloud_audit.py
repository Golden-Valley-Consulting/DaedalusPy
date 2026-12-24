"""
Auditoria da nuvem contra o código (``daedaluspy audit cloud``): somente leitura.

Faz tudo que o ``audit lake`` faz (LAKE-01 a LAKE-15) e o que só dá para saber olhando a nuvem inteira:

| Código | Severidade | O que é |
|---|---|---|
| CLOUD-01 | erro | container, banco ou catálogo que não deu para abrir ou listar: as entidades dele saem "não verificado" |
| CLOUD-02 | aviso | arquivo fora de ``raw/``, ``clear/`` e ``model/``: nenhuma entidade governa |
| CLOUD-03 | aviso | tabela no schema das entidades que nenhuma entidade declara |
| CLOUD-04 | erro | coluna pessoal do clear ou do model com valor fora da forma da máscara (só a contagem sai) |
| CLOUD-05 | aviso | descrição ou marca de dado pessoal do catálogo diferente do código |
| CLOUD-06 | aviso | lib de antes desta versão: tabela sem entidade e catálogo não conferidos |

Cada entidade sai com um veredito: **conforme** (nenhum erro), **não conforme** (algum erro) ou **não verificado**
(não deu para ler, ou a auditoria parou antes). O que não foi lido nunca conta como conforme.

O CLOUD-04 lê os valores das colunas pessoais, e só delas, em blocos na memória de quem roda; nenhum valor é gravado nem
mostrado. ``values=False`` (``--metadata-only``) fica só no metadado.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, Iterator, List, Optional, Set, Tuple

import polars as pl

from daedaluspy.governance.audit import (
    ERROR,
    TIERS,
    WARN,
    AuditReport,
    LakeAudit,
    LakeFinding,
    TokenVerifier,
    _hidden,
    _is_control,
    open_metadata,
    shaped_like,
)
from daedaluspy.lib_template.governance.masks import (
    PARQUET_KEY_ID_METADATA_KEY,
    PARQUET_TOKEN_FORMAT_METADATA_KEY,
    REDACTED,
    parquet_marks,
    shown_column_names,
    shown_entity_path,
)
from daedaluspy.lib_template.governance.types import Mask
from daedaluspy.lib_template.tools.logger.redact import scrub_text

OK, BROKEN, UNKNOWN = "conforme", "não conforme", "não verificado"
_UNREAD = ("CLOUD-01", "LAKE-14")
_OF_THE_LIB = ("_control", "logs", "_sql", "_iceberg")  # o que a própria lib grava fora das camadas
_BATCH_ROWS = 64 * 1024
_TOKENS_CHECKED = 1000  # tokens por bloco conferidos com a chave; a forma é conferida em todos
_NAMES_SHOWN = 20


@dataclass(frozen=True)
class Verdict:
    """O resultado de uma entidade."""

    lib: str
    entity: str
    tier: str
    status: str
    errors: int = 0
    warnings: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {"lib": self.lib, "entity": self.entity, "tier": self.tier, "status": self.status, "errors": self.errors,
                "warnings": self.warnings}


@dataclass
class CloudReport(AuditReport):
    """O relatório do lake e, por entidade, o veredito; ``storages`` guarda o de cada container ou banco."""

    verdicts: List[Verdict] = field(default_factory=list)
    storages: Dict[Tuple[str, str], "CloudReport"] = field(default_factory=dict)
    values_checked: bool = True
    values_read: int = 0

    def count(self, status: str) -> int:
        return sum(1 for verdict in self.verdicts if verdict.status == status)

    def to_dict(self) -> Dict[str, Any]:
        data = super().to_dict()
        data["summary"].update(conforming=self.count(OK), non_conforming=self.count(BROKEN), unverified=self.count(UNKNOWN),
                               values_checked=self.values_checked, values_read=self.values_read)
        return {**data, "entities": [verdict.to_dict() for verdict in self.verdicts]}


def open_values(series: pl.Series, mask: Mask, legacy: bool = False) -> int:
    """Quantos valores não têm a forma da máscara (nulo não conta)."""
    values = series.drop_nulls()
    if values.dtype == pl.Categorical or values.dtype == pl.Enum:
        values = values.cast(pl.String)
    if values.dtype != pl.String:
        return len(values)  # número, data ou lista: nunca é máscara
    distinct = values.filter(values != REDACTED).value_counts(name="n")
    return sum(n for value, n in distinct.iter_rows() if not shaped_like(value, mask, legacy))


def unknown_tokens(series: pl.Series, verifier: TokenVerifier) -> int:
    """Dos primeiros tokens distintos, quantos não foram feitos com a chave atual."""
    texts = series.drop_nulls()
    if texts.dtype != pl.String:
        return 0
    tokens = texts.filter(texts.str.starts_with("h1:")).unique().head(_TOKENS_CHECKED)
    return sum(1 for token in tokens if not verifier.valid(token))


class CloudAudit(LakeAudit):
    """
    Audita a nuvem inteira do projeto. Um container que falha não para os outros: vira CLOUD-01.

    Recebe o mesmo que o ``LakeAudit``; ``values`` diz se os valores das colunas pessoais são conferidos.
    """

    def __init__(self, *args: Any, values: bool = True, **settings: Any):
        super().__init__(*args, **settings)
        self.values = values
        self._read = 0

    def run(self) -> CloudReport:
        whole = self._new_report()
        for storage, members in sorted(self.groups().items()):
            report = self._new_report()
            report.files_read = whole.files_read  # o --max-files vale para a auditoria inteira
            read_before = self._read
            try:
                self._group(report, storage, members, self.client_for(members[0][1]))
                self._outsiders(report, storage, members)
            except Exception as exc:  # sem login, sem permissão, container que não existe: o resto continua
                report.findings.append(self._unreachable(storage, members, exc))
            report.values_read = self._read - read_before
            whole.storages[storage] = report
            whole.findings.extend(report.findings)
            whole.scanned.update(report.scanned)
            whole.partial = whole.partial or report.partial
            whole.files_read, report.files_read = report.files_read, report.files_read - whole.files_read
        if whole.partial:
            whole.findings.append(LakeFinding(
                "LAKE-09", WARN, f"auditoria PARCIAL: parei em {self.max_files} arquivo(s) lidos (--max-files)",
                fix="aumente --max-files ou limite com --prefix"))
        whole.values_read = self._read
        for lib, entity in self.entities:
            report = whole.storages[self._storage(entity)]
            verdict = self._verdict(report, lib, entity)
            report.verdicts.append(verdict)
            whole.verdicts.append(verdict)
        return whole

    def _new_report(self) -> CloudReport:
        return CloudReport(token_verifier=super()._new_report().token_verifier, values_checked=self.values)

    def _verdict(self, storage: CloudReport, lib: str, entity: Any) -> Verdict:
        # com o mesmo nome em duas camadas o achado vale para as duas, menos quando o caminho diz de qual é
        root = entity.partition_prefix()
        mine = [f for f in storage.findings if f.lib == lib and f.entity == entity.name
                and (not f.path or not self._twin(lib, entity) or f.path.startswith(root))]
        blocked = [f for f in storage.findings if f.code == "CLOUD-01"]
        errors = [f for f in mine if f.severity == ERROR]
        unread = blocked or storage.partial or not self.in_prefix(entity) or any(f.code in _UNREAD for f in mine)
        status = BROKEN if any(f.code not in _UNREAD for f in errors) else UNKNOWN if unread else OK
        return Verdict(lib, entity.name, entity.tier, status, len(errors), len(mine) - len(errors))

    def _twin(self, lib: str, entity: Any) -> bool:
        return sum(1 for other_lib, other in self.entities if other_lib == lib and other.name == entity.name) > 1

    @staticmethod
    def _unreachable(storage: Tuple[str, str], members: List[Tuple[str, Any]], exc: Exception) -> LakeFinding:
        provider, container = storage
        names = ", ".join(sorted({entity.name for _, entity in members}))
        reason = scrub_text(str(exc).split("\n", 1)[0])[:300]
        return LakeFinding(
            "CLOUD-01", ERROR, f"{provider} {container or '(padrão)'}: não deu para abrir ou listar ({type(exc).__name__}: "
            f"{reason}); não verificado: {names}", lib=members[0][0],
            fix="daedaluspy doctor --connection mostra o que falta; a identidade precisa só de leitura e listagem")

    # --- o container inteiro ------------------------------------------------------------
    def _list(self, entity: Any, client: Any) -> List[str]:
        from daedaluspy.governance.lake import stores_files

        if self.prefix or not stores_files(entity):
            return super()._list(entity, client)
        return sorted(entity.storage_provider.list_paths("", client))

    def _orphans(self, report: AuditReport, lib: Optional[str], paths: List[str], owned: Dict[str, Tuple[str, Any]],
                 known: List[Any]) -> None:
        super()._orphans(report, lib, paths, owned, known)
        outside: Dict[str, List[str]] = {}
        for path in paths:
            top = path.split("/", 1)[0] if "/" in path else ""
            if top not in (*TIERS, *_OF_THE_LIB) and path not in owned and not _is_control(path) and not any(
                    p.match(path) for p in known):
                outside.setdefault(top, []).append(path)
        for top, found in sorted(outside.items()):
            where = f"na pasta {shown_column_names([top])[0]}/" if top else "na raiz do container"
            report.findings.append(LakeFinding(
                "CLOUD-02", WARN, f"{len(found)} arquivo(s) {where}, fora de raw/, clear/ e model/: nenhuma entidade governa",
                path=_hidden(found[0]) if not top or shown_column_names([top]) == [top] else None, lib=lib,
                fix="declare uma entidade para o dado, mova-o para o container de quem o usa ou apague-o (confira com o dono)"))

    # --- tabelas sem entidade -----------------------------------------------------------
    def _outsiders(self, report: AuditReport, storage: Tuple[str, str], members: List[Tuple[str, Any]]) -> None:
        """CLOUD-03: uma pergunta por schema em que alguma entidade mora."""
        from daedaluspy.governance.lake import is_table

        declared = {entity.partition_prefix().lower() for _, entity in self.declared
                    if is_table(entity) and self._storage(entity) == storage}
        seen: Set[str] = set()
        for lib, entity in members:
            if not is_table(entity) or not self.in_prefix(entity):
                continue
            home = entity.partition_prefix().rpartition(".")[0].lower()
            if not home or home in seen:  # a tabela do lake é uma pasta: a listagem já mostra a que ninguém declara
                continue
            seen.add(home)
            handler, table = entity._table(self.client_for(entity))
            if not hasattr(handler, "neighbors"):
                report.findings.append(LakeFinding(
                    "CLOUD-06", WARN, "a base da lib é de antes desta auditoria: tabela sem entidade e catálogo não conferidos",
                    lib=lib, fix="daedaluspy upgrade"))
                continue
            extra = sorted(n for n in handler.neighbors(table) or () if f"{home}.{n.lower()}" not in declared)
            if extra:
                names = ", ".join(shown_column_names(extra[:_NAMES_SHOWN])) + (" ..." if len(extra) > _NAMES_SHOWN else "")
                report.findings.append(LakeFinding(
                    "CLOUD-03", WARN, f"{len(extra)} tabela(s) no schema {home} que nenhuma entidade declara: {names}", lib=lib,
                    fix="declare a entidade (daedaluspy create-data), use um schema só da lib ou apague a tabela (confira com o dono)"))

    # --- valores e catálogo --------------------------------------------------------------
    def _file(self, report: AuditReport, lib: str, entity: Any, client: Any, path: str, key_ids: Dict[str, List[str]]) -> None:
        super()._file(report, lib, entity, client, path, key_ids)
        masks = self._masks(entity)
        if not self.values or not masks or entity.file_handler.extension != "parquet":
            return
        import pyarrow.parquet as pq

        with pq.ParquetFile(open_metadata(entity, client, path)) as parquet:
            marks = parquet_marks(parquet.schema_arrow.metadata)
            columns = [name for name in parquet.schema_arrow.names if name in masks]
            if not columns:
                return
            verifier = self.verifiers.get(lib)
            key = marks.get(PARQUET_KEY_ID_METADATA_KEY, b"").decode("ascii", "replace")
            frames = (pl.DataFrame(pl.from_arrow(batch)) for batch in parquet.iter_batches(_BATCH_ROWS, columns=columns))
            self._count(report, lib, entity, path, frames, masks, legacy=PARQUET_TOKEN_FORMAT_METADATA_KEY not in marks,
                        verifier=verifier if verifier is not None and verifier.key_id == key else None)

    def _table_values(self, report: AuditReport, lib: str, entity: Any, handler: Any, table: Any) -> None:
        if not self.values:
            super()._table_values(report, lib, entity, handler, table)
            return
        masks = self._masks(entity)
        only_personal = replace(table, contract=tuple(name for name in table.contract if name in masks))

        def frames() -> Iterator[pl.DataFrame]:
            for part in handler.parts(table):
                if part.rows:
                    yield handler.load(only_personal, part.value)

        self._count(report, lib, entity, table.name, frames(), masks, legacy=False, verifier=self.verifiers.get(lib))

    def _count(self, report: AuditReport, lib: str, entity: Any, path: str, frames: Any, masks: Dict[str, Mask], *,
               legacy: bool, verifier: Optional[TokenVerifier]) -> None:
        """CLOUD-04 e LAKE-06: soma por coluna, sem guardar valor."""
        opened: Dict[str, int] = {}
        foreign: Dict[str, int] = {}
        rows = 0
        for frame in frames:
            rows += len(frame)
            for column in (c for c in frame.columns if c in masks):
                opened[column] = opened.get(column, 0) + open_values(frame[column], masks[column], legacy)
                if verifier is not None and masks[column] is Mask.HMAC:
                    foreign[column] = foreign.get(column, 0) + unknown_tokens(frame[column], verifier)
        self._read += rows
        for column, count in sorted(opened.items()):
            if count:
                report.findings.append(LakeFinding(
                    "CLOUD-04", ERROR, f"{count} de {rows} valor(es) sem a forma da máscara {masks[column].value}: dado pessoal "
                    "aberto, ou mascarado de outro jeito; o valor não é mostrado", path=shown_entity_path(entity, path), lib=lib,
                    entity=entity.name, column=column,
                    fix=f"feche o acesso, regrave pelo pipeline (daedaluspy backfill {entity.name} --dates <data>) e descubra "
                        "quem gravou por fora"))
        for column, count in sorted(foreign.items()):
            if count:
                report.findings.append(LakeFinding(
                    "LAKE-06", WARN, f"{count} token(s) não foram feitos com a chave atual (outra chave, ou forjados): join e "
                    "privacy subject não os acham", path=shown_entity_path(entity, path), lib=lib, entity=entity.name, column=column,
                    fix="reprocesse as partições antigas com a chave atual (backfill)"))

    @staticmethod
    def _masks(entity: Any) -> Dict[str, Mask]:
        """Coluna pessoal → a máscara do contrato; vazio no raw, que guarda o dado como veio da origem."""
        if entity.tier not in ("clear", "model"):
            return {}
        return {str(c): Mask(getattr(c.personal.effective_mask, "value", c.personal.effective_mask))
                for c in entity.columns() if getattr(c, "personal", None) is not None}

    def _table(self, report: AuditReport, lib: str, entity: Any, client: Any) -> None:
        super()._table(report, lib, entity, client)
        handler, table = entity._table(client)
        read: Optional[Callable[[Any], Any]] = getattr(handler, "catalog", None)
        found = None if read is None else read(table)
        if found is None:
            return
        about, notes = found
        saved = getattr(handler, "_saved", str)  # como a plataforma guarda o texto
        different = sorted(c for c, note in table.notes.items() if saved(notes.get(c, "")) != saved(note))
        unmarked = [c for c in different if c in table.personal]
        if table.about and saved(about) != saved(table.about):
            different.insert(0, "a descrição da tabela")
        if different:
            marks = f"; sem a marca de dado pessoal certa: {', '.join(unmarked)}" if unmarked else ""
            report.findings.append(LakeFinding(
                "CLOUD-05", WARN, f"o catálogo não diz o que o código diz em {', '.join(different)}{marks}", path=table.name,
                lib=lib, entity=entity.name, fix="a próxima gravação pelo pipeline publica a descrição (a identidade precisa "
                                                  "poder comentar a tabela)"))


__all__ = ["CloudAudit", "CloudReport", "Verdict", "open_values", "unknown_tokens"]
