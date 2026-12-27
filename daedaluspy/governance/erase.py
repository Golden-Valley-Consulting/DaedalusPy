"""
Eliminação a pedido do titular (LGPD, art. 18, VI; GDPR, Art. 17): o ``daedaluspy privacy erase``.

Funciona em dois tempos, como a retenção: ``plan()`` acha o titular com a mesma busca do ``privacy subject`` e mostra
o que seria feito; ``apply()`` executa e procura de novo. O que garante o resultado:

- As linhas são decididas pela mesma leitura da busca. Se a contagem não bate com ela, a partição não é tocada.
- A entidade alcançada por ``references`` é tratada antes da que ela aponta: se parar no meio, rodar de novo ainda acha.
- Se a derivada não pode ser tratada, a apontada também fica: sem ela, o titular não seria mais achado na derivada.
- Tabela que a lib não criou é só leitura aqui: sai como impossível, para eliminar no sistema dono dela.
- ``legal_hold`` e ``keep`` mantêm a entidade, com o motivo no registro.
- Tabela com histórico (Delta, Iceberg) perde as versões antigas, que ainda teriam o titular.
- No fim, a busca roda de novo. Sobrou alguma coisa: falha.

O relatório tem entidade, partição, ação e contagem. Nunca o identificador, o token ou um valor.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import polars as pl

from daedaluspy.governance.lake import control_path, is_table, stores_files
from daedaluspy.governance.project import LibGovernance
from daedaluspy.governance.retention import (
    ALREADY,
    ALREADY_DONE,
    ANONYMIZE_ROWS,
    DELETE_ROWS,
    DONE,
    FAILED,
    HOLD,
    IMPOSSIBLE,
    PENDING,
    _header,
    _load,
    _store,
    anonymize_frame,
    anonymized_rows,
    delete_path,
)
from daedaluspy.governance.subject import SubjectHit, SubjectReport, SubjectSearch, _column
from daedaluspy.lib_template.data.base.tables import LIB_TABLE_COLUMNS
from daedaluspy.lib_template.tools.frames import to_pandas

DELETE, ANONYMIZE = "delete", "anonymize"


@dataclass
class EraseItem:
    """Uma partição em que o titular aparece e o que fazer com as linhas dele."""

    entity: str
    path: str  # como sai no relatório
    action: str
    rows: int
    reason: str = ""
    status: str = PENDING
    source: str = field(default="", repr=False)  # o caminho de verdade
    hit: Optional[SubjectHit] = field(default=None, repr=False)

    @property
    def changes(self) -> bool:
        return self.action in (DELETE_ROWS, ANONYMIZE_ROWS)

    def to_dict(self) -> Dict[str, Any]:
        return {"entity": self.entity, "path": self.path, "action": self.action, "rows": self.rows,
                "reason": self.reason or None, "status": self.status}


@dataclass
class EraseReport:
    """O plano e, depois do ``apply``, o resultado."""

    items: List[EraseItem] = field(default_factory=list)
    bases: Dict[str, List[str]] = field(default_factory=dict)  # entidade → bases legais das finalidades dela
    incomplete: List[Tuple[str, str]] = field(default_factory=list)
    skipped: Dict[str, str] = field(default_factory=dict)
    searched: Dict[str, int] = field(default_factory=dict)
    applied: bool = False
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        """Tudo o que se pode eliminar foi tratado e a busca leu tudo."""
        return self.error is None and not self.incomplete and not any(i.action == IMPOSSIBLE for i in self.items)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "applied": self.applied, "ok": self.ok, "error": self.error, "items": [i.to_dict() for i in self.items],
            "legal_bases": dict(sorted(self.bases.items())), "partitions_read": dict(sorted(self.searched.items())),
            "skipped": dict(sorted(self.skipped.items())),
            "incomplete": [{"where": where, "reason": reason} for where, reason in self.incomplete],
        }


def legal_bases(entity: Any) -> List[str]:
    """As bases legais declaradas nas finalidades das colunas pessoais da entidade."""
    found: Set[str] = set()
    for column in entity.columns():
        for purpose in getattr(getattr(column, "personal", None), "purposes", ()) or ():
            found.update(f"{basis.law.code()}: {basis.description}" for basis in purpose.legal_bases)
    return sorted(found)


class SubjectErasure:
    """
    Elimina um titular das entidades de uma lib. ``then`` troca a ação de todas (``delete`` ou ``anonymize``); sem
    ele vale o ``Retention.then`` da entidade, e apagar quando ela não tem retenção. ``keep``: entidade → motivo.
    """

    def __init__(self, entities: Sequence[Any], client_for: Callable[[Any], Any], mask_key: Any, lib: LibGovernance, *,
                 then: Optional[str] = None, keep: Optional[Mapping[str, str]] = None):
        self.search = SubjectSearch(entities, client_for, mask_key, lib)
        self.client_for, self.mask_key, self.lib = client_for, mask_key, lib
        self.then, self.keep = then, dict(keep or {})
        self._entities = {self.search._key(e): e for e in self.search.entities}

    def plan(self, identifier: str) -> EraseReport:
        """O que seria feito. Só lê."""
        found = self.search.find(identifier)
        report = EraseReport(incomplete=list(found.incomplete), skipped=dict(found.skipped), searched=dict(found.searched))
        # a busca vai da entidade apontada para a que aponta; aqui a ordem é a contrária
        for hit in self._derived_first(found):
            entity = self._entities[hit.entity]
            report.bases.setdefault(hit.entity, legal_bases(entity))
            report.items.append(self._item(entity, hit))
        self._keep_the_trail(report)
        return report

    def _keep_the_trail(self, report: EraseReport) -> None:
        """Não mexe na entidade apontada enquanto a derivada dela tem partição que não deu para ler ou tratar."""
        waiting = {i.entity for i in report.items if i.action == IMPOSSIBLE}
        for where, _ in report.incomplete:
            waiting |= {name for name, e in self._entities.items() if where == name or where.startswith(f"{e.partition_prefix()}/")}
        pending = list(waiting)
        while pending:
            name = pending.pop()
            entity = self._entities[name]
            key = _column(entity, str(entity.subject_key)) if entity.subject_key is not None else None
            target = self.search._target(getattr(key, "references", None))
            for item in report.items:
                if item.entity == target and item.changes:
                    item.action = IMPOSSIBLE
                    item.reason = f"espera {name}: sem estas linhas, o titular não seria mais achado lá"
                    if target not in waiting:
                        waiting.add(str(target))
                        pending.append(str(target))

    @staticmethod
    def _derived_first(found: SubjectReport) -> List[SubjectHit]:
        order = {name: position for position, name in enumerate(dict.fromkeys(h.entity for h in found.hits))}
        return sorted(found.hits, key=lambda h: -order[h.entity])

    def _action(self, entity: Any) -> str:
        if self.then is not None:
            return self.then
        retention = entity.retention
        return ANONYMIZE if retention is not None and retention.then is self.lib.types.Erasure.ANONYMIZE else DELETE

    def _item(self, entity: Any, hit: SubjectHit) -> EraseItem:
        item = EraseItem(hit.entity, hit.path, HOLD, hit.rows, source=hit.source, hit=hit)
        hold = getattr(entity.retention, "legal_hold", None)
        if hold is not None:
            item.reason = f"legal_hold: {hold.describe() if hasattr(hold, 'describe') else hold}"
            return item
        kept = self.keep.get(entity.name, self.keep.get(hit.entity))
        if kept is not None:
            item.reason = f"mantido a pedido: {kept}"
            return item
        try:
            if is_table(entity) and not self._writable(entity):
                item.action, item.reason = IMPOSSIBLE, "a tabela é de outro sistema, e a lib só a lê: elimine no sistema dono dela"
                return item
            frame, _, rows = self._rows(entity, hit)
        except Exception as exc:
            item.action, item.reason = IMPOSSIBLE, f"não consegui separar as linhas do titular ({type(exc).__name__})"
            return item
        if int(rows.sum()) != hit.rows:
            item.action, item.reason = IMPOSSIBLE, "a contagem não bate com a da busca: a partição mudou ou tem linha em branco"
            return item
        if self._action(entity) == DELETE:
            item.action = DELETE_ROWS
            return item
        pending = int((rows & ~anonymized_rows(frame, entity, self.lib)).sum())
        item.action, item.rows = (ANONYMIZE_ROWS, pending) if pending else (ALREADY, hit.rows)
        return item

    def _writable(self, entity: Any) -> bool:
        """A lib só regrava a tabela que tem as colunas dela, e nenhuma coluna fora do contrato."""
        handler, table = entity._table(self.client_for(entity))
        columns = set(handler.columns(table) or {})
        return "_written_at" in columns and columns <= {*table.contract, *LIB_TABLE_COLUMNS}

    def _rows(self, entity: Any, hit: SubjectHit) -> Tuple[Any, bytes, Any]:
        """``(partição sem máscara, bytes do arquivo, linhas do titular)``, com as linhas da leitura que a busca fez."""
        import pandas as pd

        client = self.client_for(entity)
        if is_table(entity):  # duas consultas podem vir em ordem diferente: lê uma vez e mascara a mesma cópia
            data = entity._load(hit.source, client)
            typed = entity._coerce(data, hit.source) if isinstance(data, pl.DataFrame) and entity.is_typed() else data
            frame, raw = to_pandas(data), b""
            masked = to_pandas(entity.mask(typed, self.mask_key))
        else:
            frame, raw = _load(entity, client, hit.source)
            masked = to_pandas(entity._read(hit.source, client, self.mask_key))
        if len(frame) != len(masked):
            raise ValueError("as duas leituras têm tamanhos diferentes")
        rows = pd.Series(False, index=frame.index)
        for column, values in hit.wanted.items():
            rows |= masked[column].astype(str).isin(values).to_numpy()
        return frame, raw, rows

    def apply(self, identifier: str, request: str, report: Optional[EraseReport] = None) -> EraseReport:
        """Executa o plano, limpa o histórico das tabelas, procura de novo e grava o registro."""
        report = report or self.plan(identifier)
        report.applied = True
        touched: Dict[str, List[EraseItem]] = {}
        for item in report.items:
            if item.action == ALREADY:
                item.status = ALREADY_DONE
            elif item.action == IMPOSSIBLE:
                item.status = FAILED
            if not item.changes:
                continue
            try:
                self._apply(self._entities[item.entity], item)
            except Exception as exc:  # para aqui: o relatório diz o que foi e o que não foi feito
                item.status = FAILED
                report.error = f"{item.entity} {item.path}: {type(exc).__name__}"
                return report
            item.status = DONE
            touched.setdefault(item.entity, []).append(item)
        for name in touched:
            entity = self._entities[name]
            if is_table(entity):
                try:
                    entity._purge_table(self.client_for(entity))
                except Exception as exc:
                    report.error = (f"{name}: as linhas saíram, mas o histórico da tabela não foi limpo "
                                    f"({type(exc).__name__}) e ainda tem o titular")
                    return report
        left = [i for i in self.plan(identifier).items if i.changes]
        if left:
            report.error = f"depois de gravar, o titular ainda aparece em {', '.join(sorted({i.entity for i in left}))}"
            return report
        try:
            for name, items in touched.items():
                self._record(self._entities[name], request, items)
        except Exception as exc:
            report.error = f"a eliminação foi feita, mas o registro não foi gravado no lake ({type(exc).__name__})"
        return report

    def _apply(self, entity: Any, item: EraseItem) -> None:
        assert item.hit is not None  # noqa: S101 - todo item com ação nasce de um hit
        client = self.client_for(entity)
        frame, raw, rows = self._rows(entity, item.hit)
        if int(rows.sum()) != item.hit.rows:
            raise RuntimeError("a partição mudou depois do plano")
        if item.action == ANONYMIZE_ROWS:
            changed = anonymize_frame(frame, entity, self.lib, rows=rows)
        else:
            changed = frame[~rows].reset_index(drop=True)
            changed.attrs = dict(frame.attrs)
            if changed.empty:
                delete_path(entity, client, item.source)
                return
        _store(entity, client, item.source, changed, _header(entity, raw, frame, self.lib))

    def _record(self, entity: Any, request: str, items: Sequence[EraseItem]) -> None:
        """O registro no lake, ao lado do da retenção: protocolo, datas e contagens."""
        if not stores_files(entity):  # banco e catálogo não guardam arquivo de controle: vale o registro do comando
            return
        now = datetime.now(timezone.utc)
        record = {
            "request": request, "entity": entity.name, "module": type(entity).__module__,
            "actions": sorted({i.action for i in items}), "partitions_changed": len(items),
            "rows": sum(i.rows for i in items), "applied_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        path = control_path("erase", f"{request}/{now:%Y%m%dT%H%M%SZ}_{type(entity).__module__}.{entity.name}")
        entity.storage_provider.save_data_buffer(json.dumps(record, sort_keys=True).encode("utf-8"), path,
                                                 self.client_for(entity))


__all__ = ["ANONYMIZE", "DELETE", "EraseItem", "EraseReport", "SubjectErasure", "legal_bases"]
