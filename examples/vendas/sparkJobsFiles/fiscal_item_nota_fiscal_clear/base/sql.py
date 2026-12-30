# daedaluspy-template: base/sql.py v2.4.0 sha256:7cb0af34325d7425
"""Motor SQL: o step roda dentro do banco, e o dado não passa por esta máquina."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Sequence

import polars as pl

from corp_data.data.base import (
    BaseEntity,
    SqlContract,
    SqlQuery,
    SqlRelation,
    SqlWriter,
    StorageUnsupported,
)
from corp_data.data.base.save_by import SaveByDate, SaveBySufix, SaveByTable
from corp_data.tools.text import plural

from .config import PipelineConfig, Source, Window, _located
from .errors import EngineError, PipelineConfigError, SourceNotFound

if TYPE_CHECKING:
    from .config import SourceNamer


class SqlEngine:
    """Cada fonte e cada step é uma consulta (``SqlRelation``). O banco só roda a conta quando o alvo é gravado."""

    name = "sql"
    reads_by_uri = True  # lê a fonte pelo endereço da tabela, sem passar pela leitura da entidade

    def __init__(self) -> None:
        self._names: Dict[str, str] = {}  # o banco devolve o nome em maiúsculas ou minúsculas; o contrato diz qual é

    # --- interface do motor (a mesma do Polars) ------------------------------------
    def is_frame(self, obj: Any) -> bool:
        return isinstance(obj, SqlRelation)

    def count(self, obj: Any) -> int:
        return 0 if obj is None else obj.count()  # type: ignore[no-any-return]

    def columns(self, obj: Any) -> List[str]:
        return [] if obj is None else [self._names.get(name.lower(), name.lower()) for name in obj.columns()]

    def empty(self) -> Any:
        return None

    def select(self, obj: Any, columns: Sequence[str]) -> Any:
        return obj.pick(columns)

    def read_only(self, obj: Any) -> Any:
        return obj

    def head(self, obj: Any, rows: int) -> pl.DataFrame:
        found: pl.DataFrame = obj.head(rows)
        return found.rename({c: self._names.get(c.lower(), c.lower()) for c in found.columns})

    def writer(self, entity: BaseEntity, client: Any) -> Any:
        self._learn(entity)
        return SqlWriter()

    def from_polars(self, df: Any, entity: Optional[BaseEntity] = None) -> Any:
        raise EngineError("Engine.SQL roda no banco e não recebe DataFrame. No teste do step, use "
                          "PipelineData.for_test() sem engine: o mesmo SQL roda no Polars.")

    def sql(self, query: SqlQuery, frames: Mapping[str, Any]) -> Any:
        """O ``SELECT`` do step sobre as fontes, como uma consulta nova."""
        first = next(iter(frames.values()), None)
        if first is None:
            raise EngineError("O step em SQL não recebeu nenhuma fonte.")
        return first.query(query, frames)

    # --- leitura ---------------------------------------------------------------------
    def read_source(self, source: Source, date_reference: Any, client: Any, mask_key: Any = None,
                    names: Optional["SourceNamer"] = None) -> Any:
        """A fonte na janela do run, já filtrada. Nenhuma linha sai do banco."""
        sample = source.entity_for(date_reference)
        self._learn(sample)
        layout = sample.save_by
        if isinstance(layout, SaveByTable):
            parts: List[Any] = []
        elif isinstance(layout, SaveBySufix):
            parts = [layout.partition_value()]
        else:
            window = source.window or Window.day()
            days = window.dates(date_reference)
            if window.kind == "latest":
                days = source._latest_day(sample, date_reference, client)
            parts = [source.entity_for(day).save_by.partition_value() for day in days]
            if not parts:  # optional sem nenhuma data: sem parte nenhuma, a consulta leria a tabela inteira
                return SqlRelation.nothing(sample, client, source.columns)
        handler, table = SqlRelation.handler_of(sample, client)
        if handler.columns(table) is None:
            if source.optional:
                return SqlRelation.nothing(sample, client, source.columns)
            raise SourceNotFound(f"Fonte {source.label}: a tabela {_located(table.name, sample, client)} não existe. "
                                 "Rode antes o pipeline que grava essa entidade.", entity=source.entity)
        relation = SqlRelation.of_table(sample, client, source.columns, parts)
        absent = [] if source.optional else relation.missing(parts)
        if absent or (not parts and not source.optional and relation.count() == 0):
            shown = ", ".join(table.part_name(part) for part in absent) or table.name
            raise SourceNotFound(f"Fonte {source.label}: dado não encontrado em {shown}. Confira a data, o pipeline "
                                 "que grava essa entidade ou declare optional=True.", entity=source.entity)
        return relation

    def _learn(self, entity: BaseEntity) -> None:
        self._names.update({name.lower(): name for name in entity.column_names()})


def require_sql_pipeline(config: PipelineConfig, steps: Sequence[Any]) -> None:
    """O que ``Engine.SQL`` não faz é recusado aqui, sem conectar: cada motivo com o conserto."""
    from .step import SqlStep

    label = type(config).__name__
    problems = [f"o step {step.name} não é um SqlStep" for step in steps if not isinstance(step, SqlStep)]
    for name, source in config.sources.items():
        if source.kind != "entity":
            problems.append(f"a fonte '{name}' não é uma tabela")
            continue
        try:
            SqlRelation.declared(source.entity.sample(), source.columns)
        except StorageUnsupported as exc:
            problems.append(str(exc).rstrip("."))
        layout = source.entity.sample().save_by
        if not isinstance(layout, (SaveByDate, SaveBySufix, SaveByTable)):
            problems.append(f"a fonte '{name}' grava {layout.label}; só data, sufixo ou tabela inteira")
        if source.client is not config.target.client:
            problems.append(f"a fonte '{name}' usa outro cliente: a fonte e o alvo ficam no mesmo banco (client=)")
    if problems:
        raise PipelineConfigError(
            f"{label}: engine=Engine.SQL não atende este pipeline ({plural(len(problems), 'problema')}): "
            f"{'; '.join(problems)}. Como corrigir: ajuste, ou use Engine.POLARS ou Engine.SPARK.")
    try:
        SqlContract.require(config.target.entity.sample())
    except StorageUnsupported as exc:
        raise PipelineConfigError(f"{label}: {exc}") from None
