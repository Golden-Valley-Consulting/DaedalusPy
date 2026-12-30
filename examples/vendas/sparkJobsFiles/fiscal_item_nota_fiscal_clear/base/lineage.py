# daedaluspy-template: base/lineage.py v2.4.0 sha256:f612920ad4c9695c
"""A linhagem do run: avisa o início e o fim ao ``Lineage`` que o config recebeu, no padrão OpenLineage."""

from __future__ import annotations

import inspect
import logging
import uuid
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from typing import (
    TYPE_CHECKING,
    Dict,
    Optional,
    Tuple,
)

from corp_data.governance.masks import personal_columns
from corp_data.tools.lineage import (
    LineageDataset,
    LineageDeliveryError,
    LineageEvent,
    LineageJob,
    LineageOwners,
    LineageRun,
    LineageState,
)

from .errors import StepFailed

if TYPE_CHECKING:
    from .flow import FlowBuilder, RunResult

logger = logging.getLogger(__name__)


def _engine_version(engine: str) -> str:
    """A versão do motor. ``Engine.SQL`` roda no banco, que não é um pacote daqui."""
    try:
        return version("pyspark" if engine == "spark" else engine)
    except PackageNotFoundError:
        return "desconhecida"


class RunLineage:
    """Os eventos de um run. Sem ``lineage`` no config, não faz nada; catálogo fora do ar não derruba o run."""

    def __init__(self, flow: "FlowBuilder") -> None:
        self.flow = flow
        self.run_id = str(uuid.uuid4())  # o invocation_id é da chamada do CLI, que roda vários pipelines

    def start(self) -> None:
        self._send(LineageState.START)

    def finish(self, result: "RunResult", exc: Optional[BaseException] = None) -> Optional[str]:
        """Avisa o fim do run; devolve o que não foi entregue."""
        states = {"success": LineageState.COMPLETE, "interrupted": LineageState.ABORT}
        return self._send(states.get(result.status, LineageState.FAIL), result, exc)

    def _send(
        self, state: LineageState, result: Optional["RunResult"] = None, exc: Optional[BaseException] = None
    ) -> Optional[str]:
        lineage = self.flow.config.lineage
        if lineage is None:
            return None
        try:
            lineage.send(self._event(lineage.namespace, state, result, exc))
        except LineageDeliveryError as failure:
            error = f"linhagem não entregue em: {failure}"
        except Exception as failure:  # o endereço de uma tabela não saiu do cliente: só o tipo, sem o texto do SDK
            error = f"linhagem não montada: {type(failure).__name__}"
        else:
            return None
        logger.warning("%s, evento %s: %s", self.flow.config.name, state.value, error)
        return error

    def _event(
        self,
        namespace: str,
        state: LineageState,
        result: Optional["RunResult"],
        exc: Optional[BaseException],
    ) -> LineageEvent:
        config = self.flow.config
        target = config.target.entity_for(self.flow._require_date())
        written = result.rows_written if result is not None and state is LineageState.COMPLETE else None
        engine = config.engine.value
        return LineageEvent(
            state=state,
            moment=datetime.now(timezone.utc),
            run=LineageRun(
                run_id=self.run_id,
                date_reference=str(self.flow.date_reference),
                engine=engine,
                engine_version=_engine_version(engine),
                error=self._error(exc),
            ),
            job=LineageJob(
                namespace=namespace,
                name=config.name,
                description=(inspect.getdoc(type(config)) or "").split("\n", 1)[0],
                owners=LineageOwners.of_entity(target),
            ),
            inputs=self._inputs(namespace),
            outputs=(LineageDataset.of_entity(target, self.flow._client(config.target), written),),
        )

    def _inputs(self, namespace: str) -> Tuple[LineageDataset, ...]:
        """Cada fonte uma vez, mesmo quando duas fontes do config leem a mesma entidade."""
        rows: Dict[str, int] = {}
        for item in self.flow.results:
            if item.kind == "collect":  # no arquivo a arquivo, uma leitura por arquivo
                rows[item.step] = rows.get(item.step, 0) + item.rows_out
        found: Dict[Tuple[str, str], LineageDataset] = {}
        for name, source in self.flow.config.sources.items():
            if source.kind == "service":
                dataset = LineageDataset.of_service(
                    namespace, source.label, source.model, personal_columns(source.model), rows.get(name)
                )
            else:
                entity = source.entity_for(self.flow._require_date())
                dataset = LineageDataset.of_entity(entity, self.flow._client(source), rows.get(name))
            found.setdefault((dataset.namespace, dataset.name), dataset)
        return tuple(found.values())

    def _error(self, exc: Optional[BaseException]) -> Optional[str]:
        """O tipo do erro e o step. O texto fica no log do run, que tem acesso controlado."""
        if exc is None:
            return None
        kind, where = type(exc).__name__, ""
        if isinstance(exc, StepFailed):
            kind, where = type(exc.cause).__name__, f" no step {exc.step}"
        return f"{kind}{where}. Detalhe no log do run, correlation_id {self.flow.invocation_id}."
