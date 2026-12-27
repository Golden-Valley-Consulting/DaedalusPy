# daedaluspy-template: base/data.py v2.2.0 sha256:ecc6947d2e874709
"""``PipelineData``: as fontes lidas, por nome, e o alvo em montagem."""

from __future__ import annotations

from datetime import date
from types import MappingProxyType
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

from corp_data.tools.frames import is_frame, to_polars
from corp_data.tools.logger.redact import (
    Identifier,
)
from corp_data.tools.text import plural

from .config import Engine, Source
from .engines import PolarsEngine, engine_adapter
from .errors import PipelineError, UnknownSource

if TYPE_CHECKING:
    from .step import ProcessStep


class PipelineData:
    """O dado de cada fonte (só leitura) e o alvo em montagem."""

    def __init__(
        self,
        sources: Optional[Mapping[str, Any]] = None,
        target: Any = None,
        date_reference: Optional[date] = None,
        engine: Optional[Any] = None,
        contract: Any = None,
        identifiers: Sequence[Identifier] = (),
    ):
        self._engine = engine or PolarsEngine()
        self.contract = contract  # entidade alvo: usada para esconder valor pessoal em amostras de erro
        self._sources: Mapping[str, Any] = MappingProxyType(dict(sources or {}))
        self._target = self._engine.empty() if target is None else self._adopt(target)
        self.date_reference = date_reference
        # de onde vem o dado aberto que os steps leem, quando ele vem de fora do lake mascarado: no arquivo
        # a arquivo, "no arquivo <nome da saída>" (AUD-37); com fonte do raw ou de serviço lida inteira,
        # "com dado do raw (<fontes>)" (AUD-53). Com ele, a mensagem de erro do step guardada fora do
        # processo não leva o texto da exceção.
        self.raw_file: Optional[str] = None
        # entidades das fontes do pipeline: os nomes de coluna que uma mensagem de erro pode mostrar
        self.source_entities: Tuple[Any, ...] = ()
        # caminho de cada arquivo de origem lido pelo Spark → caminho sem o nome: o erro preguiçoso de leitura
        # (Parquet truncado) aparece no step, e a mensagem troca o nome por *** (AUD-45)
        self.source_paths: Mapping[str, str] = {}
        self.identifiers = tuple(identifiers)  # formatos de rules.identifier: saem *** na mensagem de erro
        self._keys: Dict[Source, str] = {}
        self._allowed: Optional[Tuple[str, ...]] = None
        self._step: Optional[str] = None
        self._parent: Optional["PipelineData"] = None

    @classmethod
    def for_test(
        cls, target: Any = None, date_reference: Optional[date] = None, engine: Engine = Engine.POLARS
    ) -> "PipelineData":
        """O PipelineData de um teste de step (``engine``: o do config); cada fonte entra com ``add``."""
        return cls(target=target, date_reference=date_reference, engine=engine_adapter(engine))

    def add(self, source: "Source", frame: Any) -> "PipelineData":
        """Põe o dado de uma fonte (para teste de step). Devolve o próprio PipelineData."""
        if self._parent is not None:
            raise PipelineError("Fonte entra no PipelineData do flow ou do teste, não na visão do step.")
        if not isinstance(source, Source):
            raise PipelineError(f"add espera o Source da fonte; recebeu {type(source).__name__}.")
        key = source.shown_name
        self._sources = MappingProxyType({**self._sources, key: self._adopt(frame)})
        self._keys[source] = key
        return self

    def _adopt(self, frame: Any) -> Any:
        """O dado de teste no DataFrame do motor (``Entidade.fake()`` é Polars)."""
        if not is_frame(frame) or self._engine.is_frame(frame):
            return frame
        return self._engine.from_polars(to_polars(frame))

    def _key(self, source: "Source") -> Optional[str]:
        root = self._root
        return root._keys.get(source) or (source.name if source.name in root._sources else None)

    def for_step(self, step: "ProcessStep") -> "PipelineData":
        """Visão do step: só as fontes que ele recebeu; o alvo é o mesmo."""
        view = PipelineData.__new__(PipelineData)
        view._engine = self._engine
        view.contract = self.contract
        view._sources = self._sources
        view._keys = self._keys
        view.date_reference = self.date_reference
        view.raw_file = self.raw_file
        view.source_entities = self.source_entities
        view.source_paths = self.source_paths
        view.identifiers = self.identifiers
        view._allowed = tuple(key for key in (self._key(s) for s in getattr(step, "sources", ())) if key is not None)
        view._step = step.name
        view._parent = self._root
        return view

    @property
    def _root(self) -> "PipelineData":
        return self._parent._root if self._parent is not None else self

    @property
    def target(self) -> Any:
        """O alvo em montagem: começa vazio e cada step devolve a nova versão."""
        return self._root._target

    @target.setter
    def target(self, value: Any) -> None:
        if self._parent is not None:
            raise PipelineError("O step devolve o alvo atualizado; não atribua data.target dentro do execute().")
        self._target = value

    def names(self) -> List[str]:
        return list(self._sources)

    def source_columns(self, source: "Source") -> List[str]:
        """Os nomes das colunas de uma fonte coletada."""
        key = self._key(source)
        return list(self._engine.columns(self._sources[key])) if key is not None and key in self._sources else []

    def read(self, source: "Source") -> Any:
        """O dado da fonte (só leitura). O step só lê a fonte que recebeu no ``__init__`` e passou em ``reads``."""
        if not isinstance(source, Source):
            raise UnknownSource(f"read espera o Source que o step recebeu; recebeu {type(source).__name__}.")
        key = self._key(source)
        if key is None:
            raise UnknownSource(
                f"Fonte {source.shown_name} não foi coletada. Fontes: {', '.join(self._sources) or '(nenhuma)'}."
            )
        if self._allowed is not None and key not in self._allowed:
            raise UnknownSource(
                f"O step {self._step} não recebeu a fonte {key}. Passe-a no __init__ do step e em "
                f"super().__init__(reads=[...])."
            )
        return self._engine.read_only(self._sources[key])

    def __repr__(self) -> str:
        return f"PipelineData(fontes={self.names()}, alvo={plural(self._engine.count(self.target), 'linha')})"
