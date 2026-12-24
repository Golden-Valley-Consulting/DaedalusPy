"""
Grafo do projeto: entidades, pipelines e serviços, montado só a partir do código.

Dois tipos de aresta: ``entidade → pipeline`` (a entidade é fonte do pipeline,
ou o serviço alimenta o pipeline) e ``pipeline → entidade`` (o alvo). Não há
``ref()`` nem YAML: as arestas saem do ``PipelineConfig`` de cada pipeline.

O mesmo grafo serve ao seletor, ao ``ls``, ao ``lineage``, à ordem do ``run``,
do ``build`` e do ``backfill`` e ao ``manifest.json``. Montar o grafo não abre
conexão nem lê dado.
"""
import heapq
import inspect
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from daedaluspy.governance.roles import slug
from daedaluspy.project.manifest import EntityInfo, Manifest, PipelineInfo

ENTITY = "entity"
PIPELINE = "pipeline"
SERVICE = "service"
NODE_TYPES = (ENTITY, PIPELINE, SERVICE)

SOURCE_EDGE = "source"
TARGET_EDGE = "target"


@dataclass(frozen=True)
class Node:
    """Um nó do grafo. ``id`` é o nome que o seletor aceita."""

    id: str
    type: str
    lib: Optional[str] = None
    tier: Optional[str] = None
    tags: Tuple[str, ...] = ()
    domain: Optional[str] = None
    owner: Optional[str] = None
    steward: Optional[str] = None
    layout: Optional[str] = None
    pii: bool = False
    has_freshness: bool = False
    description: str = ""

    @property
    def owners(self) -> Set[str]:
        """
        O que ``owner:`` aceita, em slug: domínio, papel dono e papel steward
        (``Gerência de relacionamento`` → ``gerencia-de-relacionamento``).
        """
        return {slug(name) for name in (self.domain, self.owner, self.steward) if name}

    @property
    def owner_slug(self) -> Optional[str]:
        """O dono em slug, como o ``ls`` mostra e o ``owner:`` aceita."""
        return slug(self.owner) if self.owner else None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id, "type": self.type, "lib": self.lib, "tier": self.tier, "tags": list(self.tags),
            "domain": self.domain, "owner": self.owner, "owner_slug": self.owner_slug, "layout": self.layout,
            "pii": self.pii, "description": self.description,
        }


@dataclass(frozen=True)
class Edge:
    """Aresta ``source → target``. ``name`` é o nome da fonte no config (arestas de fonte)."""

    source: str
    target: str
    kind: str
    name: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {"source": self.source, "target": self.target, "kind": self.kind, "name": self.name}


@dataclass
class ProjectGraph:
    """Nós e arestas do projeto, com as consultas que o CLI usa."""

    nodes: Dict[str, Node] = field(default_factory=dict)
    edges: List[Edge] = field(default_factory=list)
    entities: Dict[str, EntityInfo] = field(default_factory=dict)
    pipelines: Dict[str, PipelineInfo] = field(default_factory=dict)
    entity_classes: Dict[str, Any] = field(default_factory=dict)

    # --- montagem ---------------------------------------------------------------
    @classmethod
    def from_manifest(cls, manifest: Manifest) -> "ProjectGraph":
        graph = cls()
        names = Counter(entity.class_name for entity in manifest.entities)
        in_lib = Counter((entity.lib, entity.class_name) for entity in manifest.entities)
        for entity in manifest.entities:
            node_id = entity.class_name
            if in_lib[entity.lib, entity.class_name] > 1:  # a mesma classe em duas camadas da lib
                node_id = f"{entity.lib}.{entity.tier}.{entity.class_name}"
            elif names[entity.class_name] > 1:
                node_id = f"{entity.lib}.{entity.class_name}"
            graph._add_entity(node_id, entity.lib, entity.cls, entity.instance, info=entity)
        for pipeline in manifest.pipelines:
            graph._add_pipeline(pipeline)
        graph.edges.sort(key=lambda e: (e.source, e.target, e.kind, e.name or ""))
        return graph

    def entity_id_of(self, entity_cls: Any) -> Optional[str]:
        """O id do nó da classe de entidade (a mesma classe, ou mesmo nome e módulo), ou None."""
        for node_id, cls in self.entity_classes.items():
            if cls is entity_cls:
                return node_id
        name = getattr(entity_cls, "__name__", None)
        for node_id, cls in self.entity_classes.items():
            if getattr(cls, "__name__", None) == name and getattr(cls, "__module__", None) == entity_cls.__module__:
                return node_id
        return None

    def _entity_id(self, entity_cls: Any) -> str:
        found = self.entity_id_of(entity_cls)
        if found is not None:
            return found
        name = entity_cls.__name__
        lib = str(entity_cls.__module__).split(".")[0]
        node_id = name if name not in self.nodes else f"{lib}.{name}"
        try:
            instance = entity_cls.sample()
        except Exception:  # entidade fora da lib descoberta e que não instancia: entra só com o nome
            instance = None
        self._add_entity(node_id, lib, entity_cls, instance)
        return node_id

    def _add_entity(self, node_id: str, lib: str, cls: Any, instance: Any, info: Optional[EntityInfo] = None) -> None:
        self.entity_classes[node_id] = cls
        if info is not None:
            self.entities[node_id] = info
        if instance is None:
            self.nodes[node_id] = Node(id=node_id, type=ENTITY, lib=lib, tier=info.tier if info else None)
            return
        domain = getattr(instance, "domain", None)
        owner = getattr(domain, "owner", None)
        steward = getattr(domain, "steward", None)
        try:
            pii = bool(instance.describe().get("pii_columns"))
        except Exception:  # describe quebrado vira finding no check; aqui o nó só perde o detalhe
            pii = False
        self.nodes[node_id] = Node(
            id=node_id, type=ENTITY, lib=lib, tier=instance.tier,
            domain=getattr(domain, "name", None), owner=getattr(owner, "name", None),
            steward=getattr(steward, "name", None),
            layout=None if instance.is_legacy else type(instance.save_by).__name__,
            pii=pii, has_freshness=getattr(instance, "freshness", None) is not None,
            description=(inspect.getdoc(type(instance)) or "").split("\n", 1)[0],
        )

    def _add_pipeline(self, pipeline: PipelineInfo) -> None:
        self.pipelines[pipeline.name] = pipeline
        config = pipeline.config
        if config is None:
            self.nodes[pipeline.name] = Node(id=pipeline.name, type=PIPELINE, description="(não carregou)")
            return
        target_id = self._entity_id(config.target.entity)
        target = self.nodes[target_id]
        self.nodes[pipeline.name] = Node(
            id=pipeline.name, type=PIPELINE, lib=target.lib, tier=target.tier, tags=tuple(config.tags),
            domain=target.domain, owner=target.owner, steward=target.steward,
            description=(inspect.getdoc(type(config)) or "").split("\n", 1)[0],
        )
        for name, source in config.sources.items():
            if source.kind == "service":
                service_id = f"{source.service_class.__name__}.{source.service_method}"
                if service_id not in self.nodes:
                    self.nodes[service_id] = Node(
                        id=service_id, type=SERVICE, lib=str(source.service_class.__module__).split(".")[0],
                        pii=bool(getattr(source, "model", None) is not None and _model_has_personal(source.model)),
                        description=(inspect.getdoc(source.service_class) or "").split("\n", 1)[0],
                    )
                self.edges.append(Edge(service_id, pipeline.name, SOURCE_EDGE, name))
            else:
                self.edges.append(Edge(self._entity_id(source.entity), pipeline.name, SOURCE_EDGE, name))
        self.edges.append(Edge(pipeline.name, target_id, TARGET_EDGE))

    # --- consultas -------------------------------------------------------------
    def parents(self, node_id: str) -> List[str]:
        return sorted({e.source for e in self.edges if e.target == node_id})

    def children(self, node_id: str) -> List[str]:
        return sorted({e.target for e in self.edges if e.source == node_id})

    def _walk(self, start: Iterable[str], step: Any, depth: Optional[int]) -> Set[str]:
        seen: Set[str] = set()
        frontier = set(start)
        level = 0
        while frontier and (depth is None or level < depth):
            level += 1
            following = set()
            for node_id in frontier:
                for neighbour in step(node_id):
                    if neighbour not in seen:
                        seen.add(neighbour)
                        following.add(neighbour)
            frontier = following
        return seen

    def ancestors(self, node_ids: Iterable[str], depth: Optional[int] = None) -> Set[str]:
        """Origens até ``depth`` arestas (todas, sem ``depth``)."""
        return self._walk(node_ids, self.parents, depth)

    def descendants(self, node_ids: Iterable[str], depth: Optional[int] = None) -> Set[str]:
        """Consumidores até ``depth`` arestas (todos, sem ``depth``)."""
        return self._walk(node_ids, self.children, depth)

    def producers(self, entity_id: str) -> List[str]:
        """Pipelines que gravam a entidade (o check exige no máximo um)."""
        return sorted(e.source for e in self.edges if e.target == entity_id and e.kind == TARGET_EDGE)

    def target_of(self, pipeline_id: str) -> Optional[str]:
        targets = [e.target for e in self.edges if e.source == pipeline_id and e.kind == TARGET_EDGE]
        return targets[0] if targets else None

    def pipeline_dependencies(self, pipeline_id: str) -> Set[str]:
        """Pipelines que gravam alguma entidade que ``pipeline_id`` lê."""
        deps: Set[str] = set()
        for entity_id in self.parents(pipeline_id):
            deps.update(self.producers(entity_id))
        deps.discard(pipeline_id)
        return deps

    def pipelines_for(self, node_ids: Iterable[str]) -> Tuple[List[str], List[str]]:
        """
        Pipelines a rodar para uma seleção: pipeline vale por si; entidade vale pelo
        pipeline que a produz. Devolve os pipelines e os avisos (entidade sem produtor).
        """
        chosen: Set[str] = set()
        warnings: List[str] = []
        for node_id in sorted(set(node_ids)):
            node = self.nodes.get(node_id)
            if node is None:
                continue
            if node.type == PIPELINE:
                chosen.add(node_id)
            elif node.type == ENTITY:
                producers = self.producers(node_id)
                if producers:
                    chosen.update(producers)
                else:
                    warnings.append(f"{node_id} não tem pipeline produtor no projeto (raw externo?); ignorada aqui.")
        return sorted(chosen), warnings

    def order(self, pipeline_ids: Iterable[str]) -> List[str]:
        """Ordem topológica dos pipelines; no empate, alfabética. Ciclo é erro (o check acusa com DPY010)."""
        chosen = set(pipeline_ids)
        deps = {p: self.pipeline_dependencies(p) & chosen for p in chosen}
        indegree = {p: len(d) for p, d in deps.items()}
        ready = [p for p, n in indegree.items() if n == 0]
        heapq.heapify(ready)
        ordered: List[str] = []
        while ready:
            current = heapq.heappop(ready)
            ordered.append(current)
            for other in sorted(chosen):
                if current in deps[other]:
                    indegree[other] -= 1
                    if indegree[other] == 0:
                        heapq.heappush(ready, other)
        if len(ordered) != len(chosen):
            stuck = sorted(chosen - set(ordered))
            raise GraphCycle(f"ciclo entre os pipelines {', '.join(stuck)}", self.cycles())
        return ordered

    def cycles(self) -> List[List[str]]:
        """Ciclos do grafo (cada um como caminho fechado), para o check mostrar."""
        found: List[List[str]] = []
        state: Dict[str, int] = {}
        stack: List[str] = []

        def visit(node_id: str) -> None:
            state[node_id] = 1
            stack.append(node_id)
            for child in self.children(node_id):
                if state.get(child) == 1:
                    cycle = stack[stack.index(child):] + [child]
                    if sorted(cycle[:-1]) not in [sorted(c[:-1]) for c in found]:
                        found.append(cycle)
                elif child not in state:
                    visit(child)
            stack.pop()
            state[node_id] = 2

        for node_id in sorted(self.nodes):
            if node_id not in state:
                visit(node_id)
        return found

    def subgraph(self, node_ids: Iterable[str]) -> Tuple[List[Node], List[Edge]]:
        keep = set(node_ids)
        nodes = [self.nodes[n] for n in sorted(keep) if n in self.nodes]
        edges = [e for e in self.edges if e.source in keep and e.target in keep]
        return nodes, edges

    def names_by_type(self, node_type: Optional[str] = None) -> List[str]:
        return sorted(n.id for n in self.nodes.values() if node_type is None or n.type == node_type)


class GraphCycle(ValueError):
    """O grafo tem ciclo: não existe ordem de execução."""

    def __init__(self, message: str, cycles: List[List[str]]):
        super().__init__(message)
        self.cycles = cycles


def _model_has_personal(model: Any) -> bool:
    from dataclasses import fields, is_dataclass

    if not is_dataclass(model):
        return False
    return any(item.metadata.get("personal") is not None for item in fields(model))


def relative(path: Optional[Path], root: Path) -> Optional[str]:
    """Caminho relativo à raiz do projeto (o manifest não leva caminho absoluto da máquina)."""
    if path is None:
        return None
    try:
        return Path(path).resolve().relative_to(Path(root).resolve()).as_posix()
    except ValueError:
        return Path(path).name


__all__ = [
    "ENTITY", "Edge", "GraphCycle", "NODE_TYPES", "Node", "PIPELINE", "ProjectGraph", "SERVICE", "relative",
]
