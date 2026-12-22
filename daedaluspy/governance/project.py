"""Ajudas para ler o projeto carregado (manifest): módulos da lib, linhagem e onde fica cada coisa no código."""
from __future__ import annotations

import importlib
import inspect
import re
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any, Dict, List, Optional, Tuple

from daedaluspy.project.discovery import importable


def lib_module(manifest: Any, lib_name: str, module: str) -> Optional[ModuleType]:
    """Importa ``<lib>.<module>`` da lib do projeto (``None`` se o módulo não existe)."""
    lib = manifest.lib(lib_name)
    if lib is None:
        return None
    with importable(lib.path.parent):
        try:
            return importlib.import_module(f"{lib_name}.{module}")
        except ModuleNotFoundError as exc:
            if exc.name and (exc.name == f"{lib_name}.{module}" or f"{lib_name}.{module}".startswith(exc.name + ".")):
                return None
            raise


@dataclass(frozen=True)
class LibGovernance:
    """``governance/masks.py`` e ``governance/types.py`` da lib do projeto, que o CLI usa com as entidades dela."""

    masks: ModuleType
    types: ModuleType


def entities(manifest: Any) -> List[Any]:
    """EntityInfo com instância carregada (as que não importaram ficam para o DPY002)."""
    return [e for e in manifest.entities if e.instance is not None]


@dataclass(frozen=True)
class Edge:
    """Aresta da linhagem: fonte → pipeline ou pipeline → alvo, como o export e o ROPA a usam."""

    source: str
    target: str
    pipeline: str
    kind: str  # "source" (entidade/serviço → pipeline) ou "target" (pipeline → entidade)
    source_name: Optional[str] = None  # nome da fonte no config

    def to_dict(self) -> Dict[str, Any]:
        return {"source": self.source, "target": self.target, "pipeline": self.pipeline, "kind": self.kind,
                "source_name": self.source_name}


def source_label(source: Any) -> str:
    if getattr(source, "kind", "entity") == "service":
        return f"{source.service_class.__name__}.{source.service_method}"
    return str(source.entity.__name__)


_GRAPHS: Dict[int, Tuple[Any, Any]] = {}


def project_graph(manifest: Any) -> Any:
    """O grafo do projeto (``daedaluspy.project.graph``), a fonte única da linhagem; um por manifest carregado."""
    from daedaluspy.project.graph import ProjectGraph

    cached = _GRAPHS.get(id(manifest))
    if cached is not None and cached[0] is manifest:
        return cached[1]
    graph = ProjectGraph.from_manifest(manifest)
    _GRAPHS.clear()  # um manifest por vez: evita segurar projetos antigos na memória
    _GRAPHS[id(manifest)] = (manifest, graph)
    return graph


def lineage(manifest: Any) -> List[Edge]:
    """Arestas do grafo do projeto (as mesmas do ``manifest.json`` e do ``lineage``), em ordem estável."""
    from daedaluspy.project.graph import PIPELINE, SOURCE_EDGE

    graph = project_graph(manifest)
    edges: List[Edge] = []
    for edge in graph.edges:
        if edge.kind == SOURCE_EDGE:
            edges.append(Edge(edge.source, edge.target, edge.target, "source", edge.name))
        elif graph.nodes.get(edge.source) is not None and graph.nodes[edge.source].type == PIPELINE:
            edges.append(Edge(edge.source, edge.target, edge.source, "target"))
    return sorted(edges, key=lambda e: (e.pipeline, e.kind != "source", e.source_name or "", e.source, e.target))


def producers(manifest: Any, entity_name: str) -> List[str]:
    """Pipelines que gravam a entidade."""
    return list(project_graph(manifest).producers(entity_name))


def consumers(manifest: Any, entity_name: str) -> List[str]:
    """Pipelines que leem a entidade."""
    return sorted({e.pipeline for e in lineage(manifest) if e.kind == "source" and e.source == entity_name})


def downstream_entities(manifest: Any, entity_name: str) -> List[str]:
    """Entidades alimentadas (direta ou indiretamente) pela entidade, pelo grafo do projeto."""
    from daedaluspy.project.graph import ENTITY

    graph = project_graph(manifest)
    if entity_name not in graph.nodes:
        return []
    found = graph.descendants([entity_name])
    return sorted(n for n in found if n != entity_name and graph.nodes[n].type == ENTITY)


def organization(manifest: Any, lib: str) -> Optional[Any]:
    """``Company.ORGANIZATION`` da lib: a empresa, com as leis de privacidade que ela segue."""
    module = lib_module(manifest, lib, "governance.organization")
    company = None if module is None else getattr(module, "Company", None)
    return None if company is None else getattr(company, "ORGANIZATION", None)


def entity_laws(manifest: Any, info: Any) -> Tuple[Any, ...]:
    """Leis de privacidade da entidade: ``self.laws``, ou todas as da empresa."""
    own = getattr(info.instance, "laws", None)
    if own:
        return tuple(own) if isinstance(own, (tuple, list, set, frozenset)) else (own,)
    return tuple(getattr(organization(manifest, info.lib), "laws", ()) or ())


def relative(manifest: Any, path: Path) -> str:
    try:
        return Path(path).resolve().relative_to(Path(manifest.root).resolve()).as_posix()
    except ValueError:
        return Path(path).as_posix()


def entity_location(manifest: Any, info: Any, attr: Optional[str] = None) -> Tuple[Optional[str], Optional[int]]:
    """``(arquivo, linha)`` da classe da entidade ou do atributo ``attr`` (coluna ou campo do __init__)."""
    file = relative(manifest, info.file)
    try:
        lines, start = inspect.getsourcelines(info.cls)
    except (OSError, TypeError):
        return file, None
    if attr:
        pattern = re.compile(rf"^\s*(self\.)?{re.escape(attr)}\s*=")
        for offset, text in enumerate(lines):
            if pattern.match(text):
                return file, start + offset
    return file, start


def column_attr(info: Any, column: str) -> Optional[str]:
    """Nome do atributo em ``Columns`` para a coluna (``CPF`` para ``cpf``)."""
    for attr, value in vars(info.cls.Columns).items():
        if isinstance(value, str) and str(value) == column:
            return str(attr)
    return None
