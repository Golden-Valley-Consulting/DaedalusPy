"""
O projeto visto pelo CLI: manifest (objetos vivos), grafo, seletor e o artefato
``manifest.json``.

``Project.load(root)`` importa libs e pipelines do disco sem dado nem credencial.
Os comandos que rodam código da lib (``run``, ``build``, ``show``...) fazem isso
dentro de ``project.importable()``, com as pastas da lib e dos pipelines no
``sys.path``.
"""
import contextlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from daedaluspy._validation import DaedalusError, did_you_mean
from daedaluspy.governance.roles import role_dict
from daedaluspy.project.artifacts import artifacts_dir, write_artifact
from daedaluspy.project.connections import config_for, open_client
from daedaluspy.project.discovery import importable
from daedaluspy.project.graph import ENTITY, PIPELINE, ProjectGraph, relative
from daedaluspy.project.manifest import EntityInfo, Manifest, PipelineInfo, load_manifest
from daedaluspy.project.runtime import Runtime
from daedaluspy.project.selector import Selection, Selector
from daedaluspy.project.wiring import build_flow, connected_config

EXIT_USAGE = 2
MANIFEST_FILE = "manifest.json"


@dataclass
class Project:
    """Manifest + grafo de um projeto, a partir da pasta ``root``."""

    root: Path
    manifest: Manifest
    graph: ProjectGraph
    warnings: List[str] = field(default_factory=list)

    @classmethod
    def load(cls, root: Optional[Path] = None, require: bool = True) -> "Project":
        """Carrega o projeto. Sem lib nem pipeline e ``require``: erro de uso (exit 2)."""
        root = Path(root or ".").resolve()
        if not root.is_dir():
            raise DaedalusError(f"a pasta do projeto {root} não existe.", exit_code=EXIT_USAGE, code="PROJECT_MISSING",
                                fix="informe --project-dir <pasta>")
        manifest = load_manifest(root)
        if require and not manifest.libs and not manifest.pipelines:
            raise DaedalusError(
                "nenhuma lib nem pipeline encontrado a partir daqui.", exit_code=EXIT_USAGE, code="PROJECT_EMPTY",
                where=str(root), fix="daedaluspy create-lib <nome> ou informe --project-dir <pasta>",
            )
        return cls(root=root, manifest=manifest, graph=ProjectGraph.from_manifest(manifest))

    # --- seleção -----------------------------------------------------------------
    @property
    def selector(self) -> Selector:
        return Selector(self.graph)

    def select(self, select: Optional[Sequence[str]] = None, exclude: Optional[Sequence[str]] = None,
               default_all: bool = True, types: Optional[Sequence[str]] = None, empty_ok: bool = False) -> Selection:
        return self.selector.select(select, exclude, default_all=default_all, types=types, empty_ok=empty_ok)

    def pipeline(self, name: str) -> PipelineInfo:
        """Pipeline pelo nome, com sugestão quando não existe (exit 2)."""
        info = self.graph.pipelines.get(name) or self.graph.pipelines.get(Path(name).name)
        if info is None:
            raise DaedalusError(
                f"pipeline '{name}' não existe.{did_you_mean(name, self.graph.pipelines, 'Pipelines')}",
                exit_code=EXIT_USAGE, code="PIPELINE_UNKNOWN", where=str(self.root),
                fix="daedaluspy ls --select type:pipeline",
            )
        return info

    def entity(self, name: str) -> EntityInfo:
        """Entidade pelo nome (``Cliente`` ou ``corp_data.Cliente``), com sugestão (exit 2)."""
        if name in self.graph.entities:
            return self.graph.entities[name]
        lib, _, short = name.rpartition(".")
        matches = [e for e in self.graph.entities.values() if e.class_name == short and (not lib or e.lib == lib)]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            ids = ", ".join(sorted(i for i, e in self.graph.entities.items() if any(e is m for m in matches)))
            raise DaedalusError(f"mais de uma entidade '{name}'; use uma destas: {ids}.", exit_code=EXIT_USAGE,
                                code="ENTITY_AMBIGUOUS")
        raise DaedalusError(
            f"entidade '{name}' não existe.{did_you_mean(name, self.graph.entities, 'Entidades')}",
            exit_code=EXIT_USAGE, code="ENTITY_UNKNOWN", fix="daedaluspy ls --select type:entity",
        )

    def entity_or_pipeline_target(self, name: str) -> EntityInfo:
        """Entidade pelo nome, ou o alvo do pipeline com esse nome."""
        if name in self.graph.pipelines:
            target = self.graph.target_of(name)
            if target is None or target not in self.graph.entities:
                raise DaedalusError(f"o pipeline {name} não carregou ou o alvo não está numa lib do projeto.",
                                    exit_code=1, code="PIPELINE_BROKEN", fix=f"daedaluspy check {name}")
            return self.graph.entities[target]
        known = list(self.graph.entities) + list(self.graph.pipelines)
        if name not in self.graph.entities and "." not in name and not any(
            e.class_name == name for e in self.graph.entities.values()
        ):
            raise DaedalusError(
                f"'{name}' não é entidade nem pipeline do projeto.{did_you_mean(name, known, 'Opções')}",
                exit_code=EXIT_USAGE, code="NODE_UNKNOWN", fix="daedaluspy ls",
            )
        return self.entity(name)

    def client_for(self, entity_id: str) -> Tuple[Any, str]:
        """
        Cliente do storage de uma entidade, sem ler dado, pela configuração da própria lib
        (``<Provedor>Config`` do ``CONFIG_BY_PROVIDER``, em ``daedaluspy.project.connections``).
        Devolve ``(cliente, origem)``.
        """
        info = self.entity(entity_id)
        provider = info.instance.storage_provider
        lib = self.manifest.lib(info.lib)
        factory = config_for(info.lib, provider.provider_name, lib.path.parent if lib is not None else None)
        client = open_client(info.lib, provider, lib.path.parent if lib is not None else None)
        return client, f"{factory.__name__} do {info.lib}"

    def storage_client(self, entity_class: Any) -> Any:
        """Cliente do storage de uma classe de entidade (o que o CLI passa ao config para rodar)."""
        lib_name = str(entity_class.__module__).split(".", 1)[0]
        lib = self.manifest.lib(lib_name)
        return open_client(lib_name, entity_class.sample().storage_provider, lib.path.parent if lib is not None else None)

    def connected_flow(self, name: str, run_results_dir: Optional[Path] = None) -> Any:
        """
        O flow do pipeline montado como o ``main`` monta: o config recebe os clientes (storage
        das entidades pela config da lib; serviço da lib instanciado) e o flow recebe o config.
        ``None`` quando o pipeline não carregou.
        """
        info = self.pipeline(name)
        if info.config_class is None or info.flow_class is None or info.flow is None:
            return None
        with self.importable():
            config = connected_config(info.config_class, self.storage_client, self.runtime())
            return build_flow(info.flow_class, config, run_results_dir)

    def mask_key_for(self, entity: Any) -> Any:
        """
        A chave da máscara da lib da entidade, montada pelo ``Runtime`` (cofre, ou ``DATA_MASK_KEY`` em
        dev e CI); ``None`` quando nenhuma está configurada. Uma por lib, guardada para o comando todo.
        """
        lib_name = str((entity if isinstance(entity, type) else type(entity)).__module__).split(".", 1)[0]
        cache = self.__dict__.setdefault("_mask_keys", {})
        if lib_name not in cache:
            try:
                cache[lib_name] = self.runtime().mask_key(lib_name)
            except Exception as exc:  # MaskKeyMissing, SecretConfigError: a mensagem da lib nunca traz a chave
                raise DaedalusError(
                    f"sem chave de máscara para {lib_name}: {type(exc).__name__}: {exc}", code="MASK_KEY_MISSING",
                    fix="configure a chave (DATA_MASK_KEY em dev, cofre em produção) e rode daedaluspy doctor",
                    not_done="Nada foi lido nem mostrado.",
                ) from None
        return cache[lib_name]

    def runtime(self) -> Runtime:
        """O que o CLI monta do ambiente (cofre, chave da máscara, logger, Spark), com as libs do projeto."""
        def folder_of(lib_name: str) -> Optional[Path]:
            lib = self.manifest.lib(lib_name)
            return lib.path.parent if lib is not None else None

        return Runtime(folder_of)

    @contextlib.contextmanager
    def importable(self) -> Iterator[None]:
        """Pastas das libs e dos pipelines no ``sys.path`` durante o bloco."""
        folders = {lib.path.parent for lib in self.manifest.libs} | {p.path.parent for p in self.manifest.pipelines}
        with importable(*sorted(folders)):
            yield

    # --- manifest.json -------------------------------------------------------------
    def artifact(self, findings: Optional[List[Any]] = None) -> Dict[str, Any]:
        """Conteúdo do ``manifest.json`` (sem o bloco ``metadata``, que o ``write_artifact`` põe)."""
        graph = self.graph
        entities = {node_id: self._entity_payload(node_id, info) for node_id, info in sorted(graph.entities.items())}
        for node_id, node in sorted(graph.nodes.items()):
            if node.type == ENTITY and node_id not in entities:
                entities[node_id] = {"name": node_id, "lib": node.lib, "tier": node.tier, "external": True,
                                     "produced_by": graph.producers(node_id), "consumed_by": graph.children(node_id)}
        services = {
            node.id: {**node.to_dict(), "consumed_by": graph.children(node.id)}
            for node in sorted(graph.nodes.values(), key=lambda n: n.id) if node.type == "service"
        }
        payload: Dict[str, Any] = {
            "project": {
                "libs": [
                    {"name": lib.name, "path": relative(lib.path, self.root), "template_version": lib.template_version,
                     "error": lib.error}
                    for lib in self.manifest.libs
                ],
            },
            "entities": entities,
            "pipelines": {name: self._pipeline_payload(info) for name, info in sorted(graph.pipelines.items())},
            "services": services,
            "nodes": [node.to_dict() for node in sorted(graph.nodes.values(), key=lambda n: n.id)],
            "edges": [edge.to_dict() for edge in graph.edges],
        }
        if findings is not None:
            payload["findings"] = [f.to_dict() for f in findings]
        return payload

    def write_manifest(self, findings: Optional[List[Any]] = None) -> Path:
        """Grava ``.daedaluspy/manifest.json`` (sem tocar em dado)."""
        return write_artifact(artifacts_dir(self.root), MANIFEST_FILE, self.artifact(findings))

    def _entity_payload(self, node_id: str, info: EntityInfo) -> Dict[str, Any]:
        data = info.to_dict()
        data["id"] = node_id
        data["lib"] = info.lib
        data["file"] = relative(info.file, self.root)
        data.setdefault("tier", info.tier)
        instance = info.instance
        if instance is not None:
            data["domain_info"] = _domain_payload(getattr(instance, "domain", None))
            if not instance.is_legacy:
                data["example_path"] = _example_path(instance)
        data["produced_by"] = self.graph.producers(node_id)
        data["consumed_by"] = self.graph.children(node_id)
        return data

    def _pipeline_payload(self, info: PipelineInfo) -> Dict[str, Any]:
        graph = self.graph
        payload: Dict[str, Any] = {
            "name": info.name, "path": relative(info.path, self.root), "error": info.error,
        }
        if info.config is None or info.flow is None:
            return payload
        config, flow = info.config, info.flow
        sources = {}
        for name, source in config.sources.items():
            node = next(e.source for e in graph.edges if e.target == info.name and e.name == name)
            sources[name] = {
                "node": node, "kind": source.kind,
                "window": None if source.window is None else str(source.window),
                "columns": list(source.columns), "optional": source.optional,
                "client": getattr(source.client, "parameter", None),
                "path_sufix": source.path_sufix,
            }
        each_file = [name for name, s in config.sources.items() if s.kind == "each_file"]
        payload.update({
            "config": type(config).__name__, "flow": type(flow).__name__,
            "description": graph.nodes[info.name].description,
            "tags": list(config.tags), "engine": config.engine.value,
            "target": graph.target_of(info.name), "target_mode": config.target.mode.value,
            "sources": sources,
            "steps": [
                {"n": n, "name": step.name, "reads": list(step.reads), "description": step.description}
                for n, step in enumerate(flow.steps, 1)
            ],
            "each_file": each_file[0] if each_file else None,
            "stop_on_file_error": getattr(flow, "stop_on_file_error", None) if each_file else None,
            "reprocess_changed_files": getattr(flow, "reprocess_changed_files", None) if each_file else None,
            "depends_on": sorted(graph.pipeline_dependencies(info.name)),
        })
        return payload


def _domain_payload(domain: Any) -> Optional[Dict[str, Any]]:
    if domain is None:
        return None
    return {
        "name": getattr(domain, "name", None), "description": getattr(domain, "description", ""),
        "owner": role_dict(getattr(domain, "owner", None)), "steward": role_dict(getattr(domain, "steward", None)),
    }


def _example_path(instance: Any) -> Optional[str]:
    """Caminho de exemplo (2026-12-18 09:05 ou o sufixo de exemplo) do layout declarado."""
    kind = instance.save_by.method_suffix
    if kind == "file":
        if instance.data_layer.value != "raw" and callable(getattr(instance, "output_name", None)):
            from datetime import datetime, timezone

            moment = datetime(2026, 12, 18, 9, 5, 0, 123456, tzinfo=timezone.utc)  # fora do raw: o nome da saída
            return str(instance.path_by_file(instance.output_name(moment)))
        return str(instance.path_by_file("nome_do_arquivo.ext"))
    return str(getattr(instance, f"path_by_{kind}")())


__all__ = ["ENTITY", "MANIFEST_FILE", "PIPELINE", "Project"]
