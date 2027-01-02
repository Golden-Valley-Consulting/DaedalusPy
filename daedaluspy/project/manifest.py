"""
Manifest do projeto: libs, entidades e pipelines carregados do disco.

O manifest guarda os objetos vivos (classes de entidade, ``PipelineConfig``,
``FlowBuilder``) para as políticas inspecionarem, e ``to_dict()`` para o
``--json``. Erro de import ou de declaração não interrompe a carga: vira
``error`` no item e as políticas DPY002/DPY006 transformam em finding.
Carregar o manifest não abre conexão nem lê dado.
"""
import ast
import importlib
import inspect
import sysconfig
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType
from typing import Any, Dict, List, Optional

from daedaluspy.generators.render import read_stamp
from daedaluspy.lib_template import MANAGED_FILES
from daedaluspy.project.discovery import find_libs, find_pipelines, importable, purge_modules
from daedaluspy.project.wiring import build_flow, declared_config

TIERS = ("raw", "clear", "model")
_STDLIB = Path(sysconfig.get_paths()["stdlib"]).resolve()


def _is_user_code(filename: str) -> bool:
    """Arquivo escrito pelo usuário: não é do daedaluspy, do Python nem um arquivo base com carimbo."""
    path = Path(filename)
    if not path.is_file() or "daedaluspy" in path.parts or "site-packages" in path.parts:
        return False
    return not path.is_relative_to(_STDLIB) and read_stamp(path) is None


def _error(exc: BaseException) -> str:
    """Mensagem curta do erro: tipo, texto e a última linha do código do usuário."""
    if isinstance(exc, SyntaxError) and exc.filename:  # a linha é a do erro, não a de quem importou
        return f"{type(exc).__name__}: {exc.msg} ({Path(exc.filename).name}:{exc.lineno})"
    frames = [f for f in traceback.extract_tb(exc.__traceback__) if _is_user_code(f.filename)]
    where = f" ({Path(frames[-1].filename).name}:{frames[-1].lineno})" if frames else ""
    return f"{type(exc).__name__}: {exc}{where}"


def _import_location(exc: BaseException) -> Optional[str]:
    """
    ``arquivo:linha`` quando o código do usuário nem importa (``SyntaxError``, ``ImportError``);
    ``None`` para erro de declaração (PipelineConfigError, EntityDeclarationError...), que é achado.
    """
    if not isinstance(exc, (SyntaxError, ImportError)):
        return None
    if isinstance(exc, SyntaxError) and exc.filename:
        return f"{exc.filename}:{exc.lineno or '?'}"
    frames = [f for f in traceback.extract_tb(exc.__traceback__) if _is_user_code(f.filename)]
    return f"{frames[-1].filename}:{frames[-1].lineno}" if frames else "?"


def _has_base(cls: type, base_name: str) -> bool:
    return any(base.__name__ == base_name for base in cls.__mro__[1:])


def _classes(module: ModuleType, base_name: str) -> List[Any]:
    """Classes do módulo que herdam de ``base_name`` (vêm da lib do usuário: tipadas como Any)."""
    return [
        obj for _, obj in inspect.getmembers(module, inspect.isclass)
        if obj.__module__ == module.__name__ and _has_base(obj, base_name)
    ]


@dataclass
class EntityInfo:
    """Uma entidade da lib: a classe, a instância de exemplo e o erro de declaração, se houver."""

    lib: str
    module: str
    file: Path
    class_name: str
    cls: Any = None  # classe da entidade, da lib do usuário
    instance: Any = None
    error: Optional[str] = None
    import_error: Optional[str] = None  # arquivo:linha de SyntaxError/ImportError (o check sai com 1)

    @property
    def tier(self) -> str:
        return self.module.split(".")[2] if self.module.count(".") >= 3 else "?"

    def to_dict(self) -> Dict[str, Any]:
        info: Dict[str, Any] = {"name": self.class_name, "module": self.module, "file": str(self.file), "error": self.error}
        if self.instance is not None:
            info.update(self.instance.describe())
        return info


@dataclass
class LibInfo:
    """Uma lib gerada: carimbos dos arquivos base, entidades e políticas próprias."""

    name: str
    path: Path
    stamps: Dict[str, Optional[str]] = field(default_factory=dict)  # arquivo base → versão (None sem carimbo)
    missing: List[str] = field(default_factory=list)  # arquivos base que não existem
    entities: List[EntityInfo] = field(default_factory=list)
    policies: List[Any] = field(default_factory=list)  # PolicyRule de governance/policies.py
    error: Optional[str] = None
    import_error: Optional[str] = None  # arquivo:linha de SyntaxError/ImportError (o check sai com 1)

    @property
    def template_version(self) -> Optional[str]:
        return self.stamps.get("data/base/__init__.py") or self.stamps.get("data/base.py")

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "path": str(self.path),
            "template_version": self.template_version,
            "stamps": dict(self.stamps),
            "missing": list(self.missing),
            "entities": [e.to_dict() for e in self.entities],
            "policies": [getattr(p, "code", "?") for p in self.policies],
            "error": self.error,
        }


@dataclass
class StepInfo:
    """Um ProcessStep declarado no steps.py do pipeline."""

    name: str
    reads: tuple
    execute_lines: int
    line: int
    in_flow: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name, "reads": list(self.reads), "execute_lines": self.execute_lines,
            "line": self.line, "in_flow": self.in_flow,
        }


@dataclass
class PipelineInfo:
    """Um pipeline: config, flow e steps carregados do disco."""

    name: str
    path: Path
    config: Any = None  # o PipelineConfig montado sem conexão (wiring.declared_config)
    flow: Any = None  # o FlowBuilder montado com esse config
    config_class: Any = None  # a classe do config.py (o CLI monta de novo, com os clientes, para rodar)
    flow_class: Any = None  # a classe do flowbuilder.py
    steps: List[StepInfo] = field(default_factory=list)
    error: Optional[str] = None
    import_error: Optional[str] = None  # arquivo:linha de SyntaxError/ImportError (o check sai com 1)
    error_type: Optional[str] = None  # nome da exceção da declaração
    error_parts: Dict[str, str] = field(default_factory=dict)  # what/where/fix, quando a exceção os traz

    def plan(self) -> str:
        return self.flow.plan() if self.flow is not None else ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "path": str(self.path),
            "config": self.config.describe() if self.config is not None else None,
            "flow": self.flow.describe() if self.flow is not None else None,
            "steps": [s.to_dict() for s in self.steps],
            "error": self.error,
        }


@dataclass
class Manifest:
    """Tudo que o check e as políticas enxergam do projeto."""

    root: Path
    libs: List[LibInfo] = field(default_factory=list)
    pipelines: List[PipelineInfo] = field(default_factory=list)
    unreadable: List[Path] = field(default_factory=list)  # pastas que a descoberta não conseguiu listar

    @property
    def entities(self) -> List[EntityInfo]:
        return [entity for lib in self.libs for entity in lib.entities]

    def lib(self, name: str) -> Optional[LibInfo]:
        return next((lib for lib in self.libs if lib.name == name), None)

    def pipeline(self, name: str) -> Optional[PipelineInfo]:
        return next((p for p in self.pipelines if p.name == name), None)

    def import_failures(self) -> List[Dict[str, str]]:
        """Código que nem importa (``SyntaxError``, ``ImportError``): objeto, ``arquivo:linha`` e o erro."""
        failures = []
        for lib in self.libs:
            if lib.import_error:
                failures.append({"object": lib.name, "where": lib.import_error, "error": lib.error or ""})
            failures.extend(
                {"object": f"{lib.name}.{e.class_name}", "where": e.import_error, "error": e.error or ""}
                for e in lib.entities if e.import_error
            )
        failures.extend(
            {"object": p.name, "where": p.import_error, "error": p.error or ""} for p in self.pipelines if p.import_error
        )
        return failures

    def to_dict(self) -> Dict[str, Any]:
        return {
            "root": str(self.root),
            "libs": [lib.to_dict() for lib in self.libs],
            "pipelines": [p.to_dict() for p in self.pipelines],
        }


# ---------------------------------------------------------------------------
# carga
# ---------------------------------------------------------------------------
def _load_lib(path: Path) -> LibInfo:
    info = LibInfo(name=path.name, path=path)
    for relative in MANAGED_FILES:
        file = path / relative
        if not file.is_file():
            info.missing.append(relative)
            continue
        stamp = read_stamp(file)
        info.stamps[relative] = stamp[1] if stamp else None
    purge_modules(path.name)
    try:
        base = importlib.import_module(f"{path.name}.data.base")
    except Exception as exc:  # erro de import vira finding (DPY002), não interrompe o check
        info.error = _error(exc)
        info.import_error = _import_location(exc)
        return info
    for tier in TIERS:
        folder = path / "data" / tier
        if not folder.is_dir():
            continue
        for file in sorted(folder.glob("*.py")):
            if file.name == "__init__.py":
                continue
            module_name = f"{path.name}.data.{tier}.{file.stem}"
            try:
                module = importlib.import_module(module_name)
            except Exception as exc:  # entidade que não importa vira finding (DPY002)
                info.entities.append(EntityInfo(path.name, module_name, file, file.stem, error=_error(exc),
                                                import_error=_import_location(exc)))
                continue
            for cls in _classes(module, "BaseEntity"):
                if not issubclass(cls, base.BaseEntity):
                    continue
                entity = EntityInfo(path.name, module_name, file, cls.__name__, cls=cls)
                try:
                    entity.instance = cls.sample()
                except Exception as exc:  # declaração inválida vira finding (DPY002)
                    entity.error = _error(exc)
                info.entities.append(entity)
    try:
        info.policies = _load_lib_policies(path.name)
    except Exception as exc:  # política que não carrega não pode sumir: o check sairia verde sem ela
        info.error = f"governance/policies.py: {_error(exc)}"
        info.import_error = _import_location(exc) or f"{path.name}/governance/policies.py"
    return info


def _load_lib_policies(lib: str) -> List[Any]:
    try:
        module = importlib.import_module(f"{lib}.governance.policies")
        rule_cls = importlib.import_module(f"{lib}.governance.types").PolicyRule
    except ModuleNotFoundError as exc:
        if exc.name in (f"{lib}.governance", f"{lib}.governance.policies", f"{lib}.governance.types"):
            return []  # a lib não tem políticas próprias
        raise
    return [value for value in vars(module).values() if isinstance(value, rule_cls)]


def _execute_lines(tree: ast.Module, class_name: str) -> "tuple[int, int]":
    """Linhas de código do ``execute`` (sem docstring, linhas em branco e comentários) e a linha da classe."""
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == "execute":
                    body = item.body
                    if body and isinstance(body[0], ast.Expr) and isinstance(getattr(body[0], "value", None), ast.Constant):
                        body = body[1:]
                    if not body:
                        return 0, node.lineno
                    end = body[-1].end_lineno or body[-1].lineno
                    return end - body[0].lineno + 1, node.lineno
            return 0, node.lineno
    return 0, 0


def _record_error(info: PipelineInfo, exc: BaseException) -> PipelineInfo:
    """Config ou flow inválido vira finding (DPY006), com a linha do código do usuário."""
    info.error = _error(exc)
    info.import_error = _import_location(exc)
    info.error_type = type(exc).__name__
    info.error_parts = {k: str(getattr(exc, k)) for k in ("what", "where", "fix") if getattr(exc, k, None)}
    frames = [f for f in traceback.extract_tb(exc.__traceback__) if _is_user_code(f.filename)]
    if frames:  # a linha do código do usuário que declarou (o __init__ do config.py ou do flowbuilder.py)
        info.error_parts["line"] = str(frames[-1].lineno)
    return info


def _load_pipeline(path: Path) -> PipelineInfo:
    info = PipelineInfo(name=path.name, path=path)
    purge_modules(path.name)
    try:
        config_module = importlib.import_module(f"{path.name}.config")
        flow_module = importlib.import_module(f"{path.name}.flowbuilder")
        steps_module = importlib.import_module(f"{path.name}.steps")
    except Exception as exc:
        return _record_error(info, exc)
    configs = _classes(config_module, "PipelineConfig")
    flows = _classes(flow_module, "FlowBuilder")
    if len(configs) != 1 or len(flows) != 1:
        info.error = (
            f"esperava 1 PipelineConfig em config.py e 1 FlowBuilder em flowbuilder.py; "
            f"achei {len(configs)} e {len(flows)}."
        )
        return info
    info.config_class, info.flow_class = configs[0], flows[0]
    try:  # a declaração, sem conexão: cada parâmetro do config recebe um Unconnected
        info.config = declared_config(info.config_class)
        info.flow = build_flow(info.flow_class, info.config)
    except Exception as exc:
        info.config = info.flow = None
        return _record_error(info, exc)
    reads = {type(step): tuple(step.reads) for step in info.flow.steps}
    tree = ast.parse((path / "steps.py").read_text(encoding="utf-8"))
    for cls in _classes(steps_module, "ProcessStep"):
        lines, lineno = _execute_lines(tree, cls.__name__)
        info.steps.append(StepInfo(cls.__name__, reads.get(cls, ()), lines, lineno, cls in reads))
    info.steps.sort(key=lambda s: s.line)
    return info


def load_manifest(root: Path, pipeline: Optional[str] = None) -> Manifest:
    """Carrega libs e pipelines a partir de ``root``. Com ``pipeline``, carrega só esse pipeline."""
    root = Path(root).resolve()
    unreadable: List[Path] = []
    libs = find_libs(root, unreadable)
    pipelines = find_pipelines(root, unreadable)
    if pipeline is not None:
        pipelines = [p for p in pipelines if p.name == pipeline or p == Path(pipeline).resolve()]
    manifest = Manifest(root=root, unreadable=unreadable)
    folders = {lib.parent for lib in libs} | {p.parent for p in pipelines}
    with importable(*sorted(folders)):
        manifest.libs = [_load_lib(lib) for lib in libs]
        manifest.pipelines = [_load_pipeline(p) for p in pipelines]
    return manifest
