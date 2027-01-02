"""
Gerador de step (``daedaluspy create-step <pipeline> <Nome>``).

Acrescenta a classe ao ``steps.py``, escreve ``tests/test_<step>.py`` e
encaixa o step no ``flowbuilder.py`` (import e lista ``steps=[...]`` do
``__init__``, com as fontes que ele recebe: ``Step(pedidos=config.pedidos)``).
Fontes e alvo vêm do ``__init__`` do ``config.py`` (``self.<fonte> = Source(...)``
e ``self.target = Target(...)``), lido com ``ast``: não precisa importar a lib
nem ter credencial. Tudo é conferido antes de escrever o primeiro arquivo.
"""
import ast
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from daedaluspy._validation import (
    NOTHING_CREATED,
    DaedalusError,
    did_you_mean,
    to_snake_case,
    usage,
    validate_class_name,
)
from daedaluspy.generators.render import render, write_all

_IMPORT_BLOCK = re.compile(r"from \.steps import \(\n(?P<body>(?:    [A-Za-z_][A-Za-z0-9_]*,\n)+)\)")
_STEPS_BLOCK = re.compile(
    r"(?P<head>\n(?P<indent> +)steps=\[\n)(?P<body>(?:(?P=indent) {4}[A-Za-z_][A-Za-z0-9_]*\(.*\),?\n)+)(?P<tail>(?P=indent)\],)"
)
_PIPELINE_IMPORT = re.compile(r"^from (?P<module>\.base) import (?P<names>[A-Za-z_, ]+)$", re.MULTILINE)


@dataclass(frozen=True)
class SourceSpec:
    """Uma fonte do config: ``Source(Entidade)``, ``Source.each_file(Entidade)`` ou ``Source.service(Servico.metodo, model=Modelo)``."""

    kind: str  # "entity", "each_file" ou "service"
    entity: Optional[str] = None
    method: Optional[str] = None  # o texto de Servico.metodo, para o teste montar a mesma fonte
    model: Optional[str] = None

    def test_source(self) -> Optional[str]:
        """O Source que o teste do step monta (sem client: o teste não toca no lake)."""
        if self.kind == "service":
            if not self.method or not self.model:
                return None
            return f"Source.service({self.method}, model={self.model})"
        if not self.entity:
            return None
        return f"Source.each_file({self.entity})" if self.kind == "each_file" else f"Source({self.entity})"


@dataclass
class PipelineSpec:
    """O que o ``config.py`` declara, lido sem importar nada."""

    lib: Optional[str]
    target_class: Optional[str]
    sources: Dict[str, SourceSpec] = field(default_factory=dict)  # atributo do config → a fonte
    imports: Dict[str, str] = field(default_factory=dict)  # classe → módulo
    originals: Dict[str, str] = field(default_factory=dict)  # apelido do import → nome da classe na lib

    def import_line(self, cls: str) -> str:
        """O import da classe como o config o faz, com o apelido quando há."""
        original = self.originals.get(cls, cls)
        return f"from {self.imports[cls]} import {original}" + (f" as {cls}" if original != cls else "")


def _call_name(node: ast.AST) -> Optional[str]:
    if isinstance(node, ast.Call):
        func = node.func
        if isinstance(func, ast.Name):
            return func.id
        if isinstance(func, ast.Attribute):
            return func.attr
    return None


def _self_attribute(node: ast.AST) -> Optional[str]:
    """``self.pedidos`` → ``"pedidos"``."""
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "self":
        return node.attr
    return None


def _source_spec(call: ast.Call) -> Optional[SourceSpec]:
    """A fonte de ``Source(...)``, ``Source.each_file(...)`` ou ``Source.service(...)``; outra chamada é ``None``."""
    func = call.func
    if isinstance(func, ast.Name) and func.id == "Source":
        kind = "entity"
    elif isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and func.value.id == "Source" \
            and func.attr in ("each_file", "service"):
        kind = func.attr
    else:
        return None
    first = call.args[0] if call.args else None
    if kind == "service":
        model = next((kw.value for kw in call.keywords if kw.arg == "model"), None)
        return SourceSpec(
            kind, method=ast.unparse(first) if first is not None else None,
            model=model.id if isinstance(model, ast.Name) else None,
        )
    return SourceSpec(kind, entity=first.id if isinstance(first, ast.Name) else None)


def read_config(config_file: Path) -> PipelineSpec:
    """Lê fontes, alvo e imports do ``config.py`` de um pipeline (os ``self.<nome> = ...`` do ``__init__``)."""
    try:
        tree = ast.parse(config_file.read_text(encoding="utf-8"), filename=str(config_file))
    except SyntaxError as exc:
        raise DaedalusError(f"config.py tem erro de sintaxe: {exc.msg}.", where=f"{config_file}:{exc.lineno}",
                            code="SYNTAX_ERROR", fix="corrija a linha e rode daedaluspy check",
                            not_done=NOTHING_CREATED) from exc
    spec = PipelineSpec(lib=None, target_class=None)
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            for alias in node.names:
                spec.imports[alias.asname or alias.name] = node.module
                spec.originals[alias.asname or alias.name] = alias.name
            if spec.lib is None and node.module.endswith((".governance.masks", ".tools.logger")):
                spec.lib = node.module.split(".", 1)[0]  # o config importa MaskKey e Logger da lib
        if not isinstance(node, ast.Assign) or len(node.targets) != 1 or not isinstance(node.value, ast.Call):
            continue
        name = _self_attribute(node.targets[0])
        if name is None:
            continue
        call = node.value
        if name == "target" and _call_name(call) == "Target" and call.args:
            arg = call.args[0]
            spec.target_class = arg.id if isinstance(arg, ast.Name) else None
            continue
        source = _source_spec(call)
        if source is not None:
            spec.sources[name] = source
    return spec


class StepGenerator:
    """Cria um step novo num pipeline existente."""

    def __init__(
        self,
        pipeline_dir: Path,
        step_name: str,
        reads: Sequence[str] = (),
        description: Optional[str] = None,
        add_to_flow: bool = True,
        force: bool = False,
    ):
        self.pipeline_dir = Path(pipeline_dir)
        for required in ("config.py", "steps.py", "flowbuilder.py"):
            if not (self.pipeline_dir / required).is_file():
                raise usage(f"'{self.pipeline_dir}' não parece um pipeline: falta {required}.", str(self.pipeline_dir),
                            "daedaluspy ls --resource-type pipeline", "PIPELINE_INVALID")
        self.step = validate_class_name(step_name, "Nome do step")
        self.spec = read_config(self.pipeline_dir / "config.py")
        self.reads = self._reads(reads)
        self.description = description or f"{self.step}: faça uma coisa só e devolva o alvo atualizado."
        if self.step in (*self.spec.imports, "Engine", "PipelineData", "ProcessStep", "Source"):
            raise usage(f"o nome {self.step} já é importado no pipeline; dê outro nome ao step.", self.step,
                        f"daedaluspy create-step {self.pipeline_dir.name} Calcula{self.step}", "NAME_RESERVED")
        if any(ch in self.description for ch in ('"""', "\\")) or not self.description.isprintable() or self.description.endswith('"'):
            raise usage("--description: use uma linha, sem aspas triplas, sem barra invertida e sem aspas no fim.", "--description",
                        '--description "Remove pedidos cancelados"', "TEXT_INVALID")
        self.add_to_flow = add_to_flow
        self.force = force

    def _reads(self, reads: Sequence[str]) -> List[str]:
        names: List[str] = []
        for chunk in reads:
            names.extend(item.strip() for item in chunk.split(",") if item.strip())
        for name in names:
            if name not in self.spec.sources:
                raise usage(
                    f"--reads: fonte '{name}' não existe.{did_you_mean(name, self.spec.sources, 'Fontes')}",
                    f"--reads {name} · {self.pipeline_dir / 'config.py'}",
                    "use uma fonte do config (self.<fonte> = Source(...) no config.py) ou declare a fonte antes",
                    "SOURCE_UNKNOWN",
                )
        return list(dict.fromkeys(names))

    @property
    def _pandas(self) -> bool:
        """O pipeline declara ``Engine.PANDAS``?"""
        return "Engine.PANDAS" in (self.pipeline_dir / "config.py").read_text(encoding="utf-8")

    @property
    def _frame(self) -> str:
        """O tipo do DataFrame do step, com o apelido que o steps.py importa."""
        return "pd.DataFrame" if self._pandas else "pl.DataFrame"

    def _with_frame_import(self, code: str) -> str:
        """O ``import polars as pl`` (ou pandas), quando o steps.py ainda não o tem."""
        line = "import pandas as pd" if self._pandas else "import polars as pl"
        if re.search(rf"^{line}$", code, re.M):
            return code
        first = re.search(r"^(?:import|from) ", code, re.M)
        position = first.start() if first else 0
        return f"{code[:position]}{line}\n{code[position:]}"

    def _step_code(self) -> str:
        init_block = ""
        if self.reads:
            params = ", ".join(f"{name}: Source" for name in self.reads)
            lines = [
                "",
                f"    def __init__(self, {params}) -> None:",
                f"        super().__init__(reads=[{', '.join(self.reads)}])",
                *(f"        self.{name} = {name}" for name in self.reads),
                "",
            ]
            init_block = "\n".join(lines)
        return render(
            "step.py.tmpl", frame=self._frame, step=self.step, description=self.description, init_block=init_block,
            return_expr="data.target",
        )

    def _steps_file_code(self, code: str) -> str:
        """O steps.py com o step novo; importa ``Source`` da lib quando o step recebe fonte."""
        code = self._with_frame_import(code).rstrip() + "\n" + self._step_code()
        if not self.reads:
            return code
        match = _PIPELINE_IMPORT.search(code)
        if match is None:
            raise DaedalusError("steps.py fora do formato gerado: não achei from .base import ...")
        names = {name.strip() for name in match["names"].split(",") if name.strip()}
        if "Source" in names:
            return code
        line = f"from {match['module']} import {', '.join(sorted(names | {'Source'}))}"
        return code[: match.start()] + line + code[match.end():]

    def _test_code(self) -> str:
        lib = self.spec.lib
        target = self.spec.target_class
        if not lib or not target or target not in self.spec.imports:
            raise DaedalusError("config.py fora do formato gerado: não achei o import da lib nem o Target(...).")
        imports = {self.spec.import_line(target)}
        pipeline_names = {"PipelineData", "Engine"} if self._pandas else {"PipelineData"}
        engine, fake = ("engine=Engine.PANDAS, ", 'engine="pandas", ') if self._pandas else ("", "")
        sources, adds = [], []
        for seed, name in enumerate(self.reads, start=2):
            source = self.spec.sources[name]
            built = source.test_source()
            if built is None:
                raise DaedalusError(f"config.py fora do formato gerado: não entendi a fonte '{name}'.")
            pipeline_names.add("Source")
            sources.append(f"    {name} = {built}")
            for cls in (source.entity, source.method.split(".", 1)[0] if source.method else None, source.model):
                if cls and cls in self.spec.imports:
                    imports.add(self.spec.import_line(cls))
            if source.kind == "service":
                imports.add("import pandas as pd" if self._pandas else "import polars as pl")
                adds.append(f"        .add({name}, {self._frame}())  # fonte de serviço: monte aqui o dado de teste")
            else:
                adds.append(f"        .add({name}, {source.entity}.fake({fake}rows=20, seed={seed}))")
        stdlib = sorted(i for i in imports if i.startswith("import "))
        others = sorted(i for i in imports if not i.startswith("import "))
        ordered = [*stdlib, "", *others] if stdlib else others
        ordered += ["", f"from ..base import {', '.join(sorted(pipeline_names))}"]
        for_test = f"PipelineData.for_test({engine}target={target}.fake({fake}rows=20, seed=1))"
        if adds:
            data = "\n".join(["    data = (", f"        {for_test}", *adds, "    )"])
        else:
            data = f"    data = {for_test}"
        return render(
            "step_test.py.tmpl", step=self.step, step_snake=to_snake_case(self.step),
            imports="\n".join(ordered), sources_block="".join(line + "\n" for line in sources), data_block=data,
            step_args=", ".join(f"{name}={name}" for name in self.reads),
        )

    def _flow_code(self, flow: str) -> str:
        imports = _IMPORT_BLOCK.search(flow)
        steps = _STEPS_BLOCK.search(flow)
        if not imports or not steps:
            raise DaedalusError(
                "flowbuilder.py fora do formato gerado (from .steps import (...) e steps=[...] no __init__). "
                "Use --no-flow e adicione o step à mão."
            )
        names = sorted({line.strip().rstrip(",") for line in imports["body"].splitlines()} | {self.step})
        body = "".join(f"    {name},\n" for name in names)
        flow = flow[: imports.start("body")] + body + flow[imports.end("body"):]
        steps = _STEPS_BLOCK.search(flow)
        if steps is None:
            raise DaedalusError("flowbuilder.py: não achei steps=[...] depois de atualizar o import.")
        lines = [line.rstrip(",") + "," for line in steps["body"].splitlines()]
        args = ", ".join(f"{name}=config.{name}" for name in self.reads)
        lines.append(f"{steps['indent']}    {self.step}({args}),")
        return flow[: steps.start("body")] + "\n".join(lines) + "\n" + flow[steps.end("body"):]

    def files(self) -> Dict[Path, str]:
        """O que o ``generate`` grava (steps.py, o teste e o flowbuilder.py), sem escrever nada."""
        steps_file = self.pipeline_dir / "steps.py"
        steps_code = steps_file.read_text(encoding="utf-8")
        if re.search(rf"^class {self.step}\(", steps_code, flags=re.MULTILINE):
            raise DaedalusError(f"O step {self.step} já existe.", where=str(steps_file), code="STEP_EXISTS",
                                fix="escolha outro nome (cada step faz uma coisa só) ou edite o step existente",
                                not_done=NOTHING_CREATED)
        files: Dict[Path, str] = {steps_file: self._steps_file_code(steps_code)}
        files[self.test_file] = self._test_code()
        tests_init = self.pipeline_dir / "tests" / "__init__.py"
        if not tests_init.exists():
            files[tests_init] = '"""Testes do pipeline."""\n'
        if self.add_to_flow:
            flow_file = self.pipeline_dir / "flowbuilder.py"
            files[flow_file] = self._flow_code(flow_file.read_text(encoding="utf-8"))
        return files

    @property
    def test_file(self) -> Path:
        return self.pipeline_dir / "tests" / f"test_{to_snake_case(self.step)}.py"

    def conflicts(self) -> List[Path]:
        """Arquivos que o ``generate`` só sobrescreve com ``force`` (o teste do step, se já existe)."""
        return [self.test_file] if self.test_file.exists() and not self.force else []

    def generate(self) -> List[Path]:
        files = self.files()
        for test_file in self.conflicts():
            raise DaedalusError(f"Já existe: {test_file}.", where=str(test_file), code="FILE_EXISTS",
                                not_done=NOTHING_CREATED, fix="--dry-run mostra o diff; --force sobrescreve o teste")
        write_all(files, force=True)
        return list(files)
