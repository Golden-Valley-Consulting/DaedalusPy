"""
Políticas nativas DPY: estrutura, nomes e contrato do código gerado.

As de governança e privacidade (GOV*, PRIV*) ficam em módulos próprios, registrados
em ``POLICY_MODULES``.
"""
import inspect
import re
from functools import partial
from pathlib import Path
from typing import Any, Callable, List, Optional

from daedaluspy.generators.render import parse_stamp, pipeline_base, stamped
from daedaluspy.generators.upgrade import is_pristine
from daedaluspy.lib_template import PIPELINE_BASE_FILES, TEMPLATE_VERSION
from daedaluspy.policies.base import ERROR, WARN, Finding, Policy

_SNAKE = re.compile(r"^[a-z][a-z0-9_]*$")
_PASCAL = re.compile(r"^[A-Z][A-Za-z0-9]*$")
MAX_EXECUTE_LINES = 20


def _version_tuple(version: str) -> tuple:
    return tuple(int(part) if part.isdigit() else 0 for part in version.split("."))


class TemplateStamp(Policy):
    code = "DPY001"
    severity = ERROR
    description = "Arquivos base da lib existem, têm carimbo, estão na versão do DaedalusPy e não foram editados à mão."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for lib in manifest.libs:
            for relative in lib.missing:
                findings.append(self.finding(
                    f"arquivo base {relative} não existe", lib=lib.name, fix="daedaluspy upgrade",
                ))
            for relative, version in lib.stamps.items():
                if version is None:
                    findings.append(self.finding(
                        f"{relative} sem carimbo (base 1.x)", severity=WARN, lib=lib.name,
                        fix="daedaluspy upgrade --force (regera a base; revise o diff antes)",
                    ))
                elif _version_tuple(version) < _version_tuple(TEMPLATE_VERSION):
                    findings.append(self.finding(
                        f"{relative} na v{version}; o DaedalusPy instalado é v{TEMPLATE_VERSION}",
                        severity=WARN, lib=lib.name, fix="daedaluspy upgrade --dry-run e depois daedaluspy upgrade",
                    ))
                if version is not None and not is_generated(relative, lib.path / relative, stamped):
                    findings.append(self._edited(relative, lib=lib.name))
        for pipeline in manifest.pipelines:
            name = target_lib(pipeline)
            for relative in PIPELINE_BASE_FILES:
                file = pipeline.path / relative
                if name and file.is_file() and not is_generated(relative, file, partial(pipeline_base, name)):
                    findings.append(self._edited(f"{pipeline.name}/{relative}"))
        return findings

    def _edited(self, relative: str, **where: Any) -> Finding:
        return self.finding(
            f"{relative} foi editado à mão: a máscara, o contrato e a gravação podem não ser mais os do DaedalusPy", **where,
            fix="daedaluspy upgrade --dry-run --force mostra o que mudou; leve o seu código para um arquivo da empresa e "
                "rode daedaluspy upgrade --force")


def is_generated(relative: str, file: Path, current: Callable[[str], str]) -> bool:
    """O arquivo base está como o DaedalusPy o gerou? Na versão instalada, igual por inteiro; nas outras, pelo hash."""
    text = file.read_text(encoding="utf-8")
    stamp = parse_stamp(text.split("\n", 1)[0])
    if stamp is None:
        return True  # sem carimbo já tem o próprio achado
    return text == current(relative) if stamp.version == TEMPLATE_VERSION else is_pristine(relative, text, stamp)


def target_lib(pipeline: Any) -> Optional[str]:
    """O nome da lib do pipeline, pelo módulo da entidade alvo."""
    target = getattr(getattr(pipeline, "config", None), "target", None)
    entity = getattr(target, "entity", None)
    return None if entity is None else str(entity.__module__).split(".", 1)[0]


class EntityLoads(Policy):
    code = "DPY002"
    severity = ERROR
    description = "Toda entidade importa e passa na validação da declaração."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for lib in manifest.libs:
            if lib.error:
                findings.append(self.finding(f"a base da lib não importa: {lib.error}", lib=lib.name))
            for entity in lib.entities:
                if entity.error:
                    findings.append(self.finding(entity.error, lib=lib.name, entity=entity.class_name))
        return findings


class EntityNames(Policy):
    code = "DPY003"
    severity = ERROR
    description = "Arquivo da entidade em snake_case e classe em PascalCase."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for entity in manifest.entities:
            if not _SNAKE.match(entity.file.stem):
                findings.append(self.finding(
                    f"arquivo {entity.file.name} fora de snake_case", lib=entity.lib, entity=entity.class_name,
                ))
            if entity.cls is not None and not _PASCAL.match(entity.class_name):
                findings.append(self.finding(
                    f"classe {entity.class_name} fora de PascalCase", lib=entity.lib, entity=entity.class_name,
                ))
        return findings


class EntitySaveBy(Policy):
    code = "DPY004"
    severity = WARN
    description = "Entidade declara save_by (como grava no lake) e Columns tipadas."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for entity in manifest.entities:
            instance = entity.instance
            if instance is None:
                continue
            if instance.is_legacy:
                findings.append(self.finding(
                    "entidade 1.x sem save_by", lib=entity.lib, entity=entity.class_name,
                    fix="declare self.save_by = SaveByDate(date_reference) (ou Datetime, Sufix, File, Table)",
                ))
            binary = not getattr(instance.file_handler, "tabular", True) and not instance.columns()
            if not instance.is_typed() and not binary:  # XML, ZIP e PDF chegam como vieram: sem colunas
                findings.append(self.finding(
                    "Columns sem tipo (texto solto)", lib=entity.lib, entity=entity.class_name,
                    fix='use Column("nome", tipo) em Columns',
                ))
        return findings


class EntityPathDoc(Policy):
    code = "DPY005"
    severity = WARN
    description = "A docstring da entidade mostra o caminho que ela grava de verdade."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for entity in manifest.entities:
            instance = entity.instance
            if instance is None or instance.is_legacy:
                continue
            doc = inspect.getdoc(entity.cls) or ""
            expected = [line.strip() for line in instance.path_doc().splitlines()]
            if not all(line in doc for line in expected):
                findings.append(self.finding(
                    "a docstring não mostra o caminho atual", lib=entity.lib, entity=entity.class_name,
                    fix="cole na docstring:\n             " + "\n             ".join(expected),
                ))
        return findings


class PipelineLoads(Policy):
    code = "DPY006"
    severity = ERROR
    description = "config.py e flowbuilder.py importam e passam na validação."

    def run(self, manifest: Any) -> List[Finding]:
        return [self.finding(p.error, pipeline=p.name) for p in manifest.pipelines if p.error]


class PipelineName(Policy):
    code = "DPY007"
    severity = WARN
    description = "A pasta do pipeline tem o mesmo nome do PipelineConfig.name."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for pipeline in manifest.pipelines:
            if pipeline.config is not None and pipeline.config.name != pipeline.name:
                findings.append(self.finding(
                    f"a pasta se chama {pipeline.name}, mas config.name = {pipeline.config.name!r}",
                    pipeline=pipeline.name, fix="use o mesmo nome [sistema]_[dado]_[camada] nos dois",
                ))
        return findings


class StepInFlow(Policy):
    code = "DPY008"
    severity = WARN
    description = "Todo step declarado em steps.py está no FlowBuilder."

    def run(self, manifest: Any) -> List[Finding]:
        return [
            self.finding("step fora do FlowBuilder (nunca roda)", pipeline=p.name, step=s.name,
                         fix=f"acrescente {s.name}() em steps = (...) ou apague a classe")
            for p in manifest.pipelines for s in p.steps if not s.in_flow
        ]


class StepSize(Policy):
    code = "DPY009"
    severity = WARN
    description = f"execute() com até {MAX_EXECUTE_LINES} linhas: um step faz uma coisa só."

    def run(self, manifest: Any) -> List[Finding]:
        return [
            self.finding(f"execute() com {s.execute_lines} linhas (limite {MAX_EXECUTE_LINES})",
                         pipeline=p.name, step=s.name, fix="divida em dois steps com 'daedaluspy create-step'")
            for p in manifest.pipelines for s in p.steps if s.execute_lines > MAX_EXECUTE_LINES
        ]


def _graph(manifest: Any) -> Any:
    from daedaluspy.project.graph import ProjectGraph  # import tardio: o grafo depende do manifest

    return ProjectGraph.from_manifest(manifest)


class GraphCycle(Policy):
    code = "DPY010"
    severity = ERROR
    description = "O grafo de entidades e pipelines não tem ciclo (a ordem de execução existe)."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for cycle in _graph(manifest).cycles():
            path = " → ".join([*cycle, cycle[0]])
            pipelines = [node for node in cycle if node in {p.name for p in manifest.pipelines}]
            findings.append(self.finding(
                f"ciclo no grafo: {path}", pipeline=pipelines[0] if pipelines else None,
                fix="um pipeline não pode ler, direta ou indiretamente, a entidade que ele mesmo grava",
            ))
        return findings


class SingleProducer(Policy):
    code = "DPY011"
    severity = ERROR
    description = "Cada entidade é gravada por um pipeline só (alvo único, linhagem sem ambiguidade)."

    def run(self, manifest: Any) -> List[Finding]:
        graph = _graph(manifest)
        findings = []
        for entity_id in sorted(graph.entities):
            producers = graph.producers(entity_id)
            if len(producers) > 1:
                findings.append(self.finding(
                    f"{entity_id} é gravada por {len(producers)} pipelines: {', '.join(producers)}",
                    entity=graph.entities[entity_id].class_name,
                    fix="deixe um pipeline como dono do alvo; os outros gravam entidades próprias",
                ))
        return findings


class UnreadableFolder(Policy):
    code = "DPY012"
    severity = WARN
    description = "Toda pasta do projeto pôde ser listada (pasta sem permissão esconderia libs e pipelines do check)."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for folder in getattr(manifest, "unreadable", ()):
            try:
                where = folder.resolve().relative_to(manifest.root).as_posix()
            except ValueError:
                where = str(folder)
            findings.append(self.finding(
                "pasta que não pôde ser listada (sem permissão de leitura): libs e pipelines dentro dela não foram conferidos",
                file=where, fix=f"dê permissão de leitura (chmod u+rx {where}) ou tire a pasta do projeto",
            ))
        return findings


POLICIES = (
    TemplateStamp,
    EntityLoads,
    EntityNames,
    EntitySaveBy,
    EntityPathDoc,
    PipelineLoads,
    PipelineName,
    StepInFlow,
    StepSize,
    GraphCycle,
    SingleProducer,
    UnreadableFolder,
)

__all__ = ["MAX_EXECUTE_LINES", "POLICIES"]
