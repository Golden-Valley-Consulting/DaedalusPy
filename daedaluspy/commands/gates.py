"""
Portões que rodam antes de executar pipelines: o ``check`` do ``build`` e o dono das
entidades (GOV-01, GOV-02) no ``build``, no ``run`` e no ``backfill``.

GOV-01 e GOV-02 são aviso no ``check``: o primeiro check de um pipeline novo sai verde
(CRT-05). Quem grava cobra: o alvo ou uma entidade que o pipeline lê sem domínio, dono e
steward (e, na model, sem ``certified_by``) para o comando com saída 3 antes de rodar
qualquer coisa, em qualquer ambiente.

A regra é uma só, da lib gerada (``<lib>/governance/types.py``): ``owner_scope`` diz quais
entidades o pipeline cobra (o alvo e as fontes de entidade, ``Source(...)`` e
``Source.each_file(...)``; fonte de serviço, ``Source.service``, não é entidade e não tem
dono a cobrar) e ``ownership_gaps`` diz o que falta em cada uma. O ``FlowBuilder.run`` e o
``save()`` da lib, que rodam em produção pelo ``main`` gerado sem o daedaluspy, usam as
mesmas duas funções: o CLI e o ``main`` param nos mesmos casos.
"""
from dataclasses import replace
from typing import Any, Dict, List, Set

from daedaluspy.commands.base import EXIT_CONTRACT, CommandResult, ErrorInfo
from daedaluspy.policies import ERROR, Finding, default_registry
from daedaluspy.policies.gov import OWNERSHIP_CODES, pipeline_owner_findings
from daedaluspy.project.project import Project
from daedaluspy.project.runner import FAILED, NodeResult, RunSession

NOTHING_RAN = "Nada foi executado nem gravado."


def scope_findings(project: Project, findings: List[Finding], pipelines: List[str]) -> List[Finding]:
    """Achados dos objetos da seleção: os pipelines, as entidades que eles leem e gravam e as libs."""
    graph = project.graph
    entities: Set[str] = set()
    for name in pipelines:
        for node_id in graph.parents(name) + graph.children(name):
            info = graph.entities.get(node_id)
            entities.add(info.class_name if info is not None else node_id.rpartition(".")[2])
    kept = []
    for finding in findings:
        if finding.pipeline is not None:
            if finding.pipeline in pipelines:
                kept.append(finding)
        elif finding.entity is None or finding.entity in entities:
            kept.append(finding)
    return kept


def as_error(finding: Finding) -> Finding:
    """O mesmo achado com severidade de erro (``--warn-error`` e falta de dono no build)."""
    return replace(finding, severity=ERROR)


def check_gate(project: Project, pipelines: List[str], warn_error: bool = False) -> List[Finding]:
    """
    Roda as políticas (nativas e da lib) e devolve os achados da seleção. Política que quebra
    vira erro. Falta de dono (GOV-01, GOV-02) é erro aqui, com o escopo de ``owner_findings``:
    o build grava.
    """
    registry = default_registry().with_lib_policies(project.manifest)
    findings = [f for f in scope_findings(project, registry.run(project.manifest), pipelines)
                if f.code not in OWNERSHIP_CODES]
    return [as_error(f) if warn_error else f for f in findings] + owner_findings(project, pipelines)


def owner_findings(project: Project, pipelines: List[str]) -> List[Finding]:
    """
    GOV-01 e GOV-02 das entidades que os pipelines cobram, como erro (saída 3): o alvo e as fontes
    de entidade de cada um (``owner_scope`` da lib), sem repetir a mesma entidade.
    """
    found: Dict[str, Finding] = {}
    for name in pipelines:
        info = project.graph.pipelines.get(name)
        if info is None or info.config is None:
            continue  # pipeline que não carregou já é erro do check (DPY)
        for finding in pipeline_owner_findings(project.manifest, info.config):
            found.setdefault(f"{finding.object}|{finding.code}|{finding.message}", as_error(finding))
    return list(found.values())


def owner_error(findings: List[Finding], command: str) -> ErrorInfo:
    """
    O erro em quatro partes de quem roda ou grava dado de entidade sem dono (``OWNER_MISSING``).

    Este texto não passa pelo ``scrub_text``, de propósito: ele é montado só com o que vem do
    código, e o scrub estragaria a correção (o exemplo ``caixa-do-grupo@empresa.com.br`` é texto
    do produto, não dado). Entram aqui: o nome do comando, o código da política, ``lib.Entidade``,
    ``arquivo:linha`` da declaração e a correção fixa de ``ownership_gaps``. Campo novo nesta
    mensagem precisa vir do código, nunca do dado, do ambiente, da data ou de outra entrada de
    runtime; ``test_owner_missing_message_is_built_only_from_code`` trava isso.
    """
    objects = sorted({f.object or "?" for f in findings})
    codes = "/".join(sorted({f.code for f in findings}))
    first = sorted(findings, key=lambda f: (f.object or "", f.code, f.line or 0))[0]
    where = f"{first.file}:{first.line}" if first.file and first.line else (first.file or first.object)
    return ErrorInfo(
        message=(f"{len(objects)} entidade(s) sem dono na seleção ({codes}): {', '.join(objects)}. "
                 f"O {command} não roda pipeline que lê ou grava entidade sem domínio, dono e steward."),
        exit_code=EXIT_CONTRACT, where=where, fix=first.fix, not_done=NOTHING_RAN, code="OWNER_MISSING",
    )


def owner_warning(findings: List[Finding], command: str) -> str:
    """Aviso de quem não grava (``run --until``, ``backfill --dry-run``) sobre a falta de dono na seleção."""
    objects = ", ".join(sorted({f.object or "?" for f in findings}))
    return (f"{objects} sem dono (GOV-01/GOV-02): o {command} não grava nada, mas run, build e backfill "
            "saem com 3 até declarar domínio, dono e steward.")


def owner_blocked(session: RunSession, findings: List[Finding], command: str, label: str,
                  warnings: List[str], data: Dict[str, Any]) -> CommandResult:
    """
    Resultado do ``run``/``backfill`` parado pela falta de dono: grava ``run_results.json`` com
    o nó ``governança`` FALHOU (saída 3) e devolve os achados e o erro em quatro partes.
    """
    text = "\n".join(f.format() for f in findings)
    session.add(NodeResult("governança", "project", "check", label, FAILED, EXIT_CONTRACT,
                           message=f"{len(findings)} falta(s) de dono na seleção", text=text,
                           fix=findings[0].fix if findings else None))
    session.write()
    return CommandResult(
        message=text, exit_code=EXIT_CONTRACT, warnings=warnings, errors=[owner_error(findings, command)],
        data={**data, "run_results_path": str(session.path), "status": session.status(),
              "findings": [f.to_dict() for f in findings], "results": [r.to_dict() for r in session.results]},
    )


__all__ = [
    "NOTHING_RAN", "as_error", "check_gate", "owner_blocked", "owner_error", "owner_findings", "owner_warning",
    "scope_findings",
]
