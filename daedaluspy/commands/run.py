"""
Comando run: roda um ou vários pipelines para uma data, na ordem do grafo, e grava
``.daedaluspy/run_results.json`` sempre (também em falha e em Ctrl-C).

``run <pipeline> --date D`` roda um pipeline; ``--until Step`` roda até o step e mostra
uma amostra mascarada sem gravar; ``--file nome`` (arquivo a arquivo) processa um
arquivo mesmo que o controle diga que ele já passou. ``run --select ... --date D`` roda
vários: entidade selecionada vale pelo pipeline que a produz, e quem depende de um
pipeline que falhou fica PULADO.

Antes de rodar, o dono: se um alvo selecionado ou uma entidade que ele lê não tem domínio,
dono e steward (GOV-01, GOV-02), o run sai com 3 e não executa nada. O ``--until``, que
não grava, só avisa.
"""
import argparse
from datetime import date
from typing import Any, List, Optional, Tuple

from daedaluspy._validation import DaedalusError, describe_exception, did_you_mean
from daedaluspy.commands.base import (
    EXIT_USAGE,
    Command,
    CommandResult,
    ErrorInfo,
    arg,
)
from daedaluspy.commands.common import (
    add_project_argument,
    add_select_arguments,
    load_project,
    parse_date,
    selection_args,
)
from daedaluspy.commands.gates import owner_blocked, owner_findings, owner_warning
from daedaluspy.lib_template.tools.text import plural
from daedaluspy.project.artifacts import current_invocation
from daedaluspy.project.failures import FailureAdvisor
from daedaluspy.project.graph import GraphCycle
from daedaluspy.project.project import Project
from daedaluspy.project.runner import FAILED, SKIPPED, STATUS_PT, NodeResult, Runner, RunSession, exit_code_for

PREVIEW_ROWS = 10


def ordered_pipelines(project: Project, parts: List[str], exclude: Any) -> Tuple[List[str], List[str]]:
    """Pipelines da seleção, em ordem topológica, e os avisos (entidade sem produtor)."""
    selection = project.select(parts, exclude, default_all=False)
    pipelines, warnings = project.graph.pipelines_for(selection.nodes)
    if selection.exclude:  # a entidade que ficou na seleção traria de volta o pipeline excluído, que a grava
        left_out = set(project.graph.pipelines_for(project.selector.evaluate(selection.exclude))[0])
        pipelines = [name for name in pipelines if name not in left_out]
    if not pipelines:
        raise DaedalusError(
            f"a seleção '{selection.select}'" + (f" menos '{selection.exclude}'" if selection.exclude else "")
            + " não tem pipeline para rodar.", exit_code=EXIT_USAGE,
            code="SELECTOR_NO_PIPELINE", fix="daedaluspy ls --select type:pipeline",
        )
    try:
        return project.graph.order(pipelines), warnings
    except GraphCycle as exc:
        cycles = "; ".join(" → ".join(c) for c in exc.cycles) or str(exc)
        raise DaedalusError(f"o grafo tem ciclo: {cycles}.", exit_code=3, code="GRAPH_CYCLE",
                            fix="daedaluspy check (DPY010 mostra o ciclo)") from exc


def _not_done(result: NodeResult) -> Optional[str]:
    if result.phase == "test":
        return "O teste só lê: nada foi gravado no lake."
    if result.phase != "run":
        return None
    files = (result.run or {}).get("files") or []
    if any(f.get("output_path") for f in files if f.get("status") != "success"):
        return "A saída nova foi gravada, mas a antiga do mesmo arquivo continua no lake: rode de novo para apagá-la."
    written = [f for f in files if f.get("status") == "success"]
    if written:
        return (f"Os {len(written)} arquivo(s) que passaram foram gravados e estão no controle; "
                "o que falhou não gravou nada.")
    return "Nada foi gravado no alvo deste nó."


def node_errors(session: RunSession) -> List[ErrorInfo]:
    """Um erro em quatro partes por nó que falhou (vai para o stderr)."""
    errors = []
    for result in session.results:
        if result.status != FAILED:
            continue
        first = (result.message or "falhou").splitlines()[0]
        errors.append(ErrorInfo(
            message=f"{result.node} ({result.phase}, {result.date_reference}): {first}",
            exit_code=result.exit_code, where=result.where or result.node, fix=result.fix,
            not_done=_not_done(result), code="NODE_FAILED",
        ))
    return errors


def format_session(session: RunSession, single: bool) -> str:
    lines: List[str] = []
    total = len({(r.node, r.date_reference) for r in session.results if r.type == "pipeline"})
    seen = 0
    for result in session.results:
        if result.type == "pipeline":
            seen += 1
            if not single:
                lines.append(f"[{seen}/{total}] {result.node} · {result.date_reference} · {STATUS_PT[result.status]}"
                             + (f": {result.reason}" if result.status == SKIPPED else ""))
        if result.text:
            lines.append(result.text)
        elif result.status == FAILED and result.type == "pipeline":
            lines.append(f"  FALHOU: {result.message}")
    if session.path is not None:
        lines.append(f"{session.summary_line()} · {session.path}")
    return "\n".join(lines)


def _shown_file_arg(name: Optional[str], project: Project, pipelines: List[str]) -> Optional[str]:
    """
    O ``--file`` como fica nos args do ``run_results.json``: o nome digitado pode ser o de origem, com
    nome de pessoa ou CPF, então só fica se é o nome de uma saída (``<filename>_<timestamp>.<extensão>``
    do alvo ou da fonte de arquivos do pipeline); senão, ``***``. O arquivo processado aparece em
    ``files`` com o nome da saída.
    """
    if not name:
        return name
    for pipeline in pipelines:
        config = getattr(project.pipeline(pipeline), "config", None)
        entities = [config.target.entity] if config is not None else []
        entities += [s.entity for s in getattr(config, "sources", {}).values() if getattr(s, "entity", None) is not None]
        for entity in entities:
            try:
                if entity.sample().is_output_name(name):
                    return name
            except Exception:  # noqa: S112 - lib anterior (sem is_output_name) ou entidade que não monta: ***
                continue
    return "***"


class RunCommand(Command):
    name = "run"
    help = "Roda um ou vários pipelines para uma data, na ordem do grafo, e grava o run_results.json"
    examples = (
        "daedaluspy run vendas_venda_cliente_clear --date 2026-12-18",
        "daedaluspy run vendas_venda_cliente_clear --date 2026-12-18 --until AdicionaCliente --limit 20",
        "daedaluspy run --select tag:diario --date 2026-12-18",
        "daedaluspy run --select +ReceitaMensal --date 2026-12-18 --fail-fast",
        "daedaluspy run fiscal_item_nota_fiscal_clear --date 2026-12-18 --file nfe_000131.xml",
        "daedaluspy run fiscal_item_nota_fiscal_clear --date 2026-12-18 --file item_nota_fiscal_20261218T101500000000Z.parquet",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("pipeline", nargs="?", help="Pipeline (ou entidade: roda o pipeline que a produz)")
        add_select_arguments(parser)
        parser.add_argument("--date", required=True, help="Data de referência, AAAA-MM-DD (obrigatória)")
        parser.add_argument("--until", help="Roda até este step e mostra uma amostra mascarada, sem gravar")
        parser.add_argument("--limit", type=int, default=PREVIEW_ROWS, help="Linhas da amostra do --until (padrão: 10)")
        parser.add_argument("--file", help="Arquivo a arquivo: processa só este arquivo da data (o nome no raw "
                                           "ou o nome da saída, <filename>_<timestamp>.<extensão>)")
        parser.add_argument("--fail-fast", dest="fail_fast", action="store_true", help="Para no primeiro pipeline que falhar")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        day = parse_date(arg(args, "date"))
        parts = selection_args(args, "pipeline")
        if not parts:
            raise DaedalusError("informe o pipeline ou --select.", exit_code=EXIT_USAGE, code="USAGE",
                                fix="daedaluspy run <pipeline> --date AAAA-MM-DD")
        limit = arg(args, "limit", PREVIEW_ROWS)
        if limit is not None and limit < 1:
            raise DaedalusError("--limit deve ser 1 ou mais.", exit_code=EXIT_USAGE, code="USAGE")
        project = load_project(args)
        pipelines, warnings = ordered_pipelines(project, parts, arg(args, "exclude"))
        project.write_manifest()
        single_only = [flag for flag in ("until", "file") if arg(args, flag)]
        if single_only and len(pipelines) != 1:
            raise DaedalusError(f"--{single_only[0]} vale para um pipeline só; a seleção tem {len(pipelines)}.",
                                exit_code=EXIT_USAGE, code="USAGE")
        session = RunSession(project, "run", {
            "select": " ".join(parts), "exclude": " ".join(arg(args, "exclude") or []), "date": day.isoformat(),
            "until": arg(args, "until"), "file": _shown_file_arg(arg(args, "file"), project, pipelines),
        })
        ungoverned = owner_findings(project, pipelines)
        if ungoverned and arg(args, "until"):  # o --until não grava: mostra a amostra e avisa
            warnings = warnings + [owner_warning(ungoverned, "run --until")]
        elif ungoverned:
            return owner_blocked(session, ungoverned, "run", day.isoformat(), warnings, {"pipelines": pipelines})
        runner = Runner(project, session, fail_fast=arg(args, "fail_fast", False),
                        invocation_id=current_invocation().invocation_id)
        with project.importable():
            try:
                if arg(args, "until"):
                    return self._until(project, session, pipelines[0], arg(args, "until"), day, limit, warnings)
                if arg(args, "file"):
                    runner.run_pipeline(pipelines[0], day, file=arg(args, "file"))
                else:
                    runner.run_many(pipelines, day)
            finally:
                session.write()
        return CommandResult(
            message=format_session(session, single=len(pipelines) == 1),
            data={"run_results_path": str(session.path), "status": session.status(), "summary": session.summary(),
                  "pipelines": pipelines, "results": [r.to_dict() for r in session.results]},
            exit_code=session.exit_code, warnings=warnings, errors=node_errors(session),
        )

    @staticmethod
    def _until(project: Project, session: RunSession, name: str, until: str, day: date, limit: int,
               warnings: List[str]) -> CommandResult:
        """Roda até o step e mostra a amostra mascarada. Não grava nada no lake."""
        info = project.pipeline(name)
        if info.flow is None:
            raise DaedalusError(f"o pipeline {name} não carregou: {info.error}", code="PIPELINE_BROKEN",
                                fix=f"daedaluspy check {name}")
        names = [step.name for step in info.flow.steps]
        if until not in names:
            raise DaedalusError(f"o step '{until}' não está em {name}.{did_you_mean(until, names, 'Steps')}",
                                exit_code=EXIT_USAGE, code="STEP_UNKNOWN", fix=f"daedaluspy check {name}")
        flow = project.connected_flow(name)
        flow.invocation_id = current_invocation().invocation_id
        try:
            data = flow.run_until(until, day)
            target = RunCommand._sample(flow, data, limit)
        except KeyboardInterrupt:
            session.interrupted = True
            raise
        except Exception as exc:  # o resultado de cada step já foi registrado; mostra e sai com o código certo
            code = exit_code_for(exc)
            advice = FailureAdvisor(project, name, day, until=until).advise(exc)
            lines = [r.format() for r in flow.results] + [f"FALHOU: {describe_exception(exc)}"]
            session.add(NodeResult(name, "pipeline", "until", day.isoformat(), FAILED, code,
                                   message=describe_exception(exc), fix=advice.fix, where=advice.where,
                                   text="\n".join(lines), run={"results": [r.to_dict() for r in flow.results]}))
            return CommandResult(message="\n".join(lines), exit_code=code, warnings=warnings,
                                 data={"until": until, "results": [r.to_dict() for r in flow.results]},
                                 errors=node_errors(session))
        from daedaluspy.project.reader import masked_preview  # pessoal e fora do contrato saem *** (AUD-20)

        shown = masked_preview(target, info.config.target.entity, limit)
        preview = shown.frame
        warnings.extend(w for w in shown.warnings if w not in warnings)
        lines = [f"{name} · {day.isoformat()} · até {until} (nada gravado)"]
        lines.extend(r.format() for r in flow.results)
        lines.append(preview.to_string())
        session.add(NodeResult(name, "pipeline", "until", day.isoformat(), "success", 0,
                               message=f"amostra de {plural(len(preview), 'linha')}, nada gravado",
                               run={"results": [r.to_dict() for r in flow.results]}))
        return CommandResult(
            message="\n".join(lines), warnings=warnings,
            data={"until": until, "results": [r.to_dict() for r in flow.results], "preview_rows": len(preview),
                  "preview": preview.astype(str).to_dict(orient="records")},
        )

    @staticmethod
    def _sample(flow: Any, data: Any, limit: int) -> Any:
        """As primeiras linhas do alvo. O erro da conta do Spark, que só roda aqui, sai sem o valor do dado."""
        rows = limit or len(data.target)
        if hasattr(flow, "_sample"):
            return flow._sample(data, rows)
        engine = flow._engine  # base de antes da 2.3; na de antes da 2.2 o motor só entrega o alvo inteiro, em pandas
        try:
            return engine.head(data.target, rows) if hasattr(engine, "head") else engine.to_pandas(data.target)
        except Exception as exc:
            raise RuntimeError(f"amostra não calculada: {type(exc).__name__}; o texto da exceção não é mostrado (pode ter "
                               "valor do dado). Rode daedaluspy upgrade para ver a linha do step") from None


def register(subparsers: Any) -> None:
    RunCommand.register(subparsers)
