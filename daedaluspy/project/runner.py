"""
Execução de vários pipelines em ordem de dependência (``run``, ``build``, ``backfill``).

O ``Runner`` chama o código da lib e dos pipelines (o ``FlowBuilder.run`` de cada um)
na ordem topológica do grafo. Se um nó falha, os dependentes ficam ``skipped`` com o
motivo e os independentes seguem. ``RunSession`` junta os resultados e grava
``run_results.json`` sempre: no fim, em falha e em Ctrl-C.
"""
import json
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set

from daedaluspy._validation import (
    EXIT_CONTRACT,
    EXIT_FAILURE,
    EXIT_INTERRUPTED,
    EXIT_OK,
    EXIT_USAGE,
    DaedalusError,
    combine_exit_codes,
    describe_exception,
)
from daedaluspy.lib_template.tools.text import plural
from daedaluspy.project.artifacts import run_results_dir, write_artifact
from daedaluspy.project.failures import FailureAdvisor
from daedaluspy.project.graph import ProjectGraph
from daedaluspy.project.monitoring import archive_run
from daedaluspy.project.project import Project
from daedaluspy.project.reader import layout_of, partition_path, read_entity

RUN_RESULTS_FILE = "run_results.json"

SUCCESS = "success"
WARN = "warn"
FAILED = "failed"
SKIPPED = "skipped"
INTERRUPTED = "interrupted"
STATUS_PT = {SUCCESS: "OK", WARN: "AVISO", FAILED: "FALHOU", SKIPPED: "PULADO", INTERRUPTED: "INTERROMPIDO"}

_CONTRACT_ERRORS = {"ContractError", "DataCheckFailed"}
_USAGE_ERRORS = {"UnknownFile", "MissingDateReference"}


def exit_code_for(exc: BaseException) -> int:
    """Código de saída de uma exceção da lib (as classes vêm da lib do usuário: compara pelo nome)."""
    code = getattr(exc, "exit_code", None)
    if isinstance(code, int) and code:
        return code
    names = {cls.__name__ for cls in type(exc).__mro__}
    cause = getattr(exc, "cause", None)
    if cause is not None:
        names |= {cls.__name__ for cls in type(cause).__mro__}
    if names & _USAGE_ERRORS:
        return EXIT_USAGE
    if names & _CONTRACT_ERRORS:
        return EXIT_CONTRACT
    return EXIT_FAILURE


@dataclass
class NodeResult:
    """O que aconteceu com um nó numa fase (``run``, ``test`` ou ``until``) e numa data."""

    node: str
    type: str
    phase: str
    date_reference: Optional[str]
    status: str
    exit_code: int = EXIT_OK
    duration_s: float = 0.0
    message: str = ""
    reason: Optional[str] = None
    fix: Optional[str] = None
    run: Optional[Dict[str, Any]] = None
    report: Optional[Dict[str, Any]] = None
    text: str = ""  # saída humana do nó (linhas do run ou das regras)
    where: Optional[str] = None  # caminho ou objeto onde falhou (partição lida, no test)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "node": self.node, "type": self.type, "phase": self.phase, "date_reference": self.date_reference,
            "status": self.status, "exit_code": self.exit_code, "duration_s": round(self.duration_s, 4),
            "message": self.message, "reason": self.reason, "fix": self.fix, "where": self.where, "run": self.run,
            "report": self.report,
        }


QUALITY_FILE = "quality.json"


@dataclass
class RunSession:
    """Resultados de uma chamada do CLI; grava ``run_results.json`` com ``write()``."""

    project: Project
    command: str
    args: Dict[str, Any] = field(default_factory=dict)
    results: List[NodeResult] = field(default_factory=list)
    started: float = field(default_factory=time.perf_counter)
    interrupted: bool = False
    path: Optional[Path] = None

    def add(self, result: NodeResult) -> NodeResult:
        self.results.append(result)
        return result

    @property
    def exit_code(self) -> int:
        codes = [r.exit_code for r in self.results]
        if self.interrupted:
            codes.append(EXIT_INTERRUPTED)
        return combine_exit_codes(codes)

    def summary(self) -> Dict[str, int]:
        count = {key: 0 for key in ("ok", "warn", "error", "skipped")}
        for result in self.results:
            if result.status == SUCCESS:
                count["ok"] += 1
            elif result.status == WARN:
                count["warn"] += 1
            elif result.status == SKIPPED:
                count["skipped"] += 1
            else:
                count["error"] += 1
        return count

    def status(self) -> str:
        if self.interrupted:
            return INTERRUPTED
        return SUCCESS if self.exit_code == EXIT_OK else FAILED

    def write(self) -> Path:
        payload = {
            "command": self.command,
            "args": self.args,
            "status": self.status(),
            "exit_code": self.exit_code,
            "elapsed_s": round(time.perf_counter() - self.started, 4),
            "summary": self.summary(),
            "results": [r.to_dict() for r in self.results],
        }
        self.path = write_artifact(run_results_dir(self.project.root), RUN_RESULTS_FILE, payload)
        self._remember_quality(self.path.parent)
        return self.path

    def _remember_quality(self, folder: Path) -> None:
        """
        A última medição de cada entidade em ``quality.json``: o ``run_results.json`` só guarda a última chamada, e a
        nota de qualidade precisa das anteriores. Só contagens, sem a amostra das linhas.
        """
        tested = {r.node: r for r in self.results if r.phase == "test" and isinstance(r.report, dict) and "results" in r.report}
        if not tested:
            return
        path = folder / QUALITY_FILE
        try:
            known = json.loads(path.read_text(encoding="utf-8"))["entities"] if path.is_file() else {}
        except (ValueError, KeyError, TypeError):  # arquivo quebrado: começa de novo, sem parar o comando
            known = {}
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for node, result in tested.items():
            report = dict(result.report or {})
            report["results"] = [{k: v for k, v in item.items() if k != "sample"} for item in report["results"]]
            known[node] = {"measured_at": now, "date_reference": result.date_reference, "report": report}
        write_artifact(folder, QUALITY_FILE, {"entities": dict(sorted(known.items()))})

    def summary_line(self) -> str:
        s = self.summary()
        return f"OK={s['ok']} AVISO={s['warn']} ERRO={s['error']} PULADO={s['skipped']}"


class Runner:
    """Roda pipelines (e o teste do alvo, no ``build``) na ordem do grafo, pulando dependentes de falha."""

    def __init__(self, project: Project, session: RunSession, fail_fast: bool = False, warn_error: bool = False,
                 invocation_id: str = "", on_result: Optional[Callable[[NodeResult], None]] = None):
        self.project = project
        self.graph: ProjectGraph = project.graph
        self.session = session
        self.fail_fast = fail_fast
        self.warn_error = warn_error
        self.invocation_id = invocation_id
        self.on_result = on_result

    # --- um pipeline -----------------------------------------------------------------
    def _flow(self, name: str) -> Any:
        flow = self.project.connected_flow(name, run_results_dir(self.project.root) / "pipelines" / name)
        if flow is None:
            return None
        flow.invocation_id = self.invocation_id or flow.invocation_id
        return flow

    def run_pipeline(self, name: str, day: date, file: Optional[str] = None) -> NodeResult:
        """Roda o pipeline e guarda o run no histórico do painel (``pipelines/<nome>/history/``)."""
        try:
            return self._run_pipeline(name, day, file)
        finally:
            archive_run(run_results_dir(self.project.root) / "pipelines" / name)

    def _run_pipeline(self, name: str, day: date, file: Optional[str] = None) -> NodeResult:
        started = time.perf_counter()
        try:  # o CLI monta os clientes antes do run, como o main: conexão que não abre falha aqui
            flow = self._flow(name)
        except KeyboardInterrupt:
            self.session.interrupted = True
            raise
        except Exception as exc:
            return self.record(NodeResult(
                name, "pipeline", "run", day.isoformat(), FAILED, exit_code_for(exc), time.perf_counter() - started,
                message=describe_exception(exc), fix=getattr(exc, "fix", None) or "daedaluspy doctor --connection",
            ))
        if flow is None:
            error = self.project.pipeline(name).error
            return self.record(NodeResult(
                name, "pipeline", "run", day.isoformat(), FAILED, EXIT_FAILURE, message=f"não carregou: {error}",
                fix=f"daedaluspy check {name}",
            ))
        try:
            result = flow.run(day, file=file) if file is not None else flow.run(day)
        except KeyboardInterrupt:
            self.session.interrupted = True
            self.record(NodeResult(name, "pipeline", "run", day.isoformat(), INTERRUPTED, EXIT_INTERRUPTED,
                                    time.perf_counter() - started, "interrompido (Ctrl-C)"))
            raise
        except Exception as exc:  # falha do pipeline: registra, e os dependentes ficam pulados
            run_result = getattr(exc, "run_result", None)
            advice = FailureAdvisor(self.project, name, day, file=file).advise(exc, run_result)
            return self.record(NodeResult(
                name, "pipeline", "run", day.isoformat(), FAILED, exit_code_for(exc), time.perf_counter() - started,
                message=(run_result.error if run_result is not None else None) or describe_exception(exc),
                fix=advice.fix, where=advice.where, run=run_result.to_dict() if run_result is not None else None,
                text=run_result.format() if run_result is not None else "",
            ))
        return self.record(NodeResult(
            name, "pipeline", "run", day.isoformat(), SUCCESS, EXIT_OK, time.perf_counter() - started,
            message=f"{plural(result.rows_written, 'linha')} em {result.target_path or result.target_entity}",
            run=result.to_dict(), text=result.format(),
        ))

    # --- teste do dado gravado ------------------------------------------------------------
    def test_target(self, pipeline: str, day: date, run: Optional[Dict[str, Any]]) -> NodeResult:
        """Teste do alvo no ``build``: no arquivo a arquivo, só os arquivos que este run gravou."""
        started = time.perf_counter()
        entity_id = self.graph.target_of(pipeline) or "?"
        info = self.project.pipeline(pipeline)
        target = info.config.target
        try:
            client = self.project.storage_client(target.entity)
            entity = target.entity_for(day)
        except KeyboardInterrupt:
            self.session.interrupted = True
            raise
        except Exception as exc:  # conexão ou entidade não montou: falha de execução
            return self.record(NodeResult(
                entity_id, "entity", "test", day.isoformat(), FAILED, exit_code_for(exc), time.perf_counter() - started,
                message=describe_exception(exc), fix=f"daedaluspy check {pipeline}",
            ))
        files: Optional[List[str]] = None
        if layout_of(entity) == "file":
            files = [
                Path(f["output_path"]).name
                for f in (run or {}).get("files", []) if f.get("status") == "success" and f.get("output_path")
            ]
            if not files:
                return self.record(NodeResult(entity_id, "entity", "test", day.isoformat(), SUCCESS, EXIT_OK,
                                               time.perf_counter() - started, "nenhum arquivo novo para testar"))
        return self.test_entity(entity_id, entity, client, day.isoformat(), files=files, started=started)

    def test_entity(self, entity_id: str, entity: Any, client: Any, label: str, files: Optional[List[str]] = None,
                    all_rules: bool = False, started: Optional[float] = None,
                    show_args: Optional[str] = None) -> NodeResult:
        """
        Lê o dado gravado pelo ``read_data_by_*`` (regra de coluna pessoal roda no valor aberto,
        dentro da leitura) e roda ``validate`` no DataFrame mascarado. Regra ``error`` que falha:
        exit 3; aviso também, com ``warn_error``. Partição ausente: exit 1 com o caminho.
        Não grava nada no lake. ``all_rules`` mostra todas as regras (o ``test``); sem ele,
        só as que falharam (o ``build``).
        """
        started = time.perf_counter() if started is None else started
        show = f"daedaluspy show {entity_id} {show_args or '--date ' + label}"
        try:
            read = read_entity(entity, client, self.project.mask_key_for(entity), files)
            if not read.tabular:
                return self.record(NodeResult(
                    entity_id, "entity", "test", label, SKIPPED, EXIT_OK, time.perf_counter() - started,
                    message="pulado", reason=f"{', '.join(read.paths)} não é tabular: não há regra para rodar",
                    where=read.paths[0] if read.paths else None,
                ))
            report = entity.validate(read.frame)
        except KeyboardInterrupt:
            self.session.interrupted = True
            raise
        except DaedalusError as exc:  # partição ausente ou sem chave de máscara: exit 1 com o caminho
            return self.record(NodeResult(
                entity_id, "entity", "test", label, FAILED, exc.exit_code, time.perf_counter() - started,
                message=exc.message, fix=exc.fix, where=exc.where, text=f"  test      {entity_id:<28}FALHOU: {exc.message}",
            ))
        except Exception as exc:  # leitura ou validação quebrou: falha de execução
            return self.record(NodeResult(
                entity_id, "entity", "test", label, FAILED, exit_code_for(exc), time.perf_counter() - started,
                message=describe_exception(exc), fix=show, where=partition_path(entity),
                text=f"  test      {entity_id:<28}FALHOU: {describe_exception(exc)}",
            ))
        errors, warnings = len(report.errors), len(report.warnings)
        status = SUCCESS if not errors and not warnings else (WARN if not errors else FAILED)
        code = EXIT_OK
        if errors or (warnings and self.warn_error):
            status, code = FAILED, EXIT_CONTRACT
        summary = (f"{plural(len(report.passed), 'regra')} ok, {plural(warnings, 'aviso')}, {plural(errors, 'erro')} "
                   f"em {plural(report.rows, 'linha')}")
        lines = [f"  test      {entity_id:<28}{summary}"]
        shown = report.results if all_rules else [*report.errors, *report.warnings]
        for rule in shown:
            lines.extend(rule_lines(rule))
        return self.record(NodeResult(
            entity_id, "entity", "test", label, status, code, time.perf_counter() - started,
            message=summary, report=report.to_dict(), text="\n".join(lines),
            where=", ".join(read.paths) or None, fix=None if code == EXIT_OK else show,
        ))

    # --- vários pipelines -----------------------------------------------------------------
    def run_many(self, pipelines: List[str], day: date, with_test: bool = False) -> None:
        """Roda na ordem dada (já topológica). Dependente de nó que falhou fica pulado, com o motivo."""
        broken: Set[str] = set()
        for name in pipelines:
            blockers = sorted(self.graph.pipeline_dependencies(name) & broken)
            if blockers:
                self.record(NodeResult(
                    name, "pipeline", "run", day.isoformat(), SKIPPED, EXIT_OK,
                    reason=f"depende de {', '.join(blockers)}, que falhou", message="pulado",
                ))
                broken.add(name)
                continue
            if self.fail_fast and broken:
                self.record(NodeResult(name, "pipeline", "run", day.isoformat(), SKIPPED, EXIT_OK,
                                        reason="parado por --fail-fast", message="pulado"))
                broken.add(name)
                continue
            result = self.run_pipeline(name, day)
            if result.status == FAILED:
                broken.add(name)
                continue
            if with_test:
                tested = self.test_target(name, day, result.run)
                if tested.status == FAILED:
                    broken.add(name)

    def record(self, result: NodeResult) -> NodeResult:
        """Guarda o resultado na sessão e avisa o ``on_result`` (saída ao vivo)."""
        self.session.add(result)
        if self.on_result is not None:
            self.on_result(result)
        return result


RULE_STATUS = {"error": "FALHOU", "warn": "AVISO"}
SAMPLE_LIMIT = 5


def rule_lines(rule: Any) -> List[str]:
    """Uma regra: status, alvo, linhas que falharam e a amostra (já mascarada pela lib, até 5)."""
    status = "PULADO" if rule.skipped else ("OK" if rule.passed else RULE_STATUS.get(rule.severity, "FALHOU"))
    target = f"{rule.column}: {rule.rule}" if rule.column else rule.rule
    if rule.skipped:
        detail = rule.message or "não rodou"
    else:
        detail = f"{rule.failed_rows} de {rule.total_rows} linha(s) falharam"
        if rule.message and not rule.passed:
            detail += f" · {rule.message}"
    lines = [f"    {status:<7} {target:<34} {detail}"]
    for row in list(rule.sample)[:SAMPLE_LIMIT]:
        lines.append("            " + " ".join(f"{k}={v}" for k, v in row.items()))
    return lines


def date_range(start: date, end: date) -> List[date]:
    from datetime import timedelta

    days = []
    current = start
    while current <= end:
        days.append(current)
        current += timedelta(days=1)
    return days


def as_datetime(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time())


__all__ = [
    "FAILED", "INTERRUPTED", "NodeResult", "RUN_RESULTS_FILE", "RunSession", "Runner", "SKIPPED", "STATUS_PT",
    "SUCCESS", "WARN", "combine_exit_codes", "date_range", "exit_code_for", "rule_lines",
]
