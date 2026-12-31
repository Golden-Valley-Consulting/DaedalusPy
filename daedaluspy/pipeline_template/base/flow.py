"""
``FlowBuilder``: lê as fontes, roda os steps na ordem e grava o alvo; ``RunResult`` e ``RunSummary`` contam o
que houve.
"""

from __future__ import annotations

import argparse
import difflib
import inspect
import json
import logging
import sys
import time as _time
import uuid
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)

import polars as pl

from daedaluspy.lib_template.data.base import (
    BaseEntity,
)
from daedaluspy.lib_template.data.base.columns import (
    ContractError,
    declared_identifiers,
)
from daedaluspy.lib_template.data.base.save_by import (
    SaveByFile,
)
from daedaluspy.lib_template.governance.masks import (
    redact_personal,
    shown_column_names,
)
from daedaluspy.lib_template.governance.types import pipeline_ownership_gaps
from daedaluspy.lib_template.tools.frames import to_pandas
from daedaluspy.lib_template.tools.lineage import Lineage
from daedaluspy.lib_template.tools.logger.core import Logger
from daedaluspy.lib_template.tools.logger.redact import (
    Identifier,
    scrub_text,
    verbose_log,
    verbose_text,
    verbose_to_stderr,
)
from daedaluspy.lib_template.tools.logger.result import Result
from daedaluspy.lib_template.tools.text import plural

from .cli import EXIT_INTERRUPTED, _ArgumentParser, _describe_failure, _exit_code, _external, _safe_output
from .config import (
    _NOT_READ_ERRORS,
    Engine,
    PipelineConfig,
    Source,
    _as_date,
    is_source_file,
    read_failure_message,
    utc_timestamp,
)
from .data import PipelineData
from .each_file import EachFileRun, FileRecord, _SourceNames
from .engines import PolarsEngine, engine_adapter, read_source
from .errors import OwnershipMissing, PipelineConfigError, PipelineError, SourceNotFound, SourceReadError, StepFailed
from .lineage import RunLineage
from .sql import require_sql_pipeline
from .step import ProcessStep, SqlStep, StepResult, StepStatus, _fmt_count, _fmt_seconds

if TYPE_CHECKING:
    from .config import DateLike, Target
    from .step import StepMetric

logger = logging.getLogger(__name__)


# texto da exceção que pode ter valor ou nome do raw (erro de step no arquivo a arquivo, AUD-37; de
# leitura do arquivo de origem, AUD-45): só no log daedalus.verbose (``verbose_log``), em DEBUG, limpo e
# truncado; nunca no run_results.json nem no controle. O CLI e o main gerado ligam com --verbose.

GITIGNORED_RUN_RESULTS_DIR = ".daedaluspy"  # pasta que, quando é a escolhida, ganha um .gitignore


RUN_RESULTS_SCHEMA_VERSION = "1"


class PipelineFailed(PipelineError):
    """O run falhou."""

    def __init__(
        self, message: str, run_result: "RunResult", exit_code: int = 1, cause: Optional[BaseException] = None
    ):
        super().__init__(message)
        self.run_result = run_result
        self.exit_code = exit_code
        self.cause = cause


class LogNotDelivered(PipelineError):
    """O run terminou, mas o logger do config não entregou o resumo em algum destino (storage, e-mail)."""

    def __init__(self, run_result: "RunResult", config: str):
        self.run_result = run_result
        self.exit_code = 1
        written = (
            f"{_fmt_count(run_result.rows_written)} gravadas em {run_result.target_path or run_result.target_entity}"
        )
        self.what = f"o run terminou ({written}), mas o {run_result.log_error}"
        self.where = f"logger do {config}"
        self.fix = (
            "confira o destino do log (daedaluspy doctor --connection) e rode de novo a mesma data; "
            "o resumo deste run está no run_results.json"
        )
        super().__init__(f"{self.what}. Onde: {self.where}. Como corrigir: {self.fix}.")


@dataclass(frozen=True)
class RunSummary:
    """As métricas do run (o ``get_summary()`` do 1.x)."""

    pipeline: str
    date_reference: str
    status: str
    duration_s: float
    total_steps: int
    successful_steps: int
    failed_steps: int
    rows_read: int
    rows_written: int
    files_ok: int
    files_failed: int
    metrics: Tuple[StepMetric, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "pipeline": self.pipeline,
            "date_reference": self.date_reference,
            "status": self.status,
            "duration_s": round(self.duration_s, 4),
            "total_steps": self.total_steps,
            "successful_steps": self.successful_steps,
            "failed_steps": self.failed_steps,
            "rows_read": self.rows_read,
            "rows_written": self.rows_written,
            "files_ok": self.files_ok,
            "files_failed": self.files_failed,
            "metrics": [m.to_dict() for m in self.metrics],
        }

    def format(self) -> str:
        """Uma linha: ``3 steps (3 ok, 0 falhou) · 1.234 linhas lidas · 1.200 linhas gravadas``."""
        steps = f"{plural(self.total_steps, 'step')} ({self.successful_steps} ok, {self.failed_steps} falhou)"
        parts = [steps, f"{_fmt_count(self.rows_read)} lidas", f"{_fmt_count(self.rows_written)} gravadas"]
        if self.files_ok or self.files_failed:
            parts.append(f"{plural(self.files_ok + self.files_failed, 'arquivo')} ({self.files_failed} falhou)")
        return " · ".join(parts)


@dataclass(frozen=True)
class RunResult:
    """Resultado de um run: o que vai para o ``run_results.json`` e para o logger do config."""

    pipeline: str
    date_reference: str
    status: str  # success | failed | interrupted
    engine: str
    started_at: str
    duration_s: float
    results: Tuple[StepResult, ...] = ()
    target_entity: Optional[str] = None
    target_path: Optional[str] = None
    rows_written: int = 0
    error: Optional[str] = None
    run_results_path: Optional[str] = None
    files: Tuple[Dict[str, Any], ...] = ()
    file_summary: Optional[Dict[str, int]] = None
    invocation_id: str = ""
    exit_code: int = 0
    validation: Tuple[Dict[str, Any], ...] = ()  # ValidationReport.to_dict() de cada gravação do alvo
    log_error: Optional[str] = None  # o logger do config não entregou o resumo (LogNotDelivered)
    lineage_error: Optional[str] = None  # o catálogo não recebeu a linhagem: só aviso, o dado já está gravado

    @property
    def ok(self) -> bool:
        return self.status == "success" and self.log_error is None

    @property
    def summary(self) -> RunSummary:
        """As métricas do run: contagem de steps, linhas lidas e gravadas, arquivos e métricas dos steps."""
        steps = [r for r in self.results if r.kind == "step"]
        processed = [f for f in self.files if f.get("status") in ("success", "failed")]
        return RunSummary(
            pipeline=self.pipeline,
            date_reference=self.date_reference,
            status=self.status,
            duration_s=self.duration_s,
            total_steps=len(steps),
            successful_steps=sum(1 for r in steps if r.success),
            failed_steps=sum(1 for r in steps if not r.success),
            rows_read=sum(r.rows_out for r in self.results if r.kind == "collect"),
            rows_written=self.rows_written,
            files_ok=sum(1 for f in processed if f.get("status") == "success"),
            files_failed=sum(1 for f in processed if f.get("status") == "failed"),
            metrics=tuple(m for r in self.results for m in r.metrics),
        )

    @property
    def failed_files(self) -> List[str]:
        return [str(f["file"]) for f in self.files if f.get("status") == "failed"]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": RUN_RESULTS_SCHEMA_VERSION,
            "invocation_id": self.invocation_id,
            "pipeline": self.pipeline,
            "date_reference": self.date_reference,
            "status": self.status,
            "exit_code": self.exit_code,
            "engine": self.engine,
            "started_at": self.started_at,
            "duration_s": round(self.duration_s, 4),
            "target": {"entity": self.target_entity, "path": self.target_path, "rows": self.rows_written},
            "error": self.error,
            "log_error": self.log_error,
            "lineage_error": self.lineage_error,
            "summary": self.summary.to_dict(),
            "results": [r.to_dict() for r in self.results],
            "files": [dict(f) for f in self.files],
            "file_summary": None if self.file_summary is None else dict(self.file_summary),
            "validation": [dict(v) for v in self.validation],
        }

    def format(self) -> str:
        """Saída humana do run (a mesma do ``daedaluspy run``)."""
        mode = " · arquivo a arquivo" if self.file_summary is not None else f" · engine={self.engine}"
        lines = [f"{self.pipeline} · {self.date_reference}{mode}"]
        lines.extend(r.format() for r in self.results)
        processed = [f for f in self.files if f.get("status") in ("success", "failed")]
        for n, item in enumerate(processed, 1):
            label = f"[{n:>2}/{len(processed)}] {item.get('file')}"
            change = f" ({item['change']})" if item.get("change") not in (None, "novo") else ""
            if item.get("status") == "success":
                lines.append(
                    f"  {label}{change}   {_fmt_count(int(item.get('rows') or 0))}   → {item.get('output_path')}"
                )
            else:
                lines.append(f"  {label}{change}   {(item.get('error') or 'FALHOU').splitlines()[0]}")
        for item in self.files:
            if item.get("status") == "skipped_changed":
                lines.append(f"  {item.get('file')}: alterado e NÃO reprocessado (reprocess_changed_files = False)")
        if self.file_summary is not None:
            ok = sum(1 for f in processed if f.get("status") == "success")
            failed = len(processed) - ok
            lines.append(f"{ok} ok · {failed} falhou")
            for name in self.failed_files:
                lines.append(f"  reprocessar: --date {self.date_reference} --file {name}")
        lines.append(f"resumo: {self.summary.format()}")
        if self.log_error:
            lines.append(f"LOG NÃO ENTREGUE: {self.log_error}")
        if self.lineage_error:
            lines.append(f"AVISO: {self.lineage_error}")
        if self.status == "success":
            tail = f" · {self.run_results_path}" if self.run_results_path else ""
            lines.append(f"OK em {_fmt_seconds(self.duration_s)}{tail}")
        else:
            lines.append(self.error or "FALHOU")
            if not self.target_path and self.file_summary is None:
                lines.append(f"Nada foi gravado em {self.target_entity}.")
        return "\n".join(lines)


class FlowBuilder:
    """Orquestra o pipeline."""

    def __init__(
        self,
        config: PipelineConfig,
        steps: Sequence[ProcessStep],
        stop_on_file_error: Optional[bool] = None,
        reprocess_changed_files: Optional[bool] = None,
        run_results_dir: Optional[Union[str, Path]] = None,
    ) -> None:
        self.config = config
        steps_given: Any = steps
        self.steps: Tuple[ProcessStep, ...] = tuple(steps) if isinstance(steps, (list, tuple)) else steps_given
        self.stop_on_file_error = stop_on_file_error  # True: para no primeiro arquivo ruim
        self.reprocess_changed_files = reprocess_changed_files  # True: arquivo com etag diferente roda de novo
        self.run_results_dir = run_results_dir
        self.validate()
        self._engine = engine_adapter(self.config.engine, self.config.spark_session)
        self.date_reference: Optional[date] = None
        self.data: Optional[PipelineData] = None
        self.results: List[StepResult] = []
        self._saved_path: Optional[str] = None
        self._rows_written = 0
        self._files: List[Dict[str, Any]] = []
        self._file_summary: Optional[Dict[str, int]] = None
        self._validations: List[Dict[str, Any]] = []
        self.files = EachFileRun(self)
        self._names: Optional[_SourceNames] = None
        self._last_run: Optional[RunResult] = None
        self.invocation_id = str(uuid.uuid4())  # o CLI troca pelo id da chamada dele

    def validate(self) -> None:
        """Confere, sem tocar em dado, o config e que os steps casam com as fontes dele."""
        label = type(self).__name__
        if not isinstance(self.config, PipelineConfig):
            raise PipelineConfigError(f"{label}: config deve ser um PipelineConfig (o objeto, não a classe).")
        self.config.validate()
        if not isinstance(self.steps, tuple) or not self.steps:
            raise PipelineConfigError(f"{label}: passe steps=[Step1(...), Step2(...)] na ordem de execução.")
        sources = self.config.sources
        declared = set(sources.values())
        seen = set()
        for step in self.steps:
            if not isinstance(step, ProcessStep):
                raise PipelineConfigError(f"{label}: {step!r} não é um ProcessStep instanciado (use Step(...)).")
            if "sources" not in step.__dict__:
                raise PipelineConfigError(
                    f"{label}: o step {step.name} não chamou super().__init__(reads=[...]) no __init__ dele."
                )
            if type(step) in seen:
                raise PipelineConfigError(f"{label}: o step {step.name} aparece duas vezes.")
            seen.add(type(step))
            unknown = [source.shown_name for source in step.sources if source not in declared]
            if unknown:
                raise PipelineConfigError(
                    f"{label}: o step {step.name} lê {', '.join(unknown)}, que não é fonte de "
                    f"{type(self.config).__name__} ({', '.join(sources) or 'nenhuma'}). Passe a fonte do config: "
                    f"{step.name}(... = config.<fonte>)."
                )
        read = {source for step in self.steps for source in step.sources}
        unused = [name for name, source in sources.items() if source not in read]
        if unused:
            raise PipelineConfigError(
                f"{label}: fontes declaradas e não lidas por nenhum step: {', '.join(unused)}. "
                "Fonte sobrando custa leitura."
            )
        for step in self.steps:
            if isinstance(step, SqlStep):
                step.review(self.config)  # arquivo que falta ou SQL não permitido: erro antes de ler
        if self.config.engine is Engine.SQL:
            require_sql_pipeline(self.config, self.steps)
        if self.each_file_source() is not None:
            for attr, meaning in (
                (
                    "stop_on_file_error",
                    "True para no primeiro arquivo ruim; False segue com os outros e sai com erro no fim",
                ),
                ("reprocess_changed_files", "True processa de novo arquivo com etag diferente; False só avisa"),
            ):
                if not isinstance(getattr(self, attr), bool):
                    raise PipelineConfigError(
                        f"{label}: pipeline arquivo a arquivo; passe {attr}=True ou False ({meaning})."
                    )

    def each_file_source(self) -> Optional[str]:
        """Nome da fonte ``Source.each_file``, ou ``None`` se o pipeline lê o dia inteiro."""
        names = [name for name, source in self.config.sources.items() if source.kind == "each_file"]
        return names[0] if names else None

    # --- descrição ---------------------------------------------------------------
    def describe(self) -> Dict[str, Any]:
        info = self.config.describe()
        info["flow"] = type(self).__name__
        info["flow_module"] = type(self).__module__
        info["steps"] = [
            {"n": n, "name": step.name, "reads": list(step.reads), "description": step.description}
            for n, step in enumerate(self.steps, 1)
        ]
        return info

    def plan(self) -> str:
        """Plano numerado, sem dado nem credencial (o que o ``daedaluspy check`` imprime)."""
        target = self.config.target
        lines = [f"{self.config.name} → {target.entity.__name__} ({target.entity.sample().tier})"]
        for n, step in enumerate(self.steps, 1):
            reads = f"lê {', '.join(step.reads)}" if step.reads else ""
            lines.append(f"  {n:<3}{step.name:<28}{reads}".rstrip())
        return "\n".join(lines)

    # --- clientes ------------------------------------------------------------------
    def _client(self, item: Union[Source, Target]) -> Any:
        """O cliente que a fonte ou o alvo recebeu. Sem ele, erro antes de ler ou gravar."""
        if item.client is None:
            what = f"a fonte {item.shown_name}" if isinstance(item, Source) else f"o alvo {item.entity.__name__}"
            raise PipelineConfigError(
                f"{self.config.name}: {what} está sem client. Onde: {type(self.config).__name__}.__init__. "
                "Como corrigir: passe o cliente que o config recebeu (client=lake). Nada foi lido nem gravado."
            )
        return item.client

    # --- API fluente ---------------------------------------------------------------
    def set_date_reference(self, date_reference: DateLike) -> "FlowBuilder":
        self.date_reference = _as_date(date_reference)
        self.data = None
        self.results = []
        self._validations = []
        self.files = EachFileRun(self)
        self._names = None
        self._saved_path = None
        self._rows_written = 0
        return self

    def _require_date(self) -> date:
        if self.date_reference is None:
            raise PipelineError("Chame set_date_reference(data) antes de collect().")
        return self.date_reference

    def _collected(self) -> PipelineData:
        """O ``PipelineData`` que o collect montou."""
        if self.data is None:
            raise PipelineError(
                f"{type(self).__name__}: nada foi coletado; chame set_date_reference(data) e "
                "collect() antes de ler o resultado dos steps."
            )
        return self.data

    def collect(self, skip: Iterable[str] = ()) -> "FlowBuilder":
        """Lê cada fonte uma vez pelo método da entidade ou do serviço e monta o PipelineData."""

        day = self._require_date()
        frames: Dict[str, Any] = {}
        for name, source in self.config.sources.items():
            if name in skip:
                continue
            started = _time.perf_counter()
            entity = source.entity.sample() if source.entity is not None else None
            # AUD-54: a conexão abre fora do try; erro de configuração (cofre, variável) sai com a correção dele
            client = self._client(source)
            names = self._source_names() if is_source_file(entity) else None
            if names is not None:
                names.ledger.records()  # o controle também é lido fora do try: erro dele sai com o texto dele
            try:
                frames[name] = read_source(self._engine, source, day, client, entity, self.config.mask_key, names=names)
                rows = self._engine.count(frames[name])  # no Spark, é aqui que o arquivo truncado falha
            except Exception as exc:
                if isinstance(exc, _NOT_READ_ERRORS) or not isinstance(getattr(entity, "save_by", None), SaveByFile):
                    raise
                what = f"os arquivos de origem de {source.label}"
                message = read_failure_message(exc, what, self._source_paths(), self.identifiers)
                raise SourceReadError(message, cause=exc) from None
            self.results.append(
                StepResult(
                    step=name,
                    kind="collect",
                    status=StepStatus.SUCCESS,
                    rows_out=rows,
                    duration_s=_time.perf_counter() - started,
                    message=f"{source.label:<30}{_fmt_count(rows)}",
                )
            )
            logger.info("collect %s %s: %s", name, source.label, plural(rows, "linha"))
        self.data = PipelineData(
            frames,
            date_reference=day,
            engine=self._engine,
            contract=self.config.target.entity,
            identifiers=self.identifiers,
        )
        self.data.source_paths = self._source_paths()
        self.data.source_entities = self._source_entities()
        external = [name for name, source in self.config.sources.items() if name not in skip and _external(source)]
        if external:  # AUD-53: o step lê dado do raw (ou de serviço) aberto; o erro dele não leva o texto
            self.data.raw_file = f"com dado do raw ({', '.join(external)})"
        return self

    def _source_entities(self) -> Tuple[Any, ...]:
        """As entidades das fontes do config (fonte de serviço não tem)."""
        return tuple(source.entity for source in self.config.sources.values() if source.entity is not None)

    @property
    def identifiers(self) -> Tuple[Identifier, ...]:
        """Formatos de ``rules.identifier`` do alvo e das fontes: saem ``***`` em toda mensagem de erro do run."""
        sources = [s.entity for s in self.config.sources.values() if s.entity is not None]
        entities = [self.config.target.entity, *sources]
        return tuple(dict.fromkeys(item for entity in entities for item in declared_identifiers(entity.columns())))

    def _source_paths(self) -> Dict[str, str]:
        """Arquivos de origem que o motor leu pela URI (Spark), com o caminho sem o nome de cada um (AUD-45)."""
        return dict(getattr(self._engine, "source_paths", None) or {})

    @staticmethod
    def output_instant() -> datetime:
        """O instante que dá nome ao arquivo fora do raw e vai para o controle."""
        return datetime.now(timezone.utc)

    def _source_names(self) -> "_SourceNames":
        """Os nomes fora do raw dos arquivos de origem lidos inteiros neste run (um controle, um instante)."""
        if self._names is None:
            target = self.config.target.entity_for(self._require_date())
            self._names = _SourceNames(
                self.files.ledger(), self.output_instant, self.invocation_id, target, self.config.mask_key
            )
        return self._names

    def _record_source_names(self) -> None:
        """Guarda no controle os nomes novos da leitura inteira, depois que o alvo foi gravado."""
        if self._names is not None and self._names.new and self._saved_path:
            ledger = self._names.ledger
            each_file = self.each_file_source() is not None  # a saída é de cada arquivo, e não da leitura inteira
            path = None if each_file else self._saved_path
            ledger.record_many(
                [
                    FileRecord(**{**record.to_dict(), "output_path": path})
                    for record in self._names.new
                    if ledger.get(record.source_key) is None  # o que o arquivo a arquivo acabou de registrar fica
                ]
            )
            self._names.new = []

    def process(self, step: ProcessStep) -> "FlowBuilder":
        """Roda um step pelo run() (nunca pelo execute direto)."""
        if self.data is None:
            raise PipelineError("Chame collect() antes de process().")
        steps = list(self.steps)
        number = steps.index(step) + 1 if step in steps else None
        total = len(steps) if number is not None else None
        try:
            result = step.run(self.data, number=number, total=total)
        except StepFailed as exc:
            self.results.append(exc.result)
            raise
        self.results.append(result)
        logger.info(
            "step %s/%s %s: %s → %s", number, total, step.name, result.rows_in, plural(result.rows_out, "linha")
        )
        return self

    def preview(self, rows: int = 10) -> pl.DataFrame:
        """Amostra do alvo em montagem (o dado já chega mascarado das fontes)."""
        if self.data is None:
            raise PipelineError("Nada coletado ainda.")
        target = self._sample(self.data, rows) if self.data.target is not None else pl.DataFrame()
        return redact_personal(target, self.config.target.entity)  # type: ignore[no-any-return]

    def _sample(self, data: PipelineData, rows: int) -> pl.DataFrame:
        """As primeiras linhas do alvo. No Spark a conta dos steps só roda aqui, e o erro dela traz o valor do dado."""
        try:
            return self._engine.head(data.target, rows)  # type: ignore[no-any-return]
        except Exception as exc:
            text = _describe_failure(exc, self._source_paths(), self.identifiers, data.raw_file)
            raise PipelineError(f"amostra não calculada: {text.removeprefix('FALHOU: ')}") from None

    def save(self, file_name: Optional[str] = None, date_reference: Optional[date] = None) -> "FlowBuilder":
        """O único caminho de escrita: descarta colunas de trabalho, valida o contrato e grava o alvo."""
        if self.data is None:
            raise PipelineError("Chame collect() e os steps antes de save().")
        self.require_owner()  # o único caminho de escrita também cobra o dono (API fluente sem run())
        day = date_reference or self._require_date()
        target = self.config.target
        client = self._client(target)
        engine = self._engine
        frame = self.data.target
        writer = engine.writer(target.entity_for(day), client) if frame is not None else None
        if writer is None:  # o alvo vai para o Polars e a entidade grava; no Spark, passa pelo driver
            frame = engine.to_polars(frame) if frame is not None else pl.DataFrame()
            engine = PolarsEngine()
        contract = target.entity.column_names()
        dropped = [c for c in engine.columns(frame) if c not in contract]
        if dropped and target.entity.is_typed():
            frame = engine.select(frame, [c for c in engine.columns(frame) if c in contract])
        started = _time.perf_counter()
        entity: Optional[BaseEntity] = None
        try:
            entity, path = target.write(frame, day, client, self.config.mask_key, file_name=file_name, spark=writer)
        except ContractError as exc:
            self._validations.append(exc.report.to_dict())
            self.results.append(
                StepResult(
                    step=target.entity.__name__,
                    kind="validate",
                    status=StepStatus.FAILED,
                    rows_in=exc.report.rows,
                    duration_s=_time.perf_counter() - started,
                    error=scrub_text(str(exc.report), self.identifiers),
                )
            )
            raise
        report = getattr(entity, "last_report", None)
        if report is not None:
            self._validations.append(report.to_dict())
        self._saved_path = path
        rows = report.rows if writer is not None and report is not None else len(frame)
        self._rows_written = rows
        message = f"{path}   {_fmt_count(rows)}"
        if dropped:
            message += f" (descartadas: {', '.join(shown_column_names(dropped))})"
        if report is not None:
            self.results.append(
                StepResult(
                    step=f"{target.entity.__name__} v{entity.version}",
                    kind="validate",
                    status=StepStatus.SUCCESS,
                    rows_in=rows,
                    rows_out=rows,
                    message=f"{plural(len(report.passed), 'regra')} ok"
                    + (f", {plural(len(report.warnings), 'aviso')}" if report.warnings else ""),
                )
            )
        self.results.append(
            StepResult(
                step=target.entity.__name__,
                kind="save",
                status=StepStatus.SUCCESS,
                rows_in=rows,
                rows_out=rows,
                duration_s=_time.perf_counter() - started,
                message=message,
            )
        )
        logger.info("save %s: %s", path, plural(rows, "linha"))
        return self

    # --- execução declarada ----------------------------------------------------------
    def require_owner(self) -> None:
        """Para com ``OwnershipMissing`` (saída 3) se o alvo ou uma fonte não tem domínio com dono."""
        missing = pipeline_ownership_gaps(self.config)
        if missing:
            raise OwnershipMissing(missing)

    def run(self, date_reference: DateLike, file: Optional[str] = None) -> RunResult:
        """collect → cada step na ordem → save."""
        started_at = datetime.now(timezone.utc)
        clock = _time.perf_counter()
        self.require_logger()
        self.require_lineage()
        self.set_date_reference(date_reference)
        lineage = RunLineage(self)
        each_file = self.each_file_source()
        if file is not None and each_file is None:
            raise PipelineError(f"{self.config.name} não lê arquivo a arquivo (sem Source.each_file); tire o --file.")
        self._files = []
        self._file_summary = None
        try:
            lineage.start()
            self.require_owner()
            if each_file:
                self.files.run(each_file, only=file)
            else:
                self.collect()
                for step in self.steps:
                    self.process(step)
                self.save()
                self._record_source_names()
        except KeyboardInterrupt:
            result = self._result(
                "interrupted", started_at, clock, "Interrompido (Ctrl-C).", self._files, exit_code=EXIT_INTERRUPTED
            )
            result = replace(result, lineage_error=lineage.finish(result))
            self._last_run = self._write_run_results(self._log_run(result), failing=True)
            raise
        except Exception as exc:
            code = _exit_code(exc)
            result = self._result(
                "failed",
                started_at,
                clock,
                _describe_failure(
                    exc, self._source_paths(), self.identifiers, self.data.raw_file if self.data is not None else None
                ),
                self._files,
                exit_code=code,
            )
            result = replace(result, lineage_error=lineage.finish(result, exc))
            result = self._write_run_results(self._log_run(result, exc), failing=True)
            self._last_run = result
            # AUD-52: sem a cadeia (from None); a exceção original fica em PipelineFailed.cause
            message = result.error or scrub_text(str(exc), self.identifiers)
            raise PipelineFailed(message, result, exit_code=code, cause=exc) from None
        result = self._result("success", started_at, clock, None, self._files)
        result = replace(result, lineage_error=lineage.finish(result))
        result = self._write_run_results(self._log_run(result))
        self._last_run = result
        if result.log_error is not None:
            raise LogNotDelivered(result, type(self.config).__name__)
        return result

    def require_logger(self) -> None:
        """O run entrega o resumo ao logger do config: sem um ``Logger`` da lib, para antes de ler."""
        label = type(self.config).__name__
        if not isinstance(self.config.logger, Logger):
            raise PipelineConfigError(
                f"{label}: logger deve ser o Logger da lib, recebeu {type(self.config.logger).__name__}. "
                f"Onde: quem monta o {label} (main ou notebook). Como corrigir: passe "
                'Logger([BlobStorageDestination(lake, prefix="logs/<pipeline>"), ...]). Nada foi lido nem gravado.'
            )

    def require_lineage(self) -> None:
        """O ``lineage`` do config é o ``Lineage`` da lib, ou ``None``: outro objeto para antes de ler."""
        label, lineage = type(self.config).__name__, self.config.lineage
        if lineage is not None and not isinstance(lineage, Lineage):
            raise PipelineConfigError(
                f"{label}: lineage deve ser o Lineage da lib, recebeu {type(lineage).__name__}. Onde: quem monta o "
                f'{label} (main ou notebook). Como corrigir: passe Lineage("<ambiente>", [LineageEndpoint("<url>")]). '
                "Nada foi lido nem gravado."
            )

    def _log_run(self, result: RunResult, exc: Optional[BaseException] = None) -> RunResult:
        """Entrega o resultado do run ao logger do config."""
        config = self.config
        context: Dict[str, Any] = {
            "pipeline": result.pipeline,
            "date_reference": result.date_reference,
            "engine": result.engine,
            "status": result.status,
            "exit_code": result.exit_code,
        }
        if exc is not None:  # só o tipo (SEC-06): a mensagem já está limpa em data.error
            context["error_type"] = type(exc.cause if isinstance(exc, StepFailed) else exc).__name__
        data = result.to_dict()
        if result.status == "success":
            record = Result.success(context, data, config.success_message, result.invocation_id)
        elif result.status == "interrupted":
            record = Result.warning(context, data, config.error_message, result.invocation_id)
        else:
            record = Result.error(context, data, config.error_message, result.invocation_id)
        try:
            config.logger.log(record)
        except Exception as log_exc:  # o Logger tenta todos os destinos antes de levantar
            failures = getattr(log_exc, "failures", None) or ((type(config.logger).__name__, type(log_exc).__name__),)
            detail = ", ".join(f"{name} ({error})" for name, error in failures)
            logger.error("Log do run %s não entregue em: %s", result.invocation_id, detail)
            return RunResult(
                **{
                    **result.__dict__,
                    "log_error": f"log não entregue em: {detail}",
                    "exit_code": result.exit_code or 1,
                }
            )
        return result

    def get_results(self) -> Tuple[StepResult, ...]:
        """Os resultados das etapas do último run (collect, steps, validate e save), na ordem."""
        return tuple(self.results)

    def get_summary(self) -> RunSummary:
        """As métricas do último run (``RunSummary``)."""
        if self._last_run is None:
            raise PipelineError(f"{type(self).__name__}.get_summary(): rode o flow antes (flow.run(date_reference)).")
        return self._last_run.summary

    def run_until(self, step: Union[Type[ProcessStep], str], date_reference: DateLike) -> PipelineData:
        """Coleta e roda os steps até ``step`` (inclusive). Não grava nada. Para depurar com dado real."""
        name = step if isinstance(step, str) else step.__name__
        names = [s.name for s in self.steps]
        if name not in names:
            close = difflib.get_close_matches(name, names, n=1)
            hint = f" Você quis dizer '{close[0]}'?" if close else ""
            raise PipelineError(
                f"Step '{name}' não está em {type(self).__name__}.steps.{hint} Steps: {', '.join(names)}."
            )
        self.set_date_reference(date_reference)
        each_file = self.each_file_source()
        if each_file:
            source = self.config.sources[each_file]
            files = self.files.window_files(source)
            if not files:
                raise SourceNotFound(
                    f"Fonte {each_file}: nenhum arquivo na janela de {self.date_reference}.", entity=source.entity
                )
            self.files.collect(each_file, files[0], self.files.preview_name(files[0]))
        else:
            self.collect()
        for item in self.steps[: names.index(name) + 1]:
            self.process(item)
        return self._collected()

    def run_file(self, file_name: str, date_reference: DateLike) -> PipelineData:
        """Roda os steps para um arquivo de ``Source.each_file`` (pelo nome de origem no raw ou pelo nome da saída)."""
        each_file = self.each_file_source()
        if not each_file:
            raise PipelineError(f"{self.config.name} não tem Source.each_file.")
        self.set_date_reference(date_reference)
        item = self.files.find(self.config.sources[each_file], file_name)
        self.files.collect(each_file, item, self.files.preview_name(item))
        for step in self.steps:
            self.process(step)
        return self._collected()

    def _result(
        self,
        status: str,
        started_at: datetime,
        clock: float,
        error: Optional[str],
        files: List[Dict[str, Any]],
        exit_code: int = 0,
    ) -> RunResult:
        by_file = self._file_summary is not None
        written = [f for f in files if f.get("status") == "success"]
        return RunResult(
            pipeline=self.config.name,
            date_reference=str(self.date_reference),
            status=status,
            engine=self._engine.name,
            started_at=utc_timestamp(started_at),
            duration_s=_time.perf_counter() - clock,
            results=tuple(self.results),
            target_entity=self.config.target.entity.__name__,
            target_path=None if by_file else self._saved_path,
            rows_written=sum(int(f.get("rows") or 0) for f in written) if by_file else self._rows_written,
            error=error,
            files=tuple(files),
            file_summary=None if self._file_summary is None else dict(self._file_summary),
            invocation_id=self.invocation_id,
            exit_code=exit_code,
            validation=tuple(self._validations),
        )

    def _write_run_results(self, result: RunResult, failing: bool = False) -> RunResult:
        """Grava ``run_results.json`` na pasta que o flow recebeu (``run_results_dir``); sem pasta, não grava."""
        if self.run_results_dir is None:
            return result
        folder = Path(self.run_results_dir)
        path = folder / "run_results.json"
        try:
            folder.mkdir(parents=True, exist_ok=True)
            marker = folder / ".gitignore"
            if folder.name == GITIGNORED_RUN_RESULTS_DIR and not marker.exists():  # .daedaluspy/ fora do git
                marker.write_text("# Artefatos do DaedalusPy: fora do git.\n*\n", encoding="utf-8")
            path.write_text(json.dumps(result.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        except OSError:
            if not failing:
                raise
            logger.exception("Não consegui gravar %s; o erro original do pipeline segue abaixo.", path)
            return result
        return RunResult(**{**result.__dict__, "run_results_path": str(path)})

    # --- linha de comando ------------------------------------------------------------
    def cli(self, argv: Optional[Sequence[str]] = None) -> int:
        """Linha de comando do flow: ``--date AAAA-MM-DD [--until Step] [--file nome]``; devolve o código de saída."""
        _safe_output()
        parser = _ArgumentParser(prog=self.config.name, description=inspect.getdoc(type(self.config)) or None)
        parser.add_argument("--date", required=True, help="data de referência, AAAA-MM-DD (obrigatória)")
        parser.add_argument("--until", default=None, help="roda até este step e mostra uma amostra, sem gravar")
        parser.add_argument(
            "--file",
            default=None,
            help="arquivo a arquivo: processa só este arquivo da data (nome no raw ou nome da saída)",
        )
        parser.add_argument(
            "--verbose",
            action="store_true",
            help="mostra no terminal (nunca grava) o texto da exceção que pode ter valor do raw",
        )
        args = parser.parse_args(argv)
        with verbose_to_stderr(args.verbose):
            return self._cli_run(args)

    def _cli_run(self, args: argparse.Namespace) -> int:
        flow = self
        target = self.config.target
        try:
            if args.until:
                data = flow.run_until(args.until, args.date)
                print(f"{self.config.name} · {args.date} · até {args.until} (nada gravado)")
                shown = redact_personal(flow._sample(data, 10), target.entity)
                print(to_pandas(shown).to_string())  # a mesma tabela em texto do daedaluspy run --until
                return 0
            result = flow.run(args.date, file=args.file)
        except KeyboardInterrupt:
            print("Interrompido (Ctrl-C). O run_results.json registra até onde foi.", file=sys.stderr)
            return EXIT_INTERRUPTED
        except PipelineFailed as exc:
            if exc.cause is not None:  # AUD-52: a exceção original só no stderr de quem pediu --verbose
                shown = verbose_text(str(exc.cause), self.identifiers)
                verbose_log.debug("causa: %s: %s", type(exc.cause).__name__, shown)
            print(exc.run_result.format(), file=sys.stderr)
            return exc.exit_code
        except LogNotDelivered as exc:
            print(exc.run_result.format(), file=sys.stderr)
            print(f"Erro: {exc}", file=sys.stderr)
            return exc.exit_code
        except (PipelineError, ContractError) as exc:
            print(f"Erro: {scrub_text(str(exc), self.identifiers)}", file=sys.stderr)
            return _exit_code(exc)
        print(result.format())
        return 0
