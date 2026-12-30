"""Arquivo a arquivo (``Source.each_file``): uma saída por arquivo de origem e o controle em ``_control/``."""

from __future__ import annotations

import difflib
import logging
import time as _time
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
)

import polars as pl

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    ParquetHandler,
    StorageNotFound,
    StorageProvider,
)
from daedaluspy.lib_template.data.base.save_by import (
    SaveByFile,
    _require_snake_case,
)
from daedaluspy.lib_template.governance.masks import (
    REDACTED,
    MaskKey,
    hidden_name_path,
    shown_entity_path,
    source_file_key,
)
from daedaluspy.lib_template.tools.frames import is_null
from daedaluspy.lib_template.tools.logger.redact import (
    shown_path,
    split_extension,
)
from daedaluspy.lib_template.tools.text import plural

from .cli import _describe_failure, _exit_code, _InputFile
from .config import _ONE_MICROSECOND, Window, _as_datetime, raise_read_failure
from .data import PipelineData
from .errors import FilesFailed, PipelineError, UnknownFile
from .step import StepResult, StepStatus

if TYPE_CHECKING:
    from .config import Source
    from .flow import FlowBuilder

logger = logging.getLogger(__name__)


FILE_PENDING = "pending"  # status do controle: saída a gravar, ainda sem confirmação (EachFileRun._write_ahead)


@dataclass(frozen=True)
class FileRecord:
    """Uma linha do controle de arquivos."""

    source_key: str
    date_reference: str
    etag: str
    output_name: str
    written_at: str
    status: str  # success | failed | pending (a saída vai ser gravada e ainda não foi confirmada, FILE-07)
    rows: int = 0
    error: Optional[str] = None
    output_path: Optional[str] = None
    invocation_id: str = ""
    leftover: Tuple[str, ...] = ()  # saídas antigas deste arquivo que não puderam ser apagadas: o próximo run tenta de novo

    def to_dict(self) -> Dict[str, Any]:
        return {
            "source_key": self.source_key,
            "date_reference": self.date_reference,
            "etag": self.etag,
            "output_name": self.output_name,
            "output_path": self.output_path,
            "written_at": self.written_at,
            "status": self.status,
            "rows": self.rows,
            "error": self.error,
            "invocation_id": self.invocation_id,
            "leftover": "\n".join(self.leftover or ()) or None,
        }


def written_at_text(moment: datetime) -> str:
    """O instante do nome no controle e no ``run_results.json``: ISO 8601 em UTC, com microssegundos e ``Z``."""
    return moment.astimezone(timezone.utc).replace(tzinfo=None).isoformat(timespec="microseconds") + "Z"


class FileLedger:
    """Controle de um pipeline arquivo a arquivo."""

    COLUMNS = (
        "source_key",
        "date_reference",
        "etag",
        "output_name",
        "output_path",
        "written_at",
        "status",
        "rows",
        "error",
        "invocation_id",
        "leftover",
    )
    MAX_ERROR = 500

    def __init__(self, pipeline: str, storage_provider: StorageProvider, storage_client: Any):
        _require_snake_case(pipeline, "pipeline")
        self.pipeline = pipeline
        self.storage_provider = storage_provider
        self.storage_client = storage_client
        self._records: Optional[Dict[str, FileRecord]] = None
        self._dropped: List[FileRecord] = []  # formato anterior: só na memória, para achar a saída antiga

    @property
    def path(self) -> str:
        return f"_control/{self.pipeline}/arquivos.parquet"

    def records(self) -> Dict[str, FileRecord]:
        """Registros por ``source_key``, lidos uma vez do lake. Formato anterior: descartado com aviso."""
        if self._records is None:
            self._records = {}
            if self.storage_provider.exists(self.path, self.storage_client):
                buffer = self.storage_provider.get_data_buffer(self.path, self.storage_client)
                frame = ParquetHandler().read_data(buffer)
                if "source_key" in frame.columns:
                    for row in frame.to_dicts():
                        record = self._from_row(row)
                        self._records[record.source_key] = record
                else:
                    self._dropped = [self._legacy(row) for row in frame.to_dicts()]
                    logger.warning(
                        "%s: o controle %s é do formato anterior (guardava o nome do arquivo de origem ou o token "
                        "pii-): %s descartado(s). Esses arquivos voltam como novos e ganham a saída "
                        "<filename>_<timestamp>; a saída antiga de cada um é apagada quando dá para identificá-la "
                        "(mesma data e mesmo etag). Confira o que sobrou com 'daedaluspy audit lake' (LAKE-12 e "
                        "LAKE-13).",
                        self.pipeline,
                        self.path,
                        plural(len(self._dropped), "registro"),
                    )
        return self._records

    @classmethod
    def _from_row(cls, row: Dict[str, Any]) -> FileRecord:
        values = {k: (None if is_null(row.get(k)) else row.get(k)) for k in cls.COLUMNS}
        return FileRecord(
            source_key=str(values["source_key"]),
            date_reference=str(values["date_reference"]),
            etag=str(values["etag"] or ""),
            output_name=str(values["output_name"] or ""),
            written_at=str(values["written_at"] or ""),
            status=str(values["status"]),
            rows=int(values["rows"] or 0),
            error=None if values["error"] is None else str(values["error"]),
            output_path=None if values["output_path"] is None else str(values["output_path"]),
            invocation_id=str(values["invocation_id"] or ""),
            leftover=tuple(str(values["leftover"]).split("\n")) if values["leftover"] else (),
        )

    @staticmethod
    def _legacy(row: Dict[str, Any]) -> FileRecord:
        """Registro do formato anterior: só data, etag, status e a saída (na memória; nunca regravado)."""

        def value(name: str) -> Any:
            item = row.get(name)
            return None if is_null(item) else item

        return FileRecord(
            source_key="",
            date_reference=str(value("date_reference")),
            etag=str(value("etag") or ""),
            output_name="",
            written_at="",
            status=str(value("status")),
            output_path=None if value("output_path") is None else str(value("output_path")),
        )

    def get(self, source_key: str) -> Optional[FileRecord]:
        return self.records().get(source_key)

    def by_output(self, name: str) -> Optional[FileRecord]:
        """O registro cujo nome fora do raw é ``name`` (o ``output_name`` ou o nome da saída gravada)."""
        for record in self.records().values():
            if name == record.output_name or (record.output_path and name == record.output_path.rsplit("/", 1)[-1]):
                return record
        return None

    def names(self) -> Set[str]:
        """Todo nome fora do raw que o controle conhece (para o nome novo não repetir nenhum)."""
        names = {r.output_name for r in self.records().values() if r.output_name}
        names |= {r.output_path.rsplit("/", 1)[-1] for r in self.records().values() if r.output_path}
        return names

    def predecessor(self, date_reference: str, etag: str, current: Set[str]) -> Optional[FileRecord]:
        """O registro anterior do mesmo arquivo de origem com outra chave (AUD-39)."""
        candidates = [
            r
            for r in [*self.records().values(), *self._dropped]
            if r.date_reference == date_reference
            and r.etag == etag
            and r.status == "success"
            and r.output_path
            and r.source_key not in current
        ]
        return candidates[0] if len(candidates) == 1 else None

    def record(self, record: FileRecord, replaces: Optional[FileRecord] = None) -> None:
        """Atualiza o registro do arquivo e grava o controle inteiro (troca o arquivo de uma vez)."""
        self.record_many([record], [replaces] if replaces is not None else [])

    def record_many(self, records: Sequence[FileRecord], replaces: Sequence[FileRecord] = ()) -> None:
        """Vários registros numa gravação só do controle (a leitura inteira grava os nomes novos de uma vez)."""
        current = self.records()
        for old in replaces:
            if old.source_key and current.get(old.source_key) is old:
                current.pop(old.source_key, None)
            self._dropped = [r for r in self._dropped if r is not old]
        for record in records:
            if record.error and len(record.error) > self.MAX_ERROR:
                record = replace(record, error=record.error[: self.MAX_ERROR] + "...")
            current[record.source_key] = record
        rows = [current[k].to_dict() for k in sorted(current)]
        types = {name: pl.Int64 if name == "rows" else pl.String for name in self.COLUMNS}
        frame = pl.DataFrame([pl.Series(name, [row[name] for row in rows], dtype=kind) for name, kind in types.items()])
        buffer = BytesIO()
        ParquetHandler().write_data(frame, buffer)
        self.storage_provider.save_data_buffer(buffer, self.path, self.storage_client)


class EachFileRun:
    """Arquivo a arquivo de um ``FlowBuilder`` (``Source.each_file``): janela, controle, nome da saída e gravação."""

    def __init__(self, flow: "FlowBuilder"):
        self.flow = flow
        self._ledger_cache: Optional[FileLedger] = None

    def window_files(self, source: Source) -> List["_InputFile"]:
        """Arquivos da janela da fonte each_file, em ordem de data e nome, com a chave do controle."""
        day = self.flow._require_date()
        client = self.flow._client(source)
        files = []
        for file_day in (source.window or Window.day()).dates(day):
            entity = source.entity(date_reference=_as_datetime(file_day))
            extension = entity.file_handler.extension
            for name in entity.list_files_by_date(client):
                path = entity.path_by_file(name)
                files.append(
                    _InputFile(
                        day=file_day,
                        name=name,
                        path=path,
                        entity=entity,
                        key=source_file_key(path, self.flow.config.mask_key),
                        shown_path=hidden_name_path(path, extension),
                    )
                )
        return files

    def _naming_entity(self, item: "_InputFile") -> BaseEntity:
        """De quem é o nome fora do raw de um arquivo de entrada."""
        return self.flow.config.target.entity_for(item.day)

    def _taken_names(self, ledger: FileLedger, item: "_InputFile", taken: Dict[date, Set[str]]) -> Set[str]:
        """Os nomes que o nome novo não pode repetir: os da pasta do alvo naquela data e todos os do controle."""
        if item.day not in taken:
            names = set(ledger.names())
            target = self.flow.config.target.entity_for(item.day)
            if isinstance(target.save_by, SaveByFile):
                names |= set(target.list_files_by_date(self.flow._client(self.flow.config.target)))
            taken[item.day] = names
        return taken[item.day]

    def _assign_output(self, item: "_InputFile", taken: Set[str]) -> Tuple[str, datetime]:
        """O nome fora do raw de um arquivo de entrada."""
        naming = self._naming_entity(item)
        moment = self.flow.output_instant()
        name = naming.output_name(moment)
        while name in taken:
            moment += _ONE_MICROSECOND
            name = naming.output_name(moment)
        taken.add(name)
        return name, moment

    def preview_name(self, item: "_InputFile") -> str:
        """O nome para as mensagens do ``run_until``/``run_file`` (que não gravam): o do controle, ou um novo."""
        known = self.ledger().get(item.key)
        if known is not None and known.output_name:
            return known.output_name
        return self._assign_output(item, set(self.ledger().names()))[0]

    def find(
        self,
        source: Source,
        file_name: str,
        ledger: Optional[FileLedger] = None,
        window: Optional[List["_InputFile"]] = None,
    ) -> "_InputFile":
        """O arquivo da janela pelo nome de origem no raw ou pelo nome da saída."""
        files = window if window is not None else self.window_files(source)
        for item in files:
            if file_name == item.name:
                return item
        ledger = ledger or self.ledger()
        record = ledger.by_output(file_name)
        if record is not None:
            for item in files:
                if item.key == record.source_key:
                    return item
        keys = {item.key for item in files}
        known = sorted({r.output_name for r in ledger.records().values() if r.source_key in keys and r.output_name})
        close = difflib.get_close_matches(file_name, known, n=1) if SaveByFile.parse_output_name(file_name) else []
        hint = f" Você quis dizer '{close[0]}'?" if close else ""
        unnamed = len(files) - len(known)
        folder = (
            files[0].shown_path.rsplit("/", 1)[0]
            if files
            else shown_path(
                source.entity(date_reference=_as_datetime(self.flow._require_date()))
                .path_by_file("x")
                .rsplit("/", 1)[0]
            )
        )
        raise UnknownFile(
            f"O arquivo do --file não está na janela de {self.flow.date_reference} de {source.label}: não é o nome de "
            f"origem de um arquivo do raw nem o nome da saída de um arquivo da janela no controle.{hint} Onde: "
            f"{folder}/ ({plural(len(files), 'arquivo')}; nomes de saída: {', '.join(known[:12]) or 'nenhum'}"
            + (f"; {plural(unnamed, 'arquivo')} ainda sem saída" if unnamed else "")
            + "). Como corrigir: passe o "
            "nome do arquivo no raw ou o nome da saída que o run mostra (<filename>_<timestamp>.<extensão>). "
            "Nada foi processado."
        )

    def ledger(self) -> FileLedger:
        if self._ledger_cache is None:
            items: List[Any] = [self.flow.config.target, *self.flow.config.sources.values()]
            stores = [i for i in items if i.entity is not None and i.entity.sample().storage_provider.stores_files]
            home = stores[0]  # alvo em banco ou catálogo não guarda arquivo: o controle fica no lake da fonte
            self._ledger_cache = FileLedger(
                self.flow.config.name, home.entity.sample().storage_provider, self.flow._client(home)
            )
        return self._ledger_cache

    def plan(self, source: Source, ledger: FileLedger, only: Optional[str]) -> List[Dict[str, Any]]:
        """Compara a janela com o controle, pela chave do arquivo de origem."""
        client = self.flow._client(source)
        window = self.window_files(source)
        current = {item.key for item in window}

        def stat(item: _InputFile) -> Any:
            try:
                return item.entity.stat_by_file(item.name, client)
            except Exception as exc:  # o arquivo sumiu entre a listagem e o stat: sem o nome de origem (AUD-45)
                raise_read_failure(exc, item.entity, item.path)

        def replaces(item: _InputFile, etag: str) -> Optional[FileRecord]:
            previous = ledger.get(item.key)
            if previous is not None:
                return previous if previous.output_path or previous.leftover else None
            return ledger.predecessor(item.day.isoformat(), etag, current)

        if only is not None:
            item = self.find(source, only, ledger, window)
            info = stat(item)
            return [
                {
                    "item": item,
                    "etag": info.etag,
                    "change": "forçado",
                    "process": True,
                    "replaces": replaces(item, info.etag),
                }
            ]
        plan = []
        for item in window:
            etag = stat(item).etag
            previous = ledger.get(item.key)
            if previous is None:
                change, process = "novo", True
            elif previous.etag != etag:
                # o que falhou ou não foi confirmado ainda não foi processado: roda mesmo sem reprocess_changed_files
                change, process = "alterado", bool(self.flow.reprocess_changed_files) or previous.status != "success"
            elif previous.status != "success":
                change, process = "nova tentativa", True
            else:
                change, process = "já processado", False
            plan.append(
                {
                    "item": item,
                    "etag": etag,
                    "change": change,
                    "process": process,
                    "replaces": replaces(item, etag) if process else None,
                }
            )
        return plan

    def _remove_replaced_output(
        self, item: "_InputFile", replaced: Optional[FileRecord], leftover: Sequence[str] = ()
    ) -> Tuple[Optional[str], List[str]]:
        """
        Apaga a saída antiga do mesmo arquivo de origem depois que a nova foi gravada (AUD-39), e as de ``leftover``.
        Devolve a que saiu, para mostrar, e os caminhos que não deu para apagar.
        """
        target = self.flow.config.target
        entity = target.entity_for(item.day)
        client = self.flow._client(target)
        old = replaced.output_path if replaced is not None else None
        if isinstance(entity.save_by, SaveByFile):
            legacy = entity.path_by_file(f"{split_extension(item.name)[0]}.{entity.file_handler.extension}")
            if not entity.is_output_name(legacy.rsplit("/", 1)[-1]) and entity.storage_provider.exists(legacy, client):
                leftover = [*leftover, legacy]
        shown, kept = None, []
        for path in dict.fromkeys([*([old] if old else []), *leftover]):
            if path == self.flow._saved_path:
                continue
            try:
                entity.storage_provider.delete(path, client)
            except StorageNotFound:
                continue
            except Exception as exc:  # aberta por outro processo, sem permissão: o controle guarda, e o próximo run tenta
                logger.warning("saída antiga não apagada (%s): %s", type(exc).__name__, shown_entity_path(entity, path))
                kept.append(path)
                continue
            shown = shown_entity_path(entity, path)
            logger.info("saída antiga do mesmo arquivo de origem apagada: %s", shown)
        return shown, kept

    def run(self, source_name: str, only: Optional[str] = None) -> None:
        source = self.flow.config.sources[source_name]
        ledger = self.ledger()
        plan = self.plan(source, ledger, only)
        summary = {
            "no_dia": len(plan),
            "ja_processados": sum(1 for p in plan if p["change"] == "já processado"),
            "novos": sum(1 for p in plan if p["change"] == "novo"),
            "alterados": sum(1 for p in plan if p["change"] == "alterado"),
            "novas_tentativas": sum(1 for p in plan if p["change"] == "nova tentativa"),
            "forcados": sum(1 for p in plan if p["change"] == "forçado"),
        }
        self.flow._file_summary = summary
        message = (
            f"{summary['no_dia']} na janela · {plural(summary['ja_processados'], 'já processado')} · "
            f"{plural(summary['novos'], 'novo')} · {plural(summary['alterados'], 'alterado')}"
        )
        if summary["novas_tentativas"]:
            message += f" · {summary['novas_tentativas']} com falha antes"
        if summary["forcados"]:
            message += " · --file (forçado)"
        self.flow.collect(skip=(source_name,))
        shared = dict(self.flow._collected()._sources)
        self.flow.results.append(StepResult(step="arquivos", kind="files", status=StepStatus.SUCCESS, message=message))
        taken: Dict[date, Set[str]] = {}
        try:
            for entry in plan:
                self._run_one(source_name, entry, ledger, shared, taken)
        finally:
            if any(f.get("status") == "success" for f in self.flow._files):
                self.flow._record_source_names()  # fontes de arquivos do raw lidas inteiras ao lado do each_file
        failed = [f["file"] for f in self.flow._files if f.get("status") == "failed"]
        if failed:
            codes = [int(f.get("exit_code", 1)) for f in self.flow._files if f.get("status") == "failed"]
            raise FilesFailed(failed, self.flow.config.name, stop=False, exit_code=1 if 1 in codes else max(codes))

    def _run_one(
        self,
        source_name: str,
        entry: Dict[str, Any],
        ledger: FileLedger,
        shared: Dict[str, Any],
        taken: Dict[date, Set[str]],
    ) -> None:
        """Um arquivo de entrada: nome fora do raw → steps → gravação → saída antiga apagada → controle."""
        item: _InputFile = entry["item"]
        previous = ledger.get(item.key)
        if not entry["process"]:
            if entry["change"] == "alterado":
                self.flow._files.append(
                    {
                        "file": previous.output_name if previous is not None else REDACTED,
                        "etag": entry["etag"],
                        "change": "alterado",
                        "status": "skipped_changed",
                        "date_reference": item.day.isoformat(),
                    }
                )
            return
        output_name, written_at = self._assign_output(item, self._taken_names(ledger, item, taken))
        first = len(self.flow.results)
        record: Dict[str, Any] = {
            "file": output_name,
            "written_at": written_at_text(written_at),
            "etag": entry["etag"],
            "change": entry["change"],
            "date_reference": item.day.isoformat(),
        }
        leftover = list(previous.leftover) if previous is not None else []
        saved = False
        try:
            if previous is not None and previous.status == FILE_PENDING:
                removed_pending = self._remove_uncommitted_output(item, previous, leftover)
                if removed_pending:
                    record["removed_uncommitted"] = removed_pending
            self.collect(source_name, item, output_name, shared=shared)
            for step in self.flow.steps:
                self.flow.process(step)
            self._write_ahead(ledger, item, entry, previous, output_name, record["written_at"], leftover)
            self.flow.save(file_name=output_name, date_reference=item.day)
            saved = True
            record.update(status="success", rows=self.flow._rows_written, output_path=self.flow._saved_path)
            removed, leftover = self._remove_replaced_output(item, entry.get("replaces"), leftover)
            if removed:
                record["replaced_output"] = removed
            stuck = len(leftover)
            # a saída da versão 2.0 tem o nome de origem, que não vai para o controle: ela é achada de novo por ele
            leftover = [p for p in leftover if self._naming_entity(item).is_output_name(p.rsplit("/", 1)[-1])]
            if stuck:
                raise PipelineError(
                    f"a saída nova foi gravada, mas {plural(stuck, 'saída antiga')} do mesmo arquivo não pôde ser apagada: "
                    "o alvo está com linhas repetidas. Como corrigir: feche quem está com o arquivo aberto, ou dê a permissão de "
                    "apagar, e rode de novo; o pipeline tenta outra vez."
                )
        except Exception as exc:
            record.update(
                status="failed",
                rows=0,
                error=_describe_failure(exc, self.flow._source_paths(), self.flow.identifiers),
                exit_code=_exit_code(exc),
            )
        record["steps"] = [r.to_dict() for r in self.flow.results[first:]]
        del self.flow.results[first:]
        self.flow._files.append(record)
        ok = record["status"] == "success"
        # a saída que está no lake por causa deste arquivo: a nova, ou (se falhou) a anterior, que continua lá
        output_path = record.get("output_path") or (previous.output_path if previous is not None else None)
        replaced = entry.get("replaces")
        ledger.record(
            FileRecord(
                source_key=item.key,
                date_reference=item.day.isoformat(),
                etag=entry["etag"],
                output_name=output_name,
                written_at=record["written_at"],
                status=record["status"],
                rows=int(record.get("rows") or 0),
                error=record.get("error"),
                output_path=output_path,
                invocation_id=self.flow.invocation_id,
                leftover=tuple(leftover),
            ),
            replaces=replaced if saved and replaced is not None and replaced.source_key != item.key else None,
        )
        if not ok and self.flow.stop_on_file_error:
            raise FilesFailed([output_name], self.flow.config.name, stop=True, exit_code=record["exit_code"])

    def _write_ahead(
        self,
        ledger: FileLedger,
        item: "_InputFile",
        entry: Dict[str, Any],
        previous: Optional[FileRecord],
        output_name: str,
        written_at: str,
        leftover: Sequence[str] = (),
    ) -> None:
        """Registra no controle o nome da saída antes de gravar, com status ``pending`` (FILE-07)."""
        if not isinstance(self.flow.config.target.entity_for(item.day).save_by, SaveByFile):
            return  # MERGE: a partição é regravada inteira, e o próximo run casa de novo pela chave primária
        ledger.record(
            FileRecord(
                source_key=item.key,
                date_reference=item.day.isoformat(),
                etag=entry["etag"],
                output_name=output_name,
                written_at=written_at,
                status=FILE_PENDING,
                output_path=previous.output_path if previous is not None else None,
                invocation_id=self.flow.invocation_id,
                leftover=tuple(leftover),
            )
        )

    def _remove_uncommitted_output(self, item: "_InputFile", pending: FileRecord, leftover: List[str]) -> Optional[str]:
        """
        A saída de um registro ``pending`` (o run anterior caiu entre a gravação da saída e a do controle). Se não der para
        apagar, ela entra em ``leftover``.
        """
        entity = self.flow.config.target.entity_for(item.day)
        if not isinstance(entity.save_by, SaveByFile) or not entity.is_output_name(pending.output_name):
            return None
        path = entity.path_by_file(pending.output_name)
        if path == pending.output_path:
            return None
        try:
            entity.storage_provider.delete(path, self.flow._client(self.flow.config.target))
        except StorageNotFound:
            return None
        except Exception:
            leftover.append(path)
            return None
        shown = shown_entity_path(entity, path)
        logger.warning(
            "saída sem confirmação no controle (o run anterior parou antes de registrá-la) apagada: %s", shown
        )
        return shown

    def collect(
        self, source_name: str, item: "_InputFile", output_name: str, shared: Optional[Dict[str, Any]] = None
    ) -> None:
        """Monta o PipelineData de um arquivo: as fontes comuns (lidas uma vez) e o arquivo."""
        day = self.flow._require_date()
        source = self.flow.config.sources[source_name]
        if shared is None:
            self.flow.collect(skip=(source_name,))
            shared = dict(self.flow._collected()._sources)
        started = _time.perf_counter()
        try:
            frame = item.entity.read_data_by_file(item.name, self.flow._client(source), self.flow.config.mask_key)
        except Exception as exc:  # sumiu entre a listagem e a leitura, permissão, Parquet truncado (AUD-45)
            raise_read_failure(exc, item.entity, item.path, output_name)
        if isinstance(frame, pl.DataFrame):
            frame = self.flow._engine.from_polars(source._select(frame), item.entity)
        frames = dict(shared)
        frames[source_name] = frame
        rows = self.flow._engine.count(frame) if self.flow._engine.is_frame(frame) else 1
        self.flow.results.append(
            StepResult(
                step=source_name,
                kind="collect",
                status=StepStatus.SUCCESS,
                rows_out=rows,
                duration_s=_time.perf_counter() - started,
                message=output_name,
            )
        )
        self.flow.data = PipelineData(
            frames,
            date_reference=day,
            engine=self.flow._engine,
            contract=self.flow.config.target.entity,
            identifiers=self.flow.identifiers,
        )
        self.flow.data.source_entities = self.flow._source_entities()
        self.flow.data.raw_file = f"no arquivo {output_name}"  # os steps leem o arquivo de origem aberto (AUD-37)


class _SourceNames:
    """Os nomes fora do raw dos arquivos de origem lidos inteiros (coluna ``_arquivo``)."""

    def __init__(
        self,
        ledger: FileLedger,
        clock: Callable[[], datetime],
        invocation_id: str,
        naming: BaseEntity,
        mask_key: Optional[MaskKey],
    ):
        self.ledger = ledger
        self.mask_key = mask_key  # a chave do arquivo de origem no controle é HMAC com a chave da máscara
        self.naming = naming  # o alvo do pipeline: o nome é <filename do alvo>_<timestamp>.<extensão do alvo>
        self._clock = clock
        self._next: Optional[datetime] = None
        self._invocation_id = invocation_id
        self.new: List[FileRecord] = []

    def __call__(self, entity: BaseEntity, path: str) -> str:
        key = source_file_key(path, self.mask_key)
        known = self.ledger.get(key)
        if known is not None and known.output_name:
            return known.output_name
        for pending in self.new:
            if pending.source_key == key:
                return pending.output_name
        moment = self._next if self._next is not None else self._clock()
        taken = self.ledger.names() | {r.output_name for r in self.new}
        name = self.naming.output_name(moment)
        while name in taken:
            moment += _ONE_MICROSECOND
            name = self.naming.output_name(moment)
        self._next = moment + _ONE_MICROSECOND
        day = getattr(entity.save_by, "date_reference", None)
        self.new.append(
            FileRecord(
                source_key=key,
                date_reference=day.date().isoformat() if isinstance(day, datetime) else "",
                etag="",
                output_name=name,
                written_at=written_at_text(moment),
                status="success",
                invocation_id=self._invocation_id,
            )
        )
        return name

    def __repr__(self) -> str:
        return f"_SourceNames({self.ledger.pipeline!r}, {plural(len(self.new), 'nome novo', 'nomes novos')})"
