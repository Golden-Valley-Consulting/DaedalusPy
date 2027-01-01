"""Arquivo a arquivo (``Source.each_file``): uma saída por arquivo de origem e o controle em ``_control/``."""

from __future__ import annotations

import difflib
import logging
import re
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
    StorageError,
    StorageNotFound,
    StorageProvider,
)
from daedaluspy.lib_template.data.base.columns import ContractError
from daedaluspy.lib_template.data.base.save_by import (
    SaveByFile,
    _require_snake_case,
)
from daedaluspy.lib_template.governance.masks import (
    REDACTED,
    MaskKey,
    hidden_name_path,
    hide_source_names,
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
from .config import _ONE_MICROSECOND, Window, _as_datetime, _is_io_error, raise_read_failure
from .data import PipelineData
from .errors import FilesFailed, PipelineError, SourceNotFound, UnknownFile
from .step import StepResult, StepStatus

if TYPE_CHECKING:
    from .config import Source
    from .flow import FlowBuilder

logger = logging.getLogger(__name__)


_OLD_TOKEN = re.compile(r"pii-[\w-]+\.")  # o nome que uma prévia da 2.1 dava à saída (um token)


def _stuck(count: int) -> str:
    """A mensagem da saída antiga que não saiu."""
    old = plural(count, "saída antiga", "saídas antigas")
    return (f"a saída nova foi gravada, mas {old} do mesmo arquivo não {'pôde' if count == 1 else 'puderam'} ser "
            f"{'apagada' if count == 1 else 'apagadas'}: o alvo está com linhas repetidas. Como corrigir: feche quem "
            "está com o arquivo aberto, ou dê a permissão de apagar, e rode de novo; o pipeline tenta outra vez.")


FILE_PENDING = "pending"  # status do controle: saída a gravar, ainda sem confirmação (EachFileRun._write_ahead)


@dataclass(frozen=True)
class FileRecord:
    """Uma linha do controle de arquivos."""

    source_key: str
    date_reference: str
    etag: str
    output_name: str
    written_at: str
    status: str  # success | failed | pending (a saída vai ser gravada e ainda não foi confirmada)
    rows: int = 0
    error: Optional[str] = None
    output_path: Optional[str] = None
    invocation_id: str = ""
    leftover: Tuple[str, ...] = ()  # saídas antigas que não puderam ser apagadas: o próximo run tenta de novo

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

    def processed(self, source_key: str) -> Optional[FileRecord]:
        """O registro do arquivo a arquivo. O da leitura inteira, sem etag, só guarda o nome."""
        record = self.get(source_key)
        return record if record is not None and record.etag else None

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

    def predecessor(
        self, date_reference: str, etag: str, current: Set[str], taken: Sequence[FileRecord] = ()
    ) -> Optional[FileRecord]:
        """O registro do mesmo arquivo de origem com outra chave: renomeado, ou com outra chave de máscara."""
        candidates = [
            r
            for r in [*self.records().values(), *self._dropped]
            if r.date_reference == date_reference
            and r.etag == etag
            and (r.output_path or r.leftover or r.status == FILE_PENDING)
            and r.source_key not in current
            and not any(r is other for other in taken)
        ]
        return candidates[0] if candidates else None  # com mais de um, o conteúdo é o mesmo: serve qualquer um

    def record(self, record: FileRecord, replaces: Optional[FileRecord] = None) -> None:
        """Atualiza o registro do arquivo e grava o controle inteiro (troca o arquivo de uma vez)."""
        self.record_many([record], [replaces] if replaces is not None else [])

    def record_many(self, records: Sequence[FileRecord], replaces: Sequence[FileRecord] = ()) -> None:
        """Vários registros numa gravação só do controle (a leitura inteira grava os nomes novos de uma vez)."""
        current = self.records()
        for old in replaces:
            if old.source_key:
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
        window = source.window or Window.day()
        days = window.dates(day)
        if window.kind == "latest":
            try:
                days = source._latest_day(source.entity(date_reference=_as_datetime(day)), day, client)
            except SourceNotFound:  # nenhuma data até a do run: nenhum arquivo, como um dia sem arquivo
                days = []
        for file_day in days:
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
            except Exception as exc:  # o arquivo sumiu entre a listagem e o stat: sem o nome de origem
                raise_read_failure(exc, item.entity, item.path)

        taken: List[FileRecord] = []

        def replaces(item: _InputFile, etag: str) -> Optional[FileRecord]:
            previous = ledger.processed(item.key)
            if previous is not None and (previous.output_path or previous.leftover):
                return previous
            found = ledger.predecessor(item.day.isoformat(), etag, current, taken)
            if found is not None:
                taken.append(found)
            return found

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
            previous = ledger.processed(item.key)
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

    def _old_name_path(self, item: "_InputFile") -> str:
        """O caminho que a versão 2.0 daria à saída: o nome de origem, com a extensão do alvo."""
        entity = self.flow.config.target.entity_for(item.day)
        return entity.path_by_file(f"{split_extension(item.name)[0]}.{entity.file_handler.extension}")

    def _old_name_output(self, item: "_InputFile") -> Optional[str]:
        """A saída que a versão 2.0 gravou com o nome de origem, se ela ainda está no alvo."""
        target = self.flow.config.target
        entity = target.entity_for(item.day)
        if not isinstance(entity.save_by, SaveByFile):
            return None
        path = self._old_name_path(item)
        if entity.is_output_name(path.rsplit("/", 1)[-1]):
            return None
        try:
            return path if entity.storage_provider.exists(path, self.flow._client(target)) else None
        except StorageError as exc:
            if type(exc) is StorageError:  # nome que este storage não aceita: a versão 2.0 também não gravou aqui
                return None
            raise

    def _remove_outputs(self, item: "_InputFile", paths: Sequence[str]) -> Tuple[Optional[str], List[str]]:
        """Apaga as saídas antigas de um arquivo. Devolve a que saiu, para mostrar, e as que não deu para apagar."""
        target = self.flow.config.target
        return self._remove(target.entity_for(item.day), self.flow._client(target), paths)

    def _remove(self, entity: BaseEntity, client: Any, paths: Sequence[str]) -> Tuple[Optional[str], List[str]]:
        shown, kept = None, []
        for path in dict.fromkeys(paths):
            if path == self.flow._saved_path:
                continue
            try:
                entity.storage_provider.delete(path, client)
            except StorageNotFound:
                continue
            except Exception as exc:  # aberta por outro, sem permissão: o controle guarda, e o próximo run tenta
                logger.warning("saída antiga não apagada (%s): %s", type(exc).__name__, shown_entity_path(entity, path))
                kept.append(path)
                continue
            shown = shown_entity_path(entity, path)
            logger.info("saída antiga do mesmo arquivo de origem apagada: %s", shown)
        return shown, kept

    @staticmethod
    def _recordable(path: Optional[str]) -> bool:
        """
        O nome é o de uma saída por arquivo (com o ``filename`` de hoje ou o de antes) e pode ir para o controle?
        A saída da versão 2.0 tem o nome de origem: não vai, e é achada de novo por ele.
        """
        name = str(path or "").rsplit("/", 1)[-1]
        return SaveByFile.parse_output_name(name) is not None or _OLD_TOKEN.match(name) is not None

    def _own_output(self, item: "_InputFile", prior: Optional[FileRecord]) -> Optional[str]:
        """A saída que é só deste arquivo. A partição do MERGE é de todos os arquivos: nunca é a saída antiga de um."""
        if prior is None or not prior.output_path or not isinstance(self._naming_entity(item).save_by, SaveByFile):
            return None
        from_old_ledger = not prior.source_key  # controle da 2.0: o caminho tem o nome de origem
        return prior.output_path if from_old_ledger or self._recordable(prior.output_path) else None

    def _settle_missing(self, source: Source, ledger: FileLedger, current: Set[str]) -> None:
        """
        O que sobrou de um arquivo que já saiu da origem, e por isso não volta na janela: a saída antiga que não foi
        apagada e a nova de um run que caiu antes de o controle apontar para ela (a anterior continua valendo, se ainda
        está no alvo). A última saída do arquivo nunca é apagada.
        """
        target = self.flow.config.target
        window, today = source.window or Window.day(), self.flow._require_date()
        days = window.dates(today)
        for record in list(ledger.records().values()):
            unconfirmed = record.status == FILE_PENDING and record.output_path is not None
            if record.source_key in current or not (record.leftover or unconfirmed):
                continue
            day = date.fromisoformat(record.date_reference)
            if day not in days and not (window.kind == "latest" and day <= today):
                continue
            entity, paths, client = target.entity_for(day), list(record.leftover), self.flow._client(target)
            valid, status = record.output_path, record.status
            if unconfirmed:
                status = "failed"  # se o arquivo voltar à origem, é processado de novo
                if isinstance(entity.save_by, SaveByFile):
                    new = entity.path_by_file(record.output_name)
                    if valid != new and not entity.path_exists(str(valid), client) and entity.path_exists(new, client):
                        valid = new  # controle de uma versão que apagava a antiga antes de apontar a nova
                    paths.append(new)
                    status = "success" if valid == new else status
            _, kept = self._remove(entity, client, [p for p in paths if p != valid])
            ledger.record(replace(record, leftover=tuple(kept), status=status, output_path=valid))
            if kept:
                self.flow._files.append(
                    {
                        "file": record.output_name,
                        "written_at": record.written_at,
                        "etag": record.etag,
                        "change": "fora da origem",
                        "date_reference": record.date_reference,
                        "status": "failed",
                        "rows": 0,
                        "error": f"FALHOU: {_stuck(len(kept))}",
                        "exit_code": 1,
                        "steps": [],
                    }
                )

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
            if only is None:
                followed = [entry["replaces"].source_key for entry in plan if entry["replaces"] is not None]
                self._settle_missing(source, ledger, {*followed, *(entry["item"].key for entry in plan)})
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
        previous = ledger.processed(item.key)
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
        prior: Optional[FileRecord] = entry.get("replaces") or previous
        old = self._own_output(item, prior)
        leftover = list(prior.leftover) if prior is not None else []
        writing = saved = False
        try:
            if prior is not None and prior.status == FILE_PENDING:
                removed_pending = self._remove_uncommitted_output(item, prior, leftover)
                if removed_pending:
                    record["removed_uncommitted"] = removed_pending
            self.collect(source_name, item, output_name, shared=shared)
            for step in self.flow.steps:
                self.flow.process(step)
            self._write_ahead(ledger, item, entry, prior, output_name, record["written_at"], leftover)
            writing = True
            self.flow.save(file_name=output_name, date_reference=item.day)
            saved = True
            leftover = [*([old] if old else []), *leftover]  # antes de apagar: se o storage falhar, o controle sabe
            record.update(status="success", rows=self.flow._rows_written, output_path=self.flow._saved_path)
            if leftover:  # o controle aponta a nova antes de a antiga sair: uma queda aqui não deixa o alvo sem saída
                self._write_ahead(
                    ledger, item, entry, prior, output_name, record["written_at"], leftover, self.flow._saved_path
                )
            removed, leftover = self._remove_outputs(item, leftover)
            legacy = self._old_name_output(item)
            if legacy is not None:
                found, stuck = self._remove_outputs(item, [legacy])
                removed = removed or found
                if stuck:  # fora do controle: o caminho tem o nome de origem, e o próximo run o acha de novo por ele
                    raise PipelineError(_stuck(len(leftover) + len(stuck)))
            if removed:
                record["replaced_output"] = removed
            if leftover:
                raise PipelineError(_stuck(len(leftover)))
        except Exception as exc:
            if writing and not saved and not isinstance(exc, ContractError):  # a gravação pode ter chegado ao storage
                unsure = FileRecord(item.key, item.day.isoformat(), entry["etag"], output_name, "", FILE_PENDING)
                self._remove_uncommitted_output(item, unsure, leftover)
            record.update(
                status="failed",
                rows=0,
                error=self._failure(exc, item),
                exit_code=_exit_code(exc),
            )
        record["steps"] = [r.to_dict() for r in self.flow.results[first:]]
        del self.flow.results[first:]
        self.flow._files.append(record)
        ok = record["status"] == "success"
        # a saída que está no lake por causa deste arquivo: a nova, ou (se falhou) a anterior, que continua lá
        output_path = record.get("output_path") or self._kept_output(item, prior)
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
                leftover=tuple(path for path in leftover if self._recordable(path)),
            ),
            replaces=self._taken_over(prior, item),
        )
        if not ok and self.flow.stop_on_file_error:
            raise FilesFailed([output_name], self.flow.config.name, stop=True, exit_code=record["exit_code"])

    @staticmethod
    def _taken_over(prior: Optional[FileRecord], item: "_InputFile") -> Optional[FileRecord]:
        """O registro com a chave antiga do mesmo arquivo: o novo leva as saídas dele, e ele sai do controle."""
        return prior if prior is not None and prior.source_key != item.key else None

    def _failure(self, exc: BaseException, item: "_InputFile") -> str:
        """O erro de um arquivo, para o controle e o ``run_results.json``: sem valor do dado e sem o nome de origem."""
        raw_file = self.flow.data.raw_file if self.flow.data is not None else None
        text = _describe_failure(exc, self.flow._source_paths(), self.flow.identifiers, raw_file)
        by_file = isinstance(self._naming_entity(item).save_by, SaveByFile)
        paths = [item.path, *([self._old_name_path(item)] if by_file else [])]
        hidden = hide_source_names(text, {path: hidden_name_path(path, split_extension(path)[1]) for path in paths})
        if hidden is None and _is_io_error(exc):
            return f"FALHOU: {type(exc).__name__}: o texto da exceção não é guardado (tem o nome do arquivo de origem)."
        return text if hidden is None else hidden

    def _kept_output(self, item: "_InputFile", prior: Optional[FileRecord]) -> Optional[str]:
        """O caminho que o controle guarda enquanto a saída nova não foi gravada: a de antes, que continua no lake."""
        if not isinstance(self._naming_entity(item).save_by, SaveByFile):
            return prior.output_path if prior is not None else None
        old = self._own_output(item, prior)
        return old if self._recordable(old) else None

    def _write_ahead(
        self,
        ledger: FileLedger,
        item: "_InputFile",
        entry: Dict[str, Any],
        prior: Optional[FileRecord],
        output_name: str,
        written_at: str,
        leftover: Sequence[str] = (),
        saved: Optional[str] = None,
    ) -> None:
        """
        Registra no controle o nome da saída antes de gravar, com status ``pending``. ``saved`` é o caminho da saída
        nova, depois de gravada e antes de a antiga ser apagada.
        """
        if not isinstance(self._naming_entity(item).save_by, SaveByFile):
            return  # MERGE: a partição é regravada inteira, e o próximo run casa de novo pela chave primária
        ledger.record(
            FileRecord(
                source_key=item.key,
                date_reference=item.day.isoformat(),
                etag=entry["etag"],
                output_name=output_name,
                written_at=written_at,
                status=FILE_PENDING,
                output_path=saved or self._kept_output(item, prior),
                invocation_id=self.flow.invocation_id,
                leftover=tuple(path for path in leftover if self._recordable(path)),
            ),
            replaces=self._taken_over(prior, item),
        )

    def _remove_uncommitted_output(self, item: "_InputFile", pending: FileRecord, leftover: List[str]) -> Optional[str]:
        """
        A saída de um registro ``pending`` (o run anterior caiu entre a gravação da saída e a do controle).
        Se não der para apagar, ela entra em ``leftover``.
        """
        entity = self.flow.config.target.entity_for(item.day)
        if not isinstance(entity.save_by, SaveByFile) or SaveByFile.parse_output_name(pending.output_name) is None:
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
        except Exception as exc:  # sumiu entre a listagem e a leitura, permissão, Parquet truncado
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
        self.flow.data.raw_file = f"no arquivo {output_name}"  # os steps leem o arquivo de origem aberto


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
