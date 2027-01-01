"""
Retenção do ``daedaluspy retention``. Saiu da lib na 2.1: a lib só lê e grava.

Funciona em dois tempos: ``plan()`` mostra o que venceu (partições, linhas por ação,
o que fica retido por ``legal_hold``) sem gravar nada; ``apply(plan)`` executa. As máscaras e
os tipos (``Erasure``, ``LegalHold``) são os da lib do projeto, recebidos em ``LibGovernance``.

- Com ``Retention(after=coluna)``: reescreve só as partições com linhas vencidas.
- Sem ``after``: o prazo conta pela data da partição (a pasta) e o arquivo inteiro vence.
- ``Erasure.DELETE`` apaga as linhas (e o arquivo, se não sobrar nenhuma).
- ``Erasure.ANONYMIZE`` é irreversível e falha fechado, como a leitura: o valor some das
  colunas pessoais do contrato e de TODA coluna fora do contrato, inclusive a repetida que o
  leitor de CSV renomeia (``cpf.1``). Texto vira ``***``, o resto vira nulo. Nunca é HMAC:
  máscara é pseudonimização, não anonimização (art. 12; art. 13, § 4º). Depois de gravar, o
  job relê a partição e confere que nada fora de ``***`` ou nulo sobrou; se sobrou, falha e não
  marca como feito. O plano e o resultado listam as colunas fora do contrato tratadas.
- Partição já anonimizada aparece como "já anonimizado" e não é regravada (idempotente).
- Arquivo não tabular (JSON, XML, PDF, ZIP) não tem coluna para anonimizar: com ANONYMIZE ele
  falha com a correção (``Erasure.DELETE``) em vez de fingir que fez. O mesmo vale para o que
  não dá para avaliar (layout por sufixo sem ``after``, coluna ``after`` ausente no arquivo).
- Tabela (Delta, Iceberg, SQL): cada parte é regravada numa transação e, no fim, as versões
  antigas da tabela são apagadas (o histórico guardaria o que venceu). Rode fora da janela de
  carga: quem lê uma versão antiga nesse momento perde os arquivos dela.
- ``legal_hold`` (exceção da lei) impede a ação e aparece no plano.

Cada partição é processada inteira em memória, validada e só então gravada por cima. Erro
inesperado para o job na hora; partição impossível de tratar não impede as outras, mas o job
termina com falha e não grava o registro da entidade. O relatório lista o que foi e o que não
foi feito, só com caminhos, nomes de coluna e contagens, nunca valores. CSV é lido como texto
(CPF com zero à esquerda e linhas que ficam voltam iguais) e regravado com o cabeçalho original.
"""
from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from io import BytesIO, StringIO
from typing import Any, Dict, List, Optional, Sequence, Tuple

import polars as pl

from daedaluspy.governance.lake import (
    Partition,
    control_path,
    entity_labels,
    is_table,
    list_partitions,
    loose_rows,
    stores_files,
)
from daedaluspy.governance.project import LibGovernance
from daedaluspy.lib_template.data.base.columns import Column, _convert_series
from daedaluspy.lib_template.data.base.handlers import ParquetParts
from daedaluspy.lib_template.governance.masks import (
    MASKED_ATTR,
    REDACTED,
    UNDECLARED_MASK,
    attrs_from_parquet,
    shown_entity_path,
)
from daedaluspy.lib_template.tools.frames import is_frame, series_of, to_pandas
from daedaluspy.lib_template.tools.logger.redact import scrub_text, shown_path
from daedaluspy.lib_template.tools.text import plural

KEEP = "manter"
HOLD = "retido"
DELETE_FILE = "apagar arquivo"
DELETE_ROWS = "apagar linhas"
ANONYMIZE_FILE = "anonimizar arquivo"
ANONYMIZE_ROWS = "anonimizar linhas"
ALREADY = "já anonimizado"
IMPOSSIBLE = "impossível"

DONE = "feito"
PENDING = "não feito"
FAILED = "falhou"
ALREADY_DONE = "já estava feito"

_SHOWN = (HOLD, IMPOSSIBLE, ALREADY)  # ações que aparecem no relatório mesmo sem mudar nada

FIX_DELETE = (
    "declare Retention(..., then=Erasure.DELETE) nessa entidade (o arquivo vencido é apagado inteiro) "
    "ou converta a origem para um formato tabular (CSV, Parquet) com as colunas declaradas"
)
FIX_UNREADABLE = (
    "abra a partição pela lib (daedaluspy show {entity} --date {day}) para ver o erro; corrija o arquivo na "
    "origem (truncado, aspas abertas, formato trocado) ou apague-o, e rode a retenção de novo"
)
_POSITION = re.compile(r"\b(?:line|linha)\s+(\d+)", re.IGNORECASE)
FIX_NOT_TABULAR_ROWS = (
    "tire o after e declare Retention(..., then=Erasure.DELETE) nessa entidade (o prazo conta pela data da "
    "partição e o arquivo vencido é apagado inteiro)"
)


class RetentionError(RuntimeError):
    """O job de retenção não pôde planejar ou aplicar uma partição."""


class RetentionFailed(RetentionError):
    """Falha no meio do ``apply``: o relatório diz o que foi e o que não foi feito."""

    def __init__(self, message: str, report: "RetentionReport"):
        super().__init__(message)
        self.report = report


@dataclass
class RetentionItem:
    """Uma partição no plano: ação, linhas afetadas e o estado depois do ``apply``."""

    entity: str
    path: str
    day: Optional[date]
    action: str
    rows: int = 0
    total_rows: int = 0
    reason: str = ""
    status: str = PENDING
    fix: str = ""
    undeclared: List[str] = field(default_factory=list)  # colunas fora do contrato tratadas como *** (só o nome)
    undated: int = 0  # linhas sem data (ou com data ilegível) na coluna after: o prazo não conta
    after: Optional[str] = None
    loose: bool = False  # a linha de tabela sem valor de partição: falha, mas não impede a limpeza do histórico
    shown: str = ""  # o caminho para mostrar, calculado com a entidade (arquivo de origem sai como token)

    @property
    def changes(self) -> bool:
        return self.action in (DELETE_FILE, DELETE_ROWS, ANONYMIZE_FILE, ANONYMIZE_ROWS) and self.rows > 0

    @property
    def shown_path(self) -> str:
        """O caminho como sai no relatório (nunca com valor pessoal nem nome de arquivo de origem)."""
        return self.shown or shown_path(self.path)

    @property
    def shown_undeclared(self) -> List[str]:
        """Nomes das colunas fora do contrato como saem no relatório (nome com cara de dado pessoal vira ***)."""
        return [scrub_text(name) for name in self.undeclared]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "entity": self.entity, "path": self.shown_path,
            "partition_date": None if self.day is None else self.day.isoformat(),
            "action": self.action, "rows": self.rows, "total_rows": self.total_rows, "reason": self.reason,
            "status": self.status, "fix": self.fix or None, "undeclared_columns": self.shown_undeclared,
            "undated_rows": self.undated,
        }


@dataclass
class EntityPlan:
    """Plano de uma entidade: data de corte, ação final e as partições afetadas."""

    entity: str
    cutoff: date
    then: str
    rule: str
    legal_hold: Optional[str] = None
    items: List[RetentionItem] = field(default_factory=list)

    @property
    def rows(self) -> int:
        return sum(i.rows for i in self.items if i.changes)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "entity": self.entity, "cutoff": self.cutoff.isoformat(), "then": self.then, "rule": self.rule,
            "legal_hold": self.legal_hold, "items": [i.to_dict() for i in self.items],
        }


@dataclass
class RetentionReport:
    """Plano (e resultado, depois do apply) de todas as entidades."""

    date_reference: date
    applied: bool
    plans: List[EntityPlan] = field(default_factory=list)
    error: Optional[str] = None

    @property
    def items(self) -> List[RetentionItem]:
        return [item for plan in self.plans for item in plan.items]

    @property
    def ok(self) -> bool:
        return self.error is None and not any(i.status == FAILED for i in self.items)

    def summary(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for item in self.items:
            if item.changes or item.action in _SHOWN:
                counts[item.action] = counts.get(item.action, 0) + item.rows
        return counts

    def to_dict(self) -> Dict[str, Any]:
        return {
            "date_reference": self.date_reference.isoformat(),
            "applied": self.applied,
            "ok": self.ok,
            "error": self.error,
            "summary": self.summary(),
            "entities": [p.to_dict() for p in self.plans],
        }

    def format(self) -> str:
        mode = "aplicado" if self.applied else "plano (nada foi gravado; use apply para executar)"
        lines = [f"retenção · {self.date_reference.isoformat()} · {mode}"]
        for plan in self.plans:
            hold = f" · RETIDO: {plan.legal_hold}" if plan.legal_hold else ""
            lines.append(f"{plan.entity}: {plan.rule} · corte {plan.cutoff.isoformat()}{hold}")
            relevant = [i for i in plan.items if i.changes or i.action in _SHOWN or i.undated]
            if not relevant:
                lines.append("  nada vencido")
            for item in relevant:
                status = f" [{item.status}]" if self.applied else ""
                reason = f" ({item.reason})" if item.reason else ""
                lines.append(f"  {item.action:<18} {item.rows:>8} linha(s)  {item.shown_path}{reason}{status}")
                if item.undeclared and item.action in (ANONYMIZE_FILE, ANONYMIZE_ROWS, ALREADY):
                    lines.append(f"  {'':<18} fora do contrato, tratadas como {REDACTED}: "
                                 f"{', '.join(item.shown_undeclared)}")
                if item.fix and item.action == IMPOSSIBLE:
                    lines.append(f"  {'':<18} corrigir: {item.fix}")
                if item.undated:
                    lines.append(f"  {'':<18} AVISO: {plural(item.undated, 'linha')} sem data em {item.after}: o prazo "
                                 "não conta e essas linhas nunca vencem (preencha a data na origem)")
        if self.error:
            lines.append(f"FALHOU: {self.error}")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# leitura e gravação de uma partição (só dentro do job; nada sai daqui aberto)
# ---------------------------------------------------------------------------
def _instance(entity: Any) -> Any:
    """Instância de exemplo quando recebe a classe da entidade."""
    sample = getattr(entity, "sample", None)
    return sample() if isinstance(entity, type) and sample is not None else entity


def _is_csv(entity: Any) -> bool:
    return type(entity.file_handler).__name__ == "CSVHandler"


def _csv_format(entity: Any) -> Tuple[str, str]:
    """Separador e encoding do handler da entidade; a base de antes da 2.3 só tem vírgula e UTF-8."""
    handler = entity.file_handler
    return getattr(handler, "separator", ","), getattr(handler, "encoding", "utf-8")


def _read_frame(entity: Any, raw: bytes) -> Any:
    """Lê a partição sem máscara, só para reescrever dentro do job."""
    handler = entity.file_handler
    if handler.extension == "parquet":
        import pyarrow.parquet as pq

        with pq.ParquetFile(BytesIO(raw)) as source:
            table = source.read()
        # pelo Polars: o to_pandas do Arrow leva inteiro com nulo para float, e um id acima de 2^53 mudaria
        frame = to_pandas(pl.from_arrow(table))
        frame.attrs = attrs_from_parquet(table.schema.metadata)
        return frame
    if _is_csv(entity):
        import pandas as pd

        separator, encoding = _csv_format(entity)
        return pd.read_csv(BytesIO(raw), dtype=str, keep_default_na=False, na_values=[""], sep=separator, encoding=encoding)
    if handler.extension == "xlsx":
        import pandas as pd

        # cada célula como está: sem isso, o texto '00000000191' viraria o número 191 nas linhas que ficam
        return pd.read_excel(BytesIO(raw), dtype=object, keep_default_na=False, na_values=[""])
    frame = handler.read_data(BytesIO(raw), dtypes=None)
    return to_pandas(frame) if is_frame(frame) else frame


def _csv_header(raw: bytes, separator: str, encoding: str) -> List[str]:
    """Cabeçalho do CSV como está no arquivo (nome repetido continua repetido)."""
    first = raw.decode(encoding.replace("utf-8", "utf-8-sig"), "replace").splitlines()[:1]
    return next(csv.reader(StringIO(first[0]), delimiter=separator), []) if first else []


def _header(entity: Any, raw: bytes, frame: Any, lib: LibGovernance) -> List[str]:
    """Nomes das colunas para regravar."""
    names = [str(c) for c in frame.columns]
    if _is_csv(entity):
        original = _csv_header(raw, *_csv_format(entity))
        if len(original) == len(names):
            names = original
    _, undeclared = anonymize_positions(frame, entity, lib)
    used: Dict[str, int] = {}
    out = []
    for position, name in enumerate(names):
        if position in undeclared and scrub_text(name) != name:
            name = REDACTED
        if not _is_csv(entity):  # Parquet e Excel não aceitam nome repetido
            used[name] = used.get(name, 0) + 1
            name = name if used[name] == 1 else f"{name}_{used[name]}"
        out.append(name)
    return out


def _row_count(entity: Any, raw: bytes) -> int:
    handler = entity.file_handler
    if handler.extension == "parquet":
        import pyarrow.parquet as pq

        return int(pq.ParquetFile(BytesIO(raw)).metadata.num_rows)
    if getattr(handler, "tabular", False):
        return len(handler.read_data(BytesIO(raw), dtypes=None))
    return 1


def _serialize(entity: Any, frame: Any, header: Optional[List[str]] = None) -> bytes:
    if header is not None:
        frame = frame.copy()
        frame.columns = header
    buffer = BytesIO()
    extension = entity.file_handler.extension
    try:
        schema = entity._arrow_schema(frame) if extension == "parquet" else None
        if _is_csv(entity):  # texto como veio, com o cabeçalho original (o nome repetido também)
            separator, encoding = _csv_format(entity)
            frame.to_csv(buffer, index=False, sep=separator, encoding=encoding)
        else:
            entity.file_handler.write_data(frame, buffer, schema=schema)
    except (TypeError, ValueError) as exc:  # ArrowTypeError, ArrowInvalid: nunca grava pela metade nem finge
        raise RetentionError(
            f"a partição reescrita não pôde ser gravada em {extension} ({type(exc).__name__}): uma coluna ficou com "
            f"um tipo que o {extension} não aceita. Onde: {entity.name}, colunas pessoais e fora do contrato. "
            "Como corrigir: declare a coluna no contrato da entidade (Columns) com o tipo dela, ou use "
            "then=Erasure.DELETE. A partição ficou como estava (nada foi gravado) e o registro da retenção não foi "
            "gravado."
        ) from exc
    data = buffer.getvalue()
    check = entity.file_handler.read_data(BytesIO(data), dtypes=None)  # confere antes de gravar por cima
    if len(check) != len(frame):
        raise RetentionError(f"{entity.name}: a reescrita não confere ({len(check)} != {plural(len(frame), 'linha')}).")
    return data


def _load(entity: Any, client: Any, path: str) -> Tuple[Any, bytes]:
    """A partição sem máscara e os bytes do arquivo (vazio na tabela, que não tem arquivo para regravar)."""
    if is_table(entity):
        return to_pandas(entity._load(path, client)), b""
    raw = entity.storage_provider.get_data_buffer(path, client).getvalue()
    return _read_frame(entity, raw), raw


def _store(entity: Any, client: Any, path: str, frame: Any, header: List[str]) -> None:
    """Grava a partição reescrita por cima: o arquivo, ou a parte da tabela numa transação."""
    if is_table(entity):
        entity._save_table(frame, path, client)
    else:
        entity.storage_provider.save_data_buffer(_serialize(entity, frame, header), path, client)


def delete_path(entity: Any, client: Any, path: str) -> None:
    """Apaga um arquivo (``StorageProvider.delete``) ou a parte de uma tabela."""
    if is_table(entity):
        entity._delete_table_part(path, client)
        return
    parts = ParquetParts(entity.storage_provider, client, ParquetParts.owner(path))
    if parts.path != path:  # uma parte que o Spark gravou: sai também da lista de partes
        parts.delete(path)
        return
    entity.storage_provider.delete(path, client)


def _after_dates(frame: Any, column: Any) -> Any:
    """A data de cada linha pela mesma conversão da leitura; ``None`` na vazia e na que a lib recusaria."""
    import pandas as pd

    wanted = Column(str(column), date, date_format=getattr(column, "date_format", None))

    def day(value: Any) -> Any:
        try:
            return _convert_series(series_of(str(column), [None if _is_null(value) else value]), wanted)[0]
        except (ValueError, TypeError, OverflowError):
            return None

    known: Dict[Any, Any] = {}
    return pd.Series([known[v] if v in known else known.setdefault(v, day(v)) for v in frame[str(column)]],
                     index=frame.index, dtype=object)


def _expired(frame: Any, column: Any, cutoff: date) -> Any:
    """``Series`` booleana: a data da coluna ``after`` é anterior ao corte."""
    return _after_dates(frame, column).map(lambda d: d is not None and d < cutoff).astype(bool)


def _undated(frame: Any, column: Any) -> Any:
    """``Series`` booleana: a linha não tem data (vazia ou ilegível) na coluna ``after`` e nunca vence."""
    return _after_dates(frame, column).map(lambda d: d is None).astype(bool)


def _all_rows(frame: Any) -> Any:
    import pandas as pd

    return pd.Series(True, index=frame.index)


def _undeclared_names(frame: Any, entity: Any, lib: LibGovernance) -> List[str]:
    _, undeclared = anonymize_positions(frame, entity, lib)
    return [str(frame.columns[position]) for position in undeclared]


# ---------------------------------------------------------------------------
# anonimização (art. 12): só o job usa
# ---------------------------------------------------------------------------
def anonymize_positions(df: Any, contract: Any, lib: LibGovernance) -> Tuple[List[int], List[int]]:
    """Posições das colunas que a anonimização apaga."""
    personal = lib.masks.personal_columns(contract)
    declared = set(lib.masks.declared_columns(contract))
    found_personal: List[int] = []
    undeclared: List[int] = []
    for position, column in enumerate(getattr(df, "columns", ())):
        name = str(column)
        if name in personal:
            found_personal.append(position)
        elif name not in declared:
            undeclared.append(position)
    return found_personal, undeclared


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, (list, tuple, dict, set, bytes, bytearray)) or bool(getattr(value, "ndim", 0)):
        return False  # lista, struct, bytes e array (Parquet aninhado) não são nulo, nem com um elemento nulo
    try:
        import pandas as pd

        return bool(pd.isna(value))
    except (TypeError, ValueError):  # lista, dicionário: não é nulo
        return False


def is_anonymous_value(value: Any) -> bool:
    """O valor não revela nada: nulo ou ``***`` (a forma da anonimização)."""
    if isinstance(value, str):
        return value == REDACTED
    return _is_null(value)


def _textual(series: Any) -> bool:
    """A coluna é de texto: tipo string, ou object só com texto e nulo (não lista, struct, bytes, data...)."""
    import pandas as pd

    if pd.api.types.is_object_dtype(series):
        return all(isinstance(value, str) or _is_null(value) for value in series)
    return bool(pd.api.types.is_string_dtype(series))


def anonymize_frame(df: Any, contract: Any, lib: LibGovernance, rows: Any = None) -> Any:
    """Anonimização irreversível (retenção, art. 12): falha fechado, nunca HMAC."""
    personal, undeclared = anonymize_positions(df, contract, lib)
    out = df.copy()
    selector = slice(None) if rows is None else rows
    for position in (*personal, *undeclared):
        original = out.iloc[:, position]
        series = original.astype(object).copy()
        replacement = REDACTED if _textual(original) else None
        series.loc[selector] = series.loc[selector].map(
            lambda v, new=replacement: None if _is_null(v) else new
        )
        out.isetitem(position, series)
    out.attrs = dict(df.attrs)
    return out


def anonymized_rows(df: Any, contract: Any, lib: LibGovernance) -> Any:
    """Linhas sem valor aberto nas colunas que a anonimização apaga (só nulo ou ``***``)."""
    import pandas as pd

    personal, undeclared = anonymize_positions(df, contract, lib)
    done = pd.Series(True, index=df.index)
    for position in (*personal, *undeclared):
        done &= df.iloc[:, position].map(is_anonymous_value).astype(bool)
    return done


def is_anonymized_row(row: Any, columns: Any) -> bool:
    """A linha está vazia ou ``***`` nas ``columns`` dadas."""
    for column in columns:
        value = row[column]
        if value is None or value != value:
            continue
        if str(value) != REDACTED:
            return False
    return True


# ---------------------------------------------------------------------------
# plano e execução
# ---------------------------------------------------------------------------
class RetentionJob:
    """Planeja e aplica a retenção das entidades numa data de referência."""

    def __init__(self, entities: Sequence[Any], client: Any, date_reference: date, lib: LibGovernance):
        if isinstance(date_reference, datetime):
            date_reference = date_reference.date()
        if not isinstance(date_reference, date):
            raise TypeError("RetentionJob: date_reference é obrigatória (date), nunca o relógio escondido.")
        self.entities = [_instance(e) for e in entities]
        self._names = entity_labels(self.entities)
        self.client = client
        self.date_reference = date_reference
        self.lib = lib

    def _client_for(self, entity: Any) -> Any:
        return self.client(entity) if callable(self.client) and not hasattr(self.client, "read_bytes") else self.client

    def plan(self) -> RetentionReport:
        report = RetentionReport(date_reference=self.date_reference, applied=False)
        for entity in self.entities:
            retention = entity.retention
            if retention is None:
                continue
            hold = retention.legal_hold
            hold_text = None if hold is None else (hold.describe() if isinstance(hold, self.lib.types.LegalHold) else str(hold))
            plan = EntityPlan(
                entity=self._names[id(entity)], cutoff=retention.cutoff(self.date_reference), then=retention.then.value,
                rule=retention.describe(), legal_hold=hold_text,
            )
            client = self._client_for(entity)
            with loose_rows() as loose:
                partitions = list_partitions(entity, client)
            for partition in partitions:
                plan.items.append(self._plan_or_unreadable(entity, client, partition, plan))
            if loose:  # não está em parte nenhuma: o prazo dela não foi conferido, e o job não pode dizer que terminou
                table = entity._table(client)[1]
                item = self._item(entity, Partition(path=table.name, day=None))
                item.loose = True
                plan.items.append(self._impossible(
                    item, plan, f"há linha sem valor em {table.partition}, gravada por fora da lib",
                    f"preencha {table.partition} ou apague a linha, e rode a retenção de novo"))
            report.plans.append(plan)
        return report

    def _plan_or_unreadable(self, entity: Any, client: Any, partition: Partition, plan: EntityPlan) -> RetentionItem:
        """Partição ilegível vira item "impossível" com o caminho e a correção; as outras seguem."""
        try:
            return self._plan_partition(entity, client, partition, plan)
        except (RetentionError, OSError, ConnectionError):
            raise
        except Exception as exc:
            if type(exc).__module__.split(".")[0] in ("azure", "botocore", "google"):
                raise
            item = self._item(entity, partition)
            match = _POSITION.search(str(exc))
            where = f", linha {match.group(1)}" if match else ""
            day = partition.day.isoformat() if partition.day else "<data>"
            return self._impossible(item, plan, f"partição ilegível ({type(exc).__name__}{where})",
                                    FIX_UNREADABLE.format(entity=entity.name, day=day))

    @staticmethod
    def _item(entity: Any, partition: Partition) -> RetentionItem:
        return RetentionItem(entity=entity.name, path=partition.path, day=partition.day, action=KEEP,
                             shown=shown_entity_path(entity, partition.path))

    def _plan_partition(self, entity: Any, client: Any, partition: Partition, plan: EntityPlan) -> RetentionItem:
        retention = entity.retention
        item = self._item(entity, partition)
        after = None if retention.after is None else str(retention.after)
        anonymize = retention.then is self.lib.types.Erasure.ANONYMIZE
        tabular = bool(getattr(entity.file_handler, "tabular", False))
        extension = entity.file_handler.extension
        if after is None:
            if partition.day is None:
                return self._impossible(item, plan, "layout por sufixo sem data",
                                        "declare Retention(after=<coluna de data>) para contar o prazo pela linha")
            if partition.day >= plan.cutoff:
                return item
            if is_table(entity):
                frame, raw = _load(entity, client, partition.path)
            else:
                raw = entity.storage_provider.get_data_buffer(partition.path, client).getvalue()
            if not anonymize:
                item.total_rows = len(frame) if is_table(entity) else _row_count(entity, raw)
                item.action, item.rows = DELETE_FILE, item.total_rows
                return self._held(item, plan)
            if not tabular:
                return self._impossible(item, plan, f"arquivo {extension} não é tabular: não há coluna para anonimizar",
                                        FIX_DELETE)
            if not is_table(entity):
                frame = _read_frame(entity, raw)
            expired = _all_rows(frame)  # a partição inteira venceu
        else:
            if not tabular:
                return self._impossible(item, plan, f"arquivo {extension} não é tabular: não há linha nem coluna "
                                        f"'{after}' para conferir o prazo", FIX_NOT_TABULAR_ROWS)
            frame, _ = _load(entity, client, partition.path)
            item.total_rows = len(frame)
            if after not in frame.columns:
                return self._impossible(item, plan, f"coluna '{after}' não está no arquivo",
                                        f"confira Retention(after=...) e o contrato de {entity.name}")
            expired = _expired(frame, retention.after, plan.cutoff)
            item.after = after
            item.undated = int(_undated(frame, retention.after).sum())
            if not anonymize:
                item.action, item.rows = DELETE_ROWS, int(expired.sum())
                if item.rows == 0:
                    item.action = KEEP
                return self._held(item, plan)
        item.total_rows = len(frame)
        item.undeclared = _undeclared_names(frame, entity, self.lib)
        pending = expired & ~anonymized_rows(frame, entity, self.lib)
        if int(pending.sum()):
            item.action = ANONYMIZE_FILE if after is None else ANONYMIZE_ROWS
            item.rows = int(pending.sum())
        elif int(expired.sum()):
            item.action, item.rows = ALREADY, int(expired.sum())
        return self._held(item, plan)

    @staticmethod
    def _held(item: RetentionItem, plan: EntityPlan) -> RetentionItem:
        """``legal_hold`` impede a ação (e não deixa a partição impossível falhar: nada seria feito)."""
        if plan.legal_hold and (item.changes or item.action == IMPOSSIBLE):
            item.reason = f"legal_hold: {plan.legal_hold}"
            item.action, item.fix = HOLD, ""
        return item

    def _impossible(self, item: RetentionItem, plan: EntityPlan, reason: str, fix: str) -> RetentionItem:
        item.action, item.reason, item.fix = IMPOSSIBLE, reason, fix
        return self._held(item, plan)

    def apply(self, report: Optional[RetentionReport] = None) -> RetentionReport:
        report = report or self.plan()
        report.applied = True
        entities = {self._names[id(e)]: e for e in self.entities}
        blocked: List[RetentionItem] = []
        for plan in report.plans:
            entity = entities[plan.entity]
            client = self._client_for(entity)
            touched = 0
            for item in plan.items:
                if item.action == IMPOSSIBLE:  # não dá para tratar: falha no fim, sem fingir que fez
                    item.status = FAILED
                    blocked.append(item)
                    continue
                if item.action == ALREADY:
                    item.status = ALREADY_DONE
                    continue
                if not item.changes:
                    item.status = DONE if item.action in (KEEP,) else item.status
                    continue
                try:
                    self._apply_item(entity, client, item, plan)
                except Exception as exc:  # para no primeiro erro; o relatório diz o que foi e o que não foi feito
                    item.status = FAILED
                    detail = str(exc) if isinstance(exc, RetentionError) else type(exc).__name__
                    report.error = f"{entity.name} {item.shown_path}: {detail}"
                    raise RetentionFailed(report.error, report) from exc
                item.status = DONE
                touched += 1
            failed = [i for i in plan.items if i.status == FAILED]
            if is_table(entity) and not plan.legal_hold and all(i.loose for i in failed):
                self._purge(entity, client, report)  # a parte ilegível fica de fora: a versão antiga pode ser a cópia boa dela
            if not failed:
                if not plan.legal_hold:  # retido não é tratado: o corte gravado faria a auditoria esquecer o que venceu
                    self._record(entity, client, plan, touched)
        if blocked:
            report.error = _blocked_message(blocked)
            raise RetentionFailed(report.error, report)
        return report

    def _apply_item(self, entity: Any, client: Any, item: RetentionItem, plan: EntityPlan) -> None:
        if item.action == DELETE_FILE:
            delete_path(entity, client, item.path)
            return
        frame, raw = _load(entity, client, item.path)
        retention = entity.retention
        if item.action in (ANONYMIZE_FILE, ANONYMIZE_ROWS):
            rows = None if item.action == ANONYMIZE_FILE else _expired(frame, retention.after, plan.cutoff)
            anonymized = anonymize_frame(frame, entity, self.lib, rows=rows)
            if rows is None:  # o arquivo inteiro: o marcador (só descrição) diz o que virou ***
                personal, undeclared = anonymize_positions(frame, entity, self.lib)
                masked = dict(anonymized.attrs.get(MASKED_ATTR, {}))
                masked.update({str(frame.columns[p]): UNDECLARED_MASK for p in (*personal, *undeclared)})
                anonymized.attrs[MASKED_ATTR] = masked
            _store(entity, client, item.path, anonymized, _header(entity, raw, frame, self.lib))
            self._verify(entity, client, item, len(frame), rows)
            return
        kept = frame[~_expired(frame, retention.after, plan.cutoff)].reset_index(drop=True)
        kept.attrs = dict(frame.attrs)
        if kept.empty:
            delete_path(entity, client, item.path)
            return
        _store(entity, client, item.path, kept, _header(entity, raw, frame, self.lib))

    @staticmethod
    def _purge(entity: Any, client: Any, report: RetentionReport) -> None:
        """
        O histórico da tabela (Delta e Iceberg) ainda tem o que venceu: apaga as versões antigas, sempre,
        porque uma regravação de outro dia também deixou versão com dado vencido.
        """
        try:
            entity._purge_table(client)
        except Exception as exc:
            report.error = (
                f"{entity.name}: a retenção foi aplicada, mas o histórico da tabela não foi limpo ({type(exc).__name__}) "
                "e ainda guarda o dado vencido. Como corrigir: confira a permissão de apagar arquivos e rode a retenção "
                "de novo. O registro da retenção não foi gravado"
            )
            raise RetentionFailed(report.error, report) from exc

    def _verify(self, entity: Any, client: Any, item: RetentionItem, size: int, rows: Any) -> None:
        """Relê a partição e confere que as linhas anonimizadas só têm ``***`` ou nulo nas colunas apagadas."""
        check, _ = _load(entity, client, item.path)
        if len(check) != size:
            raise RetentionError(
                f"depois de gravar, a partição tem {len(check)} linha(s) e devia ter {size}. Onde: {entity.name}. "
                "Como corrigir: confira o file_handler da entidade e rode a retenção de novo. "
                "A partição não foi marcada como feita."
            )
        done = anonymized_rows(check, entity, self.lib).to_numpy()
        wanted = done if rows is None else done[rows.to_numpy()]
        left = int((~wanted).sum())
        names = [name for name in _undeclared_names(check, entity, self.lib) if scrub_text(name) != name]
        if left or names:
            what = f"{left} linha(s) com valor fora de {REDACTED} ou nulo" if left else "nome de coluna com dado pessoal"
            raise RetentionError(
                f"depois de gravar e reler, a anonimização ficou incompleta ({what}). Onde: {entity.name}, "
                "colunas pessoais e fora do contrato. Como corrigir: confira o file_handler da entidade (ele tem de "
                f"gravar {REDACTED} e nulo como recebe) e rode a retenção de novo. A partição não foi marcada como "
                "feita e o registro da retenção não foi gravado."
            )

    def _record(self, entity: Any, client: Any, plan: EntityPlan, touched: int) -> None:
        """Grava o controle da retenção da entidade (só datas e contagens) para o ``audit lake``."""
        if not stores_files(entity):  # banco e catálogo Iceberg não guardam arquivo de controle
            return
        record = {
            "entity": entity.name,
            "module": type(entity).__module__,
            "cutoff": plan.cutoff.isoformat(),
            "then": plan.then,
            "legal_hold": plan.legal_hold is not None,
            "partitions_changed": touched,
            "rows": plan.rows,
            "applied_at": datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None).isoformat() + "Z",
        }
        path = control_path("retention", f"{type(entity).__module__}.{entity.name}")
        entity.storage_provider.save_data_buffer(json.dumps(record, sort_keys=True).encode("utf-8"), path, client)


def _blocked_message(items: List[RetentionItem]) -> str:
    """Partições que não dá para tratar, em quatro partes (só entidade, caminho e o motivo; nunca valor)."""
    listed = "; ".join(f"{i.entity} {i.shown_path} ({i.reason})" for i in items[:5])
    more = f" e mais {len(items) - 5}" if len(items) > 5 else ""
    fixes = "; ".join(dict.fromkeys(f"{i.entity}: {i.fix}" for i in items if i.fix))
    return (
        f"{len(items)} parte(s) sem como aplicar a retenção: {listed}{more}. "
        f"Onde: Retention das entidades ({', '.join(dict.fromkeys(i.entity for i in items))}). "
        f"Como corrigir: {fixes}. Essas partes ficaram como estavam (nada foi anonimizado nelas) e o "
        "registro da retenção dessas entidades não foi gravado; as outras partes foram processadas."
    )


def run_retention(entities: Sequence[Any], client: Any, date_reference: date, lib: LibGovernance, *,
                  apply: bool) -> RetentionReport:
    """Planeja e, com ``apply=True``, executa. ``apply`` é obrigatório: False só planeja, True executa."""
    if not isinstance(apply, bool):
        raise TypeError("run_retention: apply deve ser True ou False, explícito.")
    job = RetentionJob(entities, client, date_reference, lib)
    report = job.plan()
    return job.apply(report) if apply else report


__all__ = [
    "ALREADY",
    "ANONYMIZE_FILE",
    "ANONYMIZE_ROWS",
    "DELETE_FILE",
    "DELETE_ROWS",
    "HOLD",
    "IMPOSSIBLE",
    "KEEP",
    "REDACTED",
    "EntityPlan",
    "RetentionError",
    "RetentionFailed",
    "RetentionItem",
    "RetentionJob",
    "RetentionReport",
    "anonymize_frame",
    "anonymized_rows",
    "is_anonymized_row",
    "delete_path",
    "run_retention",
]
