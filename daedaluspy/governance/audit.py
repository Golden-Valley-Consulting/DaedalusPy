"""
Auditoria do lake contra o código (``daedaluspy audit lake``): somente leitura.

Lê só metadado: a listagem do container, o rodapé do Parquet, o cabeçalho do CSV e, de uma tabela,
as colunas da lib (partição e instante da gravação). Nunca lê linha do contrato, nunca apaga, move ou reescreve. Achados:

| Código | Severidade | O que é |
|---|---|---|
| LAKE-01 | aviso | entidade declarada sem partição, ou com a última partição velha (``freshness``) |
| LAKE-02 | erro | arquivo fora de qualquer entidade do projeto (órfão): dado que nenhum contrato governa |
| LAKE-03 | erro | drift: coluna do contrato ausente, coluna não declarada ou tipo diferente |
| LAKE-04 | aviso | partição de entidade pessoal além da retenção (``retention`` não aplicada, ou dado velho regravado depois) |
| LAKE-05 | erro | Parquet clear/model com coluna pessoal sem o marcador de máscara (gravado sem a lib) |
| LAKE-06 | aviso | tokens de chaves de máscara diferentes na mesma entidade, ou de uma chave que não é a atual (joins quebram) |
| LAKE-07 | aviso | Parquet mascarado por HMAC sem o identificador da chave, ou com token no formato anterior (sem ``h1:``) |
| LAKE-08 | aviso | formato sem cabeçalho legível só por metadado, ou máscara e retenção de tabela (não conferido) |
| LAKE-09 | aviso | auditoria parcial: ``--max-files`` atingido |
| LAKE-10 | erro | coluna pessoal marcada como mascarada cujo min/max do rodapé não tem a forma da máscara (valor aberto com marcador forjado), ou token ``h1:`` que não confere com a chave |
| LAKE-11 | erro | coluna pessoal marcada como mascarada sem min/max no rodapé: não verificável só por metadado |
| LAKE-12 | erro | objeto fora do raw com dado pessoal no nome (CPF, e-mail ou telefone): saída da 2.0 de um arquivo de origem nomeado pelo titular |
| LAKE-13 | erro | objeto de entidade ``SaveByFile`` fora do raw cujo nome não é ``<filename>_<timestamp UTC>.<extensão>``: saída de antes da 2.1 (nome de origem, ``pii-...``) ou gravada sem a lib |
| LAKE-14 | erro | arquivo ou tabela que não dá para ler (corrompido, permissão ou lista de partes quebrada), ou linha de tabela sem valor na coluna de partição: não conferido, e a auditoria segue |
| LAKE-15 | erro/aviso | partes do Spark: ``_partes.json`` cita parte que não existe (erro) ou sobrou parte fora da lista (aviso) |

Caminho com dado pessoal no nome do arquivo (o raw guarda o nome de origem) sai em todo achado
com o trecho trocado por ``***``, no texto e no ``audit_lake.json``. Arquivo de origem
(entidade ``SaveByFile`` do raw), órfão, objeto de LAKE-12 e de LAKE-13 saem com o nome inteiro
trocado por ``***.<extensão>``: nome de pessoa não tem padrão. Fora do raw, a saída de
uma entidade ``SaveByFile`` (``<filename>_<timestamp>.<ext>``) sai como está.

LAKE-13 é erro, não aviso: o nome fora do padrão pode ser o nome de origem (com nome ou CPF do
titular) fora do raw, e isso é dado pessoal aberto onde só pode haver dado mascarado. O LAKE-12
cobre o nome com forma de CPF, e-mail ou telefone; o LAKE-13 cobre o resto (nome de pessoa não
tem padrão) e não repete o objeto que já deu LAKE-12.

Marcador não é prova (LAKE-10/11): no Parquet clear/model, cada coluna ``personal`` com o
marcador ``daedalus.masked`` tem o min e o max de cada row group conferidos contra a forma da
máscara do contrato (``***`` sempre vale; HMAC: ``h1:`` + 80 hex, ou 64 hex no formato anterior;
PARTIAL: as formas do ``partial_mask``). Um CPF, nome ou e-mail aberto fica fora da forma e vira o
min ou o max: só um valor que começa por ``h1:`` cabe entre dois tokens. Com a chave da máscara
disponível (``verifiers``), o verificador do token de min e max também é conferido, o que pega o
hash sem sal no formato ``h1:``. Row group só com nulos não tem o que conferir; row group com valor
e sem estatística é LAKE-11. Nenhum valor sai no achado.

Órfão é decidido contra todas as entidades declaradas no projeto (``declared``), não só as do
seletor: ``--select tier:clear`` audita o clear, mas o raw de uma entidade declarada no mesmo
container não vira órfão. Cada container é listado uma vez, mesmo com várias libs nele.

No lake local e no Volume do Databricks montado o rodapé e o cabeçalho são lidos direto
do arquivo. Na nuvem a leitura é
por faixa (``StorageProvider.read_range``: Azure ``download_blob(offset, length)``, S3
``Range``, GCS ``download_as_bytes(start, end)``): o tamanho vem do ``stat`` e só o fim do
Parquet (64 KiB, ou o rodapé inteiro se for maior) e o começo do CSV saem do storage.
Base de lib anterior à 2.1, sem ``read_range``, ainda baixa o arquivo inteiro.
"""
from __future__ import annotations

import io
import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, Callable, ClassVar, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from daedaluspy.lib_template.governance.masks import (
    PARQUET_KEY_ID_METADATA_KEY,
    PARQUET_METADATA_KEY,
    PARQUET_TOKEN_FORMAT_METADATA_KEY,
    REDACTED,
    hidden_name_path,
    looks_masked,
    parquet_marks,
    shown_column_names,
    shown_entity_path,
)
from daedaluspy.lib_template.governance.types import Mask
from daedaluspy.lib_template.tools.logger.redact import personal_in_name, shown_path, split_extension

ERROR = "error"
WARN = "warn"
SKIPPED_NAMES = ("_SUCCESS", "_started_", "_committed_", ".")  # o que Spark e Hadoop deixam ao lado do dado
SKIPPED_FOLDERS = ("_temporary",)  # gravação do Spark em curso
TIERS = ("raw", "clear", "model")

_ARROW_FAMILIES = {
    "int": ("int",),
    "float": ("double", "float", "decimal"),
    "bool": ("bool",),
    "str": ("string", "large_string"),
    "date": ("date",),
    "datetime": ("timestamp",),
    "decimal": ("decimal", "double"),
}


@dataclass
class LakeFinding:
    code: str
    severity: str
    message: str
    path: Optional[str] = None
    entity: Optional[str] = None
    lib: Optional[str] = None
    column: Optional[str] = None
    fix: Optional[str] = None

    def __post_init__(self) -> None:
        self.path = shown_path(self.path)  # nome de arquivo de origem com CPF sai ***

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code, "severity": self.severity, "lib": self.lib, "entity": self.entity,
            "column": self.column, "path": self.path, "message": self.message, "fix": self.fix,
        }

    def format(self) -> str:
        label = "ERRO " if self.severity == ERROR else "AVISO"
        where = ".".join(x for x in (self.lib, self.entity, self.column) if x) or "lake"  # a coluna separa os achados
        text = f"{label} {self.code}  {where}: {self.message}"
        if self.path:
            text += f"\n           em: {self.path}"
        if self.fix:
            text += f"\n           corrija: {self.fix}"
        return text


@dataclass(frozen=True)
class TokenVerifier:
    """Confere o verificador do token ``h1:`` com a chave carregada da lib (a chave fica só dentro de ``valid``)."""

    key_id: str
    valid: Callable[[Any], bool]

    def __repr__(self) -> str:
        return f"TokenVerifier({self.key_id})"


@dataclass
class AuditReport:
    findings: List[LakeFinding] = field(default_factory=list)
    scanned: Dict[str, int] = field(default_factory=dict)  # container → arquivos listados
    files_read: int = 0
    partial: bool = False
    token_verifier: Dict[str, Optional[str]] = field(default_factory=dict)  # lib → key_id que conferiu os tokens

    @property
    def errors(self) -> int:
        return sum(1 for f in self.findings if f.severity == ERROR)

    @property
    def warnings(self) -> int:
        return len(self.findings) - self.errors

    def sorted_findings(self) -> List[LakeFinding]:
        rank = {ERROR: 0, WARN: 1}
        return sorted(self.findings, key=lambda f: (rank[f.severity], f.code, f.lib or "", f.entity or "",
                                                    f.path or "", f.column or "", f.message))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "summary": {"errors": self.errors, "warnings": self.warnings, "files_read": self.files_read,
                        "partial": self.partial, "token_verifier": dict(sorted(self.token_verifier.items()))},
            "scanned": dict(sorted(self.scanned.items())),
            "findings": [f.to_dict() for f in self.sorted_findings()],
        }


# ---------------------------------------------------------------------------
# leitura de metadado
# ---------------------------------------------------------------------------
TAIL_BYTES = 64 * 1024  # o pyarrow lê o rodapé do Parquet nos últimos 64 KiB
HEADER_CHUNK = 64 * 1024
HEADER_LIMIT = 1024 * 1024  # cabeçalho de CSV maior que 1 MiB não é cabeçalho


class RangeFile(io.RawIOBase):
    """
    Arquivo somente leitura no storage que busca só as faixas pedidas (o rodapé do Parquet).

    O fim do arquivo (``TAIL_BYTES``) é buscado uma vez e fica em memória; leitura fora dele vira
    outra faixa. ``fetched`` soma os bytes que saíram do storage.
    """

    def __init__(self, provider: Any, client: Any, path: str, size: int, tail: int = TAIL_BYTES):
        super().__init__()
        self._provider, self._client, self._path = provider, client, path
        self.size = int(size)
        self._pos = 0
        self._tail_start = max(0, self.size - tail)
        self._tail: Optional[bytes] = None
        self.fetched = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._pos, io.SEEK_END: self.size}[whence]
        self._pos = max(0, base + offset)
        return self._pos

    def readinto(self, buffer: Any) -> int:
        wanted = min(len(buffer), max(0, self.size - self._pos))
        if wanted == 0:
            return 0
        data = self._fetch(self._pos, wanted)
        buffer[:len(data)] = data
        self._pos += len(data)
        return len(data)

    def _fetch(self, start: int, length: int) -> bytes:
        if start >= self._tail_start:
            if self._tail is None:
                self._tail = self._range(self._tail_start, self.size - self._tail_start)
            begin = start - self._tail_start
            return self._tail[begin:begin + length]
        return self._range(start, length)

    def _range(self, start: int, length: int) -> bytes:
        data = bytes(self._provider.read_range(self._path, start, length, self._client))
        self.fetched += len(data)
        return data


def open_metadata(entity: Any, client: Any, path: str) -> Any:
    """Fonte para o pyarrow ler só o rodapé: caminho local ou ``RangeFile`` na nuvem."""
    local = _local_file(client, path)
    if local is not None:
        return str(local)
    provider = entity.storage_provider
    return RangeFile(provider, client, path, provider.stat(path, client).size)


def _local_file(client: Any, path: str) -> Optional[Path]:
    """Caminho no disco quando o cliente tem um: lake local (``_file``) ou Volume do Databricks montado (``_mounted``)."""
    resolver = getattr(client, "_file", None)
    if not callable(resolver) and getattr(client, "_local", None) is not None:
        resolver = getattr(client, "_mounted", None)  # /Volumes/...: seek pelo FUSE, sem o stat que faz hash do conteúdo
    if callable(resolver):
        file = resolver(path)
        return file if isinstance(file, Path) else None
    return None


def parquet_footer(entity: Any, client: Any, path: str) -> Tuple[Any, Dict[bytes, bytes]]:
    """Schema Arrow e metadata chave/valor do rodapé do Parquet (sem ler linhas)."""
    schema, metadata, _ = parquet_footer_stats(entity, client, path)
    return schema, metadata


def parquet_footer_stats(entity: Any, client: Any, path: str) -> Tuple[Any, Dict[bytes, bytes], Any]:
    """Schema Arrow, metadata chave/valor e ``FileMetaData`` (estatísticas dos row groups), numa leitura do rodapé."""
    import pyarrow.parquet as pq

    with pq.ParquetFile(open_metadata(entity, client, path)) as parquet:
        schema = parquet.schema_arrow
        return schema, parquet_marks(schema.metadata), parquet.metadata


UNVERIFIABLE = None  # column_bounds: algum row group com valor sem min/max


def column_bounds(metadata: Any, column: str) -> Optional[List[Tuple[Any, Any]]]:
    """
    ``(min, max)`` de cada row group da coluna pelas estatísticas do rodapé. Row group sem valor
    (vazio ou só nulos) não entra. ``None`` (``UNVERIFIABLE``) quando um row group com valor não
    tem min/max. Coluna ausente: lista vazia.
    """
    names = [metadata.schema.column(i).path for i in range(metadata.num_columns)]
    if column not in names:
        return []
    index = names.index(column)
    bounds: List[Tuple[Any, Any]] = []
    for group in range(metadata.num_row_groups):
        row_group = metadata.row_group(group)
        stats = row_group.column(index).statistics
        if stats is not None and stats.has_min_max:
            bounds.append((stats.min, stats.max))
        elif row_group.num_rows == 0 or (stats is not None and stats.has_null_count
                                         and stats.null_count >= row_group.num_rows):
            continue  # nada além de nulo: não há valor para conferir
        else:
            return UNVERIFIABLE
    return bounds


def _null_type(arrow_type: Any) -> bool:
    """Tipo Arrow ``null`` (coluna só com nulos vinda do pandas): o Parquet não grava valor nem estatística."""
    return arrow_type is not None and str(arrow_type) == "null"


def _text(value: Any) -> Optional[str]:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return value if isinstance(value, str) else None


def shaped_like(value: Any, mask: Mask, legacy_tokens: bool = False) -> bool:
    """O valor (min ou max do rodapé) tem a forma da máscara? ``***`` vale em qualquer máscara."""
    text = _text(value)
    if text is None:
        return False  # número, data ou bytes que não são texto: nunca é ***, token nem PARTIAL
    if looks_masked(text, mask):
        return True
    return mask is Mask.HMAC and legacy_tokens and len(text) == 64 and all(c in "0123456789abcdef" for c in text)


def parquet_min(entity: Any, client: Any, path: str, column: str) -> Optional[Any]:
    """Menor valor da coluna pelas estatísticas dos row groups do rodapé (``None`` sem estatística)."""
    import pyarrow.parquet as pq

    metadata = pq.ParquetFile(open_metadata(entity, client, path)).metadata
    names = [metadata.schema.column(i).name for i in range(metadata.num_columns)]
    if column not in names:
        return None
    index = names.index(column)
    lowest = None
    for group in range(metadata.num_row_groups):
        stats = metadata.row_group(group).column(index).statistics
        if stats is None or not stats.has_min_max:
            return None
        if lowest is None or stats.min < lowest:
            lowest = stats.min
    return lowest


def _marker(metadata: Dict[bytes, bytes]) -> Dict[str, str]:
    """Colunas do marcador ``daedalus.masked``; ilegível ou que não é objeto conta como ausente (LAKE-05)."""
    raw = metadata.get(PARQUET_METADATA_KEY)
    if not raw:
        return {}
    try:
        loaded = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return {}
    return {str(k): str(v) for k, v in loaded.items()} if isinstance(loaded, dict) else {}


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _first_line(provider: Any, client: Any, path: str, encoding: str) -> str:
    """Primeira linha do arquivo, buscando por faixas de 64 KiB (até 1 MiB)."""
    head = b""
    while b"\n" not in head and len(head) < HEADER_LIMIT:
        chunk = bytes(provider.read_range(path, len(head), HEADER_CHUNK, client))
        if not chunk:
            break
        head += chunk
    return head.split(b"\n", 1)[0].decode(encoding, "replace")


def csv_header(entity: Any, client: Any, path: str) -> List[str]:
    """Nomes do cabeçalho do CSV (só a primeira linha)."""
    import csv

    encoding = getattr(entity.file_handler, "encoding", "utf-8").replace("utf-8", "utf-8-sig")
    local = _local_file(client, path)
    if local is not None:
        with open(local, "r", encoding=encoding, newline="") as stream:
            first = stream.readline()
    else:
        first = _first_line(entity.storage_provider, client, path, encoding)
    sep = getattr(entity.file_handler, "sep", None) or getattr(entity.file_handler, "separator", None) or ","
    return next(csv.reader([first], delimiter=sep), [])  # o separador do handler e o nome como veio: é o que a lib lê


def _type_matches(declared: Any, arrow_type: Any) -> bool:
    if declared is None:
        return True
    name = getattr(declared, "__name__", None) or type(declared).__name__
    key = {"Decimal": "decimal", "datetime": "datetime", "date": "date"}.get(name, name)
    families = _ARROW_FAMILIES.get(key)
    if families is None:
        return True
    text = str(arrow_type)
    return any(text.startswith(f) for f in families) or text == "null"


_KNOWN_EXTENSIONS = frozenset({"csv", "json", "parquet", "xlsx", "zip", "xml", "pdf", "txt", "gz"})


# O trecho sorteado de um nome que a lib ou o motor escreve: a hora e o fim do log (``_HHMMSS_<8 hex>.json``), um uuid ou
# um hash. Os dígitos dele caem na forma de telefone ou de CPF por acaso (em 1 de cada 18 logs), e não são de ninguém.
_RANDOM_IN_NAME = re.compile(
    r"_\d{6}_[0-9a-f]{8}(?=\.json$)"
    r"|(?<![0-9A-Za-z])(?:[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{32}|[0-9a-f]{64})(?![0-9A-Za-z])")


def _hidden(path: str) -> str:
    """
    O caminho com o nome do arquivo trocado por ``***.<extensão>`` (órfão, LAKE-12 e LAKE-13): ninguém
    declara o nome, então ele pode ser o de origem, com nome de pessoa, que não tem padrão.
    """
    name = path.rpartition("/")[2]
    extension = split_extension(name)[1].lstrip(".").lower()
    if extension not in _KNOWN_EXTENSIONS:  # em "Maria.Souza" o "Souza" não é extensão
        extension = ""
    return hidden_name_path(path, extension)


def _is_control(path: str) -> bool:
    """Arquivo que o Spark, o Hadoop ou a lib põem ao lado do dado, e não dado."""
    folder, _, name = path.rpartition("/")
    return name.startswith(SKIPPED_NAMES) or any(part in SKIPPED_FOLDERS for part in folder.split("/"))


def _is_save_by_file(entity: Any) -> bool:
    return type(getattr(entity, "save_by", None)).__name__ == "SaveByFile"


def _is_output_name(entity: Any, name: str) -> bool:
    """
    ``name`` é ``<filename>_<timestamp UTC>.<extensão>`` da entidade? A regra é a da lib do daedaluspy,
    e não a da lib do projeto: uma lib de antes da 2.1 não tem ``is_output_name``.
    """
    from daedaluspy.lib_template.data.base import SaveByFile

    extension = getattr(getattr(entity, "file_handler", None), "extension", "") or ""
    return SaveByFile.is_output_name(name, getattr(entity, "filename", "") or "", extension)


@dataclass(frozen=True)
class _Applied:
    """O registro da última retenção aplicada: até que corte, e quando."""

    cutoff: date
    applied_at: Optional[datetime]

    CLOCK_SLACK: ClassVar[timedelta] = timedelta(minutes=5)  # o relógio do storage e o de quem aplicou não são o mesmo

    @classmethod
    def read(cls, record: Optional[Dict[str, Any]]) -> "Optional[_Applied]":
        """``None`` sem registro, ou quando a retenção estava suspensa (legal_hold) e nada foi tratado."""
        if not record or not record.get("cutoff") or record.get("legal_hold"):
            return None
        applied = record.get("applied_at")
        moment = datetime.fromisoformat(str(applied).replace("Z", "+00:00")) if applied else None
        return cls(date.fromisoformat(str(record["cutoff"])), moment)

    def covers(self, entity: Any, client: Any, partition: Any, cutoff: date) -> bool:
        """A partição já foi tratada até ``cutoff`` e não foi regravada depois?"""
        if self.cutoff < cutoff and (partition.day is None or partition.day >= self.cutoff):
            return False
        if self.applied_at is None or bool(getattr(entity, "is_table", False)):
            return True
        written: datetime = entity.storage_provider.last_modified(partition.path, client)
        return written <= self.applied_at + self.CLOCK_SLACK


# ---------------------------------------------------------------------------
# auditoria
# ---------------------------------------------------------------------------
class LakeAudit:
    """
    Audita as entidades escolhidas. ``client_for(entidade)`` devolve o cliente de storage dela.

    ``declared`` são todas as entidades do projeto (``(lib, instância)``): um arquivo só é órfão
    (LAKE-02) se nenhuma delas o grava, seja qual for o seletor. Sem ``declared``, valem as escolhidas.
    """

    def __init__(
        self,
        entities: Sequence[Tuple[str, Any]],
        client_for: Callable[[Any], Any],
        reference: date,
        prefix: Optional[str] = None,
        max_files: Optional[int] = None,
        progress: Optional[Callable[[str], None]] = None,
        lib_modules: Optional[Callable[[str], Any]] = None,
        declared: Optional[Sequence[Tuple[str, Any]]] = None,
        verifiers: Optional[Dict[str, Optional[TokenVerifier]]] = None,
    ):
        self.entities = list(entities)  # (lib, instância)
        self.declared = list(declared) if declared is not None else list(self.entities)
        self.client_for = client_for
        self.reference = reference
        self.prefix = (prefix or "").strip("/")
        self.max_files = max_files
        self.progress = progress or (lambda _message: None)
        self.lib_modules = lib_modules
        self.verifiers = dict(verifiers or {})  # lib → verificador do token (None: sem chave, só a forma)

    # --- listagem -------------------------------------------------------------
    @staticmethod
    def _storage(entity: Any) -> Tuple[str, str]:
        """``(provedor, container)`` onde a entidade grava: o que é listado uma vez só."""
        provider = entity.storage_provider
        container, lakehouse = getattr(provider, "container", None) or "", getattr(provider, "lakehouse", None)
        return getattr(provider, "provider_name", ""), f"{container}/{lakehouse}" if lakehouse else container

    def groups(self) -> Dict[Tuple[str, str], List[Tuple[str, Any]]]:
        groups: Dict[Tuple[str, str], List[Tuple[str, Any]]] = {}
        for lib, entity in self.entities:
            groups.setdefault(self._storage(entity), []).append((lib, entity))
        return groups

    def _list(self, entity: Any, client: Any) -> List[str]:
        from daedaluspy.governance.lake import stores_files

        if not stores_files(entity):
            return []
        prefixes = [self.prefix] if self.prefix else list(TIERS)
        listed: Set[str] = set()
        for prefix in prefixes:
            listed.update(entity.storage_provider.list_paths(prefix, client))
        return sorted(listed)

    def in_prefix(self, entity: Any) -> bool:
        """A pasta da entidade está toda dentro do ``--prefix`` (ou não há ``--prefix``)."""
        from daedaluspy.governance.lake import entity_root

        return not self.prefix or f"{entity_root(entity)}/".startswith(f"{self.prefix}/")

    def run(self) -> AuditReport:
        report = self._new_report()
        for storage, members in sorted(self.groups().items()):
            self._group(report, storage, members, self.client_for(members[0][1]))
        if report.partial:
            report.findings.append(LakeFinding(
                "LAKE-09", WARN, f"auditoria PARCIAL: parei em {self.max_files} arquivo(s) lidos (--max-files)",
                fix="aumente --max-files ou limite com --prefix",
            ))
        return report

    def _new_report(self) -> AuditReport:
        return AuditReport(token_verifier={
            lib: (verifier.key_id if verifier is not None else None) for lib, verifier in self.verifiers.items()
        })

    def _group(self, report: AuditReport, storage: Tuple[str, str], members: List[Tuple[str, Any]], client: Any) -> None:
        """Um container (ou banco): a listagem dele e as entidades que moram nele."""
        from daedaluspy.governance.lake import is_table, path_pattern

        provider_name, container = storage
        libs = sorted({lib_name for lib_name, _ in members})
        self.progress(f"auditando {'+'.join(libs)}: {provider_name} {container or '(padrão)'} "
                      f"{self.prefix or '/'.join(TIERS)}")
        paths = self._list(members[0][1], client)
        report.scanned[f"{'+'.join(libs)}:{provider_name}:{container}"] = len(paths)
        here = [entity for _, entity in self.declared if self._storage(entity) == storage]
        tables = [path_pattern(entity) for entity in here if is_table(entity)]
        paths = [path for path in paths if not any(table.match(path) for table in tables)]
        patterns = [(lib_name, entity, path_pattern(entity)) for lib_name, entity in members]
        owned: Dict[str, Tuple[str, Any]] = {}
        for path in paths:
            for lib_name, entity, pattern in patterns:
                if pattern.match(path):
                    owned.setdefault(path, (lib_name, entity))
        lib = libs[0] if len(libs) == 1 else None
        self._names(report, lib, paths, owned)
        self._orphans(report, lib, paths, owned, [path_pattern(entity) for entity in here])
        for lib_name, entity, pattern in patterns:
            if is_table(entity):
                if not self.prefix or entity.partition_prefix().startswith(self.prefix):
                    self._readable(report, lib_name, entity, entity.partition_prefix(),
                                   partial(self._table, report, lib_name, entity, client))
                continue
            mine = sorted(p for p, (_, e) in owned.items() if e is entity)
            if mine or self.in_prefix(entity):  # a pasta que não foi listada não diz que falta partição
                self._entity(report, lib_name, entity, client, mine, pattern)
                self._parts(report, lib_name, entity, client, paths, mine, pattern)

    def _readable(self, report: AuditReport, lib: str, entity: Any, path: str, check: Callable[[], None]) -> bool:
        """Faz a conferência; o que não dá para ler vira LAKE-14 e a auditoria segue (nunca passa por conferido)."""
        try:
            check()
        except Exception as exc:  # corrompido, sem permissão, formato trocado: o tipo basta, o texto pode ter valor
            report.findings.append(LakeFinding(
                "LAKE-14", ERROR, f"não deu para ler ({type(exc).__name__}): nada foi conferido aqui",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name,
                fix="confira a permissão de leitura e se o arquivo abre; corrompido, regrave a partição pelo pipeline "
                    "(daedaluspy backfill)",
            ))
            return False
        return True

    def _entity(self, report: AuditReport, lib: str, entity: Any, client: Any, mine: List[str], pattern: Any) -> None:
        """As partições de uma entidade de arquivo: frescor, retenção, cada arquivo e as chaves da máscara."""
        from daedaluspy.governance.lake import partition_of

        partitions = [x for x in (partition_of(entity, p, pattern) for p in mine) if x is not None]
        self._freshness(report, lib, entity, partitions)
        key_ids: Dict[str, List[str]] = {}
        readable = []
        for partition in partitions:
            if self.max_files is not None and report.files_read >= self.max_files:
                report.partial = True
                break
            if self._readable(report, lib, entity, partition.path,
                              partial(self._file, report, lib, entity, client, partition.path, key_ids)):
                readable.append(partition)
        self._retention(report, lib, entity, client, readable if not report.partial else partitions)
        self._keys(report, lib, entity, key_ids)

    def _keys(self, report: AuditReport, lib: str, entity: Any, key_ids: Dict[str, List[str]]) -> None:
        verifier = self.verifiers.get(lib)
        current = verifier.key_id if verifier is not None else None
        if len(key_ids) > 1:
            detail = ", ".join(f"{kid} em {len(items)} arquivo(s)" for kid, items in sorted(key_ids.items()))
            text = f"tokens de chaves de máscara diferentes ({detail}): joins e privacy subject quebram"
        elif current is not None and key_ids and current not in key_ids:
            text = (f"tokens de uma chave de máscara ({next(iter(key_ids))}) que não é a atual ({current}): "
                    "joins e privacy subject quebram")
        else:
            return
        report.findings.append(LakeFinding(
            "LAKE-06", WARN, text, lib=lib, entity=entity.name,
            fix="reprocesse as partições antigas com a chave atual (backfill) antes de cruzar os dados",
        ))

    def _parts(self, report: AuditReport, lib: str, entity: Any, client: Any, paths: List[str], mine: List[str],
               pattern: Any) -> None:
        """LAKE-15: as partes que o Spark gravou contra a lista ``_partes.json`` de cada partição."""
        from daedaluspy.lib_template.data.base.handlers import ParquetParts

        if entity.file_handler.extension != "parquet":
            return
        written: Dict[str, Set[str]] = {}
        for path in mine:
            if ParquetParts.owner(path) != path:
                written.setdefault(ParquetParts.owner(path), set()).add(path)
        for path in paths:
            if path.endswith(f"/{ParquetParts.MANIFEST}") and pattern.match(ParquetParts.owner(path)):
                written.setdefault(ParquetParts.owner(path), set())
        for owner, found in sorted(written.items()):
            listed: Set[str] = set()
            if not self._readable(report, lib, entity, owner, lambda: listed.update(  # noqa: B023 - roda já
                    ParquetParts(entity.storage_provider, client, owner).paths())):  # noqa: B023
                continue
            missing, extra = len(listed - found), len(found - listed)
            if missing:
                report.findings.append(LakeFinding(
                    "LAKE-15", ERROR, f"{missing} parte(s) da lista do Spark ({ParquetParts.MANIFEST}) não existe(m): a "
                    "partição está incompleta e a leitura falha", path=shown_entity_path(entity, owner), lib=lib,
                    entity=entity.name, fix=f"regrave a partição: daedaluspy backfill {entity.name} --dates <data da partição>",
                ))
            if extra:
                report.findings.append(LakeFinding(
                    "LAKE-15", WARN, f"{extra} parte(s) fora da lista do Spark: sobra de gravação interrompida, que a lib não "
                    "lê e quem lê a pasta por fora lê em dobro", path=shown_entity_path(entity, owner), lib=lib,
                    entity=entity.name, fix="a próxima gravação da partição limpa o que tem mais de um dia",
                ))

    @staticmethod
    def _names(report: AuditReport, lib: Optional[str], paths: List[str], owned: Dict[str, Tuple[str, Any]]) -> None:
        """LAKE-12 e LAKE-13: nome de arquivo fora do raw com dado pessoal, ou que não é o que a lib grava."""
        for path in paths:
            entity_of = owned.get(path)
            if path.split("/", 1)[0] == "raw":
                continue
            if personal_in_name(_RANDOM_IN_NAME.sub("#", path.rsplit("/", 1)[-1])):
                report.findings.append(LakeFinding(
                    "LAKE-12", ERROR, "objeto fora do raw com dado pessoal no nome do arquivo (forma de CPF, "
                    "e-mail ou telefone)", path=_hidden(path), lib=entity_of[0] if entity_of else lib,
                    entity=entity_of[1].name if entity_of else None,
                    fix="reprocesse o arquivo de origem (daedaluspy run <pipeline> --date <data> --file <nome no "
                        "raw>), confira a saída nova <filename>_<timestamp>.parquet e apague este objeto: a "
                        "lib grava fora do raw só com o nome da saída (o nome sai *** aqui; liste a pasta "
                        "no storage para achá-lo)",
                ))
            elif (entity_of is not None and _is_save_by_file(entity_of[1])
                  and not _is_output_name(entity_of[1], path.rsplit("/", 1)[-1])):
                entity = entity_of[1]
                report.findings.append(LakeFinding(
                    "LAKE-13", ERROR, "objeto de entidade por arquivo (SaveByFile) fora do raw com nome fora do "
                    f"padrão <filename>_<timestamp UTC>.{getattr(entity.file_handler, 'extension', '')} "
                    "(saída de antes da 2.1, que pode ter o nome de origem, ou gravada sem a lib)",
                    path=_hidden(path), lib=entity_of[0], entity=entity.name,
                    fix="reprocesse o dia (daedaluspy run <pipeline> --date <data>): a saída nova sai com o "
                        "nome <filename>_<timestamp> e a lib apaga a antiga quando a reconhece; o que "
                        "sobrar, apague depois de conferir a saída nova (o nome sai *** aqui; liste a "
                        "pasta no storage para achá-lo)",
                ))

    def _orphans(self, report: AuditReport, lib: Optional[str], paths: List[str], owned: Dict[str, Tuple[str, Any]],
                 known: List[Any]) -> None:
        """LAKE-02: nenhuma entidade do projeto grava o caminho (o seletor não muda isso)."""
        from daedaluspy.lib_template.data.base.handlers import ParquetParts

        for path in paths:
            whose = ParquetParts.owner(path)  # a lista de partes é da partição que ela substitui
            if (whose in owned or path.split("/", 1)[0] not in TIERS or _is_control(path)
                    or any(p.match(whose) or p.match(path) for p in known)):
                continue
            report.findings.append(LakeFinding(
                "LAKE-02", ERROR, "arquivo fora de qualquer entidade do projeto (órfão)", path=_hidden(path),
                lib=lib,
                fix="declare a entidade que grava este caminho, ou apague o arquivo (depois de conferir com o "
                    "dono); o nome sai *** (pode ser nome de origem com dado pessoal): liste a pasta no "
                    "storage para achá-lo",
            ))

    # --- tabela (Delta, Iceberg, SQL) ---------------------------------------------
    def _table(self, report: AuditReport, lib: str, entity: Any, client: Any) -> None:
        """Colunas, partes, frescor e retenção de uma tabela, sem ler linha do contrato."""
        from daedaluspy.governance.lake import loose_rows, table_parts
        from daedaluspy.lib_template.data.base.tables import LIB_TABLE_COLUMNS, _type_kind

        handler, table = entity._table(client)
        columns = handler.columns(table)
        with loose_rows() as loose:
            partitions = [] if columns is None else table_parts(entity, client)
        if loose:
            report.findings.append(LakeFinding(
                "LAKE-14", ERROR, f"há linha sem valor em {table.partition}, gravada por fora da lib: ela não foi conferida",
                path=table.name, lib=lib, entity=entity.name, column=table.partition,
                fix="preencha a coluna ou apague a linha, e rode a auditoria de novo",
            ))
        self._freshness(report, lib, entity, partitions)
        if columns is None:
            return
        report.files_read += 1
        declared = {str(c): c for c in entity.columns()}
        personal = {name: c.personal for name, c in declared.items() if getattr(c, "personal", None) is not None}
        self._drift(report, lib, entity, table.name, declared, [c for c in columns if c not in LIB_TABLE_COLUMNS],
                    personal, None)
        for item in table.schema:
            written, wanted = columns.get(item.name), _type_kind(item.type)
            if written and written != wanted:
                report.findings.append(LakeFinding(
                    "LAKE-03", ERROR, f"tipo gravado {written} diferente do declarado ({wanted}) na coluna '{item.name}'",
                    path=table.name, lib=lib, entity=entity.name, column=item.name,
                    fix="volte o tipo no contrato ou migre a tabela e regrave com backfill",
                ))
        self._retention(report, lib, entity, client, partitions)
        if entity.tier in ("clear", "model") and personal:
            self._table_values(report, lib, entity, handler, table)

    def _table_values(self, report: AuditReport, lib: str, entity: Any, handler: Any, table: Any) -> None:
        """A máscara do que está na tabela: só com metadado, não dá para conferir."""
        report.findings.append(LakeFinding(
            "LAKE-08", WARN, f"tabela {handler.extension}: a máscara de {', '.join(sorted(table.personal))} não é conferida "
            "(só metadado é lido)", path=table.name, lib=lib, entity=entity.name,
            fix="daedaluspy audit cloud confere os valores; garanta por permissão que só o pipeline grava nesta tabela",
        ))

    # --- regras -------------------------------------------------------------------
    def _freshness(self, report: AuditReport, lib: str, entity: Any, partitions: List[Any]) -> None:
        if not partitions:
            report.findings.append(LakeFinding(
                "LAKE-01", WARN, "entidade declarada sem nenhuma partição no lake", lib=lib, entity=entity.name,
                fix="rode o pipeline que produz a entidade ou confira path_prefix e container",
            ))
            return
        freshness = getattr(entity, "freshness", None)
        days = [p.day for p in partitions if p.day is not None]
        if freshness is None or not days:
            return
        hours = freshness.error_after_hours or freshness.warn_after_hours
        latest = max(days)
        age = datetime.combine(self.reference, datetime.min.time()) - datetime.combine(latest, datetime.min.time())
        if age > timedelta(hours=hours):
            report.findings.append(LakeFinding(
                "LAKE-01", WARN, f"última partição é de {latest.isoformat()}, além de {hours:g} h do freshness",
                lib=lib, entity=entity.name, fix="confira o agendamento do pipeline que produz a entidade",
            ))

    def _retention(self, report: AuditReport, lib: str, entity: Any, client: Any, partitions: List[Any]) -> None:
        retention = getattr(entity, "retention", None)
        if retention is None or retention.legal_hold is not None or not partitions:
            return
        from daedaluspy.governance.lake import control_path, is_table, stores_files

        cutoff = retention.cutoff(self.reference)
        anonymizes = str(getattr(retention.then, "value", retention.then)) == "anonymize"
        if is_table(entity) and (retention.after or (anonymizes and not stores_files(entity))):
            report.findings.append(LakeFinding(
                "LAKE-08", WARN, "retenção não conferida: numa tabela o prazo por linha (e a anonimização, fora do lake) "
                "não aparece no metadado", path=entity.partition_prefix(), lib=lib, entity=entity.name,
                fix=f"daedaluspy retention --select {entity.name} --date {self.reference.isoformat()}",
            ))
            return
        path = control_path("retention", f"{type(entity).__module__}.{entity.name}")
        record = None
        try:
            record = _Applied.read(self._control(entity, client, path))
        except (ValueError, TypeError, UnicodeDecodeError):  # registro ilegível: conta como nunca aplicado e avisa
            report.findings.append(LakeFinding(
                "LAKE-04", WARN, "registro de controle da retenção ilegível: considerado nunca aplicado",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name, fix="rode a retenção de novo (--apply regrava o registro)",
            ))
        parquet = entity.file_handler.extension == "parquet"
        expired = []
        for partition in partitions:
            old = partition.day is not None and partition.day < cutoff
            if retention.after and parquet and (not old or not anonymizes):  # a coluna diz; a data do evento não passa da partição
                oldest = parquet_min(entity, client, partition.path, str(retention.after))
                old = old if oldest is None else _as_date(oldest) < cutoff
                trusts_record = anonymizes or oldest is None
            else:
                trusts_record = anonymizes or bool(retention.after)  # o apagar por linha num CSV só o registro conta
            if old and not (trusts_record and record is not None and record.covers(entity, client, partition, cutoff)):
                expired.append(partition)
        if expired:
            what = (f"{len(expired)} partição(ões) com linhas além da retenção por '{retention.after}'" if retention.after
                    else f"{len(expired)} partição(ões) além da retenção")
            report.findings.append(LakeFinding(
                "LAKE-04", WARN,
                f"{what} (corte {cutoff.isoformat()}, último corte aplicado: "
                f"{record.cutoff.isoformat() if record is not None else 'nunca'})",
                path=shown_entity_path(entity, expired[0].path), lib=lib, entity=entity.name,
                fix=f"daedaluspy retention --select {entity.name} --date {self.reference.isoformat()} --apply",
            ))

    @staticmethod
    def _control(entity: Any, client: Any, path: str) -> Optional[Dict[str, Any]]:
        """Registro de controle da retenção, ou ``None`` se nunca foi aplicada. Ilegível levanta ValueError."""
        from daedaluspy.governance.lake import stores_files

        if not stores_files(entity) or not entity.storage_provider.exists(path, client):
            return None
        data = json.loads(entity.storage_provider.get_data_buffer(path, client).getvalue().decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("registro de controle não é um objeto JSON")
        return data

    def _file(self, report: AuditReport, lib: str, entity: Any, client: Any, path: str,
              key_ids: Dict[str, List[str]]) -> None:
        extension = entity.file_handler.extension
        declared = {str(c): c for c in entity.columns()}
        personal = {name: c.personal for name, c in declared.items() if getattr(c, "personal", None) is not None}
        if extension == "parquet":
            report.files_read += 1
            schema, metadata, stats = parquet_footer_stats(entity, client, path)
            present = {name: schema.field(name).type for name in schema.names if not name.startswith("__")}
            self._drift(report, lib, entity, path, declared, list(present), personal, present)
            masked = _marker(metadata)
            key_id = metadata.get(PARQUET_KEY_ID_METADATA_KEY)
            if entity.tier in ("clear", "model"):
                for column in sorted(personal):
                    if column not in present:
                        continue
                    if column not in masked:
                        report.findings.append(LakeFinding(
                            "LAKE-05", ERROR, "coluna pessoal sem o marcador de máscara: arquivo gravado sem a lib",
                            path=shown_entity_path(entity, path), lib=lib, entity=entity.name, column=column,
                            fix="regrave a partição pelo pipeline (write_data_by_*) e descubra quem gravou por fora",
                        ))
                        continue
                    self._values(report, lib, entity, path, column, personal[column], stats, metadata, present[column])
            if any(mask == "hmac" for mask in masked.values()):
                if key_id is None:
                    report.findings.append(LakeFinding(
                        "LAKE-07", WARN, "Parquet mascarado por HMAC sem o identificador da chave",
                        path=shown_entity_path(entity, path), lib=lib, entity=entity.name,
                        fix="regrave a partição com a lib atual (grava daedalus.mask_key)",
                    ))
                else:
                    key_ids.setdefault(key_id.decode("ascii", "replace"), []).append(path)
                if PARQUET_TOKEN_FORMAT_METADATA_KEY not in metadata:
                    report.findings.append(LakeFinding(
                        "LAKE-07", WARN,
                        "tokens HMAC no formato anterior (sem 'h1:' e sem verificador): a lib não confia neles, "
                        "mascara de novo na leitura e o join com partição nova não casa",
                        path=shown_entity_path(entity, path), lib=lib, entity=entity.name,
                        fix=f"reprocesse a partição pelo pipeline que grava a entidade: "
                            f"daedaluspy backfill {entity.name} --dates <data da partição>",
                    ))
        elif extension == "csv":
            report.files_read += 1
            header = csv_header(entity, client, path)
            self._drift(report, lib, entity, path, declared, header, personal, None)
        elif declared:
            report.findings.append(LakeFinding(
                "LAKE-08", WARN, f"arquivo .{extension}: cabeçalho não conferido (só metadado é lido)",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name,
            ))

    def _values(self, report: AuditReport, lib: str, entity: Any, path: str, column: str, info: Any,
                stats: Any, metadata: Dict[bytes, bytes], arrow_type: Any = None) -> None:
        """LAKE-10/11: o marcador diz que a coluna está mascarada; o min/max do rodapé tem de concordar."""
        mask = Mask(getattr(info.effective_mask, "value", info.effective_mask))  # o Mask da lib do projeto → o do template
        if _null_type(arrow_type):
            return  # coluna de tipo nulo: nenhum valor gravado
        bounds = column_bounds(stats, column)
        fix = (f"trate a partição como dado aberto: não a exponha a leitor direto (Synapse, Power BI); regrave-a pelo "
               f"pipeline (daedaluspy backfill {entity.name} --dates <data da partição>) e descubra quem gravou por fora")
        if bounds is UNVERIFIABLE:
            report.findings.append(LakeFinding(
                "LAKE-11", ERROR,
                f"coluna pessoal '{column}' marcada como mascarada sem min/max no rodapé (gravada sem estatísticas): "
                f"a máscara não é verificável só por metadado",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name, column=column,
                fix=f"{fix}; a lib (pyarrow e Spark) grava min/max por padrão",
            ))
            return
        legacy = PARQUET_TOKEN_FORMAT_METADATA_KEY not in metadata
        ends = [value for pair in bounds for value in pair]
        if not all(shaped_like(value, mask, legacy) for value in ends):
            report.findings.append(LakeFinding(
                "LAKE-10", ERROR,
                f"coluna pessoal '{column}' marcada como mascarada, mas o min/max do rodapé não tem a forma da "
                f"máscara {mask.value} do contrato: valor aberto (ou mascarado de outro jeito) gravado por fora da lib, "
                f"com marcador forjado; o valor não é mostrado",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name, column=column, fix=fix,
            ))
            return
        verifier = self.verifiers.get(lib)
        file_key = metadata.get(PARQUET_KEY_ID_METADATA_KEY, b"").decode("ascii", "replace")
        if mask is not Mask.HMAC or verifier is None or legacy or file_key != verifier.key_id:
            return  # sem chave, ou tokens de outra chave (LAKE-06): só a forma foi conferida
        tokens = [_text(value) for value in ends if _text(value) != REDACTED]
        if not all(verifier.valid(token) for token in tokens):
            report.findings.append(LakeFinding(
                "LAKE-10", ERROR,
                f"coluna pessoal '{column}': token h1 do min/max não confere com a chave {verifier.key_id} "
                f"(forjado: hash sem a chave ou token inventado); o valor não é mostrado",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name, column=column, fix=fix,
            ))

    @staticmethod
    def _drift(report: AuditReport, lib: str, entity: Any, path: str, declared: Dict[str, Any],
               present: Iterable[str], personal: Dict[str, Any], types: Optional[Dict[str, Any]]) -> None:
        if not declared:
            return
        present_list = list(present)
        missing = [name for name, column in declared.items() if name not in present_list]
        extra = [name for name in present_list if name not in declared]
        if len(missing) == len(declared):
            report.findings.append(LakeFinding(
                "LAKE-03", ERROR, f"nenhuma coluna do contrato na primeira linha ({len(extra)} campo(s)): arquivo sem "
                "cabeçalho, com outro separador ou de outra origem", path=shown_entity_path(entity, path), lib=lib,
                entity=entity.name, fix="peça à origem o arquivo com cabeçalho, separado por vírgula, ou confira o contrato",
            ))
            return
        if missing:
            report.findings.append(LakeFinding(
                "LAKE-03", ERROR, f"coluna(s) do contrato ausente(s) no arquivo: {', '.join(missing)}",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name, fix="confira a origem ou a versão do contrato (self.version)",
            ))
        if extra:
            report.findings.append(LakeFinding(
                "LAKE-03", ERROR, f"coluna(s) não declarada(s) no contrato: {', '.join(shown_column_names(extra))}",
                path=shown_entity_path(entity, path), lib=lib, entity=entity.name,
                fix="declare a coluna em Columns (com personal=... se for dado pessoal) ou corrija quem grava",
            ))
        if types is None:
            return
        for name, column in declared.items():
            if name in personal or name not in types:
                continue
            if not _type_matches(getattr(column, "dtype", None), types[name]):
                report.findings.append(LakeFinding(
                    "LAKE-03", ERROR, f"tipo gravado {types[name]} diferente do declarado na coluna '{name}'",
                    path=shown_entity_path(entity, path), lib=lib, entity=entity.name, column=name,
                    fix="regrave a partição pela lib ou corrija o tipo no contrato",
                ))


__all__ = [
    "AuditReport", "LakeAudit", "LakeFinding", "RangeFile", "TokenVerifier", "column_bounds", "csv_header",
    "open_metadata", "parquet_footer", "parquet_footer_stats", "parquet_min", "shaped_like",
]
