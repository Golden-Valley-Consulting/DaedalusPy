"""
O que já existe num lake ou banco e ainda não tem entidade (``daedaluspy discover``): somente leitura.

Agrupa os arquivos de um container em conjuntos de dados, ou lista as tabelas de um schema, e descreve cada um:
colunas, tipos, layout e as colunas com cara de dado pessoal (pelo nome e por uma amostra dos valores). O valor é
conferido em memória e nunca sai daqui: nem na tela, nem no JSON, nem no código gerado.

Três destinos possíveis para cada conjunto:

- ``declared``: uma entidade da lib já o declara;
- ``draft``: a lib consegue ler onde está, e o rascunho da entidade pode ser gerado;
- ``outside``: a lib não lê onde está (fora de ``raw/``, ``clear/`` e ``model/``, ou com nome que ela não aceita).
"""
from __future__ import annotations

import csv
import json
import re
import unicodedata
from dataclasses import dataclass, field
from io import BytesIO
from typing import Any, Dict, List, Optional, Sequence, Tuple

import polars as pl

from daedaluspy._validation import DaedalusError, to_snake_case
from daedaluspy.generators.entity import TABLE_STORES, DraftColumn, EntityGenerator, looks_personal
from daedaluspy.governance.audit import TIERS, _is_control, open_metadata
from daedaluspy.governance.lake import CONTROL_PREFIX, is_table, path_pattern
from daedaluspy.lib_template.data.base.tables import LIB_TABLE_COLUMNS, _type_kind
from daedaluspy.lib_template.governance.masks import EMAIL_PATTERN, LIB_COLUMNS, cpf_digits_valid
from daedaluspy.lib_template.tools.frames import to_polars
from daedaluspy.lib_template.tools.logger.redact import scrub_text, shown_path

DECLARED, DRAFT, OUTSIDE = "declared", "draft", "outside"
READABLE = ("csv", "json", "parquet", "xlsx")  # formatos com coluna para descrever
KNOWN = ("csv", "json", "parquet", "xlsx", "xml", "pdf", "zip")
_HEAD_BYTES = 1024 * 1024  # do CSV, só o começo do arquivo
_WHOLE_BYTES = 32 * 1024 * 1024  # JSON e Excel só abrem inteiros
_SEPARATORS = (",", ";", "\t", "|")
_MOST = 0.8  # parte da amostra que precisa ter a forma do dado pessoal
_DAY = r"\d{4}/\d{2}/\d{4}\.\d{2}\.\d{2}"
_DATED = re.compile(rf"^(?P<prefix>.+?)/(?P<day>{_DAY})/(?P<file>[^/]+)$")
_TIMED = re.compile(r"^\d{2}\.\d{2}_(?P<name>.+)$")
_SPARK_PART = re.compile(r"^(?P<file>.+\.parquet)/\d{8}T\d{12}Z/part-[^/]+\.parquet$")
_SPARK_OWN = re.compile(r"^(?P<folder>.+)/\d{8}T\d{12}Z/part-[^/]+\.parquet$")
_FOLDERS = re.compile(r"[a-z0-9_]+(?:/[a-z0-9_]+)*\Z")
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*\Z")
_VARIABLE = re.compile(r"\d+")
_PHONE = re.compile(r"(?:\+?55\s?)?\(?[1-9]\d\)?\s?9\d{4}[-\s]?\d{4}\Z")
_KINDS = {"inteiro": "int", "real": "float", "booleano": "bool", "data": "date", "data e hora": "datetime", "texto": "str"}


class NotDescribed(Exception):
    """O arquivo abre, mas não dá para descrever as colunas; a mensagem vai para a tela, sem nenhum valor."""


@dataclass
class Found:
    """Um conjunto de dados do lake, ou uma tabela."""

    where: str  # pasta ou tabela, sem nome de arquivo de origem
    status: str
    kind: str  # extensão do arquivo, delta, ou o formato da tabela
    files: int = 0
    reason: str = ""
    entity: Optional[str] = None  # a entidade que o declara, ou a classe do rascunho
    tier: Optional[str] = None
    columns: List[DraftColumn] = field(default_factory=list)
    skipped_columns: List[str] = field(default_factory=list)  # nome que o contrato não aceita (já sem dado pessoal)
    nested_columns: List[str] = field(default_factory=list)  # campo de JSON com objeto ou lista dentro
    primary_key: Tuple[str, ...] = ()
    settings: Dict[str, Any] = field(default_factory=dict, repr=False)  # o que o EntityGenerator recebe
    sampled: bool = False  # os valores foram conferidos, e não só os nomes

    @property
    def personal(self) -> List[str]:
        return [c.name for c in self.columns if c.personal]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "where": self.where, "status": self.status, "kind": self.kind, "files": self.files, "reason": self.reason or None,
            "entity": self.entity, "tier": self.tier, "primary_key": list(self.primary_key),
            "columns": [{"name": c.name, "type": c.dtype, "personal": c.personal, "note": c.note or None} for c in self.columns],
            "skipped_columns": self.skipped_columns, "nested_columns": self.nested_columns, "values_sampled": self.sampled,
        }


# ---------------------------------------------------------------------------
# colunas: tipo e dado pessoal, a partir de uma amostra
# ---------------------------------------------------------------------------
def snake(name: str) -> str:
    """Nome livre em snake_case, sem acento: ``Pedidos 2026-A`` → ``pedidos_2026_a``."""
    text = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_")
    return to_snake_case(text if text[:1].isalpha() else f"dado_{text}")


def class_name(name: str) -> str:
    return "".join(part[:1].upper() + part[1:] for part in snake(name).split("_"))


def _texts(values: pl.Series) -> List[str]:
    return [str(v).strip() for v in values.drop_nulls().to_list() if str(v).strip()]


def _mostly(texts: Sequence[str], matches: Any) -> bool:
    return bool(texts) and sum(1 for text in texts if matches(text)) >= _MOST * len(texts)


def _is_cpf(text: str) -> bool:
    digits = re.sub(r"[.\-\s]", "", text)
    return digits.isdigit() and 9 <= len(digits) <= 11 and cpf_digits_valid(digits.zfill(11))


def personal_note(name: str, values: Optional[pl.Series]) -> str:
    """Por que a coluna parece dado pessoal, sem nenhum valor; vazio quando não parece."""
    if values is not None:
        texts = _texts(values)
        for label, matches in (("CPF", _is_cpf), ("e-mail", EMAIL_PATTERN.match), ("celular", _PHONE.match)):
            if _mostly(texts, matches):
                return f"a amostra tem forma de {label}"
    return "pelo nome da coluna" if looks_personal(snake(name)) else ""


def infer_text(values: pl.Series) -> Tuple[str, Optional[str]]:
    """
    O tipo de uma coluna de CSV e, na data, o formato. Na dúvida fica texto: número com zero à esquerda é código, e
    data que serve como dia/mês e como mês/dia não é adivinhada.
    """
    texts = _texts(values)
    if not texts:
        return "str", None

    def every(pattern: str) -> bool:
        return all(re.fullmatch(pattern, text) for text in texts)

    if every(r"-?(0|[1-9]\d{0,17})"):
        return "int", None
    if every(r"-?(0|[1-9]\d*)(\.\d+)?"):
        scale = max(len(t.partition(".")[2]) for t in texts)
        size = max(len(t.lstrip("-").partition(".")[0]) for t in texts)
        return (f"decimal({max(18, size + scale)}, {scale})", None) if size + scale <= 38 else ("float", None)
    if every(r"(?i)true|false"):
        return "bool", None
    if every(r"\d{4}-\d{2}-\d{2}"):
        return "date", None
    if every(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?"):
        return "datetime", None
    if every(r"\d{2}/\d{2}/\d{4}"):
        first, second = max(int(t[:2]) for t in texts), max(int(t[3:5]) for t in texts)
        if first > 12 >= second:
            return "date", "%d/%m/%Y"
        if second > 12 >= first:
            return "date", "%m/%d/%Y"
    return "str", None


def csv_format(head: bytes) -> Tuple[str, str, str]:
    """``(texto, separador, encoding)`` do começo de um CSV. O separador é o que mais divide o cabeçalho."""
    for encoding in ("utf-8", "cp1252"):
        try:
            text = head.decode(encoding).removeprefix("\ufeff")
        except UnicodeDecodeError:
            continue
        header = text.split("\n", 1)[0].rstrip("\r")
        return text, max(_SEPARATORS, key=lambda sep: len(next(csv.reader([header], delimiter=sep), []))), encoding
    raise NotDescribed("o texto não está em UTF-8 nem em cp1252 (Windows)")


def json_columns(data: Any, rows: int) -> Tuple[Dict[str, str], pl.DataFrame, List[str]]:
    """Os campos dos registros de um JSON, com o tipo de cada um, a amostra e os campos com objeto ou lista dentro."""
    records = [r for r in (data if isinstance(data, list) else [data])[:rows] if isinstance(r, dict)]
    values: Dict[str, List[Any]] = {}
    for record in records:
        for name, value in record.items():
            values.setdefault(name, []).append(value)
    nested = [name for name, found in values.items() if any(isinstance(v, (dict, list)) for v in found)]
    flat = {name: [v for v in found if v is not None] for name, found in values.items() if name not in nested}
    if not flat:
        raise NotDescribed("os registros não estão no primeiro nível do JSON, ou não há registro")
    kinds: Dict[str, str] = {}
    for name, found in flat.items():
        types = {type(v) for v in found}
        if types == {str}:
            dtype, date_format = infer_text(pl.Series(found))
            dated = {"date": "data", "datetime": "data e hora"}.get(dtype)
            kinds[name] = dated if dated and date_format is None else "texto"
        else:
            kinds[name] = {frozenset({bool}): "booleano", frozenset({int}): "inteiro", frozenset({float}): "real",
                           frozenset({int, float}): "real"}.get(frozenset(types), "texto")
    size = max(len(found) for found in flat.values())
    sample = pl.DataFrame({name: pl.Series([str(v) for v in found] + [None] * (size - len(found)), dtype=pl.String)
                           for name, found in flat.items()})
    return kinds, sample, nested


def _typed(kind: str) -> Tuple[str, str]:
    """``(tipo do contrato, comentário)`` para o tipo do Parquet ou do banco."""
    decimal = re.fullmatch(r"decimal\((\d+),(\d+)\)", kind)
    if decimal and int(decimal[1]) <= 38:
        return f"decimal({decimal[1]}, {decimal[2]})", ""
    if kind in _KINDS:
        return _KINDS[kind], ""
    return "str", "tipo não reconhecido, confira"


def _shown(name: str) -> str:
    return "***" if scrub_text(name) != name else name


def describe_columns(kinds: Dict[str, Optional[str]], sample: Optional[pl.DataFrame]) -> Tuple[List[DraftColumn], List[str]]:
    """As colunas do rascunho e as que o contrato não aceita. ``kinds`` com ``None``: o tipo vem da amostra (CSV)."""
    columns: List[DraftColumn] = []
    skipped: List[str] = []
    seen = set()
    for name, kind in kinds.items():
        if name in LIB_TABLE_COLUMNS or name in LIB_COLUMNS:
            continue
        if not _NAME.match(name) or name.upper() in seen or scrub_text(name) != name:
            skipped.append(_shown(name))
            continue
        seen.add(name.upper())
        values = sample[name] if sample is not None and name in sample.columns else None
        date_format = None
        if kind is None:
            dtype, date_format = infer_text(values) if values is not None else ("str", None)
            note = "" if values is not None and len(values.drop_nulls()) else "sem valor na amostra: confira o tipo"
        else:
            dtype, note = _typed(kind)
        why = personal_note(name, values)
        if why and dtype not in ("date", "datetime"):
            dtype = "str"  # documento e telefone são texto: o número perde o zero à esquerda
        notes = "; ".join(n for n in (f"dado pessoal? {why}" if why else "", note) if n)
        columns.append(DraftColumn(name, dtype, bool(why), notes, date_format))
    return columns, skipped


# ---------------------------------------------------------------------------
# a busca
# ---------------------------------------------------------------------------
class Discovery:
    """
    Procura o que existe num container (ou schema). ``base`` é o módulo ``data.base`` da lib do projeto, dona do
    ``client``; ``entities`` são as entidades que ela já declara.
    """

    def __init__(self, cloud: str, container: str, base: Any, client: Any, entities: Sequence[Any], *, tier: str = "raw",
                 schema: Optional[str] = None, lakehouse: Optional[str] = None, prefix: str = "", rows: int = 200,
                 values: bool = True):
        self.cloud, self.container, self.schema, self.lakehouse = cloud, container, schema, lakehouse
        self.base, self.client, self.tier = base, client, tier
        self.prefix = prefix.strip("/")
        self.rows, self.values = rows, values
        self.tables = cloud in TABLE_STORES
        provider = self._generator("Sonda", "raw").probe(base).storage_provider
        self.provider = provider
        self.entities = [e for e in entities
                         if e.storage_provider.provider_name == provider.provider_name
                         and getattr(e.storage_provider, "container", None) == provider.container]

    def run(self) -> List[Found]:
        found = self._schema_tables() if self.tables else self._lake()
        self._name_drafts([f for f in found if f.status == DRAFT])
        return sorted(found, key=lambda f: (f.status != DRAFT, f.status != OUTSIDE, f.where))

    def _generator(self, name: str, tier: str, **settings: Any) -> EntityGenerator:
        if self.tables:
            settings.setdefault("save_by", "table")
        return EntityGenerator(name, tier, self.cloud, container=self.container, lakehouse=self.lakehouse,
                               **{"schema": self.schema if self.tables else None, **settings})

    def generator(self, found: Found, **settings: Any) -> EntityGenerator:
        """O gerador do rascunho, com o que foi achado."""
        assert found.entity is not None and found.tier is not None  # noqa: S101 - só rascunho chega aqui
        return self._generator(found.entity, found.tier, drafts=found.columns or None, primary_key=found.primary_key,
                               **found.settings, **settings)

    # --- tabelas --------------------------------------------------------------------
    def _schema_tables(self) -> List[Found]:
        handler, table = self._generator("Sonda", "raw").probe(self.base)._table(self.client)
        names = handler.neighbors(table) or []
        declared = {e.partition_prefix().lower(): e.name for e in self.entities if is_table(e)}
        found = []
        for name in names:
            where = f"{self.container}.{self.schema}.{name}"
            kind = TABLE_STORES[self.cloud][0]
            if where.lower() in declared:
                found.append(Found(where, DECLARED, kind, entity=declared[where.lower()]))
            elif not _TABLE.match(name):
                found.append(Found(where, OUTSIDE, kind, reason="nome de tabela que a lib não aceita (use letras, números e '_')"))
            else:
                found.append(self._table_draft(name, where, kind))
        return found

    def _table_draft(self, name: str, where: str, kind: str) -> Found:
        try:
            handler, table = self._generator("Sonda", "raw", table=name).probe(self.base)._table(self.client)
            kinds = handler.columns(table) or {}
            sample = self._table_sample(handler, table, kinds)
        except Exception as exc:  # uma tabela sem permissão não para as outras
            return Found(where, OUTSIDE, kind, reason=f"não deu para ler as colunas ({type(exc).__name__})")
        layout = {"_date_reference": "datetime" if kinds.get("_date_reference") == "data e hora" else "date",
                  "_path_sufix": "sufix"}
        save_by = next((value for column, value in layout.items() if column in kinds), "table")
        return self._draft(Found(where, DRAFT, kind, tier=self.tier, settings={"table": name, "save_by": save_by}),
                           name, dict(kinds), sample, self._primary_key(handler, table))

    def _table_sample(self, handler: Any, table: Any, kinds: Dict[str, str]) -> Optional[pl.DataFrame]:
        """Algumas linhas, só onde o banco sabe parar nelas (SQLAlchemy); nas outras plataformas vale só o nome."""
        if not self.values or not self.rows or not hasattr(self.client, "dialect") or not kinds:
            return None
        import sqlalchemy as sa

        target = handler._table(table)
        query: Any = sa.select(*[sa.column(c) for c in kinds]).select_from(sa.table(target.name, schema=target.schema)).limit(self.rows)
        with self.client.connect() as connection:
            rows = connection.execute(query).fetchall()
        return pl.DataFrame({name: pl.Series([None if row[i] is None else str(row[i]) for row in rows], dtype=pl.String)
                             for i, name in enumerate(kinds)})

    def _primary_key(self, handler: Any, table: Any) -> Tuple[str, ...]:
        if not hasattr(self.client, "dialect"):
            return ()
        import sqlalchemy as sa

        try:
            target = handler._table(table)
            found = sa.inspect(self.client).get_pk_constraint(target.name, schema=target.schema)
        except Exception:  # a chave é só uma ajuda do rascunho: plataforma que não a informa segue sem ela
            return ()
        return tuple(str(c) for c in (found or {}).get("constrained_columns") or ())

    # --- arquivos -------------------------------------------------------------------
    def _lake(self) -> List[Found]:
        paths = [p for p in self.provider.list_paths(self.prefix, self.client)
                 if not p.startswith((f"{CONTROL_PREFIX}/", "logs/"))]
        deltas = sorted({p.split("/_delta_log/", 1)[0] for p in paths if "/_delta_log/" in p})
        patterns = [(path_pattern(e), e.name) for e in self.entities]
        groups: Dict[Tuple[str, ...], List[str]] = {}
        declared: Dict[str, int] = {}
        for path in paths:
            owner = next((name for pattern, name in patterns if pattern.match(path)), None)
            if owner is not None:
                declared[owner] = declared.get(owner, 0) + 1
            elif not _is_control(path) and not any(path.startswith(f"{d}/") for d in deltas):
                groups.setdefault(self._group(path), []).append(path)
        roots = {e.name: f"{e.data_layer.value}/{e.path_prefix}" for e in self.entities}
        found = [Found(roots[name], DECLARED, "-", files, entity=name) for name, files in declared.items()]
        found += [self._delta(folder, paths) for folder in deltas if not any(p.match(f"{folder}/x") for p, _ in patterns)]
        found += [self._files(key, sorted(files)) for key, files in groups.items()]
        return found

    @staticmethod
    def _group(path: str) -> Tuple[str, ...]:
        """Os arquivos do mesmo dado: mesma pasta sem a data, mesma extensão e, fora do layout, mesmo nome sem os números."""
        spark = _SPARK_PART.match(path)
        path = spark["file"] if spark else path
        own = _SPARK_OWN.match(path)
        path = f"{own['folder']}.parquet" if own else path
        extension = path.rpartition(".")[2].lower() if "." in path.rpartition("/")[2] else ""
        dated = _DATED.match(path)
        if dated:
            return ("dated", dated["prefix"], extension)
        folder, _, file = path.rpartition("/")
        return ("loose", _VARIABLE.sub("#", folder), extension, _VARIABLE.sub("#", file))

    def _files(self, key: Tuple[str, ...], paths: List[str]) -> Found:
        layout, folder, extension = key[:3]
        found = Found(shown_path(folder) or "(raiz)", OUTSIDE, extension or "sem extensão", len(paths))
        options: Dict[str, str] = {}
        if extension in READABLE:
            try:
                kinds, sample, nested, options = self._file_columns(paths[-1], extension)
                found.nested_columns = [_shown(name) for name in nested]
                found.columns, found.skipped_columns = describe_columns(kinds, sample)
                found.sampled = sample is not None
            except NotDescribed as exc:
                found.reason = str(exc)
                return found
            except Exception as exc:  # arquivo corrompido: o conjunto entra no inventário mesmo assim
                found.reason = f"o arquivo mais recente não abriu ({type(exc).__name__})"
                return found
        tier, _, prefix = folder.partition("/")
        if tier not in TIERS or not prefix:
            found.reason = "fora de raw/, clear/ e model/: leve o dado para raw/<pasta>/AAAA/MM/AAAA.MM.DD/ e rode de novo"
        elif layout != "dated":
            found.reason = "sem a pasta de data AAAA/MM/AAAA.MM.DD, que a lib usa para achar o dado"
        elif not _FOLDERS.match(prefix):
            found.reason = "nome de pasta que a lib não aceita (use minúsculas, números e '_')"
        elif extension not in KNOWN or (tier != "raw" and extension != "parquet"):
            found.reason = f"a lib não lê .{extension or '?'} na camada {tier}"
        elif scrub_text(prefix) != prefix:
            found.reason = "a pasta parece ter dado pessoal no nome"
        else:
            save_by, filename = self._layout(paths, extension)
            if save_by == "file" and tier != "raw":
                found.reason = "vários nomes de arquivo por data na mesma pasta: só a raw lê o nome de origem"
                return found
            found.status, found.tier = DRAFT, tier
            found.settings = {"extension": extension, "save_by": save_by, "path_prefix": prefix, "filename": filename, **options}
            self._keep_valid(found, prefix.rpartition("/")[2])
        return found

    @staticmethod
    def _layout(paths: Sequence[str], extension: str) -> Tuple[str, Optional[str]]:
        """``date`` ou ``datetime`` quando todo arquivo tem o mesmo nome em snake_case; senão ``file``."""
        names = set()
        for path in paths:
            spark = _SPARK_PART.match(path) or _SPARK_OWN.match(path)
            file = path if spark is None else spark.groupdict().get("file") or f"{spark['folder']}.{extension}"
            names.add(file.rpartition("/")[2][: -len(extension) - 1])
        timed = {match["name"] for name in names for match in [_TIMED.match(name)] if match}
        for save_by, found in (("date", names), ("datetime", timed if all(_TIMED.match(n) for n in names) else set())):
            if len(found) == 1:
                name = next(iter(found))
                if re.fullmatch(r"[a-z][a-z0-9_]*", name) and scrub_text(name) == name:
                    return save_by, name
        return "file", None

    def _file_columns(self, path: str, extension: str) -> Tuple[Dict[str, Optional[str]], Optional[pl.DataFrame],
                                                                List[str], Dict[str, str]]:
        """``(tipos, amostra, campos aninhados, opções do handler)`` de um arquivo."""
        wanted = self.values and bool(self.rows)
        if extension == "csv":
            size = self.provider.stat(path, self.client).size
            head = self.provider.read_range(path, 0, min(size, _HEAD_BYTES), self.client)
            if size > len(head):
                head = head[: head.rfind(b"\n") + 1]
            text, separator, encoding = csv_format(head)
            frame = pl.read_csv(BytesIO(text.encode("utf-8")), separator=separator, infer_schema=False, n_rows=self.rows or 1)
            options = {k: v for k, v, usual in (("separator", separator, ","), ("encoding", encoding, "utf-8")) if v != usual}
            return dict.fromkeys(frame.columns), frame if wanted else None, [], options
        if extension in ("json", "xlsx"):
            if self.provider.stat(path, self.client).size > _WHOLE_BYTES:
                raise NotDescribed(f"arquivo com mais de {_WHOLE_BYTES // 1024 ** 2} MB: o discover não abre")
            content = self.provider.get_data_buffer(path, self.client)
            if extension == "json":
                named, rows, nested = json_columns(json.loads(content.getvalue().decode("utf-8")), self.rows or 1)
                return dict(named), rows if wanted else None, nested, {}
            import pandas as pd

            sheet = pd.read_excel(content, dtype=str, nrows=self.rows or 1)
            sheet.columns = [str(c) for c in sheet.columns]
            return dict.fromkeys(sheet.columns), to_polars(sheet) if wanted else None, [], {}
        import pyarrow.parquet as pq

        probe = self._generator("Sonda", "raw").probe(self.base)
        with pq.ParquetFile(open_metadata(probe, self.client, path)) as parquet:
            kinds: Dict[str, Optional[str]] = {f.name: _type_kind(f.type) for f in parquet.schema_arrow}
            batch = next(parquet.iter_batches(self.rows), None) if wanted else None
        return kinds, None if batch is None else pl.DataFrame(pl.from_arrow(batch)), [], {}

    def _delta(self, folder: str, paths: Sequence[str]) -> Found:
        """Uma tabela Delta no lake: a lib a lê quando está em ``<camada>/<pasta>/<nome>``."""
        found = Found(shown_path(folder), OUTSIDE, "delta")
        parts = folder.split("/")
        if self.cloud in ("databricks", "snowflake"):
            found.reason = "a lib não lê Delta por esta API de arquivos: aponte o discover para o catálogo da plataforma"
        elif parts[0] not in TIERS or len(parts) < 3 or not _FOLDERS.match(folder) or scrub_text(folder) != folder:
            found.reason = "a lib lê Delta em <raw|clear|model>/<pasta>/<nome>, em minúsculas"
        else:
            settings = {"extension": "delta", "save_by": "table", "path_prefix": "/".join(parts[1:-1]), "filename": parts[-1]}
            try:
                handler, table = self._generator("Sonda", parts[0], **settings).probe(self.base)._table(self.client)
                kinds = handler.columns(table) or {}
            except Exception as exc:
                found.reason = f"não deu para ler as colunas ({type(exc).__name__})"
                return found
            if "_date_reference" in kinds:
                settings["save_by"] = "datetime" if kinds["_date_reference"] == "data e hora" else "date"
            elif "_path_sufix" in kinds:
                settings["save_by"] = "sufix"
            found.status, found.tier, found.settings = DRAFT, parts[0], settings
            self._draft(found, parts[-1], dict(kinds), self._delta_sample(folder, paths), ())
        return found

    def _delta_sample(self, folder: str, paths: Sequence[str]) -> Optional[pl.DataFrame]:
        """Linhas de um arquivo da tabela: bastam para ver a forma dos valores, mesmo que o arquivo já tenha sido trocado."""
        files = [p for p in paths if p.startswith(f"{folder}/") and p.endswith(".parquet") and "/_delta_log/" not in p]
        try:
            return self._file_columns(files[-1], "parquet")[1] if files else None
        except Exception:  # sem amostra, a tela diz que só os nomes foram conferidos
            return None

    # --- o rascunho -----------------------------------------------------------------
    def _draft(self, found: Found, name: str, kinds: Dict[str, Optional[str]], sample: Optional[pl.DataFrame],
               key: Tuple[str, ...]) -> Found:
        found.columns, found.skipped_columns = describe_columns(kinds, sample)
        found.sampled = sample is not None
        names = {c.name for c in found.columns}
        found.primary_key = key if all(c in names for c in key) else ()
        self._keep_valid(found, name)
        return found

    def _keep_valid(self, found: Found, name: str) -> None:
        """A classe do rascunho; o que o gerador recusaria vira ``outside`` com o motivo."""
        if found.kind != "-" and not found.columns and found.kind in (*READABLE, "delta", "sql", "iceberg"):
            found.status, found.reason = OUTSIDE, "nenhuma coluna com nome que o contrato aceita"
            return
        try:
            found.entity = class_name(name)
            self.generator(found).probe(self.base)
        except DaedalusError as exc:
            found.status, found.entity, found.reason = OUTSIDE, None, scrub_text(exc.message)

    def _name_drafts(self, drafts: List[Found]) -> None:
        """Dois rascunhos da mesma camada com a mesma classe ganham o nome da pasta de cima; persistindo, um número."""
        taken = {(e.tier, e.name) for e in self.entities}
        for found in drafts:
            name = str(found.entity)
            if (found.tier, name) in taken:
                above = str(found.settings.get("path_prefix") or self.schema or "").split("/")
                name = class_name("_".join([above[-2] if len(above) > 1 else above[0], name]))
            unique, number = name, 2
            while (found.tier, unique) in taken:
                unique, number = f"{name}{number}", number + 1
            found.entity = unique
            taken.add((found.tier, unique))


__all__ = ["DECLARED", "DRAFT", "OUTSIDE", "Discovery", "Found", "class_name", "describe_columns", "infer_text", "personal_note"]
