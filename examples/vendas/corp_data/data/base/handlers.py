# daedaluspy-template: data/base/handlers.py v2.3.0 sha256:dde14e27899f6fb5
"""
Handlers de arquivo: bytes <-> DataFrame (CSV, JSON, Parquet, Excel, ZIP, XML, PDF). A ``HandlerFactory`` fica
em ``entity.py``.
"""

from __future__ import annotations

import json
import re
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from io import BytesIO
from typing import Any, ClassVar, Dict, List, Optional, Sequence

import polars as pl

from ...governance.masks import (
    attrs_from_parquet,
    parquet_metadata,
)
from ...tools.frames import is_frame, is_null, to_pandas, to_polars, with_attrs
from ...tools.logger.redact import verbose_log, verbose_text
from .storage import StorageError, StorageProvider


class FileExtensionHandler(ABC):
    """Converte bytes do storage em dado e dado em bytes, para uma extensão."""

    tabular: ClassVar[bool] = False

    @property
    @abstractmethod
    def extension(self) -> str: ...

    @abstractmethod
    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> Any: ...

    @abstractmethod
    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None: ...


# o que é nulo num CSV: vazio e as marcas que o pandas também lê como nulo
CSV_NULLS = ["", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan", "1.#IND", "1.#QNAN", "<NA>", "N/A",
             "NA", "NULL", "NaN", "None", "n/a", "nan", "null"]


class CSVHandler(FileExtensionHandler):
    """
    CSV. As colunas do contrato são lidas como texto (CPF mantém o zero à esquerda) e a entidade converte cada uma.

    O padrão é vírgula e UTF-8. O que o Excel em português exporta é ``separator=";"`` e ``encoding="cp1252"``.
    """

    tabular = True
    ENCODINGS: ClassVar[Sequence[str]] = ("utf-8", "cp1252", "latin-1")

    def __init__(self, separator: str = ",", encoding: str = "utf-8"):
        if not isinstance(separator, str) or len(separator) != 1 or not separator.isascii() or separator in '"\r\n':
            raise ValueError("CSV: separator é um caractere só, ex.: ',', ';', '|' ou '\\t'.")
        if encoding not in self.ENCODINGS:
            raise ValueError(f"CSV: encoding '{encoding}' não suportado. Opções: {', '.join(self.ENCODINGS)}.")
        self.separator = separator
        self.encoding = encoding

    @property
    def extension(self) -> str:
        return "csv"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> pl.DataFrame:
        try:
            if self.encoding != "utf-8":
                buffer = BytesIO(buffer.getvalue().decode(self.encoding).encode("utf-8"))
            header = pl.read_csv(buffer, separator=self.separator, n_rows=0, infer_schema=False).columns
            buffer.seek(0)
            texts = {name: pl.String for name in header if (dtypes or {}).get(name) is not None}
            return pl.read_csv(buffer, separator=self.separator, schema_overrides=texts, null_values=CSV_NULLS,
                               infer_schema_length=None)
        except (pl.exceptions.PolarsError, UnicodeDecodeError) as exc:  # a mensagem pode repetir a linha do arquivo
            verbose_log.debug("%s ao ler CSV: %s", type(exc).__name__, verbose_text(str(exc)))
            raise ValueError(
                f"CSV inválido ({type(exc).__name__}): arquivo vazio, linha com campos a mais ou texto fora do "
                f"{self.encoding.upper()}; confira o separator e o encoding do file_handler. O "
                "conteúdo não é mostrado (rode com --verbose para ver o texto no terminal)."
            ) from None

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        text = to_polars(data).write_csv(separator=self.separator, datetime_format="%Y-%m-%d %H:%M:%S%.f")
        try:
            buffer.write(text.encode(self.encoding))
        except UnicodeEncodeError:  # a mensagem do Python traz o texto
            raise ValueError(f"CSV: há caractere que não existe em {self.encoding}. Use encoding=\"utf-8\".") from None


def _json_value(value: Any) -> Any:
    """Data em ISO 8601 e decimal como número."""
    return value.isoformat() if hasattr(value, "isoformat") else float(value) if hasattr(value, "quantize") else str(value)


class JSONHandler(FileExtensionHandler):
    """JSON como veio (dicionário ou lista). DataFrame vira lista de registros."""

    @property
    def extension(self) -> str:
        return "json"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> Any:
        return json.loads(buffer.getvalue().decode("utf-8"))

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        if is_frame(data):
            rows = to_polars(data).to_dicts()
            buffer.write(json.dumps(rows, ensure_ascii=False, separators=(",", ":"), default=_json_value).encode("utf-8"))
            return
        buffer.write(json.dumps(data, ensure_ascii=False, indent=2, default=str).encode("utf-8"))


class _BinaryHandler(FileExtensionHandler):
    """Arquivo binário como veio (ZIP, XML, PDF): a leitura devolve um BytesIO."""

    _extension: ClassVar[str] = ""

    @property
    def extension(self) -> str:
        return self._extension

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> BytesIO:
        return BytesIO(buffer.getvalue())

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        if isinstance(data, (bytes, bytearray)):
            buffer.write(bytes(data))
        elif hasattr(data, "read"):
            if hasattr(data, "seek"):
                data.seek(0)
            buffer.write(data.read())
        else:
            raise TypeError(f"{type(self).__name__} grava bytes ou arquivo binário; recebeu {type(data).__name__}.")


class ZipHandler(_BinaryHandler):
    _extension = "zip"


class XMLHandler(_BinaryHandler):
    _extension = "xml"


class PDFHandler(_BinaryHandler):
    _extension = "pdf"


class ParquetHandler(FileExtensionHandler):
    """Parquet com pyarrow. Guarda no metadata as colunas já mascaradas."""

    tabular = True

    @property
    def extension(self) -> str:
        return "parquet"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> pl.DataFrame:
        import pyarrow.parquet as pq

        # ParquetFile e não read_table: com ele, um processo curto às vezes cai ou fica preso ao encerrar
        with pq.ParquetFile(buffer) as source:
            table = source.read()
        return with_attrs(pl.from_arrow(table), attrs_from_parquet(table.schema.metadata))  # type: ignore[no-any-return]

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        import pyarrow.parquet as pq

        table = _to_arrow(to_polars(data), schema)
        metadata = dict(table.schema.metadata or {})
        metadata.update(parquet_metadata(data))
        pq.write_table(table.replace_schema_metadata(metadata), buffer)


def _to_arrow(data: pl.DataFrame, schema: Any) -> Any:
    """O DataFrame em Arrow com os tipos do contrato (``schema``: coluna → tipo)."""
    import pyarrow as pa

    columns, fields = [], []
    for values in data.get_columns():
        wanted = (schema or {}).get(values.name)
        try:
            if values.dtype == pl.Object:
                found = pa.array(values.to_list())
            else:
                found = values.to_arrow()
            if wanted is None and found.type == pa.large_string():
                wanted = pa.string()
            if wanted is not None and found.type != wanted:
                found = found.cast(wanted)
        except (pa.ArrowException, TypeError, ValueError) as exc:  # "Failed to parse string: '<valor>'"
            raise _arrow_failure(values, "um tipo só" if wanted is None else str(wanted), exc) from None
        columns.append(found)
        fields.append(pa.field(values.name, found.type))
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def _arrow_failure(values: pl.Series, expected: str, exc: BaseException) -> ValueError:
    """Erro do pyarrow ao montar o Parquet, sem o valor."""
    verbose_log.debug("%s ao gravar Parquet: %s", type(exc).__name__, verbose_text(str(exc)))
    kinds = sorted({type(value).__name__ for value in values.to_list() if not is_null(value)})
    where = f" ('{values.name}' tem {', '.join(kinds) or '?'})"
    return ValueError(
        f"Parquet: {type(exc).__name__} ao converter para {expected}{where}; o valor não é mostrado "
        "(rode com --verbose para ver o texto no terminal). Declare a coluna no contrato com o tipo certo ou "
        "converta no step."
    )


class ParquetParts:
    """
    A partição que o Spark gravou em partes: cada nó grava a sua em ``<arquivo sem .parquet>/<instante>/``.

    ``_partes.json``, na mesma pasta, diz quais partes valem. Ele é gravado depois delas, de uma vez: quem lê vê a
    gravação anterior ou a nova, nunca a mistura. Enquanto ele existe, vale no lugar do arquivo único.
    """

    MANIFEST: ClassVar[str] = "_partes.json"
    _ABANDONED_AFTER: ClassVar[timedelta] = timedelta(days=1)
    _PART: ClassVar[re.Pattern[str]] = re.compile(r"/\d{8}T\d{12}Z/part-[^/]+\.parquet$")

    def __init__(self, provider: StorageProvider, client: Any, path: str):
        self._provider = provider
        self._client = client
        self.path = path
        self.folder = path.removesuffix(".parquet")
        self.manifest = f"{self.folder}/{self.MANIFEST}"

    @classmethod
    def owner(cls, path: str) -> str:
        """O arquivo da partição a que ``path`` pertence: ele mesmo, ou o que a parte (ou a lista de partes) substitui."""
        if path.endswith(f"/{cls.MANIFEST}"):
            return f"{path.rsplit('/', 1)[0]}.parquet"
        return cls._PART.sub(".parquet", path)

    def paths(self) -> List[str]:
        """As partes que valem; vazio quando a partição é um arquivo único (ou não existe)."""
        if self._PART.search(self.path) or not self._provider.exists(self.manifest, self._client):
            return []
        listed = json.loads(self._provider.get_data_buffer(self.manifest, self._client).getvalue().decode("utf-8"))
        return [f"{self.folder}/{name}" for name in listed["partes"]]

    def new_folder(self) -> str:
        """A pasta de uma gravação nova."""
        return f"{self.folder}/{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}"

    def publish(self, folder: str) -> None:
        """Passa a valer o que está em ``folder``; depois apaga as partes e o arquivo que valiam antes."""
        before = self.paths()
        new = [p for p in self._provider.list_paths(folder, self._client) if self._PART.search(p)]
        if not new:
            raise StorageError(f"O Spark não gravou nenhuma parte em {folder}. A partição ficou como estava.")
        self._save(new)
        for old in dict.fromkeys([*before, *self._abandoned()]):
            self._provider.delete(old, self._client)
        if self._provider.exists(self.path, self._client):
            self._provider.delete(self.path, self._client)

    def drop(self, folder: str) -> None:
        """Limpa o que uma gravação que falhou deixou em ``folder``. Se não der, o que sobrou não vale para ninguém."""
        try:
            for path in self._provider.list_paths(folder, self._client):
                self._provider.delete(path, self._client)
        except StorageError as exc:
            verbose_log.debug("não limpou %s: %s", folder, type(exc).__name__)

    def discard(self) -> None:
        """O arquivo único acabou de ser gravado: as partes deixam de valer e são apagadas."""
        before = self.paths()
        if before:
            self._provider.delete(self.manifest, self._client)
        for old in dict.fromkeys([*before, *(self._abandoned() if before else ())]):
            self._provider.delete(old, self._client)

    def _abandoned(self) -> List[str]:
        """O que uma gravação interrompida deixou há mais de um dia; a mais nova pode ainda estar em curso."""
        limit = f"{datetime.now(timezone.utc) - self._ABANDONED_AFTER:%Y%m%dT%H%M%S%fZ}"
        valid = set(self.paths())
        found = []
        for path in self._provider.list_paths(self.folder, self._client):
            instant = path.removeprefix(f"{self.folder}/").split("/", 1)[0]
            if re.fullmatch(r"\d{8}T\d{12}Z", instant) and instant < limit and path not in valid:
                found.append(path)
        return found

    def delete(self, part: str) -> None:
        """Apaga uma parte (retenção) e a tira da lista."""
        kept = [p for p in self.paths() if p != part]
        if kept:
            self._save(kept)
        elif self._provider.exists(self.manifest, self._client):
            self._provider.delete(self.manifest, self._client)
        self._provider.delete(part, self._client)

    def _save(self, parts: Sequence[str]) -> None:
        names = [p.removeprefix(f"{self.folder}/") for p in parts]
        content = json.dumps({"partes": names}, ensure_ascii=False, indent=2).encode("utf-8")
        self._provider.save_data_buffer(BytesIO(content), self.manifest, self._client)


class ExcelHandler(FileExtensionHandler):
    """Excel (xlsx), com openpyxl."""

    tabular = True

    @property
    def extension(self) -> str:
        return "xlsx"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> pl.DataFrame:
        import pandas as pd  # o openpyxl já vem nele; planilha é pequena

        text_columns = {name: str for name, dtype in (dtypes or {}).items() if dtype is str}
        return to_polars(pd.read_excel(buffer, dtype=text_columns or None))

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        to_pandas(data).to_excel(buffer, index=False)
