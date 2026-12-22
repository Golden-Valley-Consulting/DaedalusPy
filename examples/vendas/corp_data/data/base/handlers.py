# daedaluspy-template: data/base/handlers.py v2.1.0 sha256:ca7c46b9d997cd90
"""
Handlers de arquivo: bytes <-> DataFrame (CSV, JSON, Parquet, Excel, ZIP, XML, PDF). A ``HandlerFactory`` fica
em ``entity.py``.
"""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from io import BytesIO
from typing import Any, ClassVar, Dict, Optional, Tuple

import pandas as pd

from ...governance.masks import (
    attrs_from_parquet,
    parquet_metadata,
)
from ...tools.logger.redact import verbose_log, verbose_text
from .columns import (
    _is_null,
)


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


class CSVHandler(FileExtensionHandler):
    """CSV. Colunas ``str`` do contrato são lidas como texto (CPF mantém o zero à esquerda)."""

    tabular = True

    @property
    def extension(self) -> str:
        return "csv"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
        text_columns = {name: str for name, dtype in (dtypes or {}).items() if dtype is str}
        return pd.read_csv(buffer, dtype=text_columns or None)

    def write_data(self, data: pd.DataFrame, buffer: BytesIO, schema: Any = None) -> None:
        buffer.write(data.to_csv(index=False).encode("utf-8"))


class JSONHandler(FileExtensionHandler):
    """JSON como veio (dicionário ou lista). DataFrame vira lista de registros."""

    @property
    def extension(self) -> str:
        return "json"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> Any:
        return json.loads(buffer.getvalue().decode("utf-8"))

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        if isinstance(data, pd.DataFrame):
            buffer.write(data.to_json(orient="records", force_ascii=False, date_format="iso").encode("utf-8"))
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

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
        import pyarrow.parquet as pq

        table = pq.read_table(buffer)
        df = table.to_pandas()
        df.attrs = attrs_from_parquet(table.schema.metadata)
        return df

    def write_data(self, data: pd.DataFrame, buffer: BytesIO, schema: Any = None) -> None:
        import pyarrow.parquet as pq

        table = _to_arrow(data, schema)
        metadata = dict(table.schema.metadata or {})
        metadata.update(parquet_metadata(data))
        pq.write_table(table.replace_schema_metadata(metadata), buffer)


def _to_arrow(data: pd.DataFrame, schema: Any) -> Any:
    """O DataFrame em Arrow com os tipos do contrato (``schema``: coluna → tipo)."""
    import pyarrow as pa

    frame = data.copy()
    frame.columns = [str(c) for c in frame.columns]
    try:
        table = pa.Table.from_pandas(frame, preserve_index=False)
    except (pa.ArrowException, TypeError, ValueError) as exc:  # "Could not convert '<valor>'..."
        raise _arrow_failure(frame, None, exc) from None
    for name, arrow_type in (schema or {}).items():
        if name in table.column_names:
            index = table.column_names.index(name)
            try:
                converted = table.column(name).cast(arrow_type)
            except (pa.ArrowException, TypeError, ValueError) as exc:  # "Failed to parse string: '<valor>'"
                raise _arrow_failure(frame, (name, str(arrow_type)), exc) from None
            table = table.set_column(index, pa.field(name, arrow_type), converted)
    return table


def _arrow_failure(frame: pd.DataFrame, cast: Optional[Tuple[str, str]], exc: BaseException) -> ValueError:
    """Erro do pyarrow ao montar o Parquet, sem o valor (AUD-44)."""
    if cast is not None:
        columns, expected = [cast[0]], cast[1]
    else:
        columns, expected = [], "um tipo só"
        for name in frame.columns:
            kinds = {type(value).__name__ for value in frame[name] if not _is_null(value)}
            if len(kinds) > 1:
                columns.append(str(name))
    verbose_log.debug("%s ao gravar Parquet: %s", type(exc).__name__, verbose_text(str(exc)))
    found = "; ".join(
        f"'{name}' tem {', '.join(sorted({type(v).__name__ for v in frame[name] if not _is_null(v)})) or '?'}"
        for name in columns if name in frame.columns
    )
    where = f" ({found})" if found else ""
    return ValueError(
        f"Parquet: {type(exc).__name__} ao converter para {expected}{where}; o valor não é mostrado "
        "(rode com --verbose para ver o texto no terminal). Declare a coluna no contrato com o tipo certo ou "
        "converta no step."
    )


class ExcelHandler(FileExtensionHandler):
    """Excel (xlsx), com openpyxl."""

    tabular = True

    @property
    def extension(self) -> str:
        return "xlsx"

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
        text_columns = {name: str for name, dtype in (dtypes or {}).items() if dtype is str}
        return pd.read_excel(buffer, dtype=text_columns or None)

    def write_data(self, data: pd.DataFrame, buffer: BytesIO, schema: Any = None) -> None:
        data.to_excel(buffer, index=False)
