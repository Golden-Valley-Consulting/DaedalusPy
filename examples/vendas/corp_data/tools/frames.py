# daedaluspy-template: tools/frames.py v2.4.0 sha256:e5418bb2202f6e3e
"""
DataFrames da lib: por dentro tudo é Polars. Aqui ficam a conversão de e para o pandas e o marcador ``attrs``.

O Polars não tem o ``df.attrs`` do pandas; ``frame_attrs`` e ``with_attrs`` guardam o mesmo dicionário no objeto.
Qualquer operação devolve um DataFrame novo, sem ele: o marcador é só descrição, nunca prova (``governance/masks.py``).
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any, Callable, Dict, Iterator, List, Sequence, Set

import polars as pl

_ATTRS = "daedalus_attrs"


def is_null(value: Any) -> bool:
    """``None``, NaN, NaT ou ``pandas.NA``."""
    try:
        return value is None or bool(value != value)
    except TypeError:  # pandas.NA não tem valor de verdade
        return type(value).__name__ == "NAType"
    except ValueError:  # array: tem valor, não é nulo
        return False


def is_pandas(df: Any) -> bool:
    """É um ``pandas.DataFrame``? (sem importar o pandas, que é opcional para quem usa Polars)"""
    return type(df).__name__ == "DataFrame" and type(df).__module__.split(".")[0] == "pandas"


def is_frame(df: Any) -> bool:
    """Um DataFrame do Polars ou do pandas."""
    return isinstance(df, pl.DataFrame) or is_pandas(df)


def frame_attrs(df: Any) -> Dict[str, Any]:
    """O marcador do DataFrame (colunas mascaradas, chave usada, regras já conferidas)."""
    found = getattr(df, _ATTRS, None) if isinstance(df, pl.DataFrame) else getattr(df, "attrs", None)
    return dict(found or {})


def with_attrs(df: Any, attrs: Dict[str, Any]) -> Any:
    """O mesmo dado com o marcador ``attrs``. No Polars é outro objeto, que divide as colunas com ``df``."""
    if isinstance(df, pl.DataFrame):
        out = df.clone()
        setattr(out, _ATTRS, dict(attrs))
        return out
    df.attrs = dict(attrs)
    return df


def text(values: pl.Series) -> pl.Series:
    """A coluna como texto, com o mesmo ``str(valor)`` do Python."""
    if values.dtype == pl.String:
        return values
    if values.dtype.is_integer() or values.dtype in (pl.Date, pl.Null, pl.Categorical, pl.Enum):
        return values.cast(pl.String)
    return pl.Series(values.name, [None if is_null(v) else str(v) for v in values.to_list()], dtype=pl.String)


def each_value(values: pl.Series, func: Callable[[Any], Any], dtype: Any) -> pl.Series:
    """``func`` em cada valor não nulo, uma vez por valor distinto; nulo continua nulo."""
    if values.dtype == pl.Object or values.dtype.is_nested():
        return pl.Series(values.name, [None if is_null(v) else func(v) for v in values.to_list()], dtype=dtype)
    known = values.drop_nulls().unique()
    if known.is_empty():
        return pl.Series(values.name, [None] * len(values), dtype=dtype)
    found = pl.Series(values.name, [func(value) for value in known.to_list()], dtype=dtype)
    if values.dtype.is_decimal():  # o Polars 1.30 não cruza decimal com decimal
        values, known = values.cast(pl.String), known.cast(pl.String)
    return values.replace_strict(known, found, default=None, return_dtype=dtype)


def series_of(name: str, values: Sequence[Any]) -> pl.Series:
    """Uma coluna a partir de valores Python; tipo misturado fica ``Object`` (o contrato acusa cada valor)."""
    items = [None if is_null(value) else value for value in values]
    kinds = {type(value) for value in items if value is not None}
    if kinds <= {int, float} or len(kinds) <= 1:
        try:
            return pl.Series(name, items)
        except (pl.exceptions.PolarsError, TypeError, ValueError, OverflowError):
            pass
    return pl.Series(name, items, dtype=pl.Object)


def rows_frame(rows: Sequence[Sequence[Any]], columns: Sequence[str]) -> pl.DataFrame:
    """As linhas de um cursor (banco, Spark) como DataFrame."""
    values: List[Sequence[Any]] = list(zip(*rows, strict=True)) if rows else [()] * len(columns)
    return pl.DataFrame([series_of(name, items) for name, items in zip(columns, values, strict=True)])


def _pandas_column(name: str, series: Any) -> pl.Series:
    if str(series.dtype) in ("object", "str", "category") or str(series.dtype).startswith("string"):
        return series_of(name, [v.to_pydatetime() if hasattr(v, "to_pydatetime") else v for v in series.astype(object)])
    try:
        return pl.Series(name, pl.from_pandas(series, nan_to_null=True))
    except (pl.exceptions.PolarsError, TypeError, ValueError):
        return series_of(name, series.tolist())


def to_polars(df: Any) -> pl.DataFrame:
    """O DataFrame em Polars. O do pandas é convertido coluna a coluna (o índice não vem)."""
    if isinstance(df, pl.DataFrame):
        return df
    if not is_pandas(df):
        raise TypeError(f"esperado um DataFrame do Polars ou do pandas; recebeu {type(df).__name__}.")
    names = [str(c) for c in df.columns]
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated:
        raise ValueError(f"DataFrame com nome de coluna repetido: {', '.join(repeated)}.")
    out = pl.DataFrame([_pandas_column(name, df.iloc[:, n]) for n, name in enumerate(names)])
    marked: pl.DataFrame = with_attrs(out, frame_attrs(df))
    return marked


def to_pandas(df: Any) -> Any:
    """O DataFrame em pandas: ``Int64``, ``boolean``, ``float64``, ``datetime64`` e ``object`` (texto, data, decimal)."""
    import pandas as pd

    if is_pandas(df):
        return df
    columns = {}
    for values in df.get_columns():
        kind = values.dtype
        if kind.is_integer() or kind == pl.Boolean:
            columns[values.name] = pd.Series(values.to_list(), dtype="Int64" if kind.is_integer() else "boolean")
        elif kind.is_float() or kind == pl.Datetime:
            columns[values.name] = pd.Series(values.to_numpy()) if kind.is_float() else values.to_pandas()
        else:
            columns[values.name] = pd.Series(values.to_list(), dtype=object)
    out = pd.DataFrame(columns, index=pd.RangeIndex(len(df)))
    out.attrs = frame_attrs(df)
    return out


def _would_change(name: str, frames: Sequence[pl.DataFrame]) -> bool:
    """Juntar a coluna no tipo comum mudaria algum valor dela?"""
    parts = [frame[name] for frame in frames if name in frame.columns and frame.schema[name] != pl.Null]
    try:
        kind = pl.concat([part.clear().to_frame() for part in parts], how="vertical_relaxed").schema[name]
        return not all(part.cast(kind).cast(part.dtype).eq_missing(part).all() for part in parts)
    except pl.exceptions.PolarsError:
        return True


def concat_frames(frames: Sequence[pl.DataFrame]) -> pl.DataFrame:
    """
    Um DataFrame embaixo do outro, pelo nome da coluna; coluna com tipos diferentes vira texto.

    Número com número continua número só quando nenhum valor muda: um inteiro de 17 dígitos com um real também vai como texto.
    """
    if len(frames) == 1:
        return frames[0]
    kinds: Dict[str, Set[Any]] = {}
    for frame in frames:
        for name, kind in frame.schema.items():
            if kind != pl.Null:
                kinds.setdefault(name, set()).add(kind)
    mixed = {name for name, found in kinds.items()
             if pl.Object in found or (len({k.base_type() for k in found}) > 1 and not all(k.is_numeric() for k in found))
             or (len(found) > 1 and all(k.is_numeric() for k in found) and _would_change(name, frames))}
    aligned = [frame.with_columns([text(frame[name]) for name in frame.columns if name in mixed]) for frame in frames]
    joined: pl.DataFrame = with_attrs(pl.concat(aligned, how="diagonal_relaxed"), frame_attrs(frames[0]))
    return joined


def bound(values: pl.Series, limit: Any) -> Any:
    """O limite de uma regra no tipo da coluna: ``date`` contra data e hora vale a meia-noite."""
    if values.dtype == pl.Datetime and isinstance(limit, date) and not isinstance(limit, datetime):
        return datetime(limit.year, limit.month, limit.day)
    if values.dtype.is_decimal() and isinstance(limit, float):
        return Decimal(str(limit))
    return limit


def null_mask(values: pl.Series) -> pl.Series:
    """``True`` nas linhas nulas (NaN também é nulo)."""
    return values.is_null() | values.is_nan().fill_null(True) if values.dtype.is_float() else values.is_null()


def arrow_batches(frame: pl.DataFrame, schema: Any) -> Iterator[Any]:
    """O DataFrame nos lotes Arrow que o ``mapInArrow`` do Spark espera: texto é ``string``; o resto, o tipo de ``schema``."""
    import pyarrow as pa

    types = [pa.string() if frame[f.name].dtype == pl.String else f.type for f in schema]
    wanted = pa.schema([pa.field(f.name, kind) for f, kind in zip(schema, types, strict=True)])
    yield from frame.select(schema.names).to_arrow().cast(wanted).to_batches()
