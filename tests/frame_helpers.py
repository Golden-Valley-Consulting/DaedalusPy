"""Atalhos de DataFrame dos testes."""
import polars as pl


def put(df, **columns):
    """``df`` com as colunas trocadas: uma lista, um valor por linha; um valor só, em todas as linhas."""
    return df.with_columns(**{
        name: pl.Series(value) if isinstance(value, list) else pl.lit(value) for name, value in columns.items()
    })


def dump(df) -> str:
    """Todo o conteúdo do DataFrame como texto, sem corte (o ``str`` do Polars mostra só as pontas)."""
    return f"{df.columns}\n{df.rows()}"
