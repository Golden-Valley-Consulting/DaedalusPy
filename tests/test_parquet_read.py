"""
O pacote lê Parquet com ``pq.ParquetFile``, nunca com ``pq.read_table``.

No Linux, um processo curto que usou ``read_table`` às vezes não encerra bem, com o trabalho já pronto.
Em 1.500 processos: no Python 3.10, 12 caíram ("terminate called without an active exception", código 134);
no 3.13, 21 ficaram presos. Com ``ParquetFile``, nenhum em 3.000.
"""
import re
from io import BytesIO
from pathlib import Path

import polars as pl

from daedaluspy.lib_template.data.base.handlers import ParquetHandler

ROOT = Path(__file__).resolve().parent.parent


def test_package_and_e2e_never_call_read_table():
    files = [*(ROOT / "daedaluspy").rglob("*.py"), *(ROOT / "daedaluspy").rglob("*.tmpl"), *(ROOT / "scripts").iterdir()]
    bad = [str(f.relative_to(ROOT)) for f in files
           if f.is_file() and re.search(r"\bread_table\(", f.read_text(encoding="utf-8", errors="ignore"))]
    assert bad == []


def test_parquet_round_trip_keeps_types_and_nulls():
    frame = pl.DataFrame({"id": [2**60, None], "nome": ["a", None], "valor": [1.5, None]})
    buffer = BytesIO()
    ParquetHandler().write_data(frame, buffer)
    buffer.seek(0)
    back = ParquetHandler().read_data(buffer)
    assert back.schema == frame.schema and back.rows() == frame.rows()
    assert not buffer.closed  # quem abriu o buffer é quem fecha
