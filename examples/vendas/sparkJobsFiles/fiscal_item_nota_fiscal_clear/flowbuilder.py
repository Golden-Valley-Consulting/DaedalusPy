"""Orquestração do pipeline fiscal_item_nota_fiscal_clear."""
from pathlib import Path
from typing import Optional, Union

from .base import FlowBuilder
from .config import ItemNotaFiscalConfig
from .steps import (
    ConfereTotalDoItem,
    CriaItensDaNota,
)


class ItemNotaFiscalFlow(FlowBuilder):
    """Monta ItemNotaFiscal a partir das fontes de ItemNotaFiscalConfig."""

    def __init__(self, config: ItemNotaFiscalConfig, run_results_dir: Optional[Union[str, Path]] = None) -> None:
        # O run() faz collect(), roda cada step nesta ordem e termina com save().
        # Arquivo a arquivo pela fonte "notas": um parquet por arquivo e o controle em
        # _control/<pipeline>/arquivos.parquet. As duas decisões são obrigatórias.
        super().__init__(
            config=config,
            steps=[
                CriaItensDaNota(notas=config.notas),
                ConfereTotalDoItem(),
            ],
            stop_on_file_error=False,  # True: para no primeiro arquivo que falhar
            reprocess_changed_files=True,  # True: arquivo já processado que chegou com outro etag roda de novo
            run_results_dir=run_results_dir,
        )
