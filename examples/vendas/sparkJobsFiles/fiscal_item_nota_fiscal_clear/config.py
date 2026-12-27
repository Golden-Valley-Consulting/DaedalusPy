"""Config do pipeline fiscal_item_nota_fiscal_clear: as fontes, o alvo, os clientes que eles usam e o logger do run."""
from typing import Any, Optional

from corp_data.data.clear.item_nota_fiscal import ItemNotaFiscal
from corp_data.data.raw.nota_fiscal_xml import NotaFiscalXml
from corp_data.governance.masks import MaskKey
from corp_data.tools.lineage import Lineage
from corp_data.tools.logger import Logger

from .base import Engine, PipelineConfig, Source, Target, WriteMode


class ItemNotaFiscalConfig(PipelineConfig):
    """Monta ItemNotaFiscal (clear) a partir dos XMLs de NF-e, um arquivo por vez."""

    def __init__(
        self,
        lake: Any,
        mask_key: Optional[MaskKey],
        logger: Logger,
        lineage: Optional[Lineage] = None,
    ) -> None:
        """
        Args:
            lake: cliente do storage onde as entidades moram (ContainerClient, SparkFileSystem ou LocalContainer).
            mask_key: chave da máscara do dado pessoal: MaskConfig(env_source=EnvSource...).mask_key().
            logger: Logger da lib com os destinos do run (storage em todo run, e-mail só em erro).
            lineage: Lineage da lib com o catálogo que recebe a linhagem do run (OpenLineage); sem ele, nada é enviado.
        """
        super().__init__(
            name="fiscal_item_nota_fiscal_clear",
            tags=("fiscal", "clear"),
            engine=Engine.POLARS,
            logger=logger,
            success_message="Success: Processamento de ItemNotaFiscal no fiscal.",
            error_message="Error: Processamento de ItemNotaFiscal no fiscal.",
            mask_key=mask_key,
            lineage=lineage,
        )
        # fora do raw, cada XML vira item_nota_fiscal_<timestamp UTC>.parquet: o nome com que o XML chegou
        # (a SEFAZ e os sistemas de recepção nomeiam como querem, às vezes com o CPF) fica só no raw
        self.notas = Source.each_file(NotaFiscalXml, client=lake)
        self.target = Target(ItemNotaFiscal, client=lake, mode=WriteMode.OVERWRITE_PARTITION)
