"""Config do pipeline vendas_venda_cliente_clear: as fontes, o alvo, os clientes que eles usam e o logger do run."""
from typing import Any, Optional

from corp_data.data.clear.venda_cliente import VendaCliente
from corp_data.data.raw.cliente import Cliente
from corp_data.data.raw.pedido_venda import PedidoVenda
from corp_data.governance.masks import MaskKey
from corp_data.service.api.meuerp.meuerp_models import MeuerpModel
from corp_data.service.api.meuerp.meuerp_service import MeuerpService
from corp_data.tools.lineage import Lineage
from corp_data.tools.logger import Logger

from .base import Engine, PipelineConfig, Source, Target, WriteMode


class VendaClienteConfig(PipelineConfig):
    """Monta VendaCliente (clear) a partir dos pedidos, dos clientes e das regiões do ERP."""

    def __init__(
        self,
        lake: Any,
        meuerp: MeuerpService,
        mask_key: Optional[MaskKey],
        logger: Logger,
        lineage: Optional[Lineage] = None,
    ) -> None:
        """
        Args:
            lake: cliente do storage onde as entidades moram (ContainerClient, SparkFileSystem ou LocalContainer).
            meuerp: o serviço do ERP, já montado por quem chama.
            mask_key: chave da máscara do dado pessoal: MaskConfig(env_source=EnvSource...).mask_key().
            logger: Logger da lib com os destinos do run (storage em todo run, e-mail só em erro).
            lineage: Lineage da lib com o catálogo que recebe a linhagem do run (OpenLineage); sem ele, nada é enviado.
        """
        super().__init__(
            name="vendas_venda_cliente_clear",
            tags=("vendas", "clear"),
            engine=Engine.POLARS,
            logger=logger,
            success_message="Success: Processamento de VendaCliente no vendas.",
            error_message="Error: Processamento de VendaCliente no vendas.",
            mask_key=mask_key,
            lineage=lineage,
        )
        self.pedidos = Source(PedidoVenda, client=lake)
        self.clientes = Source(Cliente, client=lake)
        self.regioes = Source.service(MeuerpService.listar_regioes, client=meuerp, model=MeuerpModel)
        self.target = Target(VendaCliente, client=lake, mode=WriteMode.OVERWRITE_PARTITION)
