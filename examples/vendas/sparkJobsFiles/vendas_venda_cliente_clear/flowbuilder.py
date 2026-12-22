"""Orquestração do pipeline vendas_venda_cliente_clear."""
from pathlib import Path
from typing import Optional, Union

from .base import FlowBuilder
from .config import VendaClienteConfig
from .steps import (
    AdicionaCliente,
    AdicionaRegiao,
    CalculaValorLiquido,
    CriaVendaPorItem,
    PedidoSemCliente,
    RemoveItensDuplicados,
    RemovePedidosCancelados,
)


class VendaClienteFlow(FlowBuilder):
    """Monta VendaCliente a partir das fontes de VendaClienteConfig."""

    def __init__(self, config: VendaClienteConfig, run_results_dir: Optional[Union[str, Path]] = None) -> None:
        # O run() faz collect(), roda cada step nesta ordem e termina com save().
        super().__init__(
            config=config,
            steps=[
                CriaVendaPorItem(pedidos=config.pedidos),
                RemovePedidosCancelados(),
                RemoveItensDuplicados(),
                AdicionaCliente(clientes=config.clientes),
                AdicionaRegiao(regioes=config.regioes),
                CalculaValorLiquido(),
                PedidoSemCliente(),
            ],
            run_results_dir=run_results_dir,
        )
