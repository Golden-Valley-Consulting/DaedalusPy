"""Steps do pipeline vendas_venda_cliente_clear: cada step faz uma coisa só, na ordem do FlowBuilder."""
import polars as pl

from corp_data.data.clear.venda_cliente import VendaCliente
from corp_data.data.raw.cliente import Cliente
from corp_data.data.raw.pedido_venda import PedidoVenda

from .base import DataCheckFailed, PipelineData, ProcessStep, Source

P = PedidoVenda.Columns
C = Cliente.Columns
V = VendaCliente.Columns


class CriaVendaPorItem(ProcessStep):
    """Começa o alvo VendaCliente: uma linha por item de pedido, com o valor bruto."""

    def __init__(self, pedidos: Source) -> None:
        super().__init__(reads=[pedidos])
        self.pedidos = pedidos

    def execute(self, data: PipelineData) -> pl.DataFrame:
        pedidos = data.read(self.pedidos)
        return pedidos.select(
            P.ID_PEDIDO, P.ITEM, P.CLIENTE_ID, P.PRODUTO, P.QUANTIDADE, P.DESCONTO, P.STATUS, P.DATA_PEDIDO,
            (pl.col(P.QUANTIDADE) * pl.col(P.PRECO_UNITARIO)).alias(V.VALOR_BRUTO),
        )


class RemovePedidosCancelados(ProcessStep):
    """Tira os pedidos cancelados."""

    def execute(self, data: PipelineData) -> pl.DataFrame:
        venda = data.target
        cancelado = venda[V.STATUS] == "cancelado"
        self.add_metric("itens_cancelados", int(cancelado.sum()))  # vai para o resumo do run e para o log
        return venda.filter(~cancelado)


class RemoveItensDuplicados(ProcessStep):
    """Deixa uma linha por item de pedido (o ERP reenvia itens; fica a última versão)."""

    def execute(self, data: PipelineData) -> pl.DataFrame:
        venda = data.target
        unicos = venda.unique(subset=[V.ID_PEDIDO, V.ITEM], keep="last", maintain_order=True)
        self.add_metric("itens_duplicados", len(venda) - len(unicos))
        return unicos


class AdicionaCliente(ProcessStep):
    """Junta nome e UF do cliente (o nome já chega mascarado pela lib)."""

    def __init__(self, clientes: Source) -> None:
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data: PipelineData) -> pl.DataFrame:
        clientes = data.read(self.clientes).select(
            pl.col(C.ID_CLIENTE).alias(V.CLIENTE_ID), pl.col(C.NOME).alias(V.NOME_CLIENTE), pl.col(C.UF).alias(V.UF)
        )
        return data.target.join(clientes, on=V.CLIENTE_ID, how="left")


class AdicionaRegiao(ProcessStep):
    """Junta a região da UF, vinda do serviço do ERP."""

    def __init__(self, regioes: Source) -> None:
        super().__init__(reads=[regioes])
        self.regioes = regioes

    def execute(self, data: PipelineData) -> pl.DataFrame:
        regioes = data.read(self.regioes).select(pl.col("uf").alias(V.UF), pl.col("regiao").alias(V.REGIAO))
        return data.target.join(regioes, on=V.UF, how="left")


class CalculaValorLiquido(ProcessStep):
    """Valor líquido = bruto - desconto."""

    def execute(self, data: PipelineData) -> pl.DataFrame:
        liquido = pl.col(V.VALOR_BRUTO) - pl.col(V.DESCONTO)
        return data.target.with_columns(liquido.alias(V.VALOR_LIQUIDO))


class PedidoSemCliente(ProcessStep):
    """Falha se algum pedido ficou sem cliente (cadastro atrasado no ERP)."""

    def execute(self, data: PipelineData) -> pl.DataFrame:
        venda = data.target
        sem_cliente = venda.filter(pl.col(V.NOME_CLIENTE).is_null())
        if not sem_cliente.is_empty():
            raise DataCheckFailed(
                f"{sem_cliente[V.ID_PEDIDO].n_unique()} pedido(s) sem cliente no cadastro",
                sample=sem_cliente.select(V.ID_PEDIDO, V.CLIENTE_ID),
            )
        return venda
