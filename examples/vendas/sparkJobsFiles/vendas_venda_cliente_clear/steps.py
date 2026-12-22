"""Steps do pipeline vendas_venda_cliente_clear: cada step faz uma coisa só, na ordem do FlowBuilder."""
import pandas as pd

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

    def execute(self, data: PipelineData) -> pd.DataFrame:
        pedidos = data.read(self.pedidos)
        venda = pedidos[[P.ID_PEDIDO, P.ITEM, P.CLIENTE_ID, P.PRODUTO, P.QUANTIDADE, P.DESCONTO, P.STATUS, P.DATA_PEDIDO]]
        return venda.assign(**{V.VALOR_BRUTO: pedidos[P.QUANTIDADE] * pedidos[P.PRECO_UNITARIO]})


class RemovePedidosCancelados(ProcessStep):
    """Tira os pedidos cancelados."""

    def execute(self, data: PipelineData) -> pd.DataFrame:
        venda = data.target
        cancelado = venda[V.STATUS] == "cancelado"
        self.add_metric("itens_cancelados", int(cancelado.sum()))  # vai para o resumo do run e para o log
        return venda[~cancelado]


class RemoveItensDuplicados(ProcessStep):
    """Deixa uma linha por item de pedido (o ERP reenvia itens; fica a última versão)."""

    def execute(self, data: PipelineData) -> pd.DataFrame:
        venda = data.target
        unicos = venda.drop_duplicates(subset=[V.ID_PEDIDO, V.ITEM], keep="last")
        self.add_metric("itens_duplicados", len(venda) - len(unicos))
        return unicos


class AdicionaCliente(ProcessStep):
    """Junta nome e UF do cliente (o nome já chega mascarado pela lib)."""

    def __init__(self, clientes: Source) -> None:
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data: PipelineData) -> pd.DataFrame:
        clientes = data.read(self.clientes)[[C.ID_CLIENTE, C.NOME, C.UF]].rename(
            columns={C.ID_CLIENTE: V.CLIENTE_ID, C.NOME: V.NOME_CLIENTE, C.UF: V.UF}
        )
        return data.target.merge(clientes, on=V.CLIENTE_ID, how="left")


class AdicionaRegiao(ProcessStep):
    """Junta a região da UF, vinda do serviço do ERP."""

    def __init__(self, regioes: Source) -> None:
        super().__init__(reads=[regioes])
        self.regioes = regioes

    def execute(self, data: PipelineData) -> pd.DataFrame:
        regioes = data.read(self.regioes)[["uf", "regiao"]].rename(columns={"uf": V.UF, "regiao": V.REGIAO})
        return data.target.merge(regioes, on=V.UF, how="left")


class CalculaValorLiquido(ProcessStep):
    """Valor líquido = bruto - desconto."""

    def execute(self, data: PipelineData) -> pd.DataFrame:
        venda = data.target
        return venda.assign(**{V.VALOR_LIQUIDO: venda[V.VALOR_BRUTO] - venda[V.DESCONTO]})


class PedidoSemCliente(ProcessStep):
    """Falha se algum pedido ficou sem cliente (cadastro atrasado no ERP)."""

    def execute(self, data: PipelineData) -> pd.DataFrame:
        venda = data.target
        sem_cliente = venda[venda[V.NOME_CLIENTE].isna()]
        if not sem_cliente.empty:
            raise DataCheckFailed(
                f"{sem_cliente[V.ID_PEDIDO].nunique()} pedido(s) sem cliente no cadastro",
                sample=sem_cliente[[V.ID_PEDIDO, V.CLIENTE_ID]],
            )
        return venda
