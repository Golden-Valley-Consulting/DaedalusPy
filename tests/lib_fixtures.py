"""Entidades e pipeline de exemplo declarados sobre ``daedaluspy.lib_template`` (a base da lib gerada)."""
from datetime import date, datetime

import polars as pl

from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    SaveByDate,
    SaveByDatetime,
    SaveByFile,
    SaveBySufix,
    check,
    rules,
)
from daedaluspy.lib_template.governance import LGPD, Category, Domain, Personal, Purpose, Retention, Role
from daedaluspy.lib_template.governance.masks import MaskKey
from daedaluspy.lib_template.tools.logger import LogDestination, Logger
from daedaluspy.pipeline_template.base import (
    DataCheckFailed,
    Engine,
    FlowBuilder,
    PipelineConfig,
    ProcessStep,
    Source,
    Target,
    Window,
    WriteMode,
)

FATURAMENTO = Purpose("Emitir nota fiscal e cobrar o cliente", legal_basis=LGPD.CONTRATO)
MASK_KEY = "chave-de-teste-com-mais-de-16"
MASK = MaskKey(MASK_KEY, origin="teste")


class RecordingDestination(LogDestination):
    """Destino de log dos testes: guarda cada registro que o run entrega."""

    def __init__(self):
        self.records = []

    def log(self, result):
        self.records.append(result)


class BrokenDestination(LogDestination):
    """Destino de log que não recebe (storage fora do ar)."""

    def log(self, result):
        raise ConnectionError("storage fora do ar")


def recording_logger():
    """Um Logger da lib com um destino que guarda os registros (``logger.destinations[0].records``)."""
    return Logger([RecordingDestination()])


class Domains:
    """Registro de domínios do fixture, como o governance/domains.py de uma lib gerada (GOV-01)."""

    VENDAS = Domain(
        "vendas",
        description="Pedidos, faturamento e clientes.",
        owner=Role("Gerência comercial", contact="dados-vendas@example.com"),
        steward=Role("Engenharia de dados de vendas", contact="eng-dados@example.com"),
    )


class Cliente(BaseEntity):
    """Cadastro de clientes extraído do ERP."""

    class Columns:
        ID_CLIENTE = Column("id_cliente", int, nullable=False, description="Código do cliente")
        CPF = Column("cpf", str, nullable=False, rules=[rules.cpf()], personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
        NOME = Column("nome", str, personal=Personal(Category.IDENTIFICATION, purposes=[FATURAMENTO]))
        EMAIL = Column("email", str, rules=[rules.email()], personal=Personal(Category.CONTACT, purposes=[FATURAMENTO]))
        UF = Column("uf", str, rules=[rules.regex(r"^[A-Z]{2}$")])
        DATA_ULTIMA_COMPRA = Column("data_ultima_compra", date)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "cliente"
        self.filename = "cliente"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS
        self.primary_key = (self.Columns.ID_CLIENTE,)
        self.subject_key = self.Columns.CPF
        self.retention = Retention(years=5, after=self.Columns.DATA_ULTIMA_COMPRA)


class PedidoVenda(BaseEntity):
    """Itens de pedidos de venda."""

    class Columns:
        ID_PEDIDO = Column("id_pedido", int, nullable=False)
        ITEM = Column("item", int, nullable=False)
        CLIENTE_ID = Column("cliente_id", int, nullable=False)
        VALOR = Column("valor", Decimal(14, 2), rules=[rules.ge(0)])
        DESCONTO = Column("desconto", Decimal(14, 2), default=0, rules=[rules.ge(0)])
        STATUS = Column("status", str, rules=[rules.accepted("aberto", "faturado", "cancelado")])
        DATA_PEDIDO = Column("data_pedido", date, nullable=False)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "vendas/pedido_venda"
        self.filename = "pedido_venda"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS
        self.primary_key = (self.Columns.ID_PEDIDO, self.Columns.ITEM)


class VendaCliente(BaseEntity):
    """Vendas por cliente, uma linha por item de pedido."""

    class Columns:
        ID_PEDIDO = Column("id_pedido", int, nullable=False)
        ITEM = Column("item", int, nullable=False)
        CLIENTE_ID = Column("cliente_id", int, nullable=False, references=Cliente.Columns.ID_CLIENTE)
        NOME_CLIENTE = Column("nome_cliente", str, personal=Personal(Category.IDENTIFICATION, purposes=[FATURAMENTO]))
        VALOR = Column("valor", Decimal(14, 2), rules=[rules.ge(0)])
        DESCONTO = Column("desconto", Decimal(14, 2), default=0, rules=[rules.ge(0)])
        VALOR_LIQUIDO = Column("valor_liquido", Decimal(14, 2))
        STATUS = Column("status", str, rules=[rules.accepted("aberto", "faturado")])
        DATA_PEDIDO = Column("data_pedido", date, nullable=False)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "vendas/venda_cliente"
        self.filename = "venda_cliente"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS
        self.primary_key = (self.Columns.ID_PEDIDO, self.Columns.ITEM)

    @check(severity="error")
    def liquido_nao_passa_bruto(self, df):
        """Valor líquido nunca maior que o valor bruto."""
        return df.filter(df[self.Columns.VALOR_LIQUIDO] > df[self.Columns.VALOR])


class PosicaoEstoque(BaseEntity):
    """Posição de estoque por hora."""

    class Columns:
        SKU = Column("sku", str, nullable=False)
        QUANTIDADE = Column("quantidade", int)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "estoque/posicao"
        self.filename = "posicao_estoque"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDatetime(date_reference)
        self.domain = Domains.VENDAS


class FechamentoMensal(BaseEntity):
    """Fechamento mensal."""

    class Columns:
        MES = Column("mes", str, nullable=False)
        TOTAL = Column("total", float)

    def __init__(self, path_sufix: str):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.MODEL
        self.path_prefix = "financeiro/fechamento"
        self.filename = "fechamento"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveBySufix(path_sufix)
        self.domain = Domains.VENDAS
        self.certified_by = Domains.VENDAS.steward


class NotaFiscalCsv(BaseEntity):
    """Notas recebidas, um arquivo por nota."""

    class Columns:
        CHAVE = Column("chave", str, nullable=False)
        VALOR = Column("valor", float)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "fiscal/nota_fiscal"
        self.filename = None
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByFile(date_reference)
        self.domain = Domains.VENDAS


class ClienteAntigo(BaseEntity):
    """Entidade no formato 1.x: sem save_by, com date_reference e path_sufix como atributos."""

    class Columns:
        ID = "id"
        NOME = "nome"

    def __init__(self):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "cliente_antigo"
        self.filename = "cliente_antigo"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider()
        self.date_reference = datetime(2026, 12, 18, 9, 5)
        self.path_sufix = None


V, C = VendaCliente.Columns, Cliente.Columns


class VendaClienteConfig(PipelineConfig):
    """Vendas faturadas por cliente."""

    def __init__(self, lake, mask_key, logger):
        super().__init__(
            name="vendas_venda_cliente_clear",
            tags=("vendas", "diario"),
            engine=Engine.POLARS,
            logger=logger,
            success_message="Success: Processamento de VendaCliente no vendas.",
            error_message="Error: Processamento de VendaCliente no vendas.",
            mask_key=mask_key,
        )
        self.pedidos = Source(PedidoVenda, client=lake, window=Window.day())
        self.clientes = Source(Cliente, client=lake, window=Window.latest(), columns=(C.ID_CLIENTE, C.NOME, C.UF))
        self.target = Target(VendaCliente, client=lake, mode=WriteMode.OVERWRITE_PARTITION)


class CriaVendaPorItem(ProcessStep):
    """Começa o alvo com os pedidos."""

    def __init__(self, pedidos):
        super().__init__(reads=[pedidos])
        self.pedidos = pedidos

    def execute(self, data):
        return data.read(self.pedidos)


class RemovePedidosCancelados(ProcessStep):
    """Tira os itens cancelados."""

    def execute(self, data):
        return data.target.filter(pl.col(V.STATUS) != "cancelado")


class AdicionaCliente(ProcessStep):
    """Traz o nome do cliente."""

    def __init__(self, clientes):
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data):
        clientes = data.read(self.clientes).rename({C.ID_CLIENTE: V.CLIENTE_ID, C.NOME: V.NOME_CLIENTE})
        return data.target.join(clientes, on=V.CLIENTE_ID, how="left", validate="m:1")


class CalculaValorLiquido(ProcessStep):
    """valor_liquido = valor - desconto."""

    def execute(self, data):
        return data.target.with_columns((pl.col(V.VALOR) - pl.col(V.DESCONTO)).alias(V.VALOR_LIQUIDO))


class PedidoSemCliente(ProcessStep):
    """Para o pipeline se algum item ficou sem cliente."""

    def execute(self, data):
        sem_cliente = data.target.filter(pl.col(V.NOME_CLIENTE).is_null())
        if len(sem_cliente):
            raise DataCheckFailed(f"{len(sem_cliente)} itens sem cliente", sample=sem_cliente.head(5))
        return data.target


class VendaClienteFlow(FlowBuilder):
    """Monta VendaCliente."""

    def __init__(self, config, run_results_dir=None):
        super().__init__(config=config, steps=[
            CriaVendaPorItem(pedidos=config.pedidos),
            RemovePedidosCancelados(),
            AdicionaCliente(clientes=config.clientes),
            CalculaValorLiquido(),
            PedidoSemCliente(),
        ], run_results_dir=run_results_dir)


def venda_config(lake, logger=None):
    """VendaClienteConfig como o main monta: o lake, a chave dos testes e um logger que guarda os registros."""
    return VendaClienteConfig(lake, MASK, logger or recording_logger())


def venda_flow(lake, run_results_dir=None, logger=None):
    """VendaClienteFlow montado sobre ``venda_config``."""
    return VendaClienteFlow(venda_config(lake, logger), run_results_dir=run_results_dir)
