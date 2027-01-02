"""
Motor Spark da lib gerada num Spark local de verdade (``local[2]``, Java 17+).

O exemplo vendas roda nos dois motores sobre o mesmo dado e o resultado tem de ser o
mesmo, com o mesmo token HMAC no dado pessoal. Com Spark a leitura vai pela URI do lake
(``file://`` de ``LocalConfig.from_spark``, a mesma linha de código que lê ``abfss://`` no
Synapse com ``AzureConfig.from_spark``) e a gravação pelo sistema de arquivos do Spark. Os
clientes, a chave e o logger chegam por parâmetro, como no notebook.
"""
from __future__ import annotations

import importlib.util
import os
import shutil
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy.generators.render import pipeline_base, stamped
from daedaluspy.lib_template import MANAGED_FILES, PIPELINE_BASE_FILES
from daedaluspy.project.discovery import purge_modules
from tests.frame_helpers import dump, put
from tests.test_cloud_storage import test_contract_is_the_same_on_every_provider as storage_contract

pytestmark = [
    pytest.mark.slow,
    pytest.mark.filterwarnings("ignore::FutureWarning"),  # pyspark 4.x avisa que ainda não testou pandas 3
    pytest.mark.skipif(importlib.util.find_spec("pyspark") is None, reason="pyspark não instalado (pip install pyspark)"),
    pytest.mark.skipif(not (shutil.which("java") or os.environ.get("JAVA_HOME")), reason="Spark local precisa de Java 17+ (JAVA_HOME)"),
]
# No Windows, o Hadoop do Spark só grava em disco com o winutils.exe, que o pyspark não traz. O CI roda estes testes no Linux.
spark_writes = pytest.mark.skipif(os.name == "nt" and not os.environ.get("HADOOP_HOME"),
                                  reason="no Windows, o Spark só grava com o Hadoop (winutils.exe) em HADOOP_HOME")

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "vendas"
REPO = Path(__file__).resolve().parent.parent
MASK_KEY = "chave-do-exemplo-com-mais-de-16"
DAY = datetime(2026, 12, 18)
NAMES = {1: "Ana Souza", 2: "Bruno Lima", 3: "Carla Dias"}


def _token(value: str) -> str:
    from daedaluspy.lib_template.governance.masks import hmac_token

    return hmac_token(value, MASK_KEY.encode())


@pytest.fixture(scope="module")
def lib(tmp_path_factory):
    """Cópia do exemplo com a base atual da lib e uma SparkSession local para o módulo inteiro."""
    root = tmp_path_factory.mktemp("spark") / "vendas"
    shutil.copytree(EXAMPLE, root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
    for relative in MANAGED_FILES:  # a cópia recebe a base desta versão: a da lib e a base/ de cada pipeline
        (root / "corp_data" / relative).write_text(stamped(relative), encoding="utf-8")
    for pipeline_dir in (root / "sparkJobsFiles").iterdir():
        if (pipeline_dir / "config.py").is_file():
            for relative in PIPELINE_BASE_FILES:
                (pipeline_dir / relative).parent.mkdir(exist_ok=True)
                (pipeline_dir / relative).write_text(pipeline_base("corp_data", relative), encoding="utf-8")
    saved = {name: os.environ.get(name) for name in ("PYTHONPATH", "PYSPARK_PYTHON", "PYSPARK_DRIVER_PYTHON")}
    # os executores (processos Python do Spark) importam a lib: é o "wheel instalado no cluster"
    os.environ["PYTHONPATH"] = os.pathsep.join(filter(None, [str(root), str(REPO), saved["PYTHONPATH"]]))
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    purge_modules("corp_data")
    sys.path.insert(0, str(root))
    sys.path.insert(0, str(root / "sparkJobsFiles"))
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]").appName("daedaluspy-testes")
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    try:
        from corp_data.config.config import LocalConfig
        from corp_data.data.clear.venda_cliente import VendaCliente
        from corp_data.data.raw.cliente import Cliente
        from corp_data.data.raw.pedido_venda import PedidoVenda
        from corp_data.governance.masks import MaskKey

        yield SimpleNamespace(root=root, spark=spark, LocalConfig=LocalConfig, PedidoVenda=PedidoVenda, Cliente=Cliente,
                              VendaCliente=VendaCliente, mask=MaskKey(MASK_KEY, origin="DATA_MASK_KEY do teste"))
    finally:
        spark.stop()
        for path in (str(root), str(root / "sparkJobsFiles")):
            sys.path.remove(path)
        purge_modules("corp_data")
        purge_modules("vendas_venda_cliente_clear")
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@pytest.fixture
def lake(tmp_path):
    """A pasta do lake local do teste (o LAKE_LOCAL_ROOT que o notebook de dev passaria)."""
    return tmp_path / "lake"


def local_client(lib, root):
    """O cliente do lake local: ``LocalConfig.from_env`` com o ambiente passado, como o notebook de dev."""
    return lib.LocalConfig.from_env({"LAKE_LOCAL_ROOT": str(root)}, "datalake")


def spark_client(lib, root):
    """O mesmo lake pelo sistema de arquivos do Spark (``file://``), como ``AzureConfig.from_spark`` no Synapse."""
    return lib.LocalConfig.from_spark(lib.spark, str(root), "datalake")


def console_logger():
    from corp_data.tools.logger import ConsoleDestination, Logger

    return Logger([ConsoleDestination()])


def _pedido(id_pedido, item, cliente_id, quantidade, preco, desconto, status, produto="caneta", dia=date(2026, 12, 18)):
    return {
        "id_pedido": id_pedido, "item": item, "cliente_id": cliente_id, "produto": produto, "quantidade": quantidade,
        "preco_unitario": Decimal(preco), "desconto": Decimal(desconto), "status": status, "data_pedido": dia,
    }


def seed(lib, root, day=DAY):
    import polars as pl

    client = local_client(lib, root)
    pedidos = pl.DataFrame([
        _pedido(1, 1, 1, 2, "10.00", "0.00", "aberto"),
        _pedido(1, 2, 1, 1, "5.50", "0.50", "aberto", produto="caderno"),
        _pedido(2, 1, 2, 3, "30.00", "10.00", "faturado"),
        _pedido(3, 1, 3, 4, "8.00", "0.00", "cancelado"),
        _pedido(4, 1, 1, 1, "100.00", "5.00", "faturado", produto="mochila"),
    ])
    lib.PedidoVenda(day).write_data_by_date(pedidos, client, lib.mask)
    clientes = put(lib.Cliente.fake(rows=3, seed=7), id_cliente=list(NAMES), nome=list(NAMES.values()),
                   email=["ana@example.com", "bruno@example.com", "carla@example.com"], uf=["SP", "BA", "RS"])
    lib.Cliente(day).write_data_by_date(clientes, client, lib.mask)
    return client


def spark_flow(lib, client):
    """O pipeline vendas escrito para o engine Spark: mesmos steps, DataFrame do Spark, clientes recebidos."""
    from corp_data.service.api.meuerp.meuerp_models import MeuerpModel
    from corp_data.service.api.meuerp.meuerp_service import MeuerpService
    from pyspark.sql import functions as F  # noqa: N812
    from vendas_venda_cliente_clear.base import (
        DataCheckFailed,
        Engine,
        FlowBuilder,
        PipelineConfig,
        ProcessStep,
        Source,
        Target,
        WriteMode,
    )

    P, C, V = lib.PedidoVenda.Columns, lib.Cliente.Columns, lib.VendaCliente.Columns

    class VendaClienteSparkConfig(PipelineConfig):
        def __init__(self, lake, meuerp, mask_key, logger, spark):
            super().__init__(name="vendas_venda_cliente_clear", engine=Engine.SPARK, logger=logger,
                             success_message="Success: VendaCliente no Spark.", error_message="Error: VendaCliente no Spark.",
                             mask_key=mask_key, spark_session=spark)
            self.pedidos = Source(lib.PedidoVenda, client=lake)
            self.clientes = Source(lib.Cliente, client=lake)
            self.regioes = Source.service(MeuerpService.listar_regioes, client=meuerp, model=MeuerpModel)
            self.target = Target(lib.VendaCliente, client=lake, mode=WriteMode.OVERWRITE_PARTITION)

    class CriaVendaPorItem(ProcessStep):
        def __init__(self, pedidos):
            super().__init__(reads=[pedidos])
            self.pedidos = pedidos

        def execute(self, data):
            pedidos = data.read(self.pedidos)
            return pedidos.select(
                P.ID_PEDIDO, P.ITEM, P.CLIENTE_ID, P.PRODUTO, P.QUANTIDADE, P.DESCONTO, P.STATUS, P.DATA_PEDIDO,
                (F.col(P.QUANTIDADE) * F.col(P.PRECO_UNITARIO)).cast("decimal(14,2)").alias(V.VALOR_BRUTO),
            )

    class RemovePedidosCancelados(ProcessStep):
        def execute(self, data):
            return data.target.where(F.col(V.STATUS) != "cancelado")

    class RemoveItensDuplicados(ProcessStep):
        def execute(self, data):
            return data.target.dropDuplicates([V.ID_PEDIDO, V.ITEM])

    class AdicionaCliente(ProcessStep):
        def __init__(self, clientes):
            super().__init__(reads=[clientes])
            self.clientes = clientes

        def execute(self, data):
            clientes = data.read(self.clientes).select(
                F.col(C.ID_CLIENTE).alias(V.CLIENTE_ID), F.col(C.NOME).alias(V.NOME_CLIENTE), F.col(C.UF).alias(V.UF)
            )
            return data.target.join(clientes, on=V.CLIENTE_ID, how="left")

    class AdicionaRegiao(ProcessStep):
        def __init__(self, regioes):
            super().__init__(reads=[regioes])
            self.regioes = regioes

        def execute(self, data):
            regioes = data.read(self.regioes).select(F.col("uf").alias(V.UF), F.col("regiao").alias(V.REGIAO))
            return data.target.join(regioes, on=V.UF, how="left")

    class CalculaValorLiquido(ProcessStep):
        def execute(self, data):
            return data.target.withColumn(V.VALOR_LIQUIDO, (F.col(V.VALOR_BRUTO) - F.col(V.DESCONTO)).cast("decimal(14,2)"))

    class PedidoSemCliente(ProcessStep):
        def execute(self, data):
            if data.target.where(F.col(V.NOME_CLIENTE).isNull()).limit(1).count():
                raise DataCheckFailed("pedido sem cliente no cadastro")
            return data.target

    config = VendaClienteSparkConfig(lake=client, meuerp=MeuerpService(), mask_key=lib.mask, logger=console_logger(),
                                     spark=lib.spark)
    return FlowBuilder(config, steps=[
        CriaVendaPorItem(config.pedidos), RemovePedidosCancelados(), RemoveItensDuplicados(),
        AdicionaCliente(config.clientes), AdicionaRegiao(config.regioes), CalculaValorLiquido(), PedidoSemCliente(),
    ])


def _saved(lib, client):
    from corp_data.tools.frames import frame_attrs, with_attrs

    frame = lib.VendaCliente(DAY).read_data_by_date(client, lib.mask)
    return with_attrs(frame.sort("id_pedido", "item"), frame_attrs(frame))


@spark_writes
def test_vendas_on_spark_gives_the_same_result_and_tokens_as_polars(lib, lake, tmp_path):
    from corp_data.data.base import LocalContainer
    from corp_data.governance.masks import MASKED_ATTR
    from corp_data.service.api.meuerp.meuerp_service import MeuerpService
    from corp_data.tools.frames import frame_attrs
    from vendas_venda_cliente_clear.main import main

    polars_client = seed(lib, lake)
    polars_result = main(DAY, lake=polars_client, meuerp=MeuerpService(), mask_key=lib.mask, logger=console_logger())
    assert polars_result.status == "success"
    expected = _saved(lib, polars_client)

    spark_lake = tmp_path / "lake_spark"
    seed_client = seed(lib, spark_lake)
    result = spark_flow(lib, spark_client(lib, spark_lake)).run(DAY)
    assert result.status == "success", result.format()
    collected = {r.step: r.rows_out for r in result.results if r.kind == "collect"}
    assert collected == {"pedidos": 5, "clientes": 3, "regioes": 27}

    got = _saved(lib, seed_client)
    assert isinstance(seed_client, LocalContainer)
    assert list(got.columns) == list(expected.columns)
    assert got.drop("nome_cliente").equals(expected.drop("nome_cliente"))
    assert list(got["nome_cliente"]) == list(expected["nome_cliente"]) == [_token(NAMES[c]) for c in got["cliente_id"]]
    assert frame_attrs(got)[MASKED_ATTR] == frame_attrs(expected)[MASKED_ATTR] == {"nome_cliente": "hmac"}
    assert not any(n in dump(got) for n in NAMES.values())
    written = sorted(p.relative_to(spark_lake).as_posix() for p in spark_lake.rglob("*") if p.is_file() and "clear" in p.parts)
    folder = "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente/"  # gravado pelos nós, em partes
    assert all(folder in p for p in written) and any(p.endswith(folder + "_partes.json") for p in written), written
    assert any("/part-" in p for p in written)


def test_spark_source_reads_by_uri_and_masks_on_the_executors(lib, lake):
    from corp_data.tools.frames import frame_attrs
    from vendas_venda_cliente_clear.base import MASK_METADATA_KEY, Source, SparkEngine, Window

    client = seed(lib, lake)
    seed(lib, lake, datetime(2026, 12, 17))
    engine = SparkEngine(lib.spark)
    clientes = engine.read_source(Source(lib.Cliente), date(2026, 12, 18), client, lib.mask)
    assert engine.is_frame(clientes)
    fields = {f.name: f for f in clientes.schema.fields}
    assert fields["nome"].metadata[MASK_METADATA_KEY] == "hmac"
    assert dict(clientes.select("id_cliente", "nome").collect()) == {i: _token(n) for i, n in NAMES.items()}
    assert fields["id_cliente"].dataType.simpleString() == "bigint"  # CSV lido como texto e convertido pelo contrato

    two_days = engine.read_source(Source(lib.PedidoVenda, window=Window.days(2)), date(2026, 12, 18), client, lib.mask)
    assert engine.count(two_days) == 10
    again = engine.to_polars(engine.mask(lib.Cliente, clientes, lib.mask))
    assert frame_attrs(again)
    assert set(again["nome"]) == {_token(n) for n in NAMES.values()}  # mascarar de novo não muda o token


def test_spark_missing_source_is_source_not_found(lib, lake):
    from vendas_venda_cliente_clear.base import SourceNotFound

    seed(lib, lake)
    flow = spark_flow(lib, spark_client(lib, lake))
    with pytest.raises(SourceNotFound, match="2026.12.17"):
        flow.set_date_reference("2026-12-17").collect()


def test_nested_column_reaches_the_step_as_it_is(lib):
    """Era: a lista e a estrutura que a lib lê entravam no Spark como texto, sem aviso."""
    import polars as pl
    from vendas_venda_cliente_clear.base import SparkEngine

    moment = datetime(2026, 12, 18, 23, 30)
    given = pl.DataFrame({
        "lista": [[1, 2], None], "horas": [[moment], []], "binario": [b"\xff\x01", None],
        "campos": [{"uf": "SP", "quando": moment, "itens": [{"n": 1}]}, {"uf": None, "quando": None, "itens": []}],
    })
    engine = SparkEngine(lib.spark)
    assert engine.to_polars(engine.from_polars(given)).equals(given)


def test_spark_without_mask_key_fails_closed(lib, lake):
    from corp_data.governance.masks import MaskKeyMissing
    from vendas_venda_cliente_clear.base import Source, SparkEngine

    client = seed(lib, lake)
    with pytest.raises(MaskKeyMissing):  # o config recebeu mask_key=None
        SparkEngine(lib.spark).read_source(Source(lib.Cliente), date(2026, 12, 18), client, None)


def test_spark_value_that_does_not_fit_the_contract_is_an_error(lib, lake):
    from corp_data.data.base import ContractError
    from vendas_venda_cliente_clear.base import Source, SparkEngine

    client = seed(lib, lake)
    path = lib.Cliente(DAY).path_by_date()
    csv = client.read_bytes(path).decode("utf-8").splitlines()
    header, first, *rest = csv
    broken = first.replace(first.split(",")[0], "nao-e-numero", 1)
    client.write_bytes(path, "\n".join([header, broken, *rest]).encode("utf-8"))
    with pytest.raises(ContractError, match="id_cliente"):
        SparkEngine(lib.spark).read_source(Source(lib.Cliente), date(2026, 12, 18), client, lib.mask)


def test_spark_file_layout_marks_the_file_of_each_row(lib, lake, tmp_path):
    import polars as pl

    from daedaluspy.lib_template.data.base import LocalContainer
    from daedaluspy.pipeline_template.base import FILE_COLUMN, Source, SparkEngine
    from tests.lib_fixtures import MASK, NotaFiscalCsv

    client = LocalContainer(tmp_path / "notas", "datalake")
    NotaFiscalCsv(DAY).write_data_by_file(pl.DataFrame({"chave": ["a", "b"], "valor": [1.5, 2.0]}), "nf1.csv", client, MASK)
    NotaFiscalCsv(DAY).write_data_by_file(pl.DataFrame({"chave": ["c"], "valor": [3.0]}), "nf2.csv", client, MASK)
    given = {}

    def names(entity, path):  # o FlowBuilder dá o nome pelo controle; aqui, um por arquivo
        return given.setdefault(path.rsplit("/", 1)[-1], f"nota_clear_2026121810150012345{len(given)}Z.parquet")

    frame = SparkEngine(lib.spark).read_source(Source(NotaFiscalCsv), date(2026, 12, 18), client, MASK, names=names)
    rows = sorted((r["chave"], r["valor"], r[FILE_COLUMN]) for r in frame.collect())
    assert rows == [("a", 1.5, given["nf1.csv"]), ("b", 2.0, given["nf1.csv"]), ("c", 3.0, given["nf2.csv"])]


@spark_writes
def test_spark_filesystem_honours_the_storage_contract(lib, tmp_path):
    from daedaluspy.lib_template.data.base import LocalStorageProvider, SparkFileSystem

    base = tmp_path / "datalake"
    client = SparkFileSystem(lib.spark, base.as_uri())
    storage_contract(SimpleNamespace(provider=LocalStorageProvider(tmp_path, "datalake"), client=client, url=base.as_uri() + "/"))
    assert not list(base.rglob("*.tmp"))


@spark_writes
def test_spark_filesystem_write_interrupted_leaves_no_temporary(lib, tmp_path):
    from daedaluspy.lib_template.data.base import LocalStorageProvider, SparkFileSystem

    base = tmp_path / "datalake"
    client = SparkFileSystem(lib.spark, base.as_uri())
    provider = LocalStorageProvider(tmp_path, "datalake")
    provider.save_data_buffer(b"versao-1", "clear/a.parquet", client)
    real = client._filesystem()

    class Interrupted:
        """O FileSystem do Hadoop, com Ctrl-C na hora de escrever ou de renomear."""

        def __init__(self, at):
            self.at = at

        def __getattr__(self, name):
            method = getattr(real, name)
            if name != self.at:
                return method

            def interrupted(*args):
                if name == "rename" and not str(args[0]).endswith(".tmp"):
                    return method(*args)  # tirar o anterior do caminho passa; a troca é interrompida
                raise KeyboardInterrupt
            return interrupted

    for step in ("create", "rename"):
        client._fs = Interrupted(step)
        with pytest.raises(KeyboardInterrupt):
            provider.save_data_buffer(b"versao-2", "clear/a.parquet", client)
        client._fs = real
        assert provider.get_data_buffer("clear/a.parquet", client).getvalue() == b"versao-1", step  # o anterior, inteiro
        assert sorted(p.name for p in base.rglob("*") if p.is_file() and not p.name.endswith(".crc")) == ["a.parquet"], step
    provider.save_data_buffer(b"versao-2", "clear/a.parquet", client)
    assert provider.get_data_buffer("clear/a.parquet", client).getvalue() == b"versao-2"
    assert provider.list_paths("clear", client) == ["clear/a.parquet"]


def test_sql_step_on_spark(lib):
    """O step em SQL no cluster: a fonte e o alvo em montagem viram views da sessão."""
    import polars as pl
    from vendas_venda_cliente_clear.base import PipelineData, Source, SparkEngine, SqlStep

    class Soma(SqlStep):
        """Uma linha por tipo."""

        sql = "SELECT tipo, SUM(valor) AS total FROM {vendas} v GROUP BY tipo -- fim;"

    class SoGrandes(SqlStep):
        """Só os maiores."""

        sql = "WITH g AS (SELECT * FROM {alvo} WHERE total > 2) SELECT * FROM g;"

    vendas = Source(lib.VendaCliente)
    data = PipelineData(engine=SparkEngine(lib.spark))
    data.add(vendas, pl.DataFrame({"tipo": ["a", "a", "b"], "valor": [1, 2, 1]}))
    Soma(vendas=vendas).run(data)
    SoGrandes().run(data)
    assert [tuple(row) for row in data.target.collect()] == [("a", 3)]


def test_sql_step_values_on_spark(lib):
    """O valor do Python chega ao Spark como o próprio texto, e o SQL recusado não chega."""
    import polars as pl
    from vendas_venda_cliente_clear.base import PipelineData, Source, SparkEngine, SqlStep

    class Filtra(SqlStep):
        """Só um tipo."""

        sql = "SELECT * FROM {vendas} v WHERE tipo = {tipo} AND valor > -{minimo}"

    class Arquivo(SqlStep):
        """Lê fora das fontes."""

        sql = "SELECT * FROM parquet.`/dados`"

    vendas = Source(lib.VendaCliente)
    attacks = ["d'água", "x' OR '1'='1", "'; DROP TABLE t; --", "''", '"', "{vendas}", "*/ x /*"]
    data = PipelineData(engine=SparkEngine(lib.spark))
    data.add(vendas, pl.DataFrame({"tipo": [*attacks, "dágua"], "valor": [1] * (len(attacks) + 1)}))
    for text in attacks:
        Filtra(vendas=vendas, tipo=text, minimo=-0).run(data)
        assert [row["tipo"] for row in data.target.collect()] == [text]
    with pytest.raises(Exception, match="não é fonte"):
        Arquivo(vendas=vendas).run(data)
