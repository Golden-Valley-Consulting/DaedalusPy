"""
AUD-01 no motor Spark: o marcador "já mascarado" (metadata do Parquet e metadata da
coluna Spark) não abre dado. A leitura pela URI mascara nos executores conferindo o
valor; a gravação de um DataFrame Spark com metadata forjada passa pelo mesmo
``apply_masks`` do Polars e grava o token.
"""
from __future__ import annotations

import io
import json
import os
from datetime import date
from decimal import Decimal

import polars as pl
import pytest

from tests.frame_helpers import dump, put
from tests.lib_fixtures import MASK
from tests.test_cloud_spark import (  # noqa: F401  (fixtures do Spark local, reaproveitadas)
    DAY,
    MASK_KEY,
    NAMES,
    _token,
    lake,
    lib,
    local_client,
    pytestmark,
    seed,
    spark_writes,
)

pytestmark = pytestmark  # mesmas condições do Spark local (pyspark e Java)


def _forged_clear(lib, client, names):  # noqa: F811
    """Grava, sem a lib, a partição clear de VendaCliente com nome aberto e o marcador forjado."""
    import pyarrow.parquet as pq
    from corp_data.governance.masks import PARQUET_KEY_ID_METADATA_KEY, PARQUET_METADATA_KEY

    entity = lib.VendaCliente(DAY)
    frame = put(entity.fake(rows=len(names), seed=3), nome_cliente=names, desconto=Decimal("0.00"))
    table = put(frame, valor_liquido=frame["valor_bruto"].to_list()).to_arrow()
    metadata = dict(table.schema.metadata or {})
    metadata[PARQUET_METADATA_KEY] = json.dumps({"nome_cliente": "hmac"}).encode()
    metadata[PARQUET_KEY_ID_METADATA_KEY] = lib.mask.key_id().encode()
    buffer = io.BytesIO()
    pq.write_table(table.replace_schema_metadata(metadata), buffer)
    client.write_bytes(entity.path_by_date(), buffer.getvalue())
    return entity


def test_spark_read_of_forged_parquet_masks_on_the_executors(lib, lake):  # noqa: F811
    from vendas_venda_cliente_clear.base import Source, SparkEngine

    client = local_client(lib, lake)
    names = list(NAMES.values())
    _forged_clear(lib, client, names)
    frame = SparkEngine(lib.spark).read_source(Source(lib.VendaCliente), date(2026, 12, 18), client, lib.mask)
    got = [row["nome_cliente"] for row in frame.select("nome_cliente").collect()]
    assert not set(got) & set(names)
    assert sorted(got) == sorted(_token(n) for n in names)


def test_spark_write_with_forged_column_metadata_is_masked(lib, lake):  # noqa: F811
    import pyarrow.parquet as pq
    from pyspark.sql import functions as F  # noqa: N812
    from vendas_venda_cliente_clear.base import MASK_METADATA_KEY, SparkEngine

    client = seed(lib, lake)
    engine = SparkEngine(lib.spark)
    entity = lib.VendaCliente(DAY)
    frame = put(entity.fake(rows=3, seed=5), desconto=Decimal("0.00"))
    spark_df = engine.from_polars(put(frame, valor_liquido=frame["valor_bruto"].to_list()), entity)
    opened = spark_df.withColumn(
        "nome_cliente", F.lit(NAMES[1]).alias("nome_cliente", metadata={MASK_METADATA_KEY: "hmac"}),
    )
    assert opened.schema["nome_cliente"].metadata[MASK_METADATA_KEY] == "hmac"  # o marcador mente
    entity.write_data_by_date(engine.to_polars(opened), client, lib.mask)
    stored = pq.read_table(io.BytesIO(client.read_bytes(entity.path_by_date()))).column("nome_cliente").to_pylist()
    assert NAMES[1] not in stored and set(stored) == {_token(NAMES[1])}


def test_spark_read_hides_undeclared_column_and_keeps_arquivo(lib, lake):  # noqa: F811
    """AUD-20 no Spark: coluna fora do contrato sai ***; o _arquivo que a lib acrescenta fica."""
    import polars as pl
    import pyarrow.parquet as pq
    from corp_data.data.clear.item_nota_fiscal import ItemNotaFiscal
    from corp_data.tools.frames import frame_attrs
    from vendas_venda_cliente_clear.base import MASK_METADATA_KEY, Source, SparkEngine

    from tests.governance_helpers import cpf

    canary_cpf, canary_name = cpf("161803398", formatted=True), "Canarina Spark-Extra"
    client = seed(lib, lake)
    raw = lib.Cliente(DAY)
    frame = pl.read_csv(io.BytesIO(client.read_bytes(raw.path_by_date())), infer_schema=False)
    frame = put(frame, observacao=[canary_cpf, canary_name, None])
    client.write_bytes(raw.path_by_date(), frame.write_csv().encode("utf-8"))
    engine = SparkEngine(lib.spark)
    read = engine.read_source(Source(lib.Cliente), date(2026, 12, 18), client, lib.mask)
    values = [row["observacao"] for row in read.select("observacao").collect()]
    assert sorted(values, key=str) == sorted(["***", "***", None], key=str)
    assert read.schema["observacao"].metadata[MASK_METADATA_KEY] == "redact"
    assert frame_attrs(engine.to_polars(read))["daedalus_masked"]["observacao"] == "redact"

    item = ItemNotaFiscal(DAY).fake(rows=1, seed=2)
    table = put(item, documento=canary_cpf).to_arrow()
    buffer = io.BytesIO()
    pq.write_table(table, buffer)  # gravado fora da lib, com uma coluna a mais
    from datetime import datetime, timezone

    output = ItemNotaFiscal(DAY).output_name(datetime(2026, 12, 18, 10, 15, tzinfo=timezone.utc))
    client.write_bytes(ItemNotaFiscal(DAY).path_by_file(output), buffer.getvalue())
    files = engine.read_source(Source(ItemNotaFiscal), date(2026, 12, 18), client, lib.mask).toPandas()
    assert files["documento"].tolist() == ["***"] and files["_arquivo"].tolist() == [output]
    for text in (read.toPandas().to_string(), files.to_string()):
        assert canary_cpf not in text and canary_name not in text


def _on_disk(client, entity):
    """A partição como está gravada, sem passar pela lib: um arquivo ou as partes do Spark."""
    path = entity.path_by_date()
    return pl.concat([pl.read_parquet(io.BytesIO(client.read_bytes(p))) for p in entity.part_paths(path, client) or [path]])


def _config(name, engine_name, spark, source, target):
    """O config em objeto: a fonte ``notas``, o alvo, a chave e (no Spark) a sessão, todos recebidos."""
    from daedaluspy.pipeline_template.base import Engine, PipelineConfig
    from tests.lib_fixtures import recording_logger

    spark_engine = engine_name == "spark"
    config = PipelineConfig(name=name, engine=Engine.SPARK if spark_engine else Engine.PANDAS, logger=recording_logger(),
                            success_message="Success: teste.", error_message="Error: teste.", mask_key=MASK,
                            spark_session=spark if spark_engine else None)
    config.notas = source
    config.target = target
    return config


def _copia(columns=None):
    """Step que copia a fonte ``notas`` (só as ``columns``, quando dadas), no pandas ou no Spark."""
    from daedaluspy.pipeline_template.base import ProcessStep

    class Copia(ProcessStep):
        """Copia a fonte."""

        def __init__(self, notas):
            super().__init__(reads=[notas])
            self.notas = notas

        def execute(self, data):
            frame = data.read(self.notas)
            if columns is None:
                return frame
            return frame.select(*columns) if hasattr(frame, "select") else frame[list(columns)]

    return Copia


def _arquivo_flow(engine_name, client, spark, step_columns=("chave", "valor", "_arquivo")):
    """Leitura inteira de NotaFiscalCsv (raw) para um clear por data que declara _arquivo, no motor pedido."""
    from daedaluspy.lib_template.data.base import Column, DataLayerOptions, HandlerFactory, SaveByDate
    from daedaluspy.pipeline_template.base import FlowBuilder, Source, Target
    from tests.lib_fixtures import NotaFiscalCsv

    class ReciboArquivo(NotaFiscalCsv):
        """Os recibos no clear, uma partição por dia, com o arquivo de origem de cada linha."""

        class Columns:
            CHAVE = Column("chave", str, nullable=False)
            VALOR = Column("valor", float)
            ARQUIVO = Column("_arquivo", str)

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.data_layer = DataLayerOptions.CLEAR
            self.path_prefix = "fiscal/recibo_arquivo"
            self.filename = "recibo_arquivo"
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.save_by = SaveByDate(date_reference)

    config = _config("fiscal_recibo_arquivo_clear", engine_name, spark, Source(NotaFiscalCsv, client=client),
                     Target(ReciboArquivo, client=client))
    return FlowBuilder(config, steps=[_copia(step_columns)(config.notas)]), ReciboArquivo


@spark_writes
def test_spark_arquivo_is_the_output_name_like_pandas(lib, lake, tmp_path, monkeypatch):  # noqa: F811
    """AUD-51: o _arquivo é o nome da saída, igual no Spark e no pandas, com CPF, e-mail, %20 e [ ] no nome."""
    import re
    from datetime import datetime, timezone

    import polars as pl

    from daedaluspy.lib_template.data.base import LocalContainer
    from daedaluspy.pipeline_template.base import FlowBuilder
    from tests.governance_helpers import cpf
    from tests.lib_fixtures import NotaFiscalCsv

    monkeypatch.setattr(FlowBuilder, "output_instant", staticmethod(
        lambda: datetime(2026, 12, 18, 10, 15, 0, 123456, tzinfo=timezone.utc)))
    canary, canary_fmt = cpf("739182645"), cpf("739182645", formatted=True)
    names = {"a": f"nf_{canary}.csv", "b": f"contrato_{canary_fmt}.csv", "c": "nota fulano@example.com.csv",
             "d": "nf2.csv", "e": "nota fiscal nº 1 #2 100%.csv", "f": "a+b=c;d,e.csv",
             "g": f"recibo%20{canary_fmt}.csv", "h": "Recibo Maria Ficticia [assinado] {v2}.csv"}
    client = LocalContainer(tmp_path / "notas", "datalake")
    for chave, name in names.items():
        NotaFiscalCsv(DAY).write_data_by_file(pl.DataFrame({"chave": [chave], "valor": [1.5]}), name, client, MASK)
    pandas_flow, entity = _arquivo_flow("pandas", client, lib.spark)
    pandas_flow.run(DAY.date())
    by_pandas = _on_disk(client, entity(DAY))
    pandas_names = dict(zip(by_pandas["chave"], by_pandas["_arquivo"], strict=True))
    assert len(set(pandas_names.values())) == len(names)
    assert all(re.fullmatch(r"recibo_arquivo_20261218T1015001234\d\dZ\.parquet", v) for v in pandas_names.values())
    spark_flow, _ = _arquivo_flow("spark", client, lib.spark)
    spark_flow.run(DAY.date())  # o mesmo pipeline: os nomes vêm do controle
    by_spark = _on_disk(client, entity(DAY))
    assert dict(zip(by_spark["chave"], by_spark["_arquivo"], strict=True)) == pandas_names
    text = dump(by_spark) + dump(by_pandas)
    assert canary not in text and canary_fmt not in text and "fulano@" not in text and "Ficticia" not in text


def test_spark_each_file_names_the_output(lib, lake, tmp_path):  # noqa: F811
    """O arquivo a arquivo no Spark grava <filename>_<timestamp>.parquet, como no pandas."""
    import re

    import polars as pl

    from daedaluspy.lib_template.data.base import DataLayerOptions, HandlerFactory, LocalContainer
    from daedaluspy.pipeline_template.base import FlowBuilder, Source, Target
    from tests.lib_fixtures import NotaFiscalCsv

    class NotaClear(NotaFiscalCsv):
        """As notas no clear, um parquet por nota."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.data_layer = DataLayerOptions.CLEAR
            self.path_prefix = "fiscal/nota_clear"
            self.filename = "nota_clear"
            self.file_handler = HandlerFactory.get_file_handler("parquet")

    client = LocalContainer(tmp_path / "notas", "datalake")
    for chave, name in {"a": "Recibo Maria Ficticia [assinado].csv", "b": "nf2.csv"}.items():
        NotaFiscalCsv(DAY).write_data_by_file(pl.DataFrame({"chave": [chave], "valor": [1.5]}), name, client, MASK)
    config = _config("fiscal_nota_clear", "spark", lib.spark, Source.each_file(NotaFiscalCsv, client=client),
                     Target(NotaClear, client=client))
    flow = FlowBuilder(config, steps=[_copia()(config.notas)], stop_on_file_error=True, reprocess_changed_files=True)
    result = flow.run(DAY.date())
    saved = sorted(client.list_paths("clear/fiscal/nota_clear"))
    assert len(saved) == 2 and all(re.search(r"/nota_clear_\d{8}T\d{12}Z\.parquet$", p) for p in saved), saved
    assert sorted(f["file"] for f in result.files) == sorted(p.rsplit("/", 1)[-1] for p in saved)
    assert "Ficticia" not in str(result.to_dict())


# ---------------------------------------------------------------------------
# Rodada 5: AUD-44 (tipo sem valor) e AUD-45 (erro de leitura sem o nome de origem) no Spark
# ---------------------------------------------------------------------------
_PERSON = "Maria Ficticia Souza"


def _spark_flow(source, target_entity, client, spark, run_results_dir):
    """Pipeline Spark com uma fonte de arquivos (leitura inteira) e um alvo clear por data."""
    from daedaluspy.pipeline_template.base import FlowBuilder, Target

    config = _config("fiscal_nota_spark_clear", "spark", spark, source, Target(target_entity, client=client))
    # o arquivo truncado só falha quando o Spark lê
    return FlowBuilder(config, steps=[_copia(("chave", "valor"))(config.notas)], run_results_dir=run_results_dir)


def _nota_parquet():
    from daedaluspy.lib_template.data.base import AzureStorageProvider, HandlerFactory
    from tests.lib_fixtures import NotaFiscalCsv

    class NotaParquet(NotaFiscalCsv):
        """As notas do raw em Parquet, um arquivo por nota."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.path_prefix = "fiscal/nota_parquet"
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.storage_provider = AzureStorageProvider(container="datalake")

    return NotaParquet


def _nota_clear():
    from daedaluspy.lib_template.data.base import DataLayerOptions, HandlerFactory, SaveByDate
    from tests.lib_fixtures import NotaFiscalCsv

    class NotaClear(NotaFiscalCsv):
        """As notas no clear, um Parquet por dia."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.data_layer = DataLayerOptions.CLEAR
            self.path_prefix = "fiscal/nota_clear"
            self.filename = "nota_clear"
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.save_by = SaveByDate(date_reference)

    return NotaClear


def test_spark_truncated_parquet_with_person_name_fails_without_the_name(lib, lake, tmp_path):  # noqa: F811
    """O repro do auditor (test_spark_r5d): o Py4JJavaError traz file:/.../Laudo <nome>.parquet."""
    import polars as pl
    import pytest

    from daedaluspy.lib_template.data.base import LocalContainer
    from daedaluspy.pipeline_template.base import PipelineFailed, Source

    NotaParquet = _nota_parquet()
    client = LocalContainer(tmp_path / "laudos", "datalake")
    entity = NotaParquet(DAY)
    entity.write_data_by_file(pl.DataFrame({"chave": ["a"], "valor": [1.5]}), "laudo_001.parquet", client, MASK)
    bad = f"Laudo {_PERSON}.parquet"
    client.write_bytes(entity.path_by_file(bad), b"PAR1" + b"\x00" * 64)  # truncado: sem rodapé
    flow = _spark_flow(Source(NotaParquet, client=client), _nota_clear(), client, lib.spark, tmp_path / "run_results")
    with pytest.raises(PipelineFailed) as caught:
        flow.run(DAY.date())
    error = caught.value.run_result.error
    assert "Ficticia" not in error and "Ficticia" not in str(caught.value), error
    assert "ao ler os arquivos de origem de NotaParquet" in error
    assert "/***.parquet" in error or "o texto da exceção não é guardado" in error, error
    assert "Ficticia" not in (tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8")


@spark_writes
def test_spark_reads_file_names_with_glob_characters(lib, lake, tmp_path):  # noqa: F811
    """AUD-55: o Spark lia "[ ]" como padrão de busca do Hadoop (PATH_NOT_FOUND); a URI vai escapada."""
    import polars as pl

    from daedaluspy.lib_template.data.base import LocalContainer
    from daedaluspy.pipeline_template.base import Source
    from tests.lib_fixtures import NotaFiscalCsv

    client = LocalContainer(tmp_path / "contratos", "datalake")
    names = {"a": f"Contrato [assinado] {_PERSON}.csv", "b": "anexo {v2} 1.csv" if os.name == "nt" else "anexo {v2} 1*2?.csv", "c": "nota_001.csv",
             "d": "nota_002.csv"}
    for chave, name in names.items():
        NotaFiscalCsv(DAY).write_data_by_file(pl.DataFrame({"chave": [chave], "valor": [1.5]}), name, client, MASK)
    entity = NotaFiscalCsv(DAY)  # o multiLine continua: chave com quebra de linha entre aspas
    client.write_bytes(entity.path_by_file(names["d"]), b'chave,valor\n"d\nquebrada",1.5\n')
    flow = _spark_flow(Source(NotaFiscalCsv, client=client), _nota_clear(), client, lib.spark, tmp_path / "run_results")
    result = flow.run(DAY.date())
    assert result.rows_written == len(names)
    saved = _on_disk(client, _nota_clear()(DAY))
    assert sorted(saved["chave"]) == sorted(["a", "b", "c", "d\nquebrada"])
    assert "Ficticia" not in (tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8")


@spark_writes
def test_spark_uri_error_keeps_the_source_name_hidden(lib, lake, tmp_path, capsys):  # noqa: F811
    """AUD-59: nome com ``\\`` ou caractere de controle; o caminho é registrado antes do spark_uri."""
    from daedaluspy.lib_template.data.base import LocalContainer
    from daedaluspy.pipeline_template.base import Source
    from tests.lib_fixtures import NotaFiscalCsv

    client = LocalContainer(tmp_path / "barras", "datalake")
    # A lib recusa gravar esses nomes; eles chegam ao raw por fora (upload, cópia), direto no disco.
    folder = (client.base / NotaFiscalCsv(DAY).path_by_file("nota_001.csv")).parent
    folder.mkdir(parents=True, exist_ok=True)
    for chave, name in {"a": f"Contrato\\{_PERSON}.csv", "b": f"Recibo\x01{_PERSON}.csv"}.items():
        (folder / name).write_bytes(f"chave,valor\n{chave},1.5\n".encode())
    flow = _spark_flow(Source(NotaFiscalCsv, client=client), _nota_clear(), client, lib.spark, tmp_path / "run_results")
    texts = []
    try:
        flow.run(DAY.date())
    except Exception as exc:  # noqa: BLE001 - o que importa é o texto, falhe ou não
        texts.append(str(exc))
    captured = capsys.readouterr()
    texts += [captured.out, captured.err]
    results = tmp_path / "run_results" / "run_results.json"
    if results.exists():
        texts.append(results.read_text(encoding="utf-8"))
    leaks = [text for text in texts if "Ficticia" in text]
    assert not leaks, leaks


def test_spark_type_error_says_count_and_found_type_never_the_value(lib, lake, tmp_path):  # noqa: F811
    """AUD-44 no Spark: o try_cast conta as linhas; a mensagem diz o tipo encontrado e não tem o valor."""
    import pytest

    from daedaluspy.lib_template.data.base import ContractError, LocalContainer
    from daedaluspy.pipeline_template.base import Source, SparkEngine
    from tests.lib_fixtures import NotaFiscalCsv

    client = LocalContainer(tmp_path / "tipos", "datalake")
    entity = NotaFiscalCsv(DAY)
    client.write_bytes(entity.path_by_file("nota_001.csv"), f"chave,valor\na,1.5\nb,{_PERSON}\nc,2\n".encode())
    with pytest.raises(ContractError) as caught:
        SparkEngine(lib.spark).read_source(Source(NotaFiscalCsv), date(2026, 12, 18), client, MASK,
                                           names=lambda entity, path: "nota_clear_20261218T101500123456Z.parquet")
    message = str(caught.value)
    assert message.startswith("NotaFiscalCsv.valor: 1 de 3 linhas não converte para float (tipo encontrado: string;")
    assert "o valor não é mostrado" in message and "Ficticia" not in message


@pytest.mark.parametrize("each_file", [False, True])
def test_spark_lazy_error_never_shows_the_value(lib, lake, tmp_path, capsys, each_file):  # noqa: F811
    """O Spark só faz a conta depois do execute() do step: o erro dela também sai sem o valor do dado."""
    from pyspark.sql import functions as F  # noqa: N812

    from daedaluspy.lib_template.data.base import DataLayerOptions, HandlerFactory, LocalContainer, SaveByDate
    from daedaluspy.pipeline_template.base import FlowBuilder, PipelineFailed, ProcessStep, Source, Target
    from tests.lib_fixtures import NotaFiscalCsv

    class Nota(NotaFiscalCsv):
        """Nota em Parquet."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.file_handler = HandlerFactory.get_file_handler("parquet")

    class NotaClear(Nota):
        """Nota no clear."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.data_layer, self.path_prefix, self.filename = DataLayerOptions.CLEAR, "fiscal/nota_clear", "nota_clear"
            self.save_by = self.save_by if each_file else SaveByDate(date_reference)

    class Converte(ProcessStep):
        """Converte a chave para número."""

        def __init__(self, notas):
            super().__init__(reads=[notas])
            self.notas = notas

        def execute(self, data):
            return data.read(self.notas).where(F.expr("cast(chave as int) > 0"))

    class Calcula(Converte):
        """A conta está numa coluna que a contagem de linhas não pede: só a amostra a faz."""

        def execute(self, data):
            return data.read(self.notas).withColumn("valor", F.col("chave").cast("double"))

    client = LocalContainer(tmp_path / "erro", "datalake")
    Nota(DAY).write_data_by_file(pl.DataFrame({"chave": [_PERSON, "1"], "valor": [1.5, 2.0]}), "n1.parquet", client, MASK)
    lib.spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        source = Source.each_file(Nota, client=client) if each_file else Source(Nota, client=client)
        config = _config("fiscal_nota_spark_clear", "spark", lib.spark, source, Target(NotaClear, client=client))
        with pytest.raises(PipelineFailed) as failed:
            options = {"stop_on_file_error": False, "reprocess_changed_files": True} if each_file else {}
            FlowBuilder(config, steps=[Converte(config.notas)], run_results_dir=tmp_path / "rr", **options).run(date(2026, 12, 18))
        flow = FlowBuilder(config, steps=[Calcula(config.notas)], **options)
        shown = _until_everywhere(flow, "Calcula")
        shown += "".join(capsys.readouterr())
    finally:
        lib.spark.conf.unset("spark.sql.ansi.enabled")
    saved = (tmp_path / "rr" / "run_results.json").read_text(encoding="utf-8")
    assert "NumberFormatException" in saved and "Ficticia" not in saved + str(failed.value)
    assert shown.count("amostra não calculada: NumberFormatException") == 4 and "Ficticia" not in shown


def _until_everywhere(flow, step):
    """A amostra pelos três caminhos: a linha de comando do flow, o ``daedaluspy run --until`` (base de hoje e de antes) e a API."""
    from types import SimpleNamespace

    from daedaluspy.commands.run import RunCommand
    from daedaluspy.pipeline_template.base import PipelineError

    assert flow.cli(["--date", "2026-12-18", "--until", step]) == 1
    with pytest.raises(PipelineError) as failed:
        flow.preview()
    shown = str(failed.value)
    old = SimpleNamespace(steps=flow.steps, results=[], run_until=flow.run_until, _engine=flow._engine)
    for used in (flow, old):
        project = SimpleNamespace(pipeline=lambda _n: SimpleNamespace(flow=flow, config=flow.config, error=None),
                                  connected_flow=lambda _n, used=used: used, graph=None)
        session = SimpleNamespace(results=[], add=lambda r: None, interrupted=False)
        result = RunCommand._until(project, session, "nota", step, date(2026, 12, 18), 10, [])
        assert result.exit_code == 1
        shown += str(result.message)
    return shown


def test_spark_sql_step_error_never_shows_the_python_value(lib, lake, tmp_path):  # noqa: F811
    """O erro do Spark repete o SQL já com o valor do Python."""
    from daedaluspy.lib_template.data.base import DataLayerOptions, HandlerFactory, LocalContainer, SaveByDate
    from daedaluspy.pipeline_template.base import FlowBuilder, PipelineFailed, Source, SqlStep, Target
    from tests.lib_fixtures import NotaFiscalCsv

    class Nota(NotaFiscalCsv):
        """Nota no clear."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.data_layer, self.path_prefix, self.filename = DataLayerOptions.CLEAR, "fiscal/nota_clear", "nota_clear"
            self.file_handler, self.save_by = HandlerFactory.get_file_handler("parquet"), SaveByDate(date_reference)

    class Filtra(SqlStep):
        """Filtra pelo valor."""

        sql = "SELECT chave, valor FROM {notas} WHERE valor > {nome}"

    client = LocalContainer(tmp_path / "erro", "datalake")
    Nota(DAY).write_data_by_date(pl.DataFrame({"chave": ["a"], "valor": [1.5]}), client, MASK)
    lib.spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        config = _config("fiscal_nota_spark_clear", "spark", lib.spark, Source(Nota, client=client), Target(Nota, client=client))
        with pytest.raises(PipelineFailed) as failed:
            FlowBuilder(config, steps=[Filtra(notas=config.notas, nome=_PERSON)], run_results_dir=tmp_path / "rr").run(
                date(2026, 12, 18))
    finally:
        lib.spark.conf.unset("spark.sql.ansi.enabled")
    saved = (tmp_path / "rr" / "run_results.json").read_text(encoding="utf-8")
    assert "Exception" in saved and "Ficticia" not in saved + str(failed.value)
