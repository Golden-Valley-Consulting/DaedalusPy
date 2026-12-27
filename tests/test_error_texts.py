"""
Rodada 5 da auditoria: o caminho de erro não leva valor nem nome do raw para fora dele.

- AUD-44: o erro de tipo do contrato diz a coluna, o tipo esperado, o tipo encontrado, quantas
  linhas falharam e as primeiras posições, nunca o valor (o pandas diria "Unable to parse string
  '<nome>'"). Vale na gravação (``conform``), na leitura do raw (``_coerce``: ``show`` e ``test``) e no
  Parquet (o pyarrow também diz o valor).
- AUD-45: erro de leitura de arquivo de origem (sumiu entre a listagem e a leitura, Parquet truncado)
  leva ``***.<ext>`` no lugar do nome de origem e o nome da saída, no arquivo a arquivo e no ``Source``.
- AUD-46: o log ``daedalus.verbose`` não propaga para o root (o log do orquestrador em DEBUG).
- AUD-47: a saída antiga apagada no reprocesso sai com o nome da saída (ou ``***``) no ``run_results``.
- AUD-48: o detector de CPF e e-mail no nome (rede extra das mensagens) pega CPF com ``--``, vírgula,
  travessão e espaço de largura zero, e-mail com ``(at)``; o ``scrub_text`` normaliza o ``＠``.

O Spark (Parquet truncado e nome com ``[ ]``) está em ``test_mask_spark.py``, com o Spark local.
"""
from __future__ import annotations

import io
import json
import logging
import re
from datetime import date, datetime
from pathlib import Path
from typing import List

import pandas as pd
import pyarrow.parquet as pq
import pytest

from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    ObjectInfo,
    Personal,
    SaveByFile,
    rules,
)
from daedaluspy.lib_template.governance.masks import MaskKey, hide_source_names
from daedaluspy.lib_template.governance.types import Category
from daedaluspy.lib_template.tools.logger.redact import (
    VERBOSE_LOGGER,
    personal_in_name,
    redact_file_name,
    scrub_text,
    verbose_log,
    verbose_to_stderr,
)
from daedaluspy.pipeline_template.base import (
    FlowBuilder,
    PipelineConfig,
    PipelineFailed,
    ProcessStep,
    Source,
    SourceNotFound,
    SourceReadError,
    Target,
)
from tests.frame_helpers import put
from tests.governance_helpers import cpf
from tests.lib_fixtures import Domains, NotaFiscalCsv, PedidoVenda, recording_logger
from tests.test_example_nfe import (  # noqa: F401  (fixtures do exemplo NF-e)
    DAY,
    MASK_KEY,
    OUTPUT,
    PIPELINE,
    _files,
    _run,
    clear_names,
    lib,
    project,
)

DIA = date(2026, 12, 18)
PERSON = "Maria Ficticia Souza"  # nome fictício, como o do auditor
CPF = cpf("739182645")
BLOCKS = (CPF[:3], CPF[3:6], CPF[6:9], CPF[9:])
ITEM_OUTPUT = re.compile(r"^item_clear_\d{8}T\d{12}Z\.parquet$")
FOLDER = "raw/fiscal/nota_fiscal/2026/12/2026.12.18"
MASK = MaskKey(MASK_KEY, origin="teste")  # recebida por parâmetro, como o MaskConfig entrega


def _leaks(text: str) -> bool:
    return "Ficticia" in text or CPF in re.sub(r"\D", "", text)


def _leaked(root: Path) -> List[str]:
    """Nome ou conteúdo (Parquet decodificado) com o canário, fora do raw."""
    found = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if "/raw/" in f"/{relative}":
            continue
        if _leaks(relative):
            found.append(f"nome: {relative}")
        if path.is_file():
            texts = [path.read_bytes().decode("utf-8", "replace")]
            if path.suffix == ".parquet":
                texts.append(str(pq.read_table(path).to_pylist()))
            if any(_leaks(text) for text in texts):
                found.append(f"conteúdo: {relative}")
    return found


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path / "lake", "datalake").client()


def _config(name, lake, source, target):
    """O config montado em objeto: a fonte ``notas``, o alvo e a chave recebidos."""
    config = PipelineConfig(name=name, logger=recording_logger(), success_message="Success: teste.",
                            error_message="Error: teste.", mask_key=MASK)
    config.notas = source
    config.target = Target(target, client=lake)
    return config


# ---------------------------------------------------------------------------
# AUD-44: erro de tipo sem o valor
# ---------------------------------------------------------------------------
class _Recibo(BaseEntity):
    """Recibos no raw, um CSV por recibo; o id é inteiro e o CPF do titular é pessoal."""

    class Columns:
        ID = Column("id", int, nullable=False)
        VALOR = Column("valor", float)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER))

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "rh/recibo"
        self.filename = None
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByFile(date_reference)
        self.domain = Domains.VENDAS


def test_type_error_says_column_types_count_and_positions_never_the_value():
    frame = pd.DataFrame({"id": ["1", PERSON, "3", f"{PERSON} {CPF}"], "valor": [1.0, 2.0, 3.0, 4.0],
                          "cpf": [CPF, CPF, CPF, CPF]})
    with pytest.raises(ContractError) as caught:
        _Recibo(DAY).conform(frame)
    message = str(caught.value)
    assert message == ("_Recibo.id: 2 de 4 linhas não convertem para int (tipo encontrado: str; linhas 2 e 4, "
                       "contando de 1, sem cabeçalho; o valor não é mostrado)")
    result = caught.value.report.results[0]
    assert (result.failed_rows, result.total_rows, result.sample) == (2, 4, ())
    assert not _leaks(json.dumps(caught.value.report.to_dict(), ensure_ascii=False))


def test_type_error_of_a_personal_column_and_of_many_rows():
    class Pessoal(_Recibo):
        """O id também é pessoal (matrícula)."""

        class Columns(_Recibo.Columns):
            ID = Column("id", int, nullable=False, personal=Personal(Category.IDENTIFIER))

    many = pd.DataFrame({"id": [PERSON] * 8, "valor": [1.0] * 8, "cpf": [None] * 8})
    with pytest.raises(ContractError) as caught:
        Pessoal(DAY).conform(many)
    assert "8 de 8 linhas não convertem para int" in str(caught.value)
    assert "linhas 1, 2, 3, 4 e 5 e mais 3" in str(caught.value) and not _leaks(str(caught.value))


@pytest.mark.parametrize("dtype, values, found", [
    (float, ["1.5", PERSON], "str"),
    (date, ["2026-12-18", PERSON], "str"),
    (bool, ["sim", PERSON], "str"),
    (int, ["1", ["lista", PERSON]], "list"),  # objeto que o to_numeric nem tenta
])
def test_type_error_for_other_types(dtype, values, found):
    class Tipada(BaseEntity):
        """Uma coluna do tipo pedido."""

        class Columns:
            CAMPO = Column("campo", dtype)

        def __init__(self, date_reference: datetime):
            """Configurações da entidade"""
            self.data_layer = DataLayerOptions.CLEAR
            self.path_prefix = "teste/tipada"
            self.filename = "tipada"
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.storage_provider = AzureStorageProvider(container="datalake")
            self.domain = Domains.VENDAS

    with pytest.raises(ContractError) as caught:
        Tipada(DAY).conform(pd.DataFrame({"campo": values}))
    message = str(caught.value)
    assert f"1 de 2 linhas não converte para {dtype.__name__} (tipo encontrado: {found}; linha 2," in message
    assert not _leaks(message)


def test_reading_a_raw_csv_with_a_name_in_an_int_column_does_not_echo_it(lake):
    """R04/R05 do auditor: o CSV do raw com a linha deslocada; a leitura (show, test) falha sem o nome."""
    entity = _Recibo(DAY)
    raw = f"id,valor,cpf\n1,1.5,{CPF}\n{PERSON},2.5,{CPF}\n".encode()
    lake.write_bytes(entity.path_by_file("recibo_001.csv"), raw)
    with pytest.raises(ContractError) as caught:
        entity.read_data_by_file("recibo_001.csv", lake, MASK)
    assert "1 de 2 linhas não converte para int (tipo encontrado: str; linha 2," in str(caught.value)
    assert not _leaks(str(caught.value))


def test_parquet_write_failure_from_pyarrow_does_not_echo_the_value():
    from daedaluspy.lib_template.data.base import ParquetHandler

    buffer = io.BytesIO()
    with pytest.raises(ValueError) as caught:
        ParquetHandler().write_data(pd.DataFrame({"extra": [1, PERSON]}), buffer)
    message = str(caught.value)
    assert "'extra' tem int, str" in message and "o valor não é mostrado" in message and not _leaks(message)
    import pyarrow as pa

    with pytest.raises(ValueError) as cast:
        ParquetHandler().write_data(pd.DataFrame({"id": ["1", PERSON]}), buffer, schema={"id": pa.int64()})
    assert "converter para int64 ('id' tem str)" in str(cast.value) and not _leaks(str(cast.value))


class _NotaInt(NotaFiscalCsv):
    """As notas do raw: o número do item é inteiro no contrato (o step deixa a conversão para ele)."""

    class Columns:
        CHAVE = Column("chave", str, nullable=False)
        ITEM = Column("item", str)


class _ItemClear(BaseEntity):
    """Itens no clear, um Parquet por nota: item é int."""

    class Columns:
        CHAVE = Column("chave", str, nullable=False)
        ITEM = Column("item", int, nullable=False)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "fiscal/item_clear"
        self.filename = "item_clear"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByFile(date_reference)
        self.domain = Domains.VENDAS


class _Copia(ProcessStep):
    """Copia a nota: a conversão do item fica para o contrato do alvo."""

    def __init__(self, notas: Source):
        super().__init__(reads=[notas])
        self.notas = notas

    def execute(self, data):
        return data.read(self.notas)[["chave", "item"]]


def _each_file_flow(lake, steps=(_Copia,), target=None, run_results_dir=None):
    """O flow arquivo a arquivo das notas para o _ItemClear (ou o ``target`` dado)."""
    config = _config("fiscal_item_clear", lake, Source.each_file(_NotaInt, client=lake), target or _ItemClear)
    return FlowBuilder(config, steps=[step(config.notas) for step in steps], stop_on_file_error=False,
                       reprocess_changed_files=True, run_results_dir=run_results_dir)


def test_file_by_file_contract_error_keeps_the_name_out_of_files_ledger_and_output(lake, tmp_path):
    """H03/H06 do auditor: o nome numa coluna int do alvo e no nome do arquivo de origem."""
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["a"], "item": [PERSON]}), f"Nota {PERSON}.csv", lake, MASK)
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["b"], "item": ["2"]}), "nota_002.csv", lake, MASK)
    with pytest.raises(PipelineFailed) as caught:
        _each_file_flow(lake, run_results_dir=tmp_path / "run_results").run(DIA)
    assert (tmp_path / "run_results" / "run_results.json").is_file()
    result = caught.value.run_result
    failed = [f for f in result.files if f["status"] == "failed"]
    assert len(failed) == 1 and ITEM_OUTPUT.match(failed[0]["file"])
    assert "_ItemClear.item: 1 de 1 linha não converte para int (tipo encontrado: str; linha 1" in failed[0]["error"]
    assert caught.value.exit_code == 3
    for text in (failed[0]["error"], str(caught.value), result.format(), json.dumps(result.to_dict(), ensure_ascii=False)):
        assert not _leaks(text)
    ledger = pq.read_table(tmp_path / "lake" / "datalake" / "_control" / "fiscal_item_clear" / "arquivos.parquet")
    assert failed[0]["error"] in ledger.column("error").to_pylist()
    assert _leaked(tmp_path) == []  # run_results.json e _control/arquivos.parquet


# A mesma regra vale para a amostra de qualquer regra: texto que não cabe no contrato pode ser um nome.
class _ItemComRegra(_ItemClear):
    """Itens no clear: a chave tem formato (só letras minúsculas), o item é int."""

    class Columns:
        CHAVE = Column("chave", str, nullable=False, rules=[rules.regex(r"^[a-z]+$")])
        ITEM = Column("item", int, nullable=False)


class _ItemComChave(_ItemClear):
    """Itens no clear com chave primária de texto."""

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.primary_key = (self.Columns.CHAVE,)


def test_rule_sample_hides_text_values_and_keeps_numbers():
    frame = pd.DataFrame({"id_pedido": [1, 2], "item": [1, 1], "cliente_id": [7, 8], "valor": ["10.00", "5.00"],
                          "desconto": ["0", "0"], "status": ["aberto", PERSON], "data_pedido": [DIA, DIA]})
    entity = PedidoVenda(DAY)
    report = entity.validate(entity.conform(frame))
    failed = [r for r in report.results if not r.passed]
    assert [(r.column, r.rule.split("(")[0]) for r in failed] == [("status", "accepted")]
    assert failed[0].sample == ({"id_pedido": "2", "item": "1", "status": "***"},)
    with pytest.raises(ContractError) as caught:
        report.raise_for_errors()
    assert "id_pedido=2 item=1 status=***" in str(caught.value) and not _leaks(str(caught.value))


def test_primary_key_sample_hides_a_text_key():
    frame = pd.DataFrame({"chave": [PERSON, PERSON, "b"], "item": [1, 2, 3]})
    report = _ItemComChave(DAY).validate(frame)
    unique = [r for r in report.results if r.rule == "primary_key unique"][0]
    assert unique.sample == ({"chave": "***", "linhas": 2},)
    assert not _leaks(json.dumps(report.to_dict(), ensure_ascii=False))


def test_data_check_sample_hides_text_columns():
    from daedaluspy.pipeline_template.base import DataCheckFailed
    from daedaluspy.pipeline_template.base.step import _describe_error

    sample = pd.DataFrame({"id_pedido": [2], "status": [PERSON], "data_pedido": [DIA]})
    text = _describe_error(DataCheckFailed("total do pedido não fecha", sample=sample), PedidoVenda(DAY))
    assert "amostra: id_pedido=2 status=*** data_pedido=2026-12-18" in text and not _leaks(text)
    closed = _describe_error(DataCheckFailed("total do pedido não fecha", sample=sample))
    assert "amostra: id_pedido=*** status=*** data_pedido=***" in closed  # sem contrato, nada sai


def test_file_by_file_rule_error_with_a_name_in_a_text_column_stays_in_the_raw(lake, tmp_path):
    """O nome cabe no tipo (texto), mas não na regra: a amostra do run_results e do controle sai ***."""
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": [PERSON], "item": ["1"]}), f"Nota {PERSON}.csv", lake, MASK)
    flow = _each_file_flow(lake, target=_ItemComRegra, run_results_dir=tmp_path / "run_results")
    with pytest.raises(PipelineFailed) as caught:
        flow.run(DIA)
    failed = [f for f in caught.value.run_result.files if f["status"] == "failed"]
    assert len(failed) == 1 and "_ItemComRegra.chave: regex" in failed[0]["error"], failed
    assert "chave=***" in failed[0]["error"] and caught.value.exit_code == 3
    assert not _leaks(caught.value.run_result.format())
    assert _leaked(tmp_path) == []  # run_results.json e _control/arquivos.parquet


# ---------------------------------------------------------------------------
# AUD-45: erro de leitura sem o nome de origem
# ---------------------------------------------------------------------------
GHOST = f"Ficha {PERSON}.csv"  # listado, mas some antes de ler


def test_file_that_vanishes_before_the_stat_fails_without_the_source_name(lake, monkeypatch, tmp_path):
    """O repro do auditor: list_files_by_date devolve um nome a mais; o StorageNotFound traz o caminho."""
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["b"], "item": ["2"]}), "nota_002.csv", lake, MASK)
    listed = _NotaInt.list_files_by_date
    monkeypatch.setattr(_NotaInt, "list_files_by_date", lambda self, client=None: [*listed(self, client), GHOST])
    with pytest.raises(PipelineFailed) as caught:
        _each_file_flow(lake).run(DIA)
    error = caught.value.run_result.error
    assert f"StorageNotFound ao ler o arquivo de origem {FOLDER}/***.csv: Arquivo não encontrado" in error
    assert isinstance(caught.value.cause, SourceReadError) and caught.value.__cause__ is None  # AUD-52
    assert not _leaks(error) and not _leaks(str(caught.value)) and _leaked(tmp_path) == []


def test_file_that_vanishes_before_the_read_fails_only_that_file_without_its_name(lake, monkeypatch, tmp_path):
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["b"], "item": ["2"]}), "nota_002.csv", lake, MASK)
    listed = _NotaInt.list_files_by_date
    monkeypatch.setattr(_NotaInt, "list_files_by_date", lambda self, client=None: [*listed(self, client), GHOST])
    real_stat = _NotaInt.stat_by_file
    monkeypatch.setattr(_NotaInt, "stat_by_file", lambda self, name, client=None: (
        ObjectInfo.build(self.path_by_file(name), 1, datetime(2026, 12, 18), "e1") if name == GHOST
        else real_stat(self, name, client)))
    with pytest.raises(PipelineFailed) as caught:
        _each_file_flow(lake).run(DIA)
    by_status = {f["status"]: f for f in caught.value.run_result.files}
    assert ITEM_OUTPUT.match(by_status["success"]["file"])
    error = by_status["failed"]["error"]
    assert error.startswith("FALHOU: SourceReadError: StorageNotFound ao ler o arquivo de origem raw/")
    assert f"{FOLDER}/***.csv (saída {by_status['failed']['file']})" in error and not _leaks(error)
    assert _leaked(tmp_path) == []


def test_unreadable_source_file_keeps_only_type_and_output_name_and_text_goes_to_verbose(lake, tmp_path):
    """CSV quebrado: o texto do parser pode trazer a linha do arquivo; fica só o tipo, a posição e o nome da saída."""
    entity = _NotaInt(DAY)
    lake.write_bytes(entity.path_by_file(f"Nota {PERSON}.csv"), b'chave,item\n"a,1\n')  # aspas abertas
    records: List[str] = []
    handler = logging.Handler()
    handler.emit = lambda record: records.append(record.getMessage())  # type: ignore[method-assign]
    verbose_log.addHandler(handler)
    verbose_log.setLevel(logging.DEBUG)
    try:
        with pytest.raises(PipelineFailed) as caught:
            _each_file_flow(lake).run(DIA)
    finally:
        verbose_log.removeHandler(handler)
        verbose_log.setLevel(logging.NOTSET)
    error = caught.value.run_result.files[0]["error"]
    assert "ValueError ao ler o arquivo de origem" in error and "o texto da exceção não é guardado" in error
    assert f"{FOLDER}/***.csv (saída {caught.value.run_result.files[0]['file']})" in error and not _leaks(error)
    assert any("CSV inválido (ComputeError)" in r for r in records)  # o texto só no --verbose
    assert _leaked(tmp_path) == []


def _whole_flow(lake):
    """Source(_NotaInt) lido inteiro, no clear por data (o _arquivo de cada linha é o nome da saída)."""

    class _ItemDia(_ItemClear):
        """Itens no clear, uma partição por data."""

        class Columns:
            CHAVE = Column("chave", str, nullable=False)
            ITEM = Column("item", str)
            ARQUIVO = Column("_arquivo", str)

        def __init__(self, date_reference: datetime):
            """Configurações da entidade"""
            super().__init__(date_reference)
            self.filename = "item_dia"
            from daedaluspy.lib_template.data.base import SaveByDate

            self.save_by = SaveByDate(date_reference)

    config = _config("fiscal_item_dia_clear", lake, Source(_NotaInt, client=lake), _ItemDia)
    return FlowBuilder(config, steps=[_CopiaComArquivo(config.notas)])


class _CopiaComArquivo(_Copia):
    """Copia a nota com o _arquivo."""

    def execute(self, data):
        return data.read(self.notas)[["chave", "item", "_arquivo"]]


def test_source_reading_whole_files_says_the_missing_file_without_its_name(lake, monkeypatch):
    """Source(Entidade SaveByFile): o SourceNotFound sai com ***.<ext> no lugar do nome de origem."""
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["b"], "item": ["2"]}), "nota_002.csv", lake, MASK)
    listed = _NotaInt.list_files_by_date
    monkeypatch.setattr(_NotaInt, "list_files_by_date", lambda self, client=None: [*listed(self, client), GHOST])
    with pytest.raises(PipelineFailed) as caught:
        _whole_flow(lake).run(DIA)
    assert isinstance(caught.value.cause, SourceNotFound)
    assert f"{FOLDER}/***.csv" in str(caught.value) and not _leaks(str(caught.value))


def test_source_reading_whole_files_closes_the_parser_error(lake):
    entity = _NotaInt(DAY)
    lake.write_bytes(entity.path_by_file(f"Nota {PERSON}.csv"), b'chave,item\n"a,1\n')
    with pytest.raises(PipelineFailed) as caught:
        _whole_flow(lake).run(DIA)
    assert isinstance(caught.value.cause, SourceReadError)
    assert f"{FOLDER}/***.csv (saída item_dia_" in str(caught.value) and not _leaks(str(caught.value))


@pytest.mark.parametrize("text", [
    "Path does not exist: file:/tmp/lake/datalake/raw/x/Contrato [assinado] Maria Ficticia.csv.",
    "Encountered error while reading file file:///tmp/raw/x/Contrato%20%5Bassinado%5D%20Maria%20Ficticia.csv.",
    "Arquivo não encontrado: datalake/raw/x/Contrato \\[assinado\\] Maria Ficticia.csv",
    "ParquetFile('Contrato [assinado] Maria Fictici\u0061.csv')",
])
def test_hide_source_names_replaces_every_form_of_the_name(text):
    paths = {"raw/x/Contrato [assinado] Maria Ficticia.csv": "raw/x/***.csv"}
    hidden = hide_source_names(text, paths)
    assert hidden is not None and "***.csv" in hidden and "Ficticia" not in hidden


def test_hide_source_names_fails_closed_when_a_trace_is_left():
    paths = {"raw/x/Contrato Maria Ficticia.csv": "raw/x/***.csv"}
    assert hide_source_names("file:///raw/x/Contrato%20Maria+Fict%C3%ADcia.csv; FICTICIA", paths) is None
    keep = {"raw/x/nota_002.csv": "raw/x/nota_002.csv"}  # caminho que já é o mostrado: nada a trocar
    assert hide_source_names("Arquivo não encontrado: raw/x/nota_002.csv", keep) == "Arquivo não encontrado: raw/x/nota_002.csv"


def test_cli_read_error_of_a_raw_file_hides_the_source_name(project, cli_runner, tmp_path):  # noqa: F811
    """show/test de um arquivo do raw que não existe: o texto do StorageNotFound trazia o nome de origem."""
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        NotaFiscalXml(DAY).write_data_by_file(
            nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "1", "1.00", "1.00")]), "nfe_001.xml", client, MASK)
    shown = cli_runner(["show", "NotaFiscalXml", "--date", "2026-12-18", "--file", GHOST.replace(".csv", ".xml")],
                       cwd=project)
    out = shown["stdout"] + shown["stderr"]
    assert shown["returncode"] == 1 and "/2026.12.18/***.xml" in out and not _leaks(out), out


# ---------------------------------------------------------------------------
# AUD-44 e AUD-45 pelo CLI no exemplo NF-e (stdout, os dois run_results, _control e gov_quality)
# ---------------------------------------------------------------------------
def _contract_converts_the_item(root: Path) -> None:
    """O jeito idiomático do auditor (H03): o step deixa a conversão do numero_item para o contrato."""
    steps = root / "sparkJobsFiles" / PIPELINE / "steps.py"
    text = steps.read_text(encoding="utf-8")
    steps.write_text(text.replace('"numero_item": int(det.get("nItem", "0")),', '"numero_item": det.get("nItem", "0"),'),
                     encoding="utf-8")


def test_cli_contract_error_with_person_name_in_an_int_column_stays_in_the_raw(project, cli_runner, tmp_path):  # noqa: F811
    _contract_converts_the_item(project)
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        xml = nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")])
        NotaFiscalXml(DAY).write_data_by_file(xml.replace(b'nItem="1"', f'nItem="{PERSON}"'.encode()),
                                              f"Curriculo {PERSON}.xml", client, MASK)
    result = _run(cli_runner, project)
    out = result["stdout"] + result["stderr"]
    assert result["returncode"] == 3, out  # contrato
    assert "ItemNotaFiscal.numero_item: 1 de 1 linha não converte para int (tipo encontrado: str; linha 1" in out
    assert not _leaks(out)
    export = cli_runner(["governance", "export", "--date", "2026-12-18", "--to", str(tmp_path / "gov")], cwd=project)
    assert export["returncode"] == 0, export["stderr"]
    gov = tmp_path / "gov"
    quality = pq.read_table(gov / "gov_quality" / "snapshot_date=2026-12-18" / "gov_quality.parquet").to_pylist()
    tipo = [row for row in quality if row.get("rule") == "tipo"]
    assert tipo and all("não converte para int (tipo encontrado: str" in row["message"] for row in tipo), quality
    assert _leaked(tmp_path) == []  # os dois run_results.json, _control/arquivos.parquet e o export (gov_quality)


# ---------------------------------------------------------------------------
# AUD-46: o log daedalus.verbose não vai para o root
# ---------------------------------------------------------------------------
class _ConverteNoStep(_Copia):
    """O int() do step leva o valor do arquivo de origem (AUD-37)."""

    def execute(self, data):
        frame = data.read(self.notas).select("chave", "item")
        return put(frame, item=[int(v) for v in frame["item"]])


def test_verbose_log_does_not_reach_the_root_logger_in_debug(lake, capsys):
    """Com o log do orquestrador em DEBUG (basicConfig), o texto da exceção não vai para o arquivo de log."""
    assert logging.getLogger(VERBOSE_LOGGER).propagate is False
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["a"], "item": [PERSON]}), "nota_001.csv", lake, MASK)
    root = logging.getLogger()
    job_log = io.StringIO()
    handler = logging.StreamHandler(job_log)
    level = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        with pytest.raises(PipelineFailed):
            _each_file_flow(lake, steps=(_ConverteNoStep,)).run(DIA)
        assert "invalid literal" not in job_log.getvalue() and PERSON not in job_log.getvalue()
        assert capsys.readouterr().err == ""
        with verbose_to_stderr(True), pytest.raises(PipelineFailed):  # --verbose: só no stderr de agora
            _each_file_flow(lake, steps=(_ConverteNoStep,)).run("2026-12-18")
        err = capsys.readouterr().err
        assert "verbose: ValueError no arquivo item_clear_" in err and PERSON in err
        assert PERSON not in job_log.getvalue()
    finally:
        root.removeHandler(handler)
        root.setLevel(level)


def test_generated_main_has_verbose(lake, capsys):
    _NotaInt(DAY).write_data_by_file(pd.DataFrame({"chave": ["a"], "item": [PERSON]}), "nota_001.csv", lake, MASK)
    assert _each_file_flow(lake, steps=(_ConverteNoStep,)).cli(["--date", "2026-12-18"]) == 1
    quiet = capsys.readouterr()
    assert PERSON not in quiet.out + quiet.err
    assert _each_file_flow(lake, steps=(_ConverteNoStep,)).cli(["--date", "2026-12-18", "--verbose"]) == 1
    loud = capsys.readouterr()
    assert PERSON in loud.err and PERSON not in loud.out and "verbose: ValueError" in loud.err


# ---------------------------------------------------------------------------
# AUD-47: replaced_output com o nome da saída
# ---------------------------------------------------------------------------
def test_reprocessed_file_writes_the_old_output_by_its_output_name(project, cli_runner, tmp_path):  # noqa: F811
    old = f"Curriculo {PERSON}.xml"
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        NotaFiscalXml(DAY).write_data_by_file(
            nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "1", "1.00", "1.00")]), old, client, MASK)
    assert _run(cli_runner, project)["returncode"] == 0
    before = clear_names(tmp_path)
    forced = _run(cli_runner, project, "--file", old)
    assert forced["returncode"] == 0, forced["stdout"] + forced["stderr"]
    session = json.loads((tmp_path / "art" / "run_results.json").read_text(encoding="utf-8"))
    replaced = [f["replaced_output"] for f in session["results"][0]["run"]["files"]]
    folder = "clear/fiscal/item_nota_fiscal/2026/12/2026.12.18"
    assert replaced == [f"{folder}/{before[0]}"] and OUTPUT.match(_files(tmp_path)[0][0])
    assert not _leaks(forced["stdout"] + forced["stderr"])
    assert _leaked(tmp_path) == []


# ---------------------------------------------------------------------------
# AUD-48: o detector de CPF e e-mail no nome e o scrub
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("name", [
    f"nota_{'--'.join(BLOCKS)}.xml",
    f"nota_{','.join(BLOCKS)}.xml",
    f"nota_{', '.join(BLOCKS)}.xml",
    f"nota_{'–'.join(BLOCKS)}.xml",  # travessão
    f"nota_{'—'.join(BLOCKS)}.xml",
    f"nota_{chr(0x200B).join(BLOCKS)}.xml",  # espaço de largura zero
    f"nota_{BLOCKS[0]} -- {BLOCKS[1]} -- {BLOCKS[2]} -- {BLOCKS[3]}.xml",
    "fulano.ficticio(at)example.com.xml",
    "fulano.ficticio [AT] example.com.xml",
    "fulano.ficticio＠example.com.xml",
])
def test_detector_sees_the_round5_forms(name):
    assert personal_in_name(name), name
    assert "***" in redact_file_name(name)
    assert not _leaks(scrub_text(f"falhou em {name}")) and "ficticio" not in scrub_text(f"falhou em {name}")


def test_detector_leaves_ordinary_names():
    for name in ("relatorio_2026-12-18.xml", "nota_001.xml", "lote 12, 13 e 14.csv", "at_home.csv"):
        assert not personal_in_name(name), name


def test_scrub_text_normalizes_full_width_at_and_invisible_characters():
    assert scrub_text("falhou para fulano.ficticio＠example.com hoje") == "falhou para *** hoje"
    assert scrub_text(f"cpf {chr(0x200B).join(BLOCKS)} no texto") == "cpf *** no texto"
    assert scrub_text("falhou para fulano(at)example.com") == "falhou para ***"
    assert scrub_text("nada a trocar: linha 3, coluna 7 (100%)") == "nada a trocar: linha 3, coluna 7 (100%)"
