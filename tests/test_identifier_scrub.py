"""Identificador que a empresa declara (rules.identifier) sai *** nas mensagens de erro do run, como o CPF."""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from daedaluspy.governance import scan
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    EntityDeclarationError,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
    SaveByFile,
    rules,
)
from daedaluspy.lib_template.tools.logger.redact import Identifier, scrub_text
from daedaluspy.pipeline_template.base import (
    DataCheckFailed,
    FlowBuilder,
    PipelineConfig,
    PipelineFailed,
    ProcessStep,
    Source,
    Target,
)
from tests.lib_fixtures import MASK, Domains, recording_logger

DIA = "2026-12-18"
DAY = datetime(2026, 12, 18)
SSN = "078-05-1120"  # número de exemplo público, nunca válido
FORMAT = r"\d{3}-?\d{2}-?\d{4}"
IDENTIFIER = Identifier("ssn", FORMAT)


def _entity(name, layer, columns, save_by, extension):
    """Entidade de teste com ``Columns`` e ``save_by`` dados."""

    def init(self, date_reference):
        self.data_layer = layer
        self.path_prefix = self.filename = name.lower()
        self.file_handler = HandlerFactory.get_file_handler(extension)
        self.storage_provider = LocalStorageProvider(".", container="datalake")
        self.save_by = save_by(date_reference)
        self.domain = Domains.VENDAS

    init.__doc__ = "Configurações da entidade"
    return type(name, (BaseEntity,), {"Columns": columns, "__init__": init, "__doc__": f"{name} de teste."})


class _PatientColumns:
    ID = Column("id", int, nullable=False)
    SSN = Column("ssn", str, rules=[rules.identifier("ssn", FORMAT)])


class _VisitColumns:  # o alvo não tem o SSN: o formato vem da fonte
    ID = Column("id", int, nullable=False)


Patient = _entity("Patient", DataLayerOptions.RAW, _PatientColumns, SaveByDate, "csv")
Visit = _entity("Visit", DataLayerOptions.CLEAR, _VisitColumns, SaveByDate, "parquet")
PatientFile = _entity("PatientFile", DataLayerOptions.RAW, _PatientColumns, SaveByFile, "csv")
VisitFile = _entity("VisitFile", DataLayerOptions.CLEAR, _VisitColumns, SaveByFile, "parquet")


class _Check(ProcessStep):
    """Falha com o erro dado, que traz o identificador na mensagem."""

    def __init__(self, patient, error):
        super().__init__(reads=[patient])
        self.error = error

    def execute(self, data):
        raise self.error


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path / "lake", "datalake").client()


def _flow(source, target, lake, logger, error, results, **options):
    config = PipelineConfig(name="saude_visit_clear", logger=logger, success_message="Success: teste.",
                            error_message="Error: teste.", mask_key=MASK)
    config.patient = source
    config.target = Target(target, client=lake)
    return FlowBuilder(config, steps=[_Check(config.patient, error)], run_results_dir=results, **options)


def _leaks(text):
    # o final sozinho também denuncia, mas só isolado: a hora 22.511201 do log tem 1120 por acaso
    return SSN in text or "078051120" in text or re.search(r"(?<![0-9A-Za-z])1120(?![0-9A-Za-z])", text) is not None


@pytest.mark.parametrize("error", [
    DataCheckFailed(f"documento {SSN} inesperado"),
    DataCheckFailed("documento 078051120 inesperado"),
    ValueError(f"documento {SSN} inesperado"),
], ids=["formatado", "sem hifen", "outra excecao"])
def test_declared_identifier_never_reaches_log_results_or_exception(lake, tmp_path, capsys, error):
    logger, results = recording_logger(), tmp_path / "results"
    Patient(DAY).write_data_by_date(pd.DataFrame({"id": [1], "ssn": [SSN]}), lake, MASK)
    with pytest.raises(PipelineFailed) as caught:
        _flow(Source(Patient, client=lake), Visit, lake, logger, error, results).run(DIA)
    logged = json.dumps([record.to_dict() for record in logger.destinations[0].records], default=str, ensure_ascii=False)
    texts = [logged, str(caught.value), caught.value.run_result.format(),
             (results / "run_results.json").read_text(encoding="utf-8"), *capsys.readouterr()]
    if isinstance(error, DataCheckFailed):  # com dado do raw, o texto de outra exceção nem é guardado
        assert "documento *** inesperado" in logged and "documento *** inesperado" in texts[3]
    assert not [text for text in texts if _leaks(text)]


def test_file_by_file_ledger_and_results_hide_it(lake, tmp_path):
    PatientFile(DAY).write_data_by_file(pd.DataFrame({"id": [1], "ssn": [SSN]}), "ficha.csv", lake, MASK)
    logger, results = recording_logger(), tmp_path / "results"
    flow = _flow(Source.each_file(PatientFile, client=lake), VisitFile, lake, logger,
                 DataCheckFailed(f"documento {SSN} inesperado"), results,
                 stop_on_file_error=False, reprocess_changed_files=True)
    with pytest.raises(PipelineFailed) as caught:
        flow.run(DIA)
    assert "documento *** inesperado" in caught.value.run_result.files[0]["error"]
    ledgers = list(Path(tmp_path).rglob("_control/**/*.parquet"))
    assert ledgers
    texts = [str(pq.read_table(path).to_pylist()) for path in ledgers]
    texts += [path.read_text(encoding="utf-8") for path in results.rglob("*.json")]
    texts.append(json.dumps([r.to_dict() for r in logger.destinations[0].records], default=str))
    assert not [text for text in texts if _leaks(text)]


@pytest.mark.parametrize("text", [
    SSN, "078051120", f"SSN{SSN}", f"ficha_{SSN}.pdf", f"ssn='{SSN}'", "078\u201105\u20111120", f"tel {SSN}, cpf 529.982.247-25",
])
def test_scrub_hides_the_declared_format(text):
    cleaned = scrub_text(text, (IDENTIFIER,))
    assert "***" in cleaned and "1120" not in cleaned and "078" not in cleaned and "529" not in cleaned


def test_scrub_keeps_longer_numbers_and_unknown_formats():
    assert scrub_text("lote " + SSN.replace("-", "") * 3, (IDENTIFIER,)) == "lote " + SSN.replace("-", "") * 3
    assert SSN in scrub_text(f"documento {SSN}")  # sem declarar, não é conhecido


@pytest.mark.parametrize("pattern, value", [(r"(?i)[a-z]{2}\d{6}[a-z]", "QQ123456C"), (r"\d{4}|\d{8}[A-Z]", "12345678Z")])
def test_inline_flag_and_alternation(pattern, value):
    rules.identifier("doc", pattern)
    assert scrub_text(f"doc {value} ruim", (Identifier("doc", pattern),)) == "doc *** ruim"
    assert scan._identifiers_in_line(f"1,{value}", ".csv", [scan.Identifier("doc", pattern)])


@pytest.mark.parametrize("pattern", [r"^\d{9}$", r"\A\d{9}\Z", r"(\d{8}[A-Z]|^\d{9})"])
def test_anchor_is_refused_in_the_declaration(pattern):
    with pytest.raises(EntityDeclarationError, match="tire"):
        rules.identifier("doc", pattern)


def test_word_boundary_is_accepted():
    assert rules.identifier("doc", r"\b\d{9}\b").params[0] == "doc"
