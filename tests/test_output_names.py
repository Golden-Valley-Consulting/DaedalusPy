"""
2.1: no arquivo a arquivo, fora do raw cada arquivo de origem se chama ``<filename>_<timestamp UTC>.<ext>``.

O ``filename`` é o do alvo do pipeline; o timestamp é o instante em que a lib começou aquele arquivo
(``FlowBuilder.output_instant``, um relógio só), compacto e com microssegundos. O nome de origem
fica só no raw: saída, ``_arquivo``, controle, ``run_results.json``, mensagens e telas usam o nome
da saída. O controle guarda a chave do arquivo (HMAC do caminho no raw com a chave da máscara), o
etag, o nome da saída, o instante e o status.

Aqui ficam os testes da lib (lake local); os do CLI no exemplo NF-e ficam em
``test_output_names_cli.py``.
"""
from __future__ import annotations

import logging
import random
import re
import traceback
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daedaluspy.lib_template.config.config import ConfigError
from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    EntityDeclarationError,
    HandlerFactory,
    LocalStorageProvider,
    OutputNameRequired,
    SaveByDate,
    SaveByFile,
    StorageError,
    StoragePermissionError,
)
from daedaluspy.lib_template.governance.masks import (
    MaskKey,
    MaskKeyMissing,
    hidden_name_path,
    shown_entity_path,
    source_file_key,
)
from daedaluspy.lib_template.tools.logger.redact import (
    normalized_name,
    personal_in_name,
    redact_file_name,
    scrub_text,
    shown_path,
)
from daedaluspy.pipeline_template.base import (
    FileLedger,
    FlowBuilder,
    PipelineConfig,
    PipelineFailed,
    ProcessStep,
    Source,
    SourceReadError,
    Target,
    UnknownFile,
    Window,
    WriteMode,
)
from daedaluspy.pipeline_template.base.each_file import EachFileRun
from tests.frame_helpers import put
from tests.governance_helpers import cpf
from tests.lib_fixtures import Domains, NotaFiscalCsv, recording_logger

MASK_KEY = "chave-dos-testes-com-mais-de-16"
KEY = MASK_KEY.encode()
MASK = MaskKey(MASK_KEY, origin="teste")  # recebida por parâmetro, como o MaskConfig entrega
DIA = date(2026, 12, 18)
FIXED = datetime(2026, 12, 21, 14, 47, 10, 123456, tzinfo=timezone.utc)
PERSON = "Maria Ficticia Souza"  # nome fictício
CPF = cpf("739182645")
CPF_FMT = cpf("739182645", formatted=True)
BLOCKS = (CPF[:3], CPF[3:6], CPF[6:9], CPF[9:])
OUTPUT = re.compile(r"^nota_clear_\d{8}T\d{12}Z\.parquet$")
CLEAR = ("lake", "datalake", "clear", "fiscal", "nota_clear", "2026", "12", "2026.12.18")

# formas de CPF e e-mail no nome que o detector (rede extra das mensagens) reconhece
HIDDEN_FORMS = [
    f"contrato%20{CPF_FMT}.xml",
    f"contrato%2520{CPF_FMT}.xml",
    f"doc_{' '.join(BLOCKS)}.xml",
    f"nota_{'_'.join(BLOCKS)}.xml",
    f"nota_{'.'.join(BLOCKS)}.xml",
    f"nota_{'%2F'.join(BLOCKS)}.xml",
    f"nota_{BLOCKS[0]} - {BLOCKS[1]} - {BLOCKS[2]} - {BLOCKS[3]}.xml",
    "fulano.ficticio%40example.com.xml",
    "tel_0_21_11_98765_4321.xml",
]
RECIBOS = {"a": f"Recibo {PERSON}.csv", "b": f"recibo_{'_'.join(BLOCKS)}.csv", "c": "recibo_002.csv"}


def _digits(text: str) -> str:
    return re.sub(r"[\s._/\-]", "", normalized_name(text))


def _leaks(text: str) -> bool:
    return "Ficticia" in text or CPF in _digits(text) or "fulano.ficticio" in normalized_name(text)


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
            data = path.read_bytes()
            texts = [data.decode("utf-8", "replace")]
            if path.suffix == ".parquet":
                texts.append(str(pq.read_table(path).to_pylist()))
            if any(_leaks(text) for text in texts):
                found.append(f"conteúdo: {relative}")
    return found


# ---------------------------------------------------------------------------
# Entidades e pipelines de teste
# ---------------------------------------------------------------------------
class _NotaClear(NotaFiscalCsv):
    """As notas no clear, um parquet por nota."""

    def __init__(self, date_reference):
        super().__init__(date_reference)
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "fiscal/nota_clear"
        self.filename = "nota_clear"
        self.file_handler = HandlerFactory.get_file_handler("parquet")


class _ReciboArquivo(BaseEntity):
    """Recibos no clear, com a coluna _arquivo declarada (linhagem por arquivo de origem)."""

    class Columns:
        CHAVE = Column("chave", str, nullable=False)
        VALOR = Column("valor", float)
        ARQUIVO = Column("_arquivo", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "fiscal/recibo_arquivo"
        self.filename = "recibo_arquivo"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS


class _Copia(ProcessStep):
    """Copia a fonte."""

    def __init__(self, notas: Source):
        super().__init__(reads=[notas])
        self.notas = notas

    def execute(self, data):
        return data.read(self.notas)


class _ConverteChave(_Copia):
    """Converte a chave para int: a mensagem do int() leva o valor do arquivo de origem."""

    def execute(self, data):
        frame = data.read(self.notas)
        return put(frame, valor=[int(str(v)) for v in frame["chave"]])


def _flow(source: Source, target: Target, steps: Any = (_Copia,), name: str = "fiscal_nota_clear",
          mask_key: Any = MASK, **options: Any) -> Callable[..., FlowBuilder]:
    """
    Fábrica do flow: cada chamada monta um config e um flow novos (como cada ``daedaluspy run``), com a fonte
    ``notas``, o alvo e a chave recebidos. ``steps`` são as classes; cada uma recebe ``config.notas``.
    """
    def make(**override: Any) -> FlowBuilder:
        config = PipelineConfig(name=name, logger=recording_logger(), success_message="Success: teste.",
                                error_message="Error: teste.", mask_key=mask_key)
        config.notas = source
        config.target = target
        settings = {"stop_on_file_error": False, "reprocess_changed_files": True, **options, **override}
        return FlowBuilder(config, steps=[step(config.notas) for step in steps], **settings)

    return make


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path / "lake", "datalake").client()


@pytest.fixture
def clock(monkeypatch):
    """O relógio do nome parado em FIXED: a unicidade vem só do +1 µs."""
    monkeypatch.setattr(FlowBuilder, "output_instant", staticmethod(lambda: FIXED))
    return FIXED


def _stamp(moment: datetime) -> str:
    return moment.strftime("%Y%m%dT%H%M%S%fZ")


def _seed(lake, names: Dict[str, str] = RECIBOS, valor: float = 1.5) -> None:
    for chave, name in names.items():
        NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(
            pl.DataFrame({"chave": [chave], "valor": [valor]}), name, lake, MASK)


def _clear_names(tmp_path: Path) -> List[str]:
    folder = tmp_path.joinpath(*CLEAR)
    return sorted(p.name for p in folder.iterdir()) if folder.is_dir() else []


def _control(tmp_path: Path, pipeline: str = "fiscal_nota_clear") -> List[Dict[str, Any]]:
    return pq.read_table(tmp_path / "lake" / "datalake" / "_control" / pipeline / "arquivos.parquet").to_pylist()


def _raw_path(name: str) -> str:
    return NotaFiscalCsv(datetime(2026, 12, 18)).path_by_file(name)


# ---------------------------------------------------------------------------
# O nome da saída
# ---------------------------------------------------------------------------
def test_output_name_is_filename_plus_compact_utc_stamp():
    name = SaveByFile.output_name("nota_clear", "parquet", FIXED)
    assert name == "nota_clear_20261221T144710123456Z.parquet"
    brasilia = FIXED.astimezone(timezone(timedelta(hours=-3)))
    assert SaveByFile.output_name("nota_clear", ".parquet", brasilia) == name  # sempre em UTC
    assert SaveByFile.parse_output_name(name) == ("nota_clear", FIXED, "parquet")
    assert SaveByFile.parse_output_name("nfe_001.parquet") is None
    assert SaveByFile.parse_output_name("nota_clear_20261399T144710123456Z.parquet") is None  # mês 13
    assert SaveByFile.is_output_name(name, "nota_clear", "parquet")
    assert not SaveByFile.is_output_name(name, "outra", "parquet") and not SaveByFile.is_output_name(name, "nota_clear", "csv")
    entity = _NotaClear(datetime(2026, 12, 18))
    assert entity.output_name(FIXED) == name and entity.is_output_name(name)
    with pytest.raises(EntityDeclarationError, match="com fuso"):
        SaveByFile.output_name("nota_clear", "parquet", datetime(2026, 12, 21))  # sem fuso: ambíguo


def test_output_names_never_look_personal():
    """O instante tem 20 dígitos: nenhum trecho deles pode parecer CPF, telefone ou e-mail."""
    rng = random.Random(51)
    for _ in range(5000):
        moment = FIXED + timedelta(microseconds=rng.randrange(10 ** 16))
        name = SaveByFile.output_name("item_nota_fiscal", "parquet", moment)
        assert not personal_in_name(name) and scrub_text(f"falhou em {name}") == f"falhou em {name}", name


def test_save_by_file_outside_raw_requires_filename():
    class _SemNome(_NotaClear):
        """Clear por arquivo sem filename."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.filename = None

    with pytest.raises(EntityDeclarationError) as caught:
        _SemNome(datetime(2026, 12, 18))
    message = str(caught.value)
    for part in ("sem filename", "<filename>_<timestamp UTC>", "Onde:", "Como corrigir:", 'self.filename = "sem_nome"'):
        assert part in message, message
    assert NotaFiscalCsv(datetime(2026, 12, 18)).filename is None  # no raw o nome é o de origem


def test_write_by_file_outside_raw_takes_only_the_output_name(lake):
    entity = _NotaClear(datetime(2026, 12, 18))
    frame = pl.DataFrame({"chave": ["a"], "valor": [1.0]})
    with pytest.raises(OutputNameRequired) as caught:
        entity.write_data_by_file(frame, f"Recibo {PERSON}.parquet", lake, MASK)
    message = str(caught.value)
    assert "Onde:" in message and "Como corrigir:" in message and "Nada foi gravado" in message and not _leaks(message)
    path = entity.write_data_by_file(frame, entity.output_name(FIXED), lake, MASK)
    assert path.endswith("/nota_clear_20261221T144710123456Z.parquet")
    assert list(entity.read_data_by_file(entity.output_name(FIXED), lake, MASK)["chave"]) == ["a"]


# ---------------------------------------------------------------------------
# Chave do arquivo de origem e telas
# ---------------------------------------------------------------------------
def test_source_file_key_is_the_hmac_of_the_raw_path():
    path = _raw_path(f"Recibo {PERSON}.csv")
    key = source_file_key(path, MASK)
    assert re.fullmatch(r"[0-9a-f]{64}", key) and key == source_file_key(path, MaskKey(MASK_KEY, origin="outra origem"))
    assert key != source_file_key(_raw_path("recibo_002.csv"), MASK)
    assert key != source_file_key(path, MaskKey("outra-chave-com-mais-de-16", origin="teste"))
    with pytest.raises(MaskKeyMissing) as caught:
        source_file_key(path, None)
    message = str(caught.value)
    assert "Onde:" in message and "Como corrigir:" in message and "_control" in message and not _leaks(message)


def test_shown_paths_hide_the_source_name_and_keep_the_output_name():
    raw = NotaFiscalCsv(datetime(2026, 12, 18))
    assert shown_entity_path(raw, raw.path_by_file(f"Recibo {PERSON}.csv")).endswith("/2026.12.18/***.csv")
    clear = _NotaClear(datetime(2026, 12, 18))
    output = clear.path_by_file(clear.output_name(FIXED))
    assert shown_entity_path(clear, output) == output
    old = clear.path_by_file(f"Recibo {PERSON}.parquet")  # saída de antes da 2.1, com o nome de origem
    assert shown_entity_path(clear, old).endswith("/2026.12.18/***.parquet")
    assert hidden_name_path("clear/x/y.parquet", "parquet") == "clear/x/***.parquet"


@pytest.mark.parametrize("name", HIDDEN_FORMS)
def test_detector_still_guards_the_messages(name):
    """O detector de CPF, e-mail e telefone continua como rede extra das mensagens (scrub)."""
    assert personal_in_name(name), name
    assert "***" in redact_file_name(name) and not _leaks(redact_file_name(name))
    assert not _leaks(scrub_text(f"falhou ao ler {name}"))


def test_scrub_keeps_etag_uuid_nfe_key_and_output_names():
    keep = ("etag 9f86d081884c7d659a2feaa0c55ad015 uuid 1b4e28ba-2fa1-11d2-883f-0016d3cca427 "
            "nota 35261211222333000181550010000000011 saída item_nota_fiscal_20261218T101500123456Z.parquet")
    assert scrub_text(keep) == keep
    assert shown_path(f"raw/x/2026/nfe_{CPF}.xml") == "raw/x/2026/nfe_***.xml"


# ---------------------------------------------------------------------------
# Arquivo a arquivo: nome, unicidade, controle, reprocesso
# ---------------------------------------------------------------------------
def test_each_file_names_every_output_by_the_target_filename_and_one_clock(lake, tmp_path, clock):
    _seed(lake)
    result = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake))().run(DIA)
    expected = [f"nota_clear_{_stamp(FIXED + timedelta(microseconds=n))}.parquet" for n in range(3)]
    assert [f["file"] for f in result.files] == expected  # relógio parado: +1 µs até o nome ficar único
    assert _clear_names(tmp_path) == expected
    rows = _control(tmp_path)
    assert {r["source_key"] for r in rows} == {source_file_key(_raw_path(n), MASK) for n in RECIBOS.values()}
    assert sorted(r["output_name"] for r in rows) == expected
    assert all(r["output_path"].endswith("/" + r["output_name"]) and r["status"] == "success" for r in rows)
    written = {r["output_name"]: r["written_at"] for r in rows}
    assert written[expected[1]] == "2026-12-21T14:47:10.123457Z"  # o instante do nome é o do controle
    assert _leaked(tmp_path) == []
    assert not _leaks(result.format()) and not _leaks(str(result.to_dict()))


def test_name_already_in_the_folder_moves_one_microsecond(lake, tmp_path, clock):
    _seed(lake, {"c": "recibo_002.csv"})
    taken = _NotaClear(datetime(2026, 12, 18))
    taken.write_data_by_file(pl.DataFrame({"chave": ["x"], "valor": [0.0]}), taken.output_name(FIXED), lake, MASK)
    result = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake))().run(DIA)
    assert [f["file"] for f in result.files] == [f"nota_clear_{_stamp(FIXED + timedelta(microseconds=1))}.parquet"]
    assert len(_clear_names(tmp_path)) == 2  # a que já estava não foi sobrescrita


def test_only_failed_files_run_again_and_changed_files_replace_their_output(lake, tmp_path):
    _seed(lake, {"a": RECIBOS["a"], "c": "recibo_002.csv"})
    NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(
        pl.DataFrame({"chave": ["d"], "valor": [1.0]}), "recibo_003.csv", lake, MASK)

    class _FalhaNoD(_Copia):
        """Falha no recibo d enquanto ele tiver valor 1.0."""

        def execute(self, data):
            frame = data.read(self.notas)
            if list(frame["chave"]) == ["d"] and float(frame["valor"][0]) == 1.0:
                raise ValueError("recibo d ruim")
            return frame

    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake), steps=(_FalhaNoD,))
    with pytest.raises(PipelineFailed):
        flow().run(DIA)
    first = {r["source_key"]: r for r in _control(tmp_path)}
    bad_key = source_file_key(_raw_path("recibo_003.csv"), MASK)
    assert first[bad_key]["status"] == "failed" and first[bad_key]["output_path"] is None
    assert len(_clear_names(tmp_path)) == 2

    with pytest.raises(PipelineFailed) as again:  # só o que falhou roda de novo
        flow().run(DIA)
    assert [(f["change"], f["status"]) for f in again.value.run_result.files] == [("nova tentativa", "failed")]

    NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(  # o recibo d corrigido: outro etag
        pl.DataFrame({"chave": ["d"], "valor": [2.0]}), "recibo_003.csv", lake, MASK)
    fixed = flow().run(DIA)
    assert [(f["change"], f["status"]) for f in fixed.files] == [("alterado", "success")]
    old_a = first[source_file_key(_raw_path(RECIBOS["a"]), MASK)]["output_name"]
    NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(  # o recibo a mudou depois de processado
        pl.DataFrame({"chave": ["a"], "valor": [9.0]}), RECIBOS["a"], lake, MASK)
    changed = flow().run(DIA)
    assert [(f["change"], f["status"]) for f in changed.files] == [("alterado", "success")]
    new_a = changed.files[0]["file"]
    assert old_a not in _clear_names(tmp_path) and new_a in _clear_names(tmp_path)  # a saída antiga saiu (AUD-39)
    assert changed.files[0]["replaced_output"].endswith("/" + old_a)
    assert len(_clear_names(tmp_path)) == 3 and all(OUTPUT.match(n) for n in _clear_names(tmp_path))
    assert flow().run(DIA).files == ()
    assert _leaked(tmp_path) == []


def test_stop_on_file_error_stops_at_the_first_failed_file(lake, tmp_path):
    """FILE-03: com stop_on_file_error = True, o primeiro arquivo que falha para o run; os outros nem começam."""
    names = {"x": "lote_001.csv", "b": "lote_002.csv", "c": "lote_003.csv"}
    _seed(lake, names)

    class _FalhaNoX(_Copia):
        """Falha no lote x."""

        def execute(self, data):
            frame = data.read(self.notas)
            if list(frame["chave"]) == ["x"]:
                raise ValueError("lote x ruim")
            return frame

    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake), steps=(_FalhaNoX,), stop_on_file_error=True)
    with pytest.raises(PipelineFailed) as stopped:
        flow().run(DIA)
    files = stopped.value.run_result.files
    assert [(f["change"], f["status"]) for f in files] == [("novo", "failed")] and OUTPUT.match(files[0]["file"])
    assert _clear_names(tmp_path) == []  # os outros dois não rodaram
    assert [r["status"] for r in _control(tmp_path)] == ["failed"]
    with pytest.raises(PipelineFailed) as carried_on:  # sem parar: o que falhou tenta de novo e os outros dois gravam
        flow(stop_on_file_error=False).run(DIA)
    statuses = sorted((f["change"], f["status"]) for f in carried_on.value.run_result.files)
    assert statuses == [("nova tentativa", "failed"), ("novo", "success"), ("novo", "success")]
    assert len(_clear_names(tmp_path)) == 2 and _leaked(tmp_path) == []


def test_crash_between_output_and_control_leaves_one_output(lake, tmp_path, monkeypatch):
    """
    FILE-07: o controle registra a saída como pending antes de gravá-la. Se o processo cai entre a gravação
    da saída e a do controle, o próximo run apaga a saída sem confirmação e processa o arquivo de novo: uma
    saída por arquivo de origem (FILE-02), nunca duas.
    """
    _seed(lake, {"c": "recibo_002.csv"})
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake))
    real_record = FileLedger.record_many

    def crash_on_success(self, records, replaces=()):
        if any(r.status == "success" for r in records):
            raise KeyboardInterrupt  # a queda: a saída está gravada, o controle ainda diz pending
        return real_record(self, records, replaces)

    monkeypatch.setattr(FileLedger, "record_many", crash_on_success)
    with pytest.raises(KeyboardInterrupt):
        flow().run(DIA)
    monkeypatch.setattr(FileLedger, "record_many", real_record)
    orphan = _clear_names(tmp_path)
    assert len(orphan) == 1 and [(r["status"], r["output_name"]) for r in _control(tmp_path)] == [("pending", orphan[0])]

    result = flow().run(DIA)
    assert [(f["change"], f["status"]) for f in result.files] == [("nova tentativa", "success")]
    assert result.files[0]["removed_uncommitted"].endswith("/" + orphan[0])
    assert _clear_names(tmp_path) == [result.files[0]["file"]] != orphan  # uma saída só, com o nome novo
    assert [r["status"] for r in _control(tmp_path)] == ["success"]
    assert flow().run(DIA).files == ()  # e depois, já processado


def test_run_file_takes_the_raw_name_or_the_output_name(lake, tmp_path):
    _seed(lake)
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake))
    first = flow().run(DIA)
    by_raw = flow().run(DIA, file=RECIBOS["a"])
    assert [(f["change"], f["status"]) for f in by_raw.files] == [("forçado", "success")]
    name = by_raw.files[0]["file"]
    assert name not in [f["file"] for f in first.files] and OUTPUT.match(name)
    by_output = flow().run(DIA, file=name)
    assert by_output.files[0]["change"] == "forçado" and name not in _clear_names(tmp_path)
    assert len(_clear_names(tmp_path)) == 3
    with pytest.raises(PipelineFailed) as caught:
        flow().run(DIA, file=f"Recibo {PERSON} 2.csv")
    assert isinstance(caught.value.cause, UnknownFile) and caught.value.exit_code == 2
    assert not _leaks(str(caught.value)) and not _leaks(caught.value.run_result.format())
    assert all(n in str(caught.value) for n in _clear_names(tmp_path))  # lista os nomes de saída


def test_old_control_is_discarded_and_old_outputs_are_removed(lake, tmp_path, caplog):
    """Controle do formato anterior (nome de origem, como na 2.0, ou token pii- de uma prévia da 2.1): vira novo e a saída antiga sai."""
    _seed(lake, {"a": RECIBOS["a"], "c": "recibo_002.csv"})
    raw = NotaFiscalCsv(datetime(2026, 12, 18))
    clear = tmp_path.joinpath(*CLEAR)
    clear.mkdir(parents=True)
    old_outputs = {RECIBOS["a"]: f"Recibo {PERSON}.parquet", "recibo_002.csv": "pii-abcdefghijkl.parquet"}
    rows = []
    for name, output in old_outputs.items():
        pq.write_table(pa.table({"chave": ["velha"], "valor": [0.0]}), clear / output)
        rows.append({"path": raw.path_by_file(name), "file": name, "date_reference": "2026-12-18",
                     "etag": raw.stat_by_file(name, lake).etag, "status": "success", "rows": 1, "error": None,
                     "output_path": "/".join(CLEAR[2:]) + "/" + output, "processed_at": "2026-12-18T00:00:00Z",
                     "invocation_id": "antigo"})
    control = tmp_path / "lake" / "datalake" / "_control" / "fiscal_nota_clear"
    control.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist(rows), control / "arquivos.parquet")

    with caplog.at_level(logging.WARNING):
        result = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake))().run(DIA)
    assert "formato anterior" in caplog.text and "2 registros descartados" in caplog.text.replace("(s)", "s")
    assert not _leaks(caplog.text)
    assert [(f["change"], f["status"]) for f in result.files] == [("novo", "success"), ("novo", "success")]
    assert all(OUTPUT.match(n) for n in _clear_names(tmp_path)) and len(_clear_names(tmp_path)) == 2
    assert all(f["replaced_output"].endswith("/***.parquet") for f in result.files)  # o nome antigo não sai
    new_rows = _control(tmp_path)
    assert set(new_rows[0]) >= {"source_key", "output_name"} and "file" not in new_rows[0] and "path" not in new_rows[0]
    assert _leaked(tmp_path) == []


def test_without_mask_key_the_each_file_stops_before_reading(lake, tmp_path):
    _seed(lake)
    with pytest.raises(PipelineFailed) as caught:  # o config recebeu mask_key=None
        _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake), mask_key=None)().run(DIA)
    assert isinstance(caught.value.cause, MaskKeyMissing) and not _leaks(str(caught.value))
    assert not (tmp_path / "lake" / "datalake" / "clear").exists()
    assert not (tmp_path / "lake" / "datalake" / "_control").exists()


def test_each_file_with_merge_target_names_files_by_the_target(lake, tmp_path, clock):
    _seed(lake, {"c": "recibo_002.csv"})

    class _ReciboMerge(_ReciboArquivo):
        """Recibos no clear, sem a coluna _arquivo."""

        class Columns:
            CHAVE = Column("chave", str, nullable=False)
            VALOR = Column("valor", float)

    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_ReciboMerge, client=lake, mode=WriteMode.MERGE),
                 name="fiscal_recibo_arquivo_clear")
    result = flow().run(DIA)
    assert [f["file"] for f in result.files] == [f"recibo_arquivo_{_stamp(FIXED)}.parquet"]
    row = _control(tmp_path, "fiscal_recibo_arquivo_clear")[0]
    assert row["output_path"].endswith("/recibo_arquivo.parquet")  # a partição que recebeu as linhas


# ---------------------------------------------------------------------------
# Leitura inteira: _arquivo
# ---------------------------------------------------------------------------
def test_arquivo_is_the_output_name_and_is_stable_across_runs(lake, tmp_path, clock):
    _seed(lake)
    flow = _flow(Source(NotaFiscalCsv, client=lake), Target(_ReciboArquivo, client=lake), name="fiscal_recibo_arquivo_clear")
    flow().run(DIA)
    saved = tmp_path / "lake" / "datalake" / "clear" / "fiscal" / "recibo_arquivo" / "2026" / "12" / "2026.12.18"
    first = pl.read_parquet(saved / "recibo_arquivo.parquet")
    labels = dict(zip(first["chave"], first["_arquivo"], strict=True))
    expected = {f"recibo_arquivo_{_stamp(FIXED + timedelta(microseconds=n))}.parquet" for n in range(3)}
    assert set(labels.values()) == expected
    rows = _control(tmp_path, "fiscal_recibo_arquivo_clear")
    assert {r["output_name"] for r in rows} == expected and all(r["output_path"].endswith("recibo_arquivo.parquet")
                                                              for r in rows)
    later = FIXED + timedelta(days=1)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(FlowBuilder, "output_instant", staticmethod(lambda: later))
        flow().run(DIA)
    again = pl.read_parquet(saved / "recibo_arquivo.parquet")
    assert dict(zip(again["chave"], again["_arquivo"], strict=True)) == labels  # o mesmo arquivo, o mesmo nome
    assert _leaked(tmp_path) == []


def test_reading_source_files_outside_a_pipeline_stops(lake):
    _seed(lake)
    with pytest.raises(Exception, match="fora do FlowBuilder") as caught:
        Source(NotaFiscalCsv).read(DIA, lake, MASK)
    assert not _leaks(str(caught.value))


def test_arquivo_of_a_clear_by_file_entity_is_its_name_or_hidden(lake):
    clear = _NotaClear(datetime(2026, 12, 18))
    frame = pl.DataFrame({"chave": ["a"], "valor": [1.0]})
    clear.write_data_by_file(frame, clear.output_name(FIXED), lake, MASK)
    legacy = clear.path_by_file(f"Recibo {PERSON}.parquet")  # saída antiga, gravada sem a lib
    clear.storage_provider.save_data_buffer(_parquet_bytes(frame), legacy, lake)
    read = Source(_NotaClear).read(DIA, lake, MASK)
    assert sorted(read["_arquivo"]) == sorted(["***", clear.output_name(FIXED)])


def _parquet_bytes(frame: pl.DataFrame) -> bytes:
    import io

    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# AUD-52, AUD-53 e AUD-54
# ---------------------------------------------------------------------------
def test_step_error_in_each_file_keeps_type_step_line_and_output_name(lake, tmp_path, caplog):
    """AUD-37 com o nome da saída: o texto do int() (com o nome e o CPF) não vai para nada gravado."""
    NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(
        pl.DataFrame({"chave": [f"{PERSON} {CPF_FMT}"], "valor": [1.0]}), f"nota_{'_'.join(BLOCKS)}.csv", lake, MASK)
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake), steps=(_ConverteChave,))
    with caplog.at_level(logging.DEBUG, logger="daedalus.verbose"), pytest.raises(PipelineFailed) as caught:
        flow().run(DIA)
    record = caught.value.run_result.files[0]
    assert OUTPUT.match(record["file"])
    error = record["error"]
    assert f"_ConverteChave: ValueError no arquivo {record['file']} (test_output_names.py:" in error
    assert "rode com --verbose" in error and not _leaks(error) and not _leaks(str(caught.value))
    assert [r["error"] for r in _control(tmp_path)] == [error]
    assert _leaked(tmp_path) == []
    verbose = [r.getMessage() for r in caplog.records if r.name == "daedalus.verbose"]
    assert any("invalid literal for int()" in v and PERSON in v for v in verbose)


def test_step_error_reading_the_whole_raw_keeps_no_value(lake, tmp_path):
    """AUD-53: o mesmo fechamento quando a fonte do raw é lida inteira (não arquivo a arquivo)."""
    _seed(lake, {f"{PERSON} {CPF_FMT}": "recibo_002.csv"})  # o nome na chave, coluna de texto não pessoal
    flow = _flow(Source(NotaFiscalCsv, client=lake), Target(_ReciboArquivo, client=lake), steps=(_ConverteChave,),
                 name="fiscal_recibo_arquivo_clear", run_results_dir=tmp_path / "run_results")
    with pytest.raises(PipelineFailed) as caught:
        flow().run(DIA)
    assert (tmp_path / "run_results" / "run_results.json").is_file()
    error = caught.value.run_result.error
    assert "ValueError com dado do raw (notas) (test_output_names.py:" in error and "rode com --verbose" in error
    assert not _leaks(error) and not _leaks(str(caught.value)) and not _leaks(caught.value.run_result.format())
    assert _leaked(tmp_path) == []  # run_results.json incluso


def test_run_failure_carries_no_exception_chain(lake, tmp_path, monkeypatch):
    """AUD-52: o traceback que a plataforma grava (main() → run()) não traz a exceção com o nome de origem."""
    _seed(lake)
    secret = f"/lake/raw/fiscal/nota_fiscal/2026/12/2026.12.18/Recibo {PERSON}.csv"

    def denied(self, file_name, storage_client=None, mask_key=None):
        raise PermissionError(13, "Permission denied", secret)

    monkeypatch.setattr(NotaFiscalCsv, "read_data_by_file", denied)
    flow = _flow(Source(NotaFiscalCsv, client=lake), Target(_ReciboArquivo, client=lake), name="fiscal_recibo_arquivo_clear")

    def main(date_reference):  # o main() gerado: Flow(Config(lake=..., mask_key=..., logger=...)).run(data)
        return flow().run(date_reference)

    with pytest.raises(PipelineFailed) as caught:
        main(DIA)
    text = "".join(traceback.format_exception(caught.value))
    assert "PermissionError" in text and "Ficticia" not in text and not _leaks(text)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    assert isinstance(caught.value.cause, SourceReadError)
    assert isinstance(caught.value.cause.cause, PermissionError)  # a original fica no atributo (--verbose)
    assert caught.value.cause.__cause__ is None


def test_connection_config_error_is_not_hidden_as_read_error(lake, tmp_path, monkeypatch):
    """
    AUD-54: erro de configuração da conexão sai com o texto e a correção dele, não como SourceReadError.
    Quem monta o cliente é o main; um cliente que só busca a credencial na primeira leitura cai aqui.
    """
    _seed(lake)

    def no_secret(self, file_name, storage_client=None, mask_key=None):
        raise ConfigError("Não consegui ler a variável 'AZURE_APP_CLIENT_SECRET' no cofre (teste). "
                          "Confira a identidade em uso e a permissão de leitura; rode 'daedaluspy doctor'.")

    monkeypatch.setattr(NotaFiscalCsv, "read_data_by_file", no_secret)
    flow = _flow(Source(NotaFiscalCsv, client=lake), Target(_ReciboArquivo, client=lake),
                 name="fiscal_recibo_arquivo_clear")
    with pytest.raises(PipelineFailed) as caught:
        flow().run(DIA)
    assert isinstance(caught.value.cause, ConfigError) and not isinstance(caught.value.cause, SourceReadError)
    assert "AZURE_APP_CLIENT_SECRET" in str(caught.value) and "daedaluspy doctor" in str(caught.value)


def _one_changed_file(lake, value):
    NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(
        pl.DataFrame({"chave": ["a"], "valor": [value]}), RECIBOS["a"], lake, MASK)


def _values(lake):
    entity = _NotaClear(datetime(2026, 12, 18))
    return sorted(float(v) for n in entity.list_files_by_date(lake) for v in entity.read_data_by_file(n, lake, MASK)["valor"])


def test_old_output_that_cannot_be_deleted_is_not_forgotten(lake, tmp_path, monkeypatch):
    """Presa por outro processo, a saída antiga ficaria no lake para sempre, com as linhas repetidas."""
    _one_changed_file(lake, 1.0)
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake))
    flow().run(DIA)
    delete = AzureStorageProvider.delete

    def locked(self, path, client):
        raise PermissionError(32, "em uso")

    monkeypatch.setattr(AzureStorageProvider, "delete", locked)
    for value in (2.0, 3.0):  # duas vezes seguidas: as duas saídas ficam anotadas
        _one_changed_file(lake, value)
        with pytest.raises(PipelineFailed) as failed:
            flow().run(DIA)
        assert "linhas repetidas" in str(failed.value.run_result.files[0]["error"])
    assert _values(lake) == [1.0, 2.0, 3.0]
    monkeypatch.setattr(AzureStorageProvider, "delete", delete)
    assert flow().run(DIA).ok and _values(lake) == [3.0]
    assert flow().run(DIA).files == () and [r["leftover"] for r in _control(tmp_path)] == [None]


def test_failed_file_fixed_at_the_source_runs_even_without_reprocessing(lake, tmp_path):
    class _Falha(_Copia):
        """Falha enquanto o valor for 1.0."""

        def execute(self, data):
            frame = data.read(self.notas)
            if float(frame["valor"][0]) == 1.0:
                raise ValueError("ruim")
            return frame

    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake), steps=(_Falha,),
                 reprocess_changed_files=False)
    _one_changed_file(lake, 1.0)
    with pytest.raises(PipelineFailed):
        flow().run(DIA)
    _one_changed_file(lake, 2.0)
    assert flow().run(DIA).files[0]["status"] == "success" and _values(lake) == [2.0]
    _one_changed_file(lake, 3.0)  # já processado: aqui a opção vale
    assert flow().run(DIA).files[0]["status"] == "skipped_changed" and _values(lake) == [2.0]


@pytest.fixture
def in_use(monkeypatch):
    """Enquanto ``held[0]`` for verdade, nenhum arquivo pode ser apagado."""
    held, delete = [False], AzureStorageProvider.delete

    def maybe(self, path, client):
        if held[0]:
            raise PermissionError(32, "em uso")
        return delete(self, path, client)

    monkeypatch.setattr(AzureStorageProvider, "delete", maybe)
    return held


class _FalhaSePedido(_Copia):
    """Falha quando o teste liga ``broken``."""

    broken = False

    def execute(self, data):
        if type(self).broken:
            raise ValueError("ruim")
        return data.read(self.notas)


@pytest.fixture
def broken(monkeypatch):
    monkeypatch.setattr(_FalhaSePedido, "broken", False)
    return lambda value: monkeypatch.setattr(_FalhaSePedido, "broken", value)


def _renamed(lake, name="recibo_novo.csv"):
    raw = NotaFiscalCsv(datetime(2026, 12, 18))
    raw.storage_provider.delete(raw.path_by_file(RECIBOS["a"]), lake)
    raw.write_data_by_file(pl.DataFrame({"chave": ["a"], "valor": [1.0]}), name, lake, MASK)


def _notas(lake, **options):
    return _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_NotaClear, client=lake),
                 steps=(_FalhaSePedido,), **options)


@pytest.mark.parametrize("change", ["nome", "chave"])
def test_new_key_of_the_same_file_that_fails_first_still_replaces_the_old_output(lake, tmp_path, broken, change):
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    if change == "nome":
        _renamed(lake)
    flow = _notas(lake, mask_key=MASK if change == "nome" else MaskKey("outra-chave-com-mais-de-16", origin="teste"))
    broken(True)
    with pytest.raises(PipelineFailed):
        flow().run(DIA)
    broken(False)
    assert flow().run(DIA).ok and _values(lake) == [1.0]
    assert [r["status"] for r in _control(tmp_path)] == ["success"]


def test_old_output_is_remembered_when_the_storage_fails_after_the_write(lake, tmp_path, monkeypatch):
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    exists = AzureStorageProvider.exists

    def denied(self, path, client):
        if path.endswith(f"{PERSON}.parquet"):
            raise StoragePermissionError(f"Sem permissão para conferir em {path}")
        return exists(self, path, client)

    monkeypatch.setattr(AzureStorageProvider, "exists", denied)
    _one_changed_file(lake, 2.0)
    with pytest.raises(PipelineFailed):
        _notas(lake)().run(DIA)
    assert _leaked(tmp_path) == []  # o caminho da saída da 2.0 tem o nome de origem
    monkeypatch.setattr(AzureStorageProvider, "exists", exists)
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0]


def test_source_name_the_target_storage_refuses_has_no_old_output(lake, monkeypatch):
    def refuse(self, path, client):
        if path.endswith(f"{PERSON}.parquet"):
            raise StorageError(f"Caminho inválido para stage: {path!r}")
        return False

    _one_changed_file(lake, 1.0)
    monkeypatch.setattr(EachFileRun, "_taken_names", lambda self, ledger, item, taken: set())
    monkeypatch.setattr(AzureStorageProvider, "exists", refuse)
    assert _notas(lake)().run(DIA).ok


def test_leftover_of_a_file_gone_from_the_source_is_still_removed(lake, tmp_path, in_use):
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    _one_changed_file(lake, 2.0)
    in_use[0] = True
    with pytest.raises(PipelineFailed):
        _notas(lake)().run(DIA)
    raw = NotaFiscalCsv(datetime(2026, 12, 18))
    (tmp_path / "lake" / "datalake" / raw.path_by_file(RECIBOS["a"])).unlink()
    with pytest.raises(PipelineFailed) as failed:
        _notas(lake)().run(DIA)
    assert failed.value.run_result.files[0]["change"] == "fora da origem"
    in_use[0] = False
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0]


def test_save_that_writes_and_then_fails_leaves_no_second_output(lake, monkeypatch):
    _one_changed_file(lake, 1.0)
    save = FlowBuilder.save

    def late_failure(self, **options):
        save(self, **options)
        raise TimeoutError("sem resposta")

    with monkeypatch.context() as patch:
        patch.setattr(FlowBuilder, "save", late_failure)
        with pytest.raises(PipelineFailed):
            _notas(lake)().run(DIA)
    assert _notas(lake)().run(DIA).ok and _values(lake) == [1.0]


def test_merge_target_with_a_new_filename_keeps_the_old_partition(lake, tmp_path):
    """A partição do MERGE tem as linhas de todos os arquivos: não é a saída antiga de um deles."""
    class _Merge(_NotaClear):
        FILE = "notas"

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.filename = type(self).FILE
            self.save_by = SaveByDate(date_reference)
            self.primary_key = ["chave"]

    _seed(lake)
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_Merge, client=lake, mode=WriteMode.MERGE))
    flow().run(DIA)
    old = tmp_path / "lake" / "datalake" / _Merge(datetime(2026, 12, 18)).path_by_date()
    _Merge.FILE = "notas_novas"
    _one_changed_file(lake, 9.0)
    assert flow().run(DIA).ok
    assert pl.read_parquet(old, hive_partitioning=False).height == 3


def test_each_file_with_latest_reads_the_last_day_with_files(lake):
    _one_changed_file(lake, 1.0)  # dia 18
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake, window=Window.latest()), Target(_NotaClear, client=lake))
    assert len(flow().run(date(2026, 12, 21)).files) == 1 and _values(lake) == [1.0]


def _raw_file(tmp_path, name):
    return tmp_path / "lake" / "datalake" / NotaFiscalCsv(datetime(2026, 12, 18)).path_by_file(name)


def test_merge_target_goes_on_after_a_bad_file(lake, tmp_path):
    """O erro do arquivo ruim é o dele, vai para o controle, e os outros são gravados."""
    class _Merge(_NotaClear):
        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.save_by, self.primary_key = SaveByDate(date_reference), ["chave"]

    _seed(lake)
    _raw_file(tmp_path, RECIBOS["b"]).write_text("chave,valor\nb,xx\n", encoding="utf-8")
    flow = _flow(Source.each_file(NotaFiscalCsv, client=lake), Target(_Merge, client=lake, mode=WriteMode.MERGE))
    with pytest.raises(PipelineFailed) as failed:
        flow().run(DIA)
    assert failed.value.exit_code == 3
    assert sorted(f["status"] for f in failed.value.run_result.files) == ["failed", "success", "success"]
    assert sorted(_Merge(datetime(2026, 12, 18)).read_data_by_date(lake, MASK)["chave"]) == ["a", "c"]
    assert sorted(r["status"] for r in _control(tmp_path)) == ["failed", "success", "success"]


def test_file_renamed_twice_with_a_locked_output_leaves_one_output(lake, tmp_path, in_use):
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    _one_changed_file(lake, 2.0)
    in_use[0] = True
    with pytest.raises(PipelineFailed):
        _notas(lake)().run(DIA)
    in_use[0] = False
    _raw_file(tmp_path, RECIBOS["a"]).rename(_raw_file(tmp_path, "nota_b.csv"))
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0] and len(_control(tmp_path)) == 1
    _raw_file(tmp_path, "nota_b.csv").rename(_raw_file(tmp_path, "nota_c.csv"))
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0] and len(_control(tmp_path)) == 1


def test_two_equal_files_with_a_new_mask_key_leave_two_outputs(lake, tmp_path):
    for name in ("nota_a.csv", "nota_b.csv"):
        NotaFiscalCsv(datetime(2026, 12, 18)).write_data_by_file(pl.DataFrame({"chave": ["a"], "valor": [1.0]}), name, lake, MASK)
    _notas(lake)().run(DIA)
    _notas(lake, mask_key=MaskKey("outra-chave-com-mais-de-16", origin="teste"))().run(DIA)
    assert _values(lake) == [1.0, 1.0] and len(_control(tmp_path)) == 2


@pytest.mark.parametrize("reprocess", [True, False])
def test_same_entity_by_file_and_whole_keeps_the_control(lake, tmp_path, reprocess):
    """A leitura inteira ao lado gravava por cima do registro de cada arquivo, e o run seguinte os via como alterados."""
    class _Compara(_Copia):
        def __init__(self, notas, historico):
            ProcessStep.__init__(self, reads=[notas, historico])
            self.notas, self.historico = notas, historico

        def execute(self, data):
            data.read(self.historico)
            return data.read(self.notas)

    def run():
        config = PipelineConfig(name="fiscal_nota_clear", logger=recording_logger(), success_message="Success: teste.",
                                error_message="Error: teste.", mask_key=MASK)
        config.notas = Source.each_file(NotaFiscalCsv, client=lake)
        config.historico = Source(NotaFiscalCsv, client=lake, window=Window.days(3), optional=True)
        config.target = Target(_NotaClear, client=lake)
        return FlowBuilder(config, steps=[_Compara(config.notas, config.historico)], stop_on_file_error=False,
                           reprocess_changed_files=reprocess).run(DIA)

    _seed(lake)
    assert len(run().files) == 3
    assert run().files == () and len(_values(lake)) == 3


def test_crash_after_the_write_and_file_gone_leaves_one_output(lake, tmp_path, monkeypatch):
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    _one_changed_file(lake, 2.0)

    def stop(self, item, paths):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(EachFileRun, "_remove_outputs", stop)
        with pytest.raises(KeyboardInterrupt):
            _notas(lake)().run(DIA)
    _raw_file(tmp_path, RECIBOS["a"]).unlink()
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0]  # a corrigida já está no controle
    _one_changed_file(lake, 3.0)  # voltou, com outro conteúdo
    assert _notas(lake, reprocess_changed_files=True)().run(DIA).ok and _values(lake) == [3.0]


@pytest.mark.parametrize("failure", [KeyboardInterrupt(), ConnectionError("x")], ids=["queda", "rede"])
@pytest.mark.parametrize("old_control", [False, True], ids=["controle de agora", "controle de antes"])
def test_crash_after_the_old_output_is_gone_keeps_the_last_one(lake, tmp_path, monkeypatch, failure, old_control):
    """Era: a saída antiga já tinha sido apagada, e o run seguinte apagava também a nova. O alvo ficava vazio, com exit 0."""
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    _one_changed_file(lake, 2.0)
    real_record, real_ahead = FileLedger.record, EachFileRun._write_ahead

    def crash(self, record, *args, **kwargs):
        if record.status == "success":
            raise failure
        return real_record(self, record, *args, **kwargs)

    def once(self, *args):
        return None if len(args) == 8 else real_ahead(self, *args)

    with monkeypatch.context() as patch:
        patch.setattr(FileLedger, "record", crash)
        if old_control:
            patch.setattr(EachFileRun, "_write_ahead", once)
        with pytest.raises((KeyboardInterrupt, PipelineFailed)):
            _notas(lake, reprocess_changed_files=True)().run(DIA)
    assert _values(lake) == [2.0]
    _raw_file(tmp_path, RECIBOS["a"]).unlink()
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0]
    assert _notas(lake)().run(DIA).ok and _values(lake) == [2.0]
    [row] = _control(tmp_path)
    assert row["status"] == "success" and row["output_path"].endswith("/" + _clear_names(tmp_path)[0])


def test_retry_that_fails_after_a_crash_keeps_the_last_output(lake, tmp_path, monkeypatch, broken):
    _one_changed_file(lake, 1.0)
    _notas(lake)().run(DIA)
    _one_changed_file(lake, 2.0)
    real_record = FileLedger.record

    def crash(self, record, *args, **kwargs):
        if record.status == "success":
            raise KeyboardInterrupt
        return real_record(self, record, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(FileLedger, "record", crash)
        with pytest.raises(KeyboardInterrupt):
            _notas(lake, reprocess_changed_files=True)().run(DIA)
    broken(True)
    with pytest.raises(PipelineFailed):
        _notas(lake)().run(DIA)
    assert _values(lake) == [2.0]
