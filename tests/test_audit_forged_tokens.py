"""
``audit lake`` confere o valor pelo rodapé, não só o marcador (AUD-23).

Um Parquet no clear com ``daedalus.masked``, ``daedalus.mask_key`` e ``daedalus.mask_format=h1``
forjados e o CPF aberto passava sem achado: o audit só olhava o marcador. Agora o min e o max de
cada row group (estatísticas do rodapé) têm de ter a forma da máscara do contrato (LAKE-10); sem
estatística, a coluna não é verificável (LAKE-11). Com a chave, o verificador do token também é
conferido, o que pega hash sem sal no formato ``h1:``. Só metadado: nenhuma linha é lida e nenhum
valor sai no achado. Dados fictícios (CPF com dígito calculado, e-mail em example.com).
"""
from __future__ import annotations

import hashlib
import io
import json
import sys
from datetime import date, datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daedaluspy.governance.audit import TAIL_BYTES, LakeAudit, TokenVerifier
from daedaluspy.lib_template.data import base as template_storage
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
)
from daedaluspy.lib_template.governance import LGPD, Category, Mask, MaskKey, Personal, Purpose
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import copy_example, cpf
from tests.test_example_vendas import MASK_KEY, PIPELINE, seed

KEY = "chave-de-teste-aud23-com-16+"
DIA = datetime(2026, 12, 14)
CPF_ABERTO = cpf("271828182")
CPF_OUTRO = cpf("161803398")
EMAIL_ABERTO = "titular.aud23@example.com"
SAUDE_ABERTA = "diagnóstico fictício aud23"
NOME_ABERTO = "Canarina Rodapé-Aberto"
COBRANCA = Purpose("Cobrar o cliente", legal_basis=LGPD.CONTRATO)
ABERTOS = (CPF_ABERTO, cpf("271828182", formatted=True), CPF_OUTRO, EMAIL_ABERTO, SAUDE_ABERTA, NOME_ABERTO)


class PedidoTitular(BaseEntity):
    """Pedido com o titular (clear): CPF em HMAC, e-mail em PARTIAL, saúde em REDACT."""

    root = "."

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
        EMAIL = Column("email", str, personal=Personal(Category.CONTACT, purposes=[COBRANCA], mask=Mask.PARTIAL))
        SAUDE = Column("saude", str, personal=Personal(Category.SENSITIVE_HEALTH, purposes=[COBRANCA]))
        UF = Column("uf", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "pedido_titular"
        self.filename = "pedido_titular"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = LocalStorageProvider(PedidoTitular.root, container="datalake")
        self.save_by = SaveByDate(date_reference)


MASK = MaskKey(KEY, origin="teste")  # recebida por parâmetro, como o MaskConfig entrega


@pytest.fixture
def lake(tmp_path):
    PedidoTitular.root = str(tmp_path)
    return PedidoTitular.sample().storage_provider.client()


def _frame(**overrides) -> pd.DataFrame:
    data = {
        "id": [1, 2, 3], "cpf": [CPF_ABERTO, CPF_OUTRO, None], "email": [EMAIL_ABERTO, None, "b@example.com"],
        "saude": [SAUDE_ABERTA, SAUDE_ABERTA, None], "uf": ["SP", "BA", "MG"],
    }
    data.update(overrides)
    return pd.DataFrame(data)


FORMAT_H1 = {M.PARQUET_TOKEN_FORMAT_METADATA_KEY: b"h1"}
MARKER = {"cpf": "hmac", "email": "partial", "saude": "redact"}


def _forge(lake, frame: pd.DataFrame, masked=None, key_id: str = "", extra=None, **write) -> str:
    """Parquet gravado sem a lib, com o marcador, a chave e o formato forjados (como no achado)."""
    table = pa.Table.from_pandas(frame, preserve_index=False)
    metadata = dict(table.schema.metadata or {})
    metadata[M.PARQUET_METADATA_KEY] = json.dumps(MARKER if masked is None else masked).encode("utf-8")
    metadata[M.PARQUET_KEY_ID_METADATA_KEY] = (key_id or M.key_id(KEY.encode())).encode("utf-8")
    metadata.update(FORMAT_H1 if extra is None else extra)
    buffer = io.BytesIO()
    pq.write_table(table.replace_schema_metadata(metadata), buffer, **write)
    path = PedidoTitular(DIA).path_by_date()
    lake.write_bytes(path, buffer.getvalue())
    return path


def _verifier() -> TokenVerifier:
    key = KEY.encode()
    return TokenVerifier(M.key_id(key), lambda value: M.is_token(value, key))


def _audit(lake, verifier=None, client=None):
    verifiers = {"corp": verifier} if verifier is not None else {}
    return LakeAudit([("corp", PedidoTitular(DIA))], lambda _entity: client if client is not None else lake, date(2026, 12, 14),
                     verifiers=verifiers).run()


def _value_findings(report):
    return sorted((f.code, f.severity, f.column) for f in report.findings if f.code in ("LAKE-10", "LAKE-11"))


def _assert_no_value(text: str) -> None:
    for value in ABERTOS:
        assert value not in text, "o achado mostrou o valor"


# ---------------------------------------------------------------------------
# o que a lib grava passa; o que foi forjado não
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("with_key", [False, True])
def test_partition_written_by_the_lib_has_no_value_finding(lake, with_key):
    PedidoTitular(DIA).write_data_by_date(_frame(), lake, MASK)
    report = _audit(lake, _verifier() if with_key else None)
    assert _value_findings(report) == [] and report.errors == 0
    assert report.token_verifier == ({"corp": M.key_id(KEY.encode())} if with_key else {})


def test_forged_marker_key_and_format_with_open_values_is_error(lake):
    """O cenário do achado: marcador, chave e h1 certos, valores abertos. Cada coluna vira LAKE-10."""
    path = _forge(lake, _frame())
    report = _audit(lake)
    assert _value_findings(report) == [("LAKE-10", "error", "cpf"), ("LAKE-10", "error", "email"),
                                       ("LAKE-10", "error", "saude")]
    assert {f.path for f in report.findings if f.code == "LAKE-10"} == {path}
    text = json.dumps(report.to_dict(), ensure_ascii=False) + "\n".join(f.format() for f in report.findings)
    _assert_no_value(text)
    assert "forma da máscara hmac" in text and "o valor não é mostrado" in text


def test_one_open_value_among_masked_ones_becomes_min_or_max(lake):
    """Um CPF aberto no meio de tokens válidos: dígito vem antes de 'h' e vira o min."""
    key = KEY.encode()
    tokens = [M.hmac_token(CPF_OUTRO, key, Category.IDENTIFIER), CPF_ABERTO, M.hmac_token("x", key)]
    emails = ["a***@example.com", "b***@example.com", EMAIL_ABERTO]  # 't' depois de 'b': o aberto vira o max
    _forge(lake, _frame(cpf=tokens, email=emails, saude=["***", "***", None]))
    assert _value_findings(_audit(lake, _verifier())) == [("LAKE-10", "error", "cpf"), ("LAKE-10", "error", "email")]


def test_unsalted_hash_in_token_shape_needs_the_key(lake):
    """``h1:`` + sha256 sem sal tem a forma do token; só o verificador, com a chave, acusa."""
    fake = ["h1:" + hashlib.sha256(v.encode()).hexdigest() + "0" * 16 for v in (CPF_ABERTO, CPF_OUTRO)]
    _forge(lake, _frame(cpf=fake + [None], email=["a***@example.com", None, None], saude=["***", None, None]))
    assert _value_findings(_audit(lake)) == []  # sem chave: só a forma, que confere
    with_key = _audit(lake, _verifier())
    assert _value_findings(with_key) == [("LAKE-10", "error", "cpf")]
    finding = next(f for f in with_key.findings if f.code == "LAKE-10")
    assert "não confere com a chave" in finding.message and fake[0] not in finding.message


def test_tokens_of_another_key_are_not_checked_against_this_one(lake):
    """Token válido de outra chave (rotação): a forma confere; o verificador não se aplica (LAKE-06 cuida)."""
    other = b"outra-chave-de-teste-com-16+"
    tokens = [M.hmac_token(CPF_ABERTO, other, Category.IDENTIFIER), None, None]
    _forge(lake, _frame(cpf=tokens, email=[None] * 3, saude=[None] * 3), key_id=M.key_id(other))
    assert _value_findings(_audit(lake, _verifier())) == []


def test_without_statistics_the_column_is_unverifiable(lake):
    _forge(lake, _frame(), write_statistics=False)
    report = _audit(lake)
    assert _value_findings(report) == [("LAKE-11", "error", "cpf"), ("LAKE-11", "error", "email"),
                                       ("LAKE-11", "error", "saude")]
    assert all("não é verificável" in f.message for f in report.findings if f.code == "LAKE-11")


@pytest.mark.parametrize("dtype, statistics", [("object", False), ("string", True)])
def test_column_with_only_nulls_has_nothing_to_check(lake, dtype, statistics):
    """Tipo nulo (sem estatística possível) ou texto só com nulos (null_count = linhas): nada a conferir."""
    empty = pd.Series([None] * 3, dtype=dtype)
    _forge(lake, _frame(cpf=empty, email=empty, saude=empty), write_statistics=statistics)
    assert _value_findings(_audit(lake)) == []


def test_number_in_a_personal_column_is_never_a_mask(lake):
    """CPF gravado como inteiro com o marcador 'hmac': o min/max é número, nunca token."""
    _forge(lake, _frame(cpf=[int(CPF_ABERTO), int(CPF_OUTRO), 0], email=[None] * 3, saude=[None] * 3))
    assert _value_findings(_audit(lake)) == [("LAKE-10", "error", "cpf")]


def test_legacy_tokens_keep_the_lake07_warning_only(lake):
    """Token do formato anterior (64 hex, sem mask_format): forma aceita; o aviso é o LAKE-07."""
    legacy = [hashlib.sha256(f"legado-{i}".encode()).hexdigest() for i in range(3)]
    _forge(lake, _frame(cpf=legacy, email=[None] * 3, saude=[None] * 3), extra={})
    report = _audit(lake, _verifier())
    assert _value_findings(report) == []
    assert any(f.code == "LAKE-07" for f in report.findings)


@pytest.mark.parametrize("marker", [b"{isto nao e json", b"[1, 2]"])
def test_unreadable_marker_is_lake05_not_a_crash(lake, marker):
    table = pa.Table.from_pandas(_frame(), preserve_index=False)
    buffer = io.BytesIO()
    pq.write_table(table.replace_schema_metadata({M.PARQUET_METADATA_KEY: marker}), buffer)
    lake.write_bytes(PedidoTitular(DIA).path_by_date(), buffer.getvalue())
    report = _audit(lake)
    assert sorted(f.column for f in report.findings if f.code == "LAKE-05") == ["cpf", "email", "saude"]


def test_by_range_reads_only_the_footer(lake, tmp_path):
    """Pela leitura por faixa (o caminho da nuvem): o achado sai lendo só o fim do arquivo."""
    from tests.test_metadata_only import metered

    big = _frame(cpf=[CPF_ABERTO] * 30000, email=[EMAIL_ABERTO] * 30000, saude=[SAUDE_ABERTA] * 30000,
                 id=list(range(30000)), uf=["SP"] * 30000)
    path = _forge(lake, big, compression="none", use_dictionary=False)
    size = (tmp_path / "datalake" / path).stat().st_size
    metered_lake = metered(template_storage.LocalContainer)(tmp_path, "datalake")
    report = _audit(lake, client=metered_lake)
    assert _value_findings(report) == [("LAKE-10", "error", "cpf"), ("LAKE-10", "error", "email"),
                                       ("LAKE-10", "error", "saude")]
    assert size > 1 << 20 and metered_lake.bodies == []
    assert 0 < metered_lake.read[path] <= 3 * TAIL_BYTES


# ---------------------------------------------------------------------------
# pela CLI, no exemplo vendas: sai com 3 e não mostra o valor
# ---------------------------------------------------------------------------
@pytest.fixture
def vendas(tmp_path, monkeypatch, cli_runner):
    root = copy_example(tmp_path, monkeypatch, MASK_KEY)
    seed(root)
    result = cli_runner(["run", PIPELINE, "--date", "2026-12-18"], cwd=root)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    yield {"root": root, "lake": tmp_path / "lake" / "datalake"}
    purge_modules("corp_data")
    purge_modules(PIPELINE)


def test_cli_forged_partition_exits_3_without_the_value(vendas, cli_runner):
    good = next((vendas["lake"] / "clear").rglob("2026.12.18/*.parquet"))
    table = pq.read_table(good)
    names = pa.array([NOME_ABERTO] * table.num_rows, pa.string())
    forged = table.set_column(table.schema.get_field_index("nome_cliente"), "nome_cliente", names)
    pq.write_table(forged.replace_schema_metadata(table.schema.metadata), good)  # marcador, chave e h1 de antes

    result = cli_runner(["audit", "lake", "--date", "2026-12-18", "--json"], cwd=vendas["root"])
    assert result["returncode"] == 3, result["stdout"] + result["stderr"]
    data = json.loads(result["stdout"])["data"]
    found = [f for f in data["findings"] if f["code"] == "LAKE-10"]
    assert [(f["entity"], f["column"], f["severity"]) for f in found] == [("VendaCliente", "nome_cliente", "error")]
    assert data["summary"]["token_verifier"] == {"corp_data": M.key_id(MASK_KEY.encode())}
    saved = (vendas["root"] / ".daedaluspy" / "audit_lake.json").read_text(encoding="utf-8")
    text = cli_runner(["audit", "lake", "--date", "2026-12-18"], cwd=vendas["root"])
    assert text["returncode"] == 3 and "LAKE-10" in text["stdout"]
    assert "forma e verificador conferidos com a chave" in text["stdout"]
    for output in (result["stdout"], result["stderr"], saved, text["stdout"], text["stderr"]):
        assert NOME_ABERTO not in output


def test_cli_without_the_key_checks_only_the_shape_and_says_so(vendas, cli_runner, monkeypatch):
    monkeypatch.delenv(M.MASK_KEY_ENV)
    result = cli_runner(["audit", "lake", "--date", "2026-12-18"], cwd=vendas["root"])
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    assert ("só a forma conferida, sem o verificador: chave da máscara indisponível (nem cofre nem DATA_MASK_KEY em dev)"
            in result["stdout"])
    data = json.loads(cli_runner(["audit", "lake", "--date", "2026-12-18", "--json"], cwd=vendas["root"])["stdout"])
    assert data["data"]["summary"]["token_verifier"] == {"corp_data": None}


def test_cli_summary_validates_against_schema(vendas, cli_runner):
    import jsonschema

    from daedaluspy.project.artifacts import load_schema

    result = cli_runner(["audit", "lake", "--date", "2026-12-18", "--json"], cwd=vendas["root"])
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    jsonschema.validate(json.loads(result["stdout"])["data"], load_schema("audit_lake"))
    assert "corp_data" in sys.modules  # a lib do exemplo foi importada pelo audit (a fixture limpa)
