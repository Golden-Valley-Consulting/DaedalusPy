"""
A máscara falha fechado (AUD-01, AUD-13): o marcador "já mascarado" é só dica.

O marcador vem de ``attrs`` do DataFrame (que o pandas preserva em ``df["cpf"] = ...``) e do
metadata ``daedalus.masked`` do Parquet (que qualquer um com escrita no lake pode
forjar). Nenhum dos dois basta: a lib confere o valor. Token HMAC só vale se o
verificador bate com a chave carregada; PARTIAL e REDACT são reaplicados (são
idempotentes). O CPF dos testes é fictício, com dígito verificador calculado.
"""
from __future__ import annotations

import hashlib
import hmac
import io
import json
import warnings
from datetime import datetime

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
    rules,
)
from daedaluspy.lib_template.governance import (
    LGPD,
    Category,
    Mask,
    MaskKey,
    Personal,
    Purpose,
)
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.governance.masks import MaskKeyRotation, apply_masks
from daedaluspy.lib_template.tools.frames import frame_attrs, to_pandas, with_attrs
from tests.frame_helpers import dump, put
from tests.governance_helpers import cpf

KEY = "chave-de-teste-com-mais-de-16"
OTHER_KEY = "outra-chave-de-teste-com-16+"
DIA, DIA2 = datetime(2026, 12, 14), datetime(2026, 12, 15)
CPF_ABERTO = cpf("314159265")  # fictício, dígitos calculados
CPF_FORMATADO = cpf("314159265", formatted=True)
EMAIL_ABERTO = "titular.ficticio@exemplo.invalid"
SAUDE_ABERTA = "diagnóstico fictício"
COBRANCA = Purpose("Cobrar o cliente", legal_basis=LGPD.CONTRATO)


class PedidoPessoa(BaseEntity):
    """Pedido com o titular (clear): CPF em HMAC, e-mail em PARTIAL, saúde em REDACT."""

    root = "."

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, rules=[rules.cpf()], personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
        EMAIL = Column("email", str, personal=Personal(Category.CONTACT, purposes=[COBRANCA], mask=Mask.PARTIAL))
        SAUDE = Column("saude", str, personal=Personal(Category.SENSITIVE_HEALTH, purposes=[COBRANCA]))
        UF = Column("uf", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "pedido_pessoa"
        self.filename = "pedido_pessoa"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = LocalStorageProvider(PedidoPessoa.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.primary_key = (self.Columns.ID,)


class PessoaRaw(PedidoPessoa):
    """A mesma pessoa no raw (csv), como a origem entrega (sem regra de formato: a origem manda o que quiser)."""

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
        EMAIL = Column("email", str, personal=Personal(Category.CONTACT, purposes=[COBRANCA], mask=Mask.PARTIAL))
        SAUDE = Column("saude", str, personal=Personal(Category.SENSITIVE_HEALTH, purposes=[COBRANCA]))
        UF = Column("uf", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        super().__init__(date_reference)
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "pessoa"
        self.filename = "pessoa"
        self.file_handler = HandlerFactory.get_file_handler("csv")


MASK = MaskKey(KEY, origin="teste")  # recebida por parâmetro, como o MaskConfig entrega


@pytest.fixture
def lake(tmp_path):
    PedidoPessoa.root = str(tmp_path)
    return PedidoPessoa.sample().storage_provider.client()


def _frame(cpf_value: str = CPF_ABERTO) -> pl.DataFrame:
    return pl.DataFrame({
        "id": [1, 2], "cpf": [cpf_value, CPF_FORMATADO], "email": [EMAIL_ABERTO, None],
        "saude": [SAUDE_ABERTA, SAUDE_ABERTA], "uf": ["SP", "BA"],
    })


def _stored(lake, entity) -> pa.Table:
    """O Parquet como está no lake, sem passar pela lib."""
    return pq.read_table(io.BytesIO(lake.read_bytes(entity.path_by_date())))


def _forge(lake, entity, frame: pl.DataFrame, masked: dict, key_id: str = "") -> None:
    """Grava um Parquet sem a lib, com o marcador "já mascarado" que alguém forjou."""
    table = frame.to_arrow()
    metadata = dict(table.schema.metadata or {})
    metadata[M.PARQUET_METADATA_KEY] = json.dumps(masked).encode("utf-8")
    if key_id:
        metadata[M.PARQUET_KEY_ID_METADATA_KEY] = key_id.encode("utf-8")
    buffer = io.BytesIO()
    pq.write_table(table.replace_schema_metadata(metadata), buffer)
    lake.write_bytes(entity.path_by_date(), buffer.getvalue())


def _open_values() -> tuple:
    return CPF_ABERTO, CPF_FORMATADO, EMAIL_ABERTO, SAUDE_ABERTA


def _assert_no_open(text: str) -> None:
    for value in _open_values():
        assert value not in text, "dado pessoal aberto saiu pela lib"


# ---------------------------------------------------------------------------
# AUD-01, cenário 1: CPF aberto atribuído depois do read e gravado
# ---------------------------------------------------------------------------
class TestMarkerFromAttrs:
    def test_open_cpf_assigned_after_read_is_masked_on_write(self, lake):
        PedidoPessoa(DIA).write_data_by_date(_frame(), lake, MASK)
        df = PedidoPessoa(DIA).read_data_by_date(lake, MASK)
        assert frame_attrs(df)[M.MASKED_ATTR] == {"cpf": "hmac", "email": "partial", "saude": "redact"}
        df = to_pandas(df)  # engine=Engine.PANDAS: a entrada em pandas também é aceita
        df["cpf"] = CPF_ABERTO  # o pandas mantém o attrs dizendo 'hmac'
        df["email"] = EMAIL_ABERTO
        df["saude"] = SAUDE_ABERTA
        PedidoPessoa(DIA2).write_data_by_date(df, lake, MASK)

        stored = _stored(lake, PedidoPessoa(DIA2))
        _assert_no_open(str(stored.to_pylist()))
        back = PedidoPessoa(DIA2).read_data_by_date(lake, MASK)
        _assert_no_open(dump(back))
        assert set(back["cpf"]) == {M.hmac_token(CPF_ABERTO, KEY.encode(), Category.IDENTIFIER)}
        assert set(back["email"]) == {"t***@exemplo.invalid"} and set(back["saude"]) == {M.REDACTED}

    def test_assign_keeps_attrs_and_apply_masks_still_masks(self):
        masked = apply_masks(_frame(), PedidoPessoa, MASK)
        tampered = with_attrs(put(masked, cpf=CPF_ABERTO), frame_attrs(masked))
        assert frame_attrs(tampered)[M.MASKED_ATTR]["cpf"] == "hmac"
        _assert_no_open(dump(apply_masks(tampered, PedidoPessoa, MASK)))

    def test_rules_run_on_open_value_written_over_a_read_frame(self, lake):
        """Com o marcador herdado, a regra de CPF era pulada; agora roda no valor aberto antes da máscara."""
        PedidoPessoa(DIA).write_data_by_date(_frame(), lake, MASK)
        df = PedidoPessoa(DIA).read_data_by_date(lake, MASK)
        df = to_pandas(df)
        df["cpf"] = "111.111.111-12"  # inválido
        entity = PedidoPessoa(DIA2)
        with pytest.raises(Exception) as error:
            entity.write_data_by_date(df, lake, MASK)
        assert type(error.value).__name__ == "ContractError"
        assert "111.111.111-12" not in str(error.value)

    def test_masked_frame_round_trips_without_double_masking(self, lake):
        PedidoPessoa(DIA).write_data_by_date(_frame(), lake, MASK)
        first = PedidoPessoa(DIA).read_data_by_date(lake, MASK)
        PedidoPessoa(DIA2).write_data_by_date(first, lake, MASK)
        again = PedidoPessoa(DIA2).read_data_by_date(lake, MASK)
        assert list(again["cpf"]) == list(first["cpf"])  # MSK-04/05: o token não muda
        assert list(again["email"].fill_null("-")) == list(first["email"].fill_null("-"))


# ---------------------------------------------------------------------------
# AUD-01, cenário 2: Parquet com metadata forjada
# ---------------------------------------------------------------------------
class TestForgedParquet:
    def test_forged_marker_and_key_id_do_not_open_data(self, lake):
        entity = PedidoPessoa(DIA)
        _forge(lake, entity, _frame(), {"cpf": "hmac", "email": "partial", "saude": "redact"},
               key_id=M.key_id(KEY.encode()))
        df = entity.read_data_by_date(lake, MASK)
        _assert_no_open(dump(df))
        assert set(df["cpf"]) == {M.hmac_token(CPF_ABERTO, KEY.encode(), Category.IDENTIFIER)}
        assert df[0, "email"] == "t***@exemplo.invalid" and set(df["saude"]) == {M.REDACTED}

    def test_forged_marker_on_raw_csv_source_is_ignored(self, lake):
        raw = PessoaRaw(DIA)
        raw.write_data_by_date(_frame(), lake, MASK)
        df = raw.read_data_by_date(lake, MASK)
        tampered = put(df, cpf=CPF_ABERTO)
        tampered = with_attrs(tampered, {M.MASKED_ATTR: {"cpf": "hmac"}})
        _assert_no_open(dump(apply_masks(tampered, PessoaRaw, MASK)))

    def test_partial_and_redact_are_reapplied(self, lake):
        entity = PedidoPessoa(DIA)
        _forge(lake, entity, _frame(), {"email": "partial", "saude": "redact"})
        df = entity.read_data_by_date(lake, MASK)
        assert EMAIL_ABERTO not in dump(df) and SAUDE_ABERTA not in dump(df)


# ---------------------------------------------------------------------------
# AUD-13: hash sem sal da origem não passa por token
# ---------------------------------------------------------------------------
class TestTokenFormat:
    def test_unsalted_sha256_from_source_is_masked(self, lake):
        sha = hashlib.sha256(CPF_ABERTO.encode()).hexdigest()
        raw = PessoaRaw(DIA)
        raw.write_data_by_date(put(_frame(), cpf=sha), lake, MASK)
        df = raw.read_data_by_date(lake, MASK)
        assert sha not in dump(df)
        assert set(df["cpf"]) == {M.hmac_token(sha, KEY.encode(), Category.IDENTIFIER)}

    def test_forged_token_shape_without_valid_check_is_masked(self, lake):
        sha = hashlib.sha256(CPF_ABERTO.encode()).hexdigest()
        fake = "h1:" + sha + "0" * 16
        entity = PedidoPessoa(DIA)
        _forge(lake, entity, put(_frame(), cpf=fake), {"cpf": "hmac"}, key_id=M.key_id(KEY.encode()))
        df = entity.read_data_by_date(lake, MASK)
        assert sha not in dump(df)
        assert all(M.is_token(v, KEY.encode()) for v in df["cpf"])

    def test_token_is_prefixed_verifiable_and_deterministic(self):
        token = M.hmac_token(CPF_FORMATADO, KEY.encode(), Category.IDENTIFIER)
        assert token == M.hmac_token(CPF_ABERTO, KEY.encode(), Category.IDENTIFIER)
        assert token.startswith(M.TOKEN_PREFIX) and len(token) == len(M.TOKEN_PREFIX) + 80
        assert M.is_token(token, KEY.encode())
        assert not M.is_token(token, OTHER_KEY.encode())
        assert not M.is_token(token[:-1] + ("0" if token[-1] != "0" else "1"), KEY.encode())
        assert not M.is_token(hashlib.sha256(CPF_ABERTO.encode()).hexdigest(), KEY.encode())

    def test_legacy_token_is_remasked_with_warning(self, lake):
        legacy = hmac.new(KEY.encode(), M.normalize_value(CPF_ABERTO, Category.IDENTIFIER).encode(), hashlib.sha256).hexdigest()
        entity = PedidoPessoa(DIA)
        _forge(lake, entity, put(_frame(), cpf=legacy), {"cpf": "hmac", "email": "partial", "saude": "redact"},
               key_id=M.key_id(KEY.encode()))
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            df = entity.read_data_by_date(lake, MASK)
        assert legacy not in dump(df) and all(M.is_token(v, KEY.encode()) for v in df["cpf"])
        assert any(issubclass(w.category, MaskKeyRotation) for w in caught)

    def test_rotated_key_tokens_are_remasked_not_trusted(self):
        old = apply_masks(_frame(), PedidoPessoa, MASK)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = apply_masks(old, PedidoPessoa, MaskKey(OTHER_KEY, origin="chave nova"))
        assert any(issubclass(w.category, MaskKeyRotation) for w in caught)
        assert all(M.is_token(v, OTHER_KEY.encode()) for v in out["cpf"])
        assert frame_attrs(out)[M.KEY_ATTR] == M.key_id(OTHER_KEY.encode())

    def test_partial_mask_is_idempotent(self):
        for value in ("123.456.789-01", "diana@empresa.com.br", "12.345.678/0001-95", "(11) 98765-4321",
                      "Maria da Silva", "Ana", "@x.com", "1234", "J"):
            once = M.partial_mask(value)
            assert M.partial_mask(once) == once, value

    def test_redacted_value_is_accepted_for_any_mask(self):
        frame = put(_frame(), cpf=M.REDACTED, email=M.REDACTED)
        out = apply_masks(frame, PedidoPessoa, MASK)
        assert set(out["cpf"]) == {M.REDACTED} and set(out["email"]) == {M.REDACTED}
