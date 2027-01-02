"""Base da entidade da lib gerada (``lib_template/data/base/``), testada importando direto."""
from datetime import date, datetime
from decimal import Decimal as PyDecimal

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    Decimal,
    EntityDeclarationError,
    HandlerFactory,
    LayoutError,
    LocalStorageProvider,
    SaveByDate,
    SaveByDatetime,
    SaveByDatetimeLegacy,
    SaveByFile,
    SaveBySufix,
    StorageClientError,
    StorageNotFound,
    rules,
)
from daedaluspy.lib_template.governance import Classification
from daedaluspy.lib_template.governance.masks import MASKED_ATTR
from daedaluspy.lib_template.tools.frames import frame_attrs
from tests.frame_helpers import put
from tests.lib_fixtures import (
    MASK,
    Cliente,
    ClienteAntigo,
    FechamentoMensal,
    NotaFiscalCsv,
    PedidoVenda,
    PosicaoEstoque,
    VendaCliente,
)

DIA = datetime(2026, 12, 18, 9, 5)


@pytest.fixture
def lake(tmp_path):
    return LocalStorageProvider(tmp_path / "lake", "datalake").client()


class TestPaths:
    def test_save_by_date(self):
        venda = VendaCliente(date_reference=DIA)
        assert venda.path_by_date() == "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet"
        assert venda._build_path_by_date() == venda.path_by_date()

    def test_save_by_datetime_zero_padded(self):
        assert PosicaoEstoque(date_reference=DIA).path_by_datetime() == (
            "raw/estoque/posicao/2026/12/2026.12.18/09.05_posicao_estoque.csv"
        )

    def test_save_by_sufix(self):
        assert FechamentoMensal(path_sufix="2026_12").path_by_sufix() == (
            "model/financeiro/fechamento/2026_12/fechamento.parquet"
        )

    def test_save_by_file(self):
        nota = NotaFiscalCsv(date_reference=DIA)
        assert nota.path_by_file("nfe_000123.csv") == "raw/fiscal/nota_fiscal/2026/12/2026.12.18/nfe_000123.csv"

    def test_legacy_datetime_name(self):
        assert SaveByDatetimeLegacy(DIA).file_name("venda", "csv") == "9.5venda.csv"

    def test_other_layout_raises(self):
        venda = VendaCliente(date_reference=DIA)
        with pytest.raises(LayoutError, match="SaveByDate"):
            venda.path_by_datetime()
        with pytest.raises(LayoutError):
            venda.write_data_by_sufix(pl.DataFrame(), None, MASK)

    def test_uri_uses_client(self, lake):
        uri = VendaCliente(date_reference=DIA).uri_by_date(lake)
        assert uri.startswith("file://") and uri.endswith("/datalake/clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet")

    def test_layout_and_doc(self):
        venda = VendaCliente(date_reference=DIA)
        assert venda.layout() == "clear/vendas/venda_cliente/{yyyy}/{mm}/{yyyy}.{mm}.{dd}/venda_cliente.parquet"
        doc = venda.path_doc()
        assert "Grava por data (SaveByDate) no container datalake:" in doc
        assert "clear/vendas/venda_cliente/AAAA/MM/AAAA.MM.DD/venda_cliente.parquet" in doc
        assert "exemplo 2026-12-18: clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet" in doc


class TestDeclaration:
    def test_save_by_requires_value(self):
        with pytest.raises(EntityDeclarationError, match="date_reference"):
            SaveByDate(None)
        with pytest.raises(EntityDeclarationError, match="path_sufix"):
            SaveBySufix("")

    def test_entity_requires_date(self):
        with pytest.raises(EntityDeclarationError):
            VendaCliente(date_reference=None)

    @pytest.mark.parametrize("prefix", ["/vendas", "vendas/", "Vendas", "vendas cliente", "vendás"])
    def test_path_prefix_snake_case(self, prefix):
        class Ruim(BaseEntity):
            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = prefix
                self.filename = "ruim"
                self.file_handler = HandlerFactory.get_file_handler("csv")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByDate(date_reference)

        with pytest.raises(EntityDeclarationError, match="path_prefix"):
            Ruim(DIA)

    def test_filename_without_extension(self):
        class Ruim(BaseEntity):
            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = "x"
                self.filename = "ruim.csv"
                self.file_handler = HandlerFactory.get_file_handler("csv")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByDate(date_reference)

        with pytest.raises(EntityDeclarationError, match="filename"):
            Ruim(DIA)

    def test_clear_must_be_parquet(self):
        class Ruim(BaseEntity):
            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.CLEAR
                self.path_prefix = "x"
                self.filename = "x"
                self.file_handler = HandlerFactory.get_file_handler("csv")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByDate(date_reference)

        with pytest.raises(EntityDeclarationError, match="Parquet"):
            Ruim(DIA)

    def test_duplicate_column_fails_on_import(self):
        with pytest.raises(EntityDeclarationError, match="declarada"):
            class Ruim(BaseEntity):
                class Columns:
                    A = Column("a", int)
                    B = Column("a", str)

    def test_column_rejects_unknown_type(self):
        with pytest.raises(EntityDeclarationError, match="tipo"):
            Column("x", list)

    def test_primary_key_must_be_declared(self):
        class Ruim(BaseEntity):
            class Columns:
                A = Column("a", int)

            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = "x"
                self.filename = "x"
                self.file_handler = HandlerFactory.get_file_handler("csv")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByDate(date_reference)
                self.primary_key = ("b",)

        with pytest.raises(EntityDeclarationError, match="primary_key"):
            Ruim(DIA)

    def test_column_is_str(self):
        assert VendaCliente.Columns.VALOR == "valor"
        assert VendaCliente.Columns.CLIENTE_ID.entity_name == "VendaCliente"
        assert VendaCliente.Columns.CLIENTE_ID.describe()["references"] == {"entity": "Cliente", "column": "id_cliente"}
        df = pl.DataFrame({"valor": [1]})
        assert df[VendaCliente.Columns.VALOR].to_list() == [1]

    def test_describe_and_classification(self):
        info = Cliente.sample().describe()
        assert info["tier"] == "raw" and info["save_by"] == "SaveByDate"
        assert info["pii_columns"] == ["cpf", "nome", "email"]
        assert info["primary_key"] == ["id_cliente"]
        assert Cliente.sample().classification is Classification.CONFIDENTIAL
        assert PedidoVenda.sample().classification is Classification.INTERNAL


class TestReadWrite:
    def test_roundtrip_masks_personal(self, lake):
        cliente = Cliente(date_reference=DIA)
        original = Cliente.fake(rows=5, seed=1)
        path = cliente.write_data_by_date(original, lake, MASK)
        assert path == "raw/cliente/2026/12/2026.12.18/cliente.csv"
        lido = cliente.read_data_by_date(lake, MASK)
        assert lido[Cliente.Columns.ID_CLIENTE].to_list() == [1, 2, 3, 4, 5]
        assert not set(lido["cpf"]) & set(original["cpf"])
        assert lido["cpf"].str.contains(r"^h1:[0-9a-f]{80}$").all()
        assert frame_attrs(lido)[MASKED_ATTR] == {"cpf": "hmac", "nome": "hmac", "email": "hmac"}
        assert cliente.validate(lido).ok

    def test_cpf_keeps_leading_zero_in_csv(self, lake):
        cliente = Cliente(date_reference=DIA)
        df = put(Cliente.fake(rows=1, seed=1), cpf="00000000191")
        cliente.write_data_by_date(df, lake, MASK)
        raw = lake.read_bytes(cliente.path_by_date()).decode()
        assert "00000000191" in raw

    def test_read_without_key_fails_closed(self, lake):
        cliente = Cliente(date_reference=DIA)
        cliente.write_data_by_date(Cliente.fake(rows=2, seed=1), lake, MASK)
        from daedaluspy.lib_template.governance.masks import MaskKeyMissing

        with pytest.raises(MaskKeyMissing):
            cliente.read_data_by_date(lake, None)

    def test_clear_write_masks_and_marks_parquet(self, lake):
        venda = VendaCliente(date_reference=DIA)
        df = VendaCliente.fake(rows=4, seed=3)
        df = put(df, valor_liquido=df["valor"].to_list())
        venda.write_data_by_date(df, lake, MASK)
        import io

        import pyarrow.parquet as pq

        table = pq.read_table(io.BytesIO(lake.read_bytes(venda.path_by_date())))
        assert table.schema.metadata[b"daedalus.masked"] == b'{"nome_cliente": "hmac"}'
        tokens = table.column("nome_cliente").to_pylist()
        lido = venda.read_data_by_date(lake, MASK)
        assert lido["nome_cliente"].to_list() == tokens  # não mascara de novo
        assert isinstance(lido["valor"][0], PyDecimal)

    def test_same_token_across_layers(self, lake):
        cliente = Cliente(date_reference=DIA)
        cliente.write_data_by_date(Cliente.fake(rows=3, seed=1), lake, MASK)
        lido = cliente.read_data_by_date(lake, MASK)
        venda = VendaCliente.fake(rows=3, seed=1)
        venda = put(venda, nome_cliente=lido["nome"].to_list())
        venda = put(venda, valor_liquido=venda["valor"].to_list())
        VendaCliente(date_reference=DIA).write_data_by_date(venda, lake, MASK)
        clear = VendaCliente(date_reference=DIA).read_data_by_date(lake, MASK)
        assert sorted(clear["nome_cliente"]) == sorted(lido["nome"])

    def test_primary_key_duplicate_blocks_write(self, lake):
        pedido = PedidoVenda(date_reference=DIA)
        df = PedidoVenda.fake(rows=3, seed=1)
        df = pl.concat([df, df.head(1)])
        with pytest.raises(ContractError, match=r"duplicada em 1 chave \(2 de 4 linhas\)") as info:
            pedido.write_data_by_date(df, lake, MASK)
        assert "Nada foi gravado em raw/vendas/pedido_venda" in str(info.value)
        assert not lake.exists(pedido.path_by_date())

    def test_check_blocks_write(self, lake):
        df = VendaCliente.fake(rows=3, seed=1)
        df = put(df, valor_liquido=(df["valor"] + 1).to_list())
        with pytest.raises(ContractError, match="liquido_nao_passa_bruto"):
            VendaCliente(date_reference=DIA).write_data_by_date(df, lake, MASK)

    def test_conform_refuses_extra_columns_in_clear(self):
        df = put(VendaCliente.fake(rows=2, seed=1), extra=1)
        with pytest.raises(ContractError, match="colunas fora do contrato: extra"):
            VendaCliente(date_reference=DIA).conform(df)

    def test_conform_applies_default_and_order(self):
        df = PedidoVenda.fake(rows=2, seed=1).drop(["desconto"])
        df = df[list(reversed(df.columns))]
        out = PedidoVenda(date_reference=DIA).conform(df)
        assert list(out.columns) == PedidoVenda.column_names()
        assert out["desconto"].to_list() == [PyDecimal("0.00"), PyDecimal("0.00")]

    def test_conform_missing_column(self):
        df = PedidoVenda.fake(rows=2, seed=1).drop(["status"])
        with pytest.raises(ContractError, match="coluna 'status'"):
            PedidoVenda(date_reference=DIA).conform(df)

    def test_conform_type_error(self):
        df = put(PedidoVenda.fake(rows=2, seed=1), item=["um", "dois"])
        with pytest.raises(ContractError, match="2 de 2 linhas não convertem para int") as caught:
            PedidoVenda(date_reference=DIA).conform(df)
        assert "um" not in str(caught.value).replace("de um", "") and "dois" not in str(caught.value)  # AUD-44

    def test_storage_client_container_checked(self, tmp_path):
        outro = LocalStorageProvider(tmp_path, container="outro").client()
        with pytest.raises(StorageClientError, match="container 'outro'"):
            PedidoVenda(date_reference=DIA).write_data_by_date(PedidoVenda.fake(rows=1), outro, MASK)
        with pytest.raises(StorageClientError):
            PedidoVenda(date_reference=DIA).read_data_by_date(None, MASK)

    def test_missing_file_raises_not_found(self, lake):
        with pytest.raises(StorageNotFound):
            PedidoVenda(date_reference=DIA).read_data_by_date(lake, MASK)

    def test_by_file_and_listing(self, lake):
        nota = NotaFiscalCsv(date_reference=DIA)
        nota.write_data_by_file(pl.DataFrame({"chave": ["a"], "valor": [1.0]}), "nfe_1.csv", lake, MASK)
        nota.write_data_by_file(pl.DataFrame({"chave": ["b"], "valor": [2.0]}), "nfe_2.csv", lake, MASK)
        assert nota.list_files_by_date(lake) == ["nfe_1.csv", "nfe_2.csv"]
        assert nota.read_data_by_file("nfe_2.csv", lake, MASK)["chave"].to_list() == ["b"]

    def test_by_datetime_and_sufix(self, lake):
        posicao = PosicaoEstoque(date_reference=DIA)
        posicao.write_data_by_datetime(pl.DataFrame({"sku": ["x"], "quantidade": [3]}), lake, MASK)
        assert posicao.read_data_by_datetime(lake, MASK)["quantidade"].to_list() == [3]
        fechamento = FechamentoMensal(path_sufix="2026_12")
        fechamento.write_data_by_sufix(pl.DataFrame({"mes": ["2026-12"], "total": [10.5]}), lake, MASK)
        assert fechamento.read_data_by_sufix(lake, MASK)["total"].to_list() == [10.5]


class TestValidate:
    def test_report_has_rule_rows_and_masked_sample(self):
        df = Cliente.fake(rows=4, seed=1)
        df[1, "email"] = "sem-arroba"
        df[2, "uf"] = "sp"
        report = Cliente(date_reference=DIA).validate(df)
        assert not report.ok
        failed = {(r.column, r.rule): r for r in report.errors}
        assert failed[("email", "email")].failed_rows == 1
        assert failed[("email", "email")].sample == ({"id_cliente": "2", "email": "***"},)
        assert failed[("uf", "regex('^[A-Z]{2}$')")].failed_rows == 1
        with pytest.raises(ContractError):
            report.raise_for_errors()

    def test_warn_does_not_block(self):
        class Aviso(BaseEntity):
            class Columns:
                X = Column("x", int, rules=[rules.ge(0, severity="warn")])

            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = "aviso"
                self.filename = "aviso"
                self.file_handler = HandlerFactory.get_file_handler("csv")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByDate(date_reference)

        report = Aviso(DIA).validate(pl.DataFrame({"x": [-1, 2]}))
        assert report.ok and len(report.warnings) == 1

    @pytest.mark.parametrize("value, ok", [("529.982.247-25", True), ("52998224725", True), ("11111111111", False), ("123", False)])
    def test_cpf_rule(self, value, ok):
        assert (not rules.cpf().failing(pl.Series([value]))[0]) is ok


class TestFakeAndSchema:
    def test_fake_respects_contract(self):
        for entity in (Cliente, PedidoVenda):
            df = entity.fake(rows=30, seed=7)
            assert len(df) == 30
            assert entity.sample().validate(df).ok

    def test_fake_is_reproducible(self):
        assert_frame_equal(PedidoVenda.fake(rows=5, seed=1), PedidoVenda.fake(rows=5, seed=1))

    def test_schema(self):
        venda = VendaCliente.sample()
        arrow = venda.schema("pyarrow")
        assert str(arrow.field("valor").type) == "decimal128(14, 2)"
        assert venda.schema("pandas")["id_pedido"] == "Int64"
        assert venda.schema()["valor"] == pl.Decimal(14, 2) and venda.schema("polars") == venda.schema()
        with pytest.raises(ValueError):
            venda.schema("duckdb")

    def test_decimal_dtype(self):
        assert Decimal(14, 2).quantize("10.456") == PyDecimal("10.46")
        with pytest.raises(EntityDeclarationError):
            Decimal(0, 2)


class TestLegacyEntity:
    def test_legacy_entity_keeps_old_paths(self, lake):
        antigo = ClienteAntigo()
        assert antigo.is_legacy
        assert antigo.path_by_date() == "raw/cliente_antigo/2026/12/2026.12.18/cliente_antigo.csv"
        assert antigo.path_by_datetime() == "raw/cliente_antigo/2026/12/2026.12.18/9.5cliente_antigo.csv"
        antigo.write_data_by_date(pl.DataFrame({"id": [1], "nome": ["a"]}), lake, MASK)
        assert antigo.read_data_by_date(lake, MASK)["nome"].to_list() == ["a"]

    def test_legacy_sufix_requires_value(self):
        with pytest.raises(ValueError, match="path_sufix"):
            ClienteAntigo().path_by_sufix()

    def test_legacy_provider_without_container_accepts_any_container(self, tmp_path):
        client = LocalStorageProvider(tmp_path, container="qualquer").client()
        ClienteAntigo().write_data_by_date(pl.DataFrame({"id": [1], "nome": ["a"]}), client, MASK)


class TestHandlers:
    def test_handler_factory(self):
        for ext in ("csv", "json", "parquet", "xlsx", "zip", "xml", "pdf"):
            assert HandlerFactory.get_file_handler(ext).extension == ext
        with pytest.raises(ValueError, match="Handler não encontrado"):
            HandlerFactory.get_file_handler("doc")
        assert HandlerFactory.get_storage_provider("azure", container="x").container == "x"

    def test_json_and_binary_roundtrip(self):
        from io import BytesIO

        json_handler = HandlerFactory.get_file_handler("json")
        buffer = BytesIO()
        json_handler.write_data({"a": 1, "d": date(2026, 1, 1)}, buffer)
        assert json_handler.read_data(BytesIO(buffer.getvalue())) == {"a": 1, "d": "2026-01-01"}
        xml = HandlerFactory.get_file_handler("xml")
        buffer = BytesIO()
        xml.write_data(b"<a/>", buffer)
        assert xml.read_data(BytesIO(buffer.getvalue())).read() == b"<a/>"
        with pytest.raises(TypeError):
            xml.write_data(123, BytesIO())

    def test_non_tabular_with_personal_fails_closed(self, lake):
        from daedaluspy.lib_template.governance import Category, Personal

        class Documento(BaseEntity):
            class Columns:
                CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER))

            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = "documento"
                self.filename = "documento"
                self.file_handler = HandlerFactory.get_file_handler("xml")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByDate(date_reference)

        doc = Documento(DIA)
        doc.write_data_by_date(b"<cpf>1</cpf>", lake, MASK)
        from daedaluspy.lib_template.governance.masks import MaskError

        with pytest.raises(MaskError, match="não é tabular"):
            doc.read_data_by_date(lake, MASK)


def test_save_by_file_rejects_path_in_name():
    with pytest.raises(EntityDeclarationError):
        SaveByFile(DIA).file_name("../x.csv", "csv")


def test_datetime_layout_label():
    assert SaveByDatetime(date(2026, 1, 2)).folder() == "2026/01/2026.01.02"


@pytest.mark.parametrize("values, expected", [
    (["123456789012345678", ""], [123456789012345678, None]),
    (["123456789012345678.0", " 7 ", "-3.00", "1e3"], [123456789012345678, 7, -3, 1000]),
    (pl.Series([123456789012345678, "5", None], dtype=pl.Object), [123456789012345678, 5, None]),
])
def test_big_whole_number_is_never_rounded(values, expected):
    from daedaluspy.lib_template.data.base.columns import _convert_series

    assert _convert_series(pl.Series("id", values), Column("id", int)).to_list() == expected


@pytest.mark.parametrize("wrong", ["1.5", "abc", "1e400", "1_000", "99999999999999999999", "inf"])
def test_text_that_is_not_a_whole_number(wrong):
    from daedaluspy.lib_template.data.base.columns import _convert_series

    with pytest.raises((ValueError, OverflowError)):
        _convert_series(pl.Series("id", [wrong, ""]), Column("id", int))


@pytest.mark.parametrize("dtype, default, came, expected", [
    (float, 0.5, pl.Series("x", [1, None]), [1.0, 0.5]),
    (Decimal(18, 2), PyDecimal("0.55"), pl.Series("x", [1, None]), [PyDecimal("1.00"), PyDecimal("0.55")]),
    (Decimal(18, 2), PyDecimal("0.55"), pl.Series("x", ["1.0", None]).cast(pl.Decimal(9, 1)), [PyDecimal("1.00"), PyDecimal("0.55")]),
    (datetime, datetime(2026, 1, 2, 3, 4), pl.Series("x", [date(2026, 1, 1), None]), [datetime(2026, 1, 1), datetime(2026, 1, 2, 3, 4)]),
    (int, 300, pl.Series("x", [1, None], dtype=pl.Int8), [1, 300]),
    (str, "sem", pl.Series("x", ["a", None]), ["a", "sem"]),
    (float, 0.5, pl.Series("x", [float("nan"), 2.0]), [0.5, 2.0]),
    (int, 7, pl.Series("x", ["5", None]), [5, 7]),
    (float, 0.5, pl.Series("x", [None, None]), [0.5, 0.5]),
    (None, 0.5, pl.Series("x", [1, None]), [1.0, 0.5]),
])
@pytest.mark.parametrize("pandas", [False, True])
def test_default_keeps_its_value(dtype, default, came, expected, pandas):
    """O padrão entra no tipo do contrato, e não no tipo que chegou."""
    class Um(BaseEntity):
        """Uma coluna com padrão."""

        class Columns:
            X = Column("x", dtype, default=default)

        def __init__(self, date_reference=None):
            self.data_layer, self.path_prefix, self.filename = DataLayerOptions.RAW, "v", "um"
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.storage_provider = LocalStorageProvider("lake", "c")
            self.save_by = SaveByDate(date_reference)

    frame = pl.DataFrame({"x": came})
    assert Um(date(2026, 1, 1)).conform(frame.to_pandas() if pandas else frame)["x"].to_list() == expected
