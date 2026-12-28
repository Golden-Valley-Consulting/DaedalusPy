"""Regressões da revisão de dezembro de 2026: leitura, máscara, storage, retenção e geradores."""
from __future__ import annotations

import json
import subprocess
import sys
import warnings
from datetime import date, datetime, timedelta, timezone
from io import BytesIO

import polars as pl
import pytest

from daedaluspy.generators.service import ServiceGenerator
from daedaluspy.governance.retention import RetentionJob, _read_frame, _serialize
from daedaluspy.lib_template import TEMPLATE_VERSION
from daedaluspy.lib_template.config.config import SynapseConfig, TSQLConfig
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    OneLakeStorageProvider,
    SaveByDate,
    StorageError,
)
from daedaluspy.lib_template.data.base.columns import ContractError, Rule
from daedaluspy.lib_template.data.base.handlers import ParquetParts
from daedaluspy.lib_template.governance import LGPD, Category, Erasure, Mask, MaskKey, Personal, Purpose, Retention
from daedaluspy.lib_template.governance.masks import (
    MaskKeyMissing,
    UndeclaredColumns,
    apply_masks,
    partial_mask,
    shown_column_names,
)
from daedaluspy.pipeline_template.base.config import guarded_text
from tests.governance_helpers import TEMPLATE_LIB

DIA = datetime(2026, 12, 18)
MASK = MaskKey("chave-de-teste-dos-achados", origin="teste")
USO = Purpose("Vender", legal_basis=LGPD.CONTRATO)


class Compra(BaseEntity):
    """Compra de um cliente (raw)."""

    root = "."
    tier = DataLayerOptions.RAW
    extension = "csv"

    class Columns:
        """Uma linha por compra."""

        ID = Column("id", int)
        NOME = Column("nome", str, personal=Personal(Category.CONTACT, purposes=[USO], mask=Mask.REDACT))
        DATA = Column("data", date, date_format="%d/%m/%Y")

    def __init__(self, date_reference: datetime):
        self.data_layer = Compra.tier
        self.path_prefix = self.filename = "compra"
        self.file_handler = HandlerFactory.get_file_handler(Compra.extension)
        self.storage_provider = LocalStorageProvider(Compra.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.retention = Retention(years=5, after=self.Columns.DATA, then=Erasure.DELETE)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setattr(Compra, "root", str(tmp_path))
    return Compra.sample().storage_provider.client()


class TestReading:
    def test_the_docstring_of_columns_is_not_a_column(self):
        assert Compra.column_names() == ["id", "nome", "data"]

    def test_a_date_is_read_in_the_declared_format_or_refused(self, lake):
        path = Compra(DIA).path_by_date()
        lake.write_bytes(path, b"id,nome,data\n1,Ana,01/07/2021\n")
        assert Compra(DIA).read_data_by_date(lake, MASK)["data"].to_list() == [date(2021, 7, 1)]
        lake.write_bytes(path, b"id,nome,data\n1,Ana,07-01-2021\n")
        with pytest.raises(ContractError) as failure:
            Compra(DIA).read_data_by_date(lake, MASK)
        assert "07-01-2021" not in str(failure.value)

    def test_a_file_without_header_is_refused_without_showing_it(self, lake):
        lake.write_bytes(Compra(DIA).path_by_date(), b"1,Joana Prado,01/07/2021\n2,Rui,02/07/2021\n")
        with pytest.raises(ContractError, match="sem cabeçalho") as failure:
            Compra(DIA).read_data_by_date(lake, MASK)
        assert "Joana" not in str(failure.value)

    def test_a_pandas_rule(self):
        rule = Rule("x", "custom", lambda s: s.notna() & (s > 1), engine="pandas")
        assert rule.failing(pl.Series("n", [1, 2, None])).to_list() == [False, True, False]


class TestNoLeak:
    @pytest.mark.parametrize("value", ["fale com ana@example.com", "ana@example.com e bia@example.com"])
    def test_partial_only_opens_a_whole_email(self, value):
        assert partial_mask(value) == "***"

    def test_an_undeclared_json_field(self):
        class SoId(Compra):
            class Columns:
                ID = Column("id", int)

        with pytest.warns(UndeclaredColumns):
            assert apply_masks([{"id": 1, "nome": "Maria", "x": None}], SoId, None) == [{"id": 1, "nome": "***", "x": None}]
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            assert apply_masks({"itens": [{"id": 1}]}, SoId, None) == {"itens": [{"id": 1}]}  # não é um registro do contrato

    def test_names_that_are_values(self):
        assert shown_column_names(["uf", "Joana Prado", "123.456.789-09"]) == ["uf", "(nome 2 escondido)", "(nome 3 escondido)"]

    def test_the_text_of_a_polars_error(self):
        with pytest.raises(pl.exceptions.PolarsError) as failure:
            pl.Series("n", ["Joana Prado"]).cast(pl.Int64)
        assert "Joana" in str(failure.value) and "Joana" not in guarded_text(failure.value, None)

    @pytest.mark.parametrize("weak", [" " * 16, "a" * 32, "abababababababababab"])
    def test_a_weak_key(self, weak):
        with pytest.raises(MaskKeyMissing, match="fraca"):
            MaskKey(weak, origin="teste")


class TestStorage:
    def test_what_an_interrupted_write_left_is_cleaned_after_a_day(self, lake):
        provider, now = Compra(DIA).storage_provider, datetime.now(timezone.utc)
        parts = ParquetParts(provider, lake, "clear/x/x.parquet")
        old, recent = (f"clear/x/x/{now - timedelta(days=d):%Y%m%dT%H%M%S%fZ}/part-0.parquet" for d in (2, 0))
        for path in (old, recent):
            lake.write_bytes(path, b"x")
        folder = f"clear/x/x/{now + timedelta(seconds=1):%Y%m%dT%H%M%S%fZ}"
        lake.write_bytes(f"{folder}/part-0.parquet", b"x")
        parts.publish(folder)
        assert not lake.exists(old) and lake.exists(recent) and parts.paths() == [f"{folder}/part-0.parquet"]

    def test_onelake_by_guid(self):
        guid = "0f8fad5b-d9cb-469f-a165-70867728950e"
        assert OneLakeStorageProvider(workspace=guid, lakehouse=guid).root == f"{guid}/Files"
        with pytest.raises(StorageError, match="GUID"):
            OneLakeStorageProvider(workspace=guid, lakehouse="corp")

    def test_user_assigned_identity_needs_no_password(self, monkeypatch):
        seen = []
        monkeypatch.setattr(TSQLConfig, "_connect", lambda *a, **k: seen.append(a))
        SynapseConfig.from_env({"SYNAPSE_HOST": "h", "SYNAPSE_USER": "client-id",
                                "SYNAPSE_AUTHENTICATION": "ActiveDirectoryMsi"}, "dw")
        assert seen and None in seen[0] and "client-id" in seen[0]


def test_retention_keeps_big_ids_next_to_nulls(lake, monkeypatch):
    monkeypatch.setattr(Compra, "extension", "parquet")
    monkeypatch.setattr(Compra, "tier", DataLayerOptions.CLEAR)
    big = 2**60 + 1
    frame = pl.DataFrame({"id": [big, None, 3], "nome": ["a", "b", "c"],
                          "data": [date(2026, 1, 1), date(2026, 1, 1), date(2010, 1, 1)]})
    Compra(DIA).write_data_by_date(frame, lake, MASK)
    job = RetentionJob([Compra(DIA)], lake, date(2026, 12, 18), TEMPLATE_LIB)
    job.apply()
    left = pl.read_parquet(BytesIO(lake.read_bytes(Compra(DIA).path_by_date())))
    assert left["id"].to_list() == [big, None] and left.schema["id"] == pl.Int64


class TestGenerators:
    def test_service_models_import(self, tmp_path):
        models = [{"name": "x", "type": "int", "default": 1}, {"name": "d", "type": "date"}, {"name": "v", "type": "decimal"}]
        out = ServiceGenerator("Meuerp", "api", models, output_path=tmp_path).generate()
        code = "import meuerp_models as m; print(m.MeuerpModel(d=1, v=2))"
        done = subprocess.run([sys.executable, "-c", code], cwd=out, capture_output=True, text=True, check=False)
        assert done.returncode == 0, done.stderr
        for wrong in ([{"name": "a", "type": "foo"}], [{"name": "a"}, {"name": "a"}]):
            with pytest.raises(Exception, match="não suportado|repetido"):
                ServiceGenerator("Meuerp", "api", wrong)

    def test_one_client_per_container(self, cli_runner, temp_workspace):
        def ok(*command):
            result = cli_runner(list(command))
            assert result["returncode"] == 0, result["stderr"]

        ok("create-lib", "shop")
        for tier, container in (("raw", "bronze"), ("clear", "prata")):
            ok("create-data", "Ped", "--tier", tier, "--cloud", "azure", "--container", container, "--columns", "id:int")
        ok("create-pipeline", "v", "Ped", "--tier", "clear", "--sources", "p=Ped:raw")
        config = (temp_workspace / "v_ped_clear" / "config.py").read_text(encoding="utf-8")
        assert "Source(PedRaw, client=lake_bronze)" in config and "Target(Ped, client=lake_prata" in config
        assert "import Ped as PedRaw" in config
        names = {e["id"] for e in json.loads(cli_runner(["ls", "--json"])["stdout"])["data"]["nodes"]}
        assert {"shop.raw.Ped", "shop.clear.Ped"} <= names

        base = temp_workspace / "shop" / "governance" / "masks.py"
        base.write_text(base.read_text(encoding="utf-8").replace('REDACTED = "***"', 'REDACTED = "xxx"'), encoding="utf-8")
        checked = cli_runner(["check"])
        assert checked["returncode"] == 3 and "governance/masks.py foi editado à mão" in checked["stdout"]

    def test_a_lib_with_another_base_is_refused(self, cli_runner, temp_workspace):
        cli_runner(["create-lib", "shop"])
        base = temp_workspace / "shop" / "data" / "base" / "__init__.py"
        text = base.read_text(encoding="utf-8")
        base.write_text(text.replace(f" v{TEMPLATE_VERSION} ", " v2.1.0 ", 1), encoding="utf-8")
        for command in (["create-pipeline", "v", "Ped", "--tier", "clear"], ["create-lib", "shop", "--force"]):
            result = cli_runner(command)
            assert not result["success"] and "daedaluspy upgrade" in result["stderr"]


@pytest.mark.parametrize("name, personal", [
    ("app_logs_184024_98765432.json", False),  # hora e sorteio do log: 14 dígitos que lembram um telefone
    ("app_logs_113456_78901abc.json", False),
    ("part-00000-11987654-3210-4abc-8def-0123456789ab-c000.snappy.parquet", False),
    ("nfe_52998224725_184024_98765432.json", True),  # o que vem antes do sorteio continua conferido
    ("nfe_529.982.247-25.json", True),
    ("maria@example.com.json", True),
])
def test_random_part_of_a_log_name_is_not_personal_data(name, personal):
    """A auditoria dava LAKE-12 (erro) em 1 de cada 18 logs da própria lib, conforme a hora e o uuid."""
    from daedaluspy.governance.audit import AuditReport, LakeAudit

    report = AuditReport()
    LakeAudit._names(report, "corp_data", [f"logs/vendas/2026/12/2026.12.24/{name}"], {})
    assert [f.code for f in report.findings] == (["LAKE-12"] if personal else [])


@pytest.mark.parametrize("separator, encoding", [(";", "cp1252"), ("|", "latin-1"), ("\t", "utf-8")])
def test_csv_separator_and_encoding_survive_write_read_and_retention(tmp_path, separator, encoding):
    handler = HandlerFactory.get_file_handler("csv", separator=separator, encoding=encoding)

    class Loja(BaseEntity):
        class Columns:
            ID = Column("id", int)
            CIDADE = Column("cidade", str)
            ABERTURA = Column("abertura", date)

        def __init__(self, date_reference: datetime):
            self.data_layer = DataLayerOptions.RAW
            self.path_prefix = "loja"
            self.filename = "loja"
            self.file_handler = handler
            self.storage_provider = LocalStorageProvider(root=str(tmp_path), container="datalake")
            self.save_by = SaveByDate(date_reference)

    frame = pl.DataFrame({"id": [1, 2], "cidade": ["Avaré", "São Paulo"], "abertura": [date(2010, 1, 1), date(2026, 1, 1)]})
    buffer = BytesIO()
    handler.write_data(frame, buffer)
    raw = buffer.getvalue()
    assert raw.decode(encoding).splitlines()[1] == separator.join(["1", "Avaré", "2010-01-01"])
    assert handler.read_data(BytesIO(raw), {"id": str, "abertura": str})["cidade"].to_list() == ["Avaré", "São Paulo"]
    kept = _read_frame(Loja(datetime(2026, 12, 18)), raw)
    assert _serialize(Loja(datetime(2026, 12, 18)), kept).decode(encoding).split() == raw.decode(encoding).split()


@pytest.mark.parametrize("extension, options", [
    ("csv", {"separator": ";;"}), ("csv", {"separator": '"'}), ("csv", {"encoding": "utf-16"}), ("parquet", {"separator": ";"})])
def test_csv_options_are_refused_when_wrong(extension, options):
    with pytest.raises(ValueError):
        HandlerFactory.get_file_handler(extension, **options)


def test_csv_in_another_encoding_never_shows_the_text():
    handler = HandlerFactory.get_file_handler("csv")
    with pytest.raises(ValueError, match="UTF-8") as error:
        handler.read_data(BytesIO("id,nome\n1,José\n".encode("cp1252")), {"nome": str})
    with pytest.raises(ValueError, match="cp1252") as writing:
        HandlerFactory.get_file_handler("csv", encoding="cp1252").write_data(pl.DataFrame({"nome": ["Łukasz"]}), BytesIO())
    assert "Jos" not in str(error.value) and "ukasz" not in str(writing.value)
