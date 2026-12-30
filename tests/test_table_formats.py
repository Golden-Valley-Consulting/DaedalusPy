"""Entidade gravada em tabela: o mesmo contrato em Delta, Iceberg, SQL e T-SQL (com servidor real quando há)."""
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from decimal import Decimal as PyDecimal
from types import SimpleNamespace
from urllib.parse import unquote

import polars as pl
import pytest

from daedaluspy.governance.retention import RetentionJob
from daedaluspy.lib_template.config.config import ConfigError, DatabaseConfig, IcebergConfig, TSQLConfig
from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    CatalogWarning,
    Column,
    ContractError,
    DatabricksStorageProvider,
    DatabricksVolume,
    DataLayerOptions,
    EntityDeclarationError,
    HandlerFactory,
    IcebergStorageProvider,
    LocalStorageProvider,
    SaveByDate,
    SaveByFile,
    SaveByTable,
    SQLStorageProvider,
    StorageClientError,
    StorageError,
    StorageNotFound,
    StorageUnsupported,
    TableSchemaError,
    TSQLStorageProvider,
)
from daedaluspy.lib_template.governance import Erasure, Retention
from daedaluspy.pipeline_template.base import (
    FlowBuilder,
    PipelineConfig,
    ProcessStep,
    Source,
    Target,
    Window,
    WriteMode,
)
from tests.cloud_fixtures import FakeFilesAPI, azurite, s3_server  # noqa: F401
from tests.frame_helpers import put
from tests.governance_helpers import TEMPLATE_LIB
from tests.lib_fixtures import MASK, Domains, recording_logger
from tests.table_fixtures import BACKENDS, make_store
from tests.test_cloud_secrets import DictProvider

DIA = datetime(2026, 12, 18, 9, 5)
OUTRO = datetime(2026, 12, 19, 9, 5)
CPFS = ["529.982.247-25", "111.444.777-35", "123.456.789-09"]


@pytest.fixture(params=BACKENDS)
def store(request, tmp_path):
    return make_store(request.param, tmp_path, request)


def sales(ids=(1, 2), value="10.50"):
    n = len(ids)
    return pl.DataFrame({
        "id_cliente": list(ids),
        "cpf": [CPFS[i % 3] for i in range(n)],
        "valor": [PyDecimal(value)] * n,
        "peso": [1.25] * n,
        "ativo": [True] * n,
        "data_venda": [date(2026, 12, 18)] * n,
        "hora": [datetime(2026, 12, 18, 23, 59, 58, 123456)] * n,
        "nota": ["ação 'x' \"y\" % 日本"] * n,
    })


class TestRoundTrip:
    def test_types_survive(self, store):
        venda = store.entity()(DIA)
        vazias = ["valor", "peso", "nota", "data_venda", "hora", "ativo"]
        frame = sales((1, 2, 3)).with_columns(pl.when(pl.col("id_cliente") < 3).then(pl.col(vazias)))
        path = venda.write_data_by_date(frame, store.client, MASK)
        assert path.endswith("/_date_reference=2026-12-18") and path == venda.path_by_date()
        got = venda.read_data_by_date(store.client, MASK).sort("id_cliente")
        assert got.columns == venda.column_names()
        first = got.row(0, named=True)
        assert (first["valor"], first["peso"], first["ativo"]) == (PyDecimal("10.50"), 1.25, True)
        assert first["data_venda"] == date(2026, 12, 18)
        assert first["hora"] == datetime(2026, 12, 18, 23, 59, 58, 123456)
        assert first["nota"] == "ação 'x' \"y\" % 日本"
        assert got.select(vazias).row(2) == (None,) * 6

    def test_overwrite_only_the_part(self, store):
        Venda = store.entity()
        Venda(DIA).write_data_by_date(sales((1, 2)), store.client, MASK)
        Venda(OUTRO).write_data_by_date(sales((3,)), store.client, MASK)
        Venda(DIA).write_data_by_date(sales((7,)), store.client, MASK)
        assert list(Venda(DIA).read_data_by_date(store.client, MASK)["id_cliente"]) == [7]
        assert list(Venda(OUTRO).read_data_by_date(store.client, MASK)["id_cliente"]) == [3]

    def test_empty_write_clears_the_part(self, store):
        Venda = store.entity()
        Venda(DIA).write_data_by_date(sales((1, 2)), store.client, MASK)
        Venda(OUTRO).write_data_by_date(sales((3,)), store.client, MASK)
        Venda(DIA).write_data_by_date(sales((1,)).clear(), store.client, MASK)
        with pytest.raises(StorageNotFound):
            Venda(DIA).read_data_by_date(store.client, MASK)
        assert list(Venda(OUTRO).read_data_by_date(store.client, MASK)["id_cliente"]) == [3]

    @pytest.mark.parametrize("layout, value, tail", [
        ("datetime", DIA, "/_date_reference=2026-12-18T09:05"),
        ("sufix", "2026_12", "/_path_sufix=2026_12"),
        ("table", None, "venda_cliente"),
    ])
    def test_other_layouts(self, store, layout, value, tail):
        venda = store.entity(layout)(*([] if value is None else [value]))
        write, read = getattr(venda, f"write_data_by_{layout}"), getattr(venda, f"read_data_by_{layout}")
        assert write(sales((1, 2)), store.client, MASK).endswith(tail)
        write(sales((5,)), store.client, MASK)
        assert list(read(store.client, MASK)["id_cliente"]) == [5]
        assert unquote(getattr(venda, f"uri_by_{layout}")(store.client)).endswith(tail)

    def test_missing_table_and_part(self, store):
        Venda = store.entity()
        with pytest.raises(StorageNotFound):
            Venda(DIA).read_data_by_date(store.client, MASK)
        assert Venda(DIA).last_partition(store.client) is None
        Venda(DIA).write_data_by_date(sales(), store.client, MASK)
        with pytest.raises(StorageNotFound):
            Venda(OUTRO).read_data_by_date(store.client, MASK)
        assert Venda(DIA).path_exists(Venda(DIA).path_by_date(), store.client)
        assert not Venda(OUTRO).path_exists(Venda(OUTRO).path_by_date(), store.client)


class TestModes:
    def _write(self, entity, frame, store, mode):
        return entity._write(frame, entity.path_by_date(), store.client, MASK, table_mode=mode)

    def test_merge_replaces_by_key(self, store):
        Venda = store.entity()
        Venda(OUTRO).write_data_by_date(sales((1,)), store.client, MASK)
        self._write(Venda(DIA), sales((1, 2)), store, "merge")
        self._write(Venda(DIA), sales((2, 3), value="99.00"), store, "merge")
        got = Venda(DIA).read_data_by_date(store.client, MASK).sort("id_cliente")
        assert got.select("id_cliente", "valor").rows() == [
            (1, PyDecimal("10.50")), (2, PyDecimal("99.00")), (3, PyDecimal("99.00"))]
        assert list(Venda(OUTRO).read_data_by_date(store.client, MASK)["valor"]) == [PyDecimal("10.50")]

    def test_append_refuses_repeated_key(self, store):
        venda = store.entity()(DIA)
        self._write(venda, sales((1, 2)), store, "append")
        self._write(venda, sales((3,)), store, "append")
        with pytest.raises(ContractError, match="primary_key"):
            self._write(venda, sales((3, 4)), store, "append")
        assert sorted(venda.read_data_by_date(store.client, MASK)["id_cliente"]) == [1, 2, 3]


class TestPrivacy:
    def test_masked_on_disk_and_on_read(self, store):
        venda = store.entity()(DIA)
        venda.write_data_by_date(sales((1, 2)), store.client, MASK)
        got = venda.read_data_by_date(store.client, MASK)
        assert not set(got["cpf"]) & set(CPFS)
        for cpf in CPFS:
            assert cpf.encode() not in store.raw_bytes()

    def test_raw_is_masked_on_read_once(self, store):
        venda = store.entity(tier=DataLayerOptions.RAW)(DIA)
        venda.write_data_by_date(sales((1, 2)), store.client, MASK)
        clear = store.entity(filename="outra")(DIA)
        clear.write_data_by_date(sales((1, 2)), store.client, MASK)
        assert sorted(venda.read_data_by_date(store.client, MASK)["cpf"]) == sorted(clear.read_data_by_date(store.client, MASK)["cpf"])

    def test_purge_erases_the_history(self, store):
        venda = store.entity(tier=DataLayerOptions.RAW)(DIA)
        venda.write_data_by_date(sales((1, 2)), store.client, MASK)
        aberto = CPFS[0].encode()
        assert not store.raw_bytes() or aberto in store.raw_bytes()  # raw guarda o dado como veio
        venda.write_data_by_date(put(sales((1, 2)), cpf=CPFS[2]), store.client, MASK)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", CatalogWarning)  # o que a plataforma guarda e a lib não apaga
            venda._purge_table(store.client)
        assert store.extension == "sql" or aberto not in store.raw_bytes()
        assert len(venda.read_data_by_date(store.client, MASK)) == 2

    def test_errors_never_show_values(self, store, monkeypatch):
        venda = store.entity()(DIA)
        handler = type(venda._table(store.client)[0])  # o do formato, ou o da plataforma

        def broken(*args, **kwargs):
            raise RuntimeError(f"Key (cpf)=({CPFS[0]}) already exists")

        monkeypatch.setattr(handler, "_write", broken)
        with pytest.raises(Exception) as info:
            venda.write_data_by_date(sales(), store.client, MASK)
        assert CPFS[0] not in str(info.value) and "RuntimeError" in str(info.value)
        assert info.value.__cause__ is None


class TestSchema:
    def test_new_contract_column_is_added(self, store):
        store.entity()(DIA).write_data_by_date(sales(), store.client, MASK)
        novo = store.entity(extra=True)
        assert novo(DIA).read_data_by_date(store.client, MASK)["canal"].is_null().all()
        novo(OUTRO).write_data_by_date(put(sales(), canal="loja"), store.client, MASK)
        assert set(novo(OUTRO).read_data_by_date(store.client, MASK)["canal"]) == {"loja"}
        assert novo(DIA).read_data_by_date(store.client, MASK)["canal"].is_null().all()

    def test_column_out_of_the_contract_is_refused(self, store):
        store.entity(extra=True)(DIA).write_data_by_date(put(sales(), canal="loja"), store.client, MASK)
        with pytest.raises(TableSchemaError, match="canal"):
            store.entity()(DIA).write_data_by_date(sales(), store.client, MASK)

    def test_other_layout_never_overwrites(self, store):
        store.entity("sufix")("a").write_data_by_sufix(sales(), store.client, MASK)
        with pytest.raises(TableSchemaError, match="_date_reference"):
            store.entity()(DIA).write_data_by_date(sales((9,)), store.client, MASK)
        assert len(store.entity("sufix")("a").read_data_by_sufix(store.client, MASK)) == 2

    def test_changed_type_is_refused(self, store):
        store.entity()(DIA).write_data_by_date(sales(), store.client, MASK)

        class Columns:
            ID_CLIENTE = Column("id_cliente", int, nullable=False)
            PESO = Column("peso", str)

        with pytest.raises(TableSchemaError):
            store.entity(columns=Columns)(DIA).write_data_by_date(
                pl.DataFrame({"id_cliente": [1], "peso": ["1"]}), store.client, MASK)


class TestFreshness:
    def test_last_partition_and_status(self, store):
        Venda = store.entity()
        Venda(DIA).write_data_by_date(sales(), store.client, MASK)
        Venda(OUTRO).write_data_by_date(sales(), store.client, MASK)
        last = Venda(DIA).last_partition(store.client)
        assert last.day == date(2026, 12, 19) and last.prefix == Venda(OUTRO).path_by_date()
        assert abs(datetime.now(last.written_at.tzinfo) - last.written_at) < timedelta(minutes=5)
        assert len(Venda(DIA).table_partitions(store.client)) == 2


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mssql"])
class TestForeignTable:
    """Tabela que outro sistema criou (ERP): dá para ler, nunca para sobrescrever."""

    def _erp(self, store):
        import sqlalchemy as sa

        local = store.name == "sqlite"
        table = sa.Table(f"{store.schema}.SC5010" if local else "SC5010", sa.MetaData(schema=None if local else store.schema),
                         sa.Column("C5_NUM", sa.String(6)), sa.Column("C5_TOTAL", sa.Float), sa.Column("R_E_C_N_O_", sa.Integer))
        with store.client.begin() as connection:
            if not local:
                connection.execute(sa.schema.CreateSchema(store.schema))
            table.create(connection)
            connection.execute(table.insert(), [{"C5_NUM": "000001", "C5_TOTAL": 10.5, "R_E_C_N_O_": 1}])

        class PedidoErp(BaseEntity):
            """Pedido do ERP."""

            class Columns:
                NUMERO = Column("C5_NUM", str)
                TOTAL = Column("C5_TOTAL", float)

            def __init__(self):
                provider = store.provider()
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = "erp"
                self.filename = "pedido_erp"
                self.file_handler = HandlerFactory.get_file_handler("sql")
                self.storage_provider = type(provider)(database=provider.container, schema=store.schema, table="SC5010")
                self.save_by = SaveByTable()

        return PedidoErp()

    def test_read_and_refuse_write(self, backend, tmp_path, request):
        store = make_store(backend, tmp_path, request)
        pedido = self._erp(store)
        assert pedido.path_by_table().endswith(f"{store.schema}.SC5010")
        got = pedido.read_data_by_table(store.client)
        assert got.to_dicts() == [{"C5_NUM": "000001", "C5_TOTAL": 10.5}]
        with pytest.raises(TableSchemaError, match="_written_at"):
            pedido.write_data_by_table(got, store.client)
        assert len(pedido.read_data_by_table(store.client)) == 1


class TestDeclaration:
    def _entity(self, extension, provider, save_by=None, tier=DataLayerOptions.CLEAR, columns=("id",)):
        class Tabela(BaseEntity):
            Columns = type("Columns", (), {c.upper(): Column(c, int) for c in columns})

            def __init__(self):
                self.data_layer = tier
                self.path_prefix = "vendas"
                self.filename = "tabela"
                self.file_handler = HandlerFactory.get_file_handler(extension)
                self.storage_provider = provider
                self.save_by = save_by or SaveByDate(DIA)

        return Tabela()

    @pytest.mark.parametrize("extension, provider", [
        ("sql", AzureStorageProvider(container="datalake")),
        ("iceberg", SQLStorageProvider(database="dw", schema="vendas")),
        ("delta", IcebergStorageProvider(catalog="corp", namespace="vendas")),
        ("parquet", TSQLStorageProvider(database="dw", schema="vendas")),
    ])
    def test_format_and_provider_must_match(self, extension, provider):
        with pytest.raises(EntityDeclarationError):
            self._entity(extension, provider)

    def test_layouts(self):
        lake = AzureStorageProvider(container="datalake")
        with pytest.raises(EntityDeclarationError, match="SaveByFile"):
            self._entity("delta", lake, SaveByFile(DIA))
        with pytest.raises(EntityDeclarationError, match="SaveByTable"):
            self._entity("parquet", lake, SaveByTable())
        with pytest.raises(EntityDeclarationError, match="_written_at"):
            self._entity("delta", lake, columns=("_written_at",))
        with pytest.raises(EntityDeclarationError, match="Columns"):
            self._entity("delta", lake, tier=DataLayerOptions.RAW, columns=())

    def test_docs(self):
        venda = self._entity("sql", SQLStorageProvider(database="dw", schema="vendas"))
        assert venda.layout() == "dw.vendas.tabela/_date_reference={yyyy}-{mm}-{dd}"
        assert "dw.vendas.tabela/_date_reference=AAAA-MM-DD" in venda.path_doc()
        assert self._entity("delta", AzureStorageProvider(container="datalake"), SaveByTable()).layout() == "clear/vendas/tabela"

    def test_wrong_client(self, tmp_path):
        sa = pytest.importorskip("sqlalchemy")
        pytest.importorskip("pyodbc")

        provider = SQLStorageProvider(database="dw", schema="vendas")
        with pytest.raises(StorageClientError, match="outro"):
            provider.validate_client(sa.create_engine(f"sqlite:///{tmp_path}/outro.db"))
        with pytest.raises(StorageClientError, match="TSQLStorageProvider"):
            provider.validate_client(sa.create_engine("mssql+pyodbc://u@h/dw?driver=x"))
        with pytest.raises(StorageClientError):
            provider.validate_client(object())

    def test_volume_has_no_delta(self):
        provider = DatabricksStorageProvider(container="main.lake.datalake")
        with pytest.raises(StorageUnsupported):
            provider.table_location("x", DatabricksVolume("main.lake.datalake", SimpleNamespace(files=FakeFilesAPI())))


class TestRetention:
    """O job de retenção nas tabelas: apaga ou anonimiza e não deixa o dado vencido no histórico."""

    def _run(self, store, entity, retention):
        class Venda(entity):
            def __init__(self, date_reference):
                super().__init__(date_reference)
                self.retention = retention

        job = RetentionJob([Venda(DIA)], store.client, date(2026, 12, 21), TEMPLATE_LIB)
        return job.apply()

    def test_delete_by_partition(self, store):
        Venda = store.entity(tier=DataLayerOptions.RAW)
        Venda(datetime(2015, 1, 1)).write_data_by_date(sales((1, 2)), store.client, MASK)
        Venda(DIA).write_data_by_date(put(sales((3,)), cpf=CPFS[2]), store.client, MASK)
        report = self._run(store, Venda, Retention(years=5))
        assert report.applied and [i.day.year for p in report.plans for i in p.items if i.changes] == [2015]
        assert [p.day.year for p in Venda(DIA).table_partitions(store.client)] == [2026]
        assert store.extension == "sql" or CPFS[0].encode() not in store.raw_bytes()

    def test_anonymize_rows_by_date(self, store):
        Venda = store.entity(tier=DataLayerOptions.RAW)
        frame = put(sales((1, 2)), data_venda=[date(2015, 1, 1), date(2026, 12, 1)])
        Venda(DIA).write_data_by_date(frame, store.client, MASK)
        rule = Retention(years=5, after="data_venda", then=Erasure.ANONYMIZE)
        self._run(store, Venda, rule)
        got = Venda(DIA)._load(Venda(DIA).path_by_date(), store.client).sort("id_cliente")
        assert list(got["cpf"]) == ["***", CPFS[1]]
        assert store.extension == "sql" or CPFS[0].encode() not in store.raw_bytes()
        again = self._run(store, Venda, rule)  # de novo não muda nada
        assert not [i for p in again.plans for i in p.items if i.changes]


class TestPipeline:
    """O pipeline com fonte e alvo em tabela: janela, última partição, MERGE e arquivo a arquivo."""

    def _flow(self, sources, target, **options):
        class Copia(ProcessStep):
            """Copia a fonte."""

            def __init__(self, fonte):
                super().__init__(reads=[fonte])
                self.fonte = fonte

            def execute(self, data):
                return data.read(self.fonte).drop("_arquivo", strict=False)

        config = PipelineConfig(name="vendas_copia_clear", logger=recording_logger(), success_message="ok",
                                error_message="erro", mask_key=MASK)
        config.fonte = sources
        config.target = target
        return FlowBuilder(config, steps=[Copia(config.fonte)], **options)

    def test_windows(self, store):
        Origem = store.entity(tier=DataLayerOptions.RAW)
        Origem(DIA).write_data_by_date(sales((1, 2)), store.client, MASK)
        Origem(OUTRO).write_data_by_date(sales((3,)), store.client, MASK)
        Alvo = store.entity("table", filename="alvo")
        for window, ids in ((Window.days(2), [1, 2, 3]), (Window.latest(), [3])):
            day = date(2026, 12, 19) if window.kind == "days" else date(2026, 12, 25)
            self._flow(Source(Origem, client=store.client, window=window), Target(Alvo, client=store.client)).run(day)
            assert sorted(Alvo().read_data_by_table(store.client, MASK)["id_cliente"]) == ids

    def test_datetime_source(self, store):
        Origem = store.entity("datetime", tier=DataLayerOptions.RAW)
        Origem(DIA).write_data_by_datetime(sales((1,)), store.client, MASK)
        Origem(DIA.replace(hour=18)).write_data_by_datetime(sales((2,)), store.client, MASK)
        Alvo = store.entity(filename="alvo")
        self._flow(Source(Origem, client=store.client), Target(Alvo, client=store.client)).run(DIA)
        assert sorted(Alvo(DIA).read_data_by_date(store.client, MASK)["id_cliente"]) == [1, 2]

    def test_merge_after_a_new_column(self, store):
        Antes = store.entity(filename="alvo")
        Antes(DIA).write_data_by_date(sales((1, 2)), store.client, MASK)

        class Columns:
            CANAL = Column("canal", str)

        for name in ("ID_CLIENTE", *(n for n in vars(Antes.Columns) if n.isupper() and n != "ID_CLIENTE")):
            setattr(Columns, name, getattr(Antes.Columns, name))
        Depois = type("Venda", (Antes,), {"Columns": Columns, "__doc__": "Com a coluna nova antes das outras."})
        Origem = type("Venda", (store.entity(filename="origem"),), {"Columns": Columns, "__doc__": "Origem."})
        Origem(DIA).write_data_by_date(put(sales((2, 3)), canal="loja"), store.client, MASK)
        for _ in range(2):
            self._flow(Source(Origem, client=store.client), Target(Depois, client=store.client, mode=WriteMode.MERGE)).run(DIA)
        found = Depois(DIA).read_data_by_date(store.client, MASK)
        canal = dict(found.select("id_cliente", "canal").rows())
        assert sorted(canal) == [1, 2, 3] and canal[2] == canal[3] == "loja"

    def test_each_file_merges_into_the_table(self, store, tmp_path):
        lake = LocalStorageProvider(tmp_path / "arquivos", "datalake").client()

        class Recebida(BaseEntity):
            """Arquivo recebido."""

            Columns = store.entity().Columns

            def __init__(self, date_reference):
                self.data_layer = DataLayerOptions.RAW
                self.path_prefix = "recebida"
                self.filename = None
                self.domain = Domains.VENDAS
                self.file_handler = HandlerFactory.get_file_handler("csv")
                self.storage_provider = AzureStorageProvider(container="datalake")
                self.save_by = SaveByFile(date_reference)

        Recebida(DIA).write_data_by_file(sales((1, 2)), "a.csv", lake, MASK)
        Recebida(DIA).write_data_by_file(sales((3,)), "b.csv", lake, MASK)
        Alvo = store.entity(filename="alvo")
        flow = self._flow(Source.each_file(Recebida, client=lake), Target(Alvo, client=store.client, mode=WriteMode.MERGE),
                          stop_on_file_error=False, reprocess_changed_files=True)
        flow.run(DIA)
        Recebida(DIA).write_data_by_file(sales((2, 4), value="7.00"), "a.csv", lake, MASK)
        flow.run(DIA)
        got = Alvo(DIA).read_data_by_date(store.client, MASK).sort("id_cliente")
        assert list(got["id_cliente"]) == [1, 2, 3, 4] and got["valor"][1] == PyDecimal("7.00")
        assert lake.list_paths("_control") or store.provider().stores_files


@pytest.mark.parametrize("backend", ["postgres", "mssql"])
class TestServer:
    """O que só um servidor de verdade mostra: a conexão pela config da lib e duas gravações ao mesmo tempo."""

    def test_config_from_env(self, backend, tmp_path, request):
        store = make_store(backend, tmp_path, request)
        url = store.client.url
        prefix, config = {"postgres": ("DB", DatabaseConfig), "mssql": ("MSSQL", TSQLConfig)}[backend]
        environ = {f"{prefix}_HOST": url.host, f"{prefix}_PORT": str(url.port), f"{prefix}_USER": url.username,
                   "MSSQL_TRUST_SERVER_CERTIFICATE": "yes"}
        vault = DictProvider({f"{prefix}_PASSWORD": url.password or "qualquer"})
        engine = config.from_env(environ, database=url.database, secrets=vault)
        try:
            provider = store.provider()
            provider.check_access(engine)
            venda = store.entity()(DIA)
            venda.write_data_by_date(sales(range(1, 12001)), engine, MASK)  # mais de um lote
            assert len(venda.read_data_by_date(engine, MASK)) == 12000
        finally:
            engine.dispose()

    def test_concurrent_overwrite_never_mixes(self, backend, tmp_path, request):
        store = make_store(backend, tmp_path, request)
        Venda = store.entity()
        Venda(OUTRO).write_data_by_date(sales((1,)), store.client, MASK)

        def write(value):
            try:
                Venda(DIA).write_data_by_date(sales(range(1, 301), value=value), store.client, MASK)
                return True
            except StorageError:  # o banco recusou uma das transações: quem perdeu roda de novo
                return False

        with ThreadPoolExecutor(4) as pool:
            done = list(pool.map(write, ["1.00", "2.00", "3.00", "4.00"]))
        assert any(done)
        got = Venda(DIA).read_data_by_date(store.client, MASK)
        assert len(got) == 300 and got["valor"].n_unique() == 1


class TestConfig:
    def test_missing_variables_and_secrets(self):
        with pytest.raises(ConfigError, match="DB_HOST"):
            DatabaseConfig.from_env({}, "dw")
        with pytest.raises(ConfigError, match="cofre"):
            DatabaseConfig.from_env({"DB_HOST": "h", "DB_USER": "u"}, "dw")
        with pytest.raises(ConfigError, match="TSQLConfig"):
            DatabaseConfig.from_env({"DB_HOST": "h", "DB_USER": "u", "DB_DRIVER": "mssql+pyodbc"}, "dw",
                                    DictProvider({"DB_PASSWORD": "x"}))
        with pytest.raises(ConfigError, match="MSSQL_HOST"):
            TSQLConfig.from_env({}, "dw")
        with pytest.raises(ConfigError, match="ICEBERG_URI"):
            IcebergConfig.from_env({}, "corp")

    def test_password_never_shows(self):
        pytest.importorskip("sqlalchemy")
        pytest.importorskip("psycopg")
        engine = DatabaseConfig.from_env({"DB_HOST": "h", "DB_USER": "u"}, "dw", DictProvider({"DB_PASSWORD": "s3gredo"}))
        assert "s3gredo" not in repr(engine) and engine.url.drivername == "postgresql+psycopg"

    def test_postgres_requires_tls_unless_declared(self):
        pytest.importorskip("sqlalchemy")
        pytest.importorskip("psycopg")

        def engine(**extra):
            return DatabaseConfig.from_env({"DB_HOST": "h", "DB_USER": "u", **extra}, "dw", DictProvider({"DB_PASSWORD": "x"}))

        assert engine().url.query["sslmode"] == "require"
        assert engine(DB_SSLMODE="disable").url.query["sslmode"] == "disable"
        with pytest.raises(ConfigError, match="DB_SSLMODE"):  # prefer cai para texto aberto sem avisar
            engine(DB_SSLMODE="prefer")

    def test_managed_identity_is_the_default(self):
        pytest.importorskip("pyodbc")
        engine = TSQLConfig.from_env({"MSSQL_HOST": "x.database.windows.net"}, "dw")
        sent = engine.dialect.create_connect_args(engine.url)[0][0]  # o que vai mesmo para o driver
        assert "Authentication=ActiveDirectoryMsi" in sent and "Trusted_Connection" not in sent and engine.url.username is None

    def test_iceberg_rest_uses_the_vault(self, monkeypatch):
        catalog = pytest.importorskip("pyiceberg.catalog")
        seen = {}
        monkeypatch.setattr(catalog, "load_catalog", lambda name, **options: seen.update(name=name, **options))
        IcebergConfig.from_env({"ICEBERG_URI": "https://c", "ICEBERG_WAREHOUSE": "w"}, "corp",
                               DictProvider({"ICEBERG_CREDENTIAL": "id:s"}))
        assert seen == {"name": "corp", "type": "rest", "uri": "https://c", "warehouse": "w", "credential": "id:s"}
