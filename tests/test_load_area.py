"""
A carga por arquivo (``LoadArea``): os comandos de cada banco, o que vai no arquivo e a limpeza, sem conta de nuvem.

Prova o que a lib envia; o ``COPY`` de verdade só o Redshift, o Synapse e o Fabric executam.
"""
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daedaluspy.lib_template.config.config import FabricWarehouseConfig, RedshiftConfig, SynapseConfig, TSQLConfig
from daedaluspy.lib_template.data.base import CatalogWarning, LoadArea, StorageError, StorageNotFound
from daedaluspy.lib_template.data.base.tables import TableRef
from daedaluspy.lib_template.data.base.warehouses import FabricWarehouseHandler, RedshiftHandler, SynapseHandler
from tests.test_cloud_secrets import DictProvider

DIA = date(2026, 12, 18)
ROLE = "arn:aws:iam::123456789012:role/carga"
IDS = "/".join(["11111111-2222-3333-4444-555555555555"] * 2)
S3, ADLS = "s3://corp-carga", "abfss://carga@corplake.dfs.core.windows.net"
ONELAKE = f"abfss://{IDS.split('/')[0]}@onelake.dfs.fabric.microsoft.com/{IDS.split('/')[1]}/Files"


class Lake:
    """Um container em memória."""

    def __init__(self, root, delete_error=None):
        self.root, self.files, self.sent, self.delete_error = root, {}, [], delete_error

    def save_data_buffer(self, buffer, path, client):
        self.files[path] = buffer.getvalue()
        self.sent.append(pq.read_table(BytesIO(self.files[path])))

    def url(self, path, client):
        return f"{self.root}/{path}"

    def delete(self, path, client):
        if self.delete_error:
            raise self.delete_error
        if path not in self.files:
            raise StorageNotFound(path)
        del self.files[path]


class Session:
    """A conexão: guarda os comandos e responde a contagem da carga."""

    def __init__(self, area, loaded=2, fail=None):
        self.area, self.sent, self.loaded, self.fail = area, [], loaded, fail

    def get_execution_options(self):
        return {"daedalus_load_area": self.area}

    def exec_driver_sql(self, sql, execution_options=None):
        self.sent.append(sql)
        if self.fail and sql.startswith(self.fail):
            raise RuntimeError("falhou no banco")
        rows = [(self.loaded,)] if sql.startswith("SELECT COUNT(*)") else []
        return type("Result", (list,), {"returns_rows": True})(rows)


def rows():
    zone = timezone(timedelta(hours=-3))
    return pa.table({
        "id": pa.array([1, 2], pa.int64()), "nota": ["a", "d'água"], "_date_reference": [DIA, DIA],
        "_written_at": pa.array([datetime(2026, 12, 18, 21, 0, tzinfo=zone)] * 2, pa.timestamp("us", tz="UTC")),
    })


def table():
    provider = type("Provider", (), {"container": "dw", "schema": "vendas", "table": "venda"})()
    return TableRef("dw.vendas.venda", provider, None, rows().schema, ("id", "nota"), (), "_date_reference")


def load(handler, lake, identity=None, **session):
    area = LoadArea(lake, client=None, prefix="/entrada/", identity=identity)
    connection = Session(area, **session)
    handler()._write(connection, table(), rows(), DIA, "overwrite", ())
    return connection.sent


@pytest.mark.parametrize("handler, root, identity, copy", [
    (RedshiftHandler, S3, ROLE, f"FROM 's3://corp-carga/entrada/FILE' IAM_ROLE '{ROLE}' FORMAT AS PARQUET"),
    (RedshiftHandler, S3, None, "FROM 's3://corp-carga/entrada/FILE' IAM_ROLE default FORMAT AS PARQUET"),
    (SynapseHandler, ADLS, None, "([id], [nota], [_date_reference], [_written_at]) "
     "FROM 'https://corplake.dfs.core.windows.net/carga/entrada/FILE' "
     "WITH (FILE_TYPE = 'PARQUET', CREDENTIAL = (IDENTITY = 'Managed Identity'))"),
    (FabricWarehouseHandler, ADLS, None, "FROM 'https://corplake.dfs.core.windows.net/carga/entrada/FILE' "
     "WITH (FILE_TYPE = 'PARQUET')"),
    (FabricWarehouseHandler, ONELAKE, "Workspace Identity", f"FROM 'https://onelake.dfs.fabric.microsoft.com/"
     f"{IDS.replace('/', '/')}/Files/entrada/FILE' WITH (FILE_TYPE = 'PARQUET', CREDENTIAL = (IDENTITY = 'Workspace Identity'))"),
])
def test_commands(handler, root, identity, copy):
    lake = Lake(root)
    sent = load(handler, lake, identity)
    found = next(s for s in sent if s.startswith("COPY"))
    start, end = copy.split("FILE'", 1)
    assert start in found and found.endswith(end)
    order = [next(n for n, s in enumerate(sent) if s.startswith(word)) for word in ("CREATE", "COPY", "SELECT COUNT", "DELETE", "INSERT")]
    assert order == sorted(order) and sent[-1].startswith("DROP TABLE")
    assert len([s for s in sent if s.startswith("INSERT")]) == 1  # só a troca da parte
    name = found.split()[2 if "COPY INTO" in found else 1]
    temporary = {RedshiftHandler: '"daedalus_', SynapseHandler: "#daedalus_", FabricWarehouseHandler: "[vendas].[daedalus_"}[handler]
    assert name.startswith(temporary) and name in sent[-1]
    assert lake.files == {}


def test_the_hour_goes_in_utc_without_zone():
    lake = Lake(S3)
    sent = load(RedshiftHandler, lake, ROLE)
    column = lake.sent[0].column("_written_at")
    assert column.type == pa.timestamp("us") and column[0].as_py() == datetime(2026, 12, 19, 0, 0)
    assert "SET timezone TO 'UTC'" in sent and lake.sent[0].column("nota").to_pylist() == ["a", "d'água"]


@pytest.mark.parametrize("handler, root", [(RedshiftHandler, S3), (SynapseHandler, ADLS), (FabricWarehouseHandler, ADLS)])
def test_failure_cleans_and_never_touches_the_target(handler, root):
    for session, message in (({"fail": "COPY"}, "falhou no banco"), ({"loaded": 1}, "carregou 1 de 2")):
        lake = Lake(root)
        area = LoadArea(lake, client=None)
        connection = Session(area, **session)
        with pytest.raises((RuntimeError, StorageError), match=message):
            handler()._write(connection, table(), rows(), DIA, "overwrite", ())
        assert lake.files == {} and connection.sent[-1].startswith("DROP TABLE")
        assert not any(s.startswith(("DELETE", "INSERT", "BEGIN")) for s in connection.sent)


def test_file_left_behind_is_warned():
    lake = Lake(S3, delete_error=StorageError("sem permissão"))
    with pytest.warns(CatalogWarning, match="não foi apagado"):
        load(RedshiftHandler, lake, ROLE)


@pytest.mark.parametrize("handler, root, identity, message", [
    (RedshiftHandler, ADLS, ROLE, "bucket do S3"), (RedshiftHandler, S3, "carga' FORMAT", "ARN do papel"),
    (SynapseHandler, S3, None, "ADLS Gen2 ou do OneLake"),
    (FabricWarehouseHandler, "abfss://Vendas@onelake.dfs.fabric.microsoft.com/Dados.Lakehouse/Files", None, "só aceita o id"),
])
def test_wrong_place(handler, root, identity, message):
    lake = Lake(root)
    with pytest.raises(StorageError, match=message):
        load(handler, lake, identity)
    assert lake.files == {}


def test_without_area_it_is_insert(monkeypatch):
    connection = Session(None)
    used = []

    @contextmanager
    def copied(*_):
        used.append(1)
        yield "x"

    monkeypatch.setattr(RedshiftHandler, "_copied", copied)
    connection.connection = type("C", (), {"cursor": lambda self: type("K", (), {"close": lambda s: None})()})()
    pytest.importorskip("psycopg2")
    RedshiftHandler()._write(connection, table(), rows().slice(0, 0), DIA, "overwrite", ())
    assert not used and not any("COPY" in s for s in connection.sent)


def test_attached_to_the_engine():
    sa = pytest.importorskip("sqlalchemy")
    area = LoadArea(Lake(S3), client=None)
    engine = area.attach(sa.create_engine("sqlite://"))
    with engine.connect() as connection:
        assert LoadArea.of(connection.execution_options(isolation_level="AUTOCOMMIT")) is area
    engine.dispose()


def test_from_env_attaches_the_area(monkeypatch):
    """O ``load_area`` do ``from_env`` chega à conexão, nos três bancos."""
    sa = pytest.importorskip("sqlalchemy")
    pytest.importorskip("sqlalchemy_redshift")
    monkeypatch.setattr(TSQLConfig, "_connect", lambda *a, **k: sa.create_engine("sqlite://"))
    area = LoadArea(Lake(ADLS), client=None)
    vault = DictProvider({"REDSHIFT_PASSWORD": "senha-rs"})
    redshift = {"REDSHIFT_HOST": "h", "REDSHIFT_USER": "job"}
    for config, environ, secrets in ((RedshiftConfig, redshift, vault), (SynapseConfig, {"SYNAPSE_HOST": "h"}, None),
                                     (FabricWarehouseConfig, {"FABRIC_WAREHOUSE_HOST": "h"}, None)):
        assert LoadArea.of(config.from_env(environ, "dw", secrets, load_area=area)) is area
        assert LoadArea.of(config.from_env(environ, "dw", secrets)) is None


def test_area_at_the_root_of_the_container():
    lake = Lake(S3)
    with LoadArea(lake, client=None, prefix="").file(rows()) as url:
        assert url.startswith(f"{S3}/") and "//" not in url.split("://")[1]
    assert lake.files == {}
