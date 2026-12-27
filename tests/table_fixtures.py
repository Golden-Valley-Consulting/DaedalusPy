"""Um destino de tabela por formato, para o mesmo teste valer nos quatro: Delta, Iceberg, SQL e T-SQL.

Local (sem servidor): Delta em disco, Iceberg com catálogo em sqlite, SQL em sqlite. Com servidor, só se a variável
existir: ``DAEDALUS_TEST_POSTGRES_URL`` e ``DAEDALUS_TEST_MSSQL_URL`` (URLs do SQLAlchemy de um banco de teste) e o
Azurite de ``AZURITE_BLOB_BIN``.
"""
import os
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable, List

import pytest

from daedaluspy.lib_template.data.base import (
    AWSStorageProvider,
    AzureStorageProvider,
    BaseEntity,
    Column,
    DataLayerOptions,
    Decimal,
    HandlerFactory,
    IcebergStorageProvider,
    LocalStorageProvider,
    SaveByDate,
    SaveByDatetime,
    SaveBySufix,
    SaveByTable,
    SQLStorageProvider,
    TSQLStorageProvider,
)
from daedaluspy.lib_template.governance import Category, Personal
from tests.cloud_fixtures import azurite_container
from tests.lib_fixtures import FATURAMENTO, Domains
from tests.warehouse_fixtures import WAREHOUSES, warehouse_store

BACKENDS = ("delta", "delta-azurite", "delta-s3", "iceberg", "sqlite", "postgres", "mssql", *WAREHOUSES)
LAYOUTS = {"date": SaveByDate, "datetime": SaveByDatetime}


@dataclass
class TableStore:
    """O destino: o formato, o provedor de uma entidade e o cliente."""

    name: str
    extension: str
    provider: Callable[..., Any]
    client: Any
    raw_bytes: Callable[[], bytes]  # tudo o que está gravado no disco, para procurar dado aberto
    schema: str = "vendas"
    made: List[str] = field(default_factory=list)

    def entity(self, layout: str = "date", tier: DataLayerOptions = DataLayerOptions.CLEAR, extra: bool = False,
               columns: Any = None, filename: str = "venda_cliente") -> Callable[..., Any]:
        """Uma classe de entidade nova sobre este destino."""
        store = self

        class VendaCliente(BaseEntity):
            """Venda por cliente e dia."""

            primary_key = ["id_cliente"]

            class Columns:
                ID_CLIENTE = Column("id_cliente", int, nullable=False)
                CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
                VALOR = Column("valor", Decimal(18, 2))
                PESO = Column("peso", float)
                ATIVO = Column("ativo", bool)
                DATA_VENDA = Column("data_venda", date)
                HORA = Column("hora", datetime)
                NOTA = Column("nota", str)

            def _declare(self, save_by):
                self.data_layer = tier
                self.path_prefix = "vendas"
                self.filename = filename
                self.file_handler = HandlerFactory.get_file_handler(store.extension)
                self.storage_provider = store.provider()
                self.save_by = save_by
                self.domain = Domains.VENDAS

            if layout == "table":
                def __init__(self):
                    self._declare(SaveByTable())
            elif layout == "sufix":
                def __init__(self, path_sufix):
                    self._declare(SaveBySufix(path_sufix))
            else:
                def __init__(self, date_reference):
                    self._declare(LAYOUTS[layout](date_reference))

        if extra:
            VendaCliente.Columns.CANAL = Column("canal", str)
        if columns is not None:
            VendaCliente.Columns = columns
        return VendaCliente


def _tree(root: Path) -> bytes:
    return b"".join(p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file())


def make_store(name: str, tmp_path: Path, request: Any) -> TableStore:
    if name in WAREHOUSES:
        return warehouse_store(name, request, lambda extension, provider, client, schema, raw=lambda: b"": TableStore(
            name, extension, provider, client, raw, schema))
    if name.startswith("delta"):
        pytest.importorskip("deltalake")
    if name == "delta":
        client = LocalStorageProvider(tmp_path / "lake", "datalake").client()
        return TableStore(name, "delta", lambda: AzureStorageProvider(container="datalake"), client,
                          lambda: _tree(tmp_path / "lake"))
    if name == "delta-azurite":
        container = azurite_container(request.getfixturevalue("azurite"), f"t{uuid.uuid4().hex[:12]}")
        return TableStore(name, "delta", lambda: AzureStorageProvider(container=container.container_name), container,
                          lambda: b"".join(container.download_blob(b.name).readall() for b in container.list_blobs()))
    if name == "delta-s3":
        boto3 = pytest.importorskip("boto3")
        endpoint = request.getfixturevalue("s3_server")
        session = boto3.session.Session("chave", "segredo", region_name="us-east-1")
        bucket_name = f"t{uuid.uuid4().hex[:12]}"
        bucket = session.resource("s3", endpoint_url=endpoint).create_bucket(Bucket=bucket_name)
        return TableStore(name, "delta", lambda: AWSStorageProvider(container=bucket_name), bucket,
                          lambda: b"".join(o.get()["Body"].read() for o in bucket.objects.all()))
    if name == "iceberg":
        catalog = pytest.importorskip("pyiceberg.catalog")
        (tmp_path / "wh").mkdir()
        client = catalog.load_catalog("corp", type="sql", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}/wh")
        request.addfinalizer(client.engine.dispose)
        return TableStore(name, "iceberg", lambda: IcebergStorageProvider(catalog="corp", namespace="vendas"), client,
                          lambda: _tree(tmp_path / "wh"))
    sa = pytest.importorskip("sqlalchemy")
    schema = f"vendas_{uuid.uuid4().hex[:8]}"
    if name == "sqlite":
        engine = sa.create_engine(f"sqlite:///{tmp_path}/dw.db", hide_parameters=True)
        request.addfinalizer(engine.dispose)
        return TableStore(name, "sql", lambda: SQLStorageProvider(database="dw", schema=schema), engine,
                          lambda: _tree(tmp_path), schema)
    variable = {"postgres": "DAEDALUS_TEST_POSTGRES_URL", "mssql": "DAEDALUS_TEST_MSSQL_URL"}[name]
    if not os.environ.get(variable):
        pytest.skip(f"defina {variable} para testar em {name}")
    provider = {"postgres": SQLStorageProvider, "mssql": TSQLStorageProvider}[name]
    engine = sa.create_engine(os.environ[variable], hide_parameters=True)
    request.addfinalizer(engine.dispose)
    return TableStore(name, "sql", lambda: provider(database=engine.url.database, schema=schema), engine, lambda: b"", schema)
