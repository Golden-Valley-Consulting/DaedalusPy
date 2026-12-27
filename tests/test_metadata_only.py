"""
``audit lake`` (AUD-02) e ``freshness`` (FRS-05) leem só metadado: nunca o corpo dos arquivos de dado.

A prova usa um lake que anota cada acesso (``MeteredLake``): bytes por faixa, chamadas por operação e
todo arquivo de dado lido inteiro. Sem ``_file`` (o caminho no disco), o audit vai pela leitura por
faixa, o mesmo caminho do Azure, do S3 e do GCS. No disco local o audit abre o rodapé pelo pyarrow; ali
o teste troca os leitores de linhas (pandas, pyarrow) por armadilhas.
"""
import builtins
import json
import sys
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daedaluspy.governance.audit import HEADER_CHUNK, TAIL_BYTES, LakeAudit
from daedaluspy.lib_template.data import base as template_storage
from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    DatabricksStorageProvider,
    DatabricksVolume,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
    SaveBySufix,
)
from daedaluspy.lib_template.governance import Freshness
from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import copy_example
from tests.test_example_vendas import MASK_KEY, PIPELINE, seed

DAY = date(2026, 12, 18)
NOW = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)


def metered(local_cls):
    """``MeteredLake`` sobre o ``LocalContainer`` da lib (o do template ou o da lib gerada)."""
    storage = sys.modules[local_cls.__module__]

    class MeteredLake(local_cls):
        """Lake local que anota cada acesso e se porta como nuvem: sem ``_file``, sem atalho pelo disco."""

        _file = None

        def __init__(self, root, container_name):
            super().__init__(root, container_name)
            self.disk = local_cls(root, container_name)
            self.calls = Counter()
            self.read = Counter()  # bytes que saíram do storage, por caminho
            self.bodies = []  # arquivos de dado lidos inteiros: precisa ficar vazio
            self.writes = []  # auditoria e freshness são somente leitura

        def read_bytes(self, path):
            self.calls["read_bytes"] += 1
            if not path.startswith("_control/"):  # registro de controle da retenção é metadado do lake
                self.bodies.append(path)
            return self.disk.read_bytes(path)

        def read_range(self, path, offset, length):
            self.calls["read_range"] += 1
            data = self.disk.read_range(path, offset, length)
            self.read[path] += len(data)
            return data

        def write_bytes(self, path, data):
            self.writes.append(path)

        def delete(self, path):
            self.writes.append(path)

        def list_paths(self, prefix):
            self.calls["list_paths"] += 1
            return self.disk.list_paths(prefix)

        def exists(self, path):
            self.calls["exists"] += 1
            return self.disk.exists(path)

        def stat(self, path):  # como o HEAD da nuvem: tamanho e data, sem o conteúdo
            self.calls["stat"] += 1
            info = local_cls._file(self.disk, path).stat()
            moment = datetime.fromtimestamp(info.st_mtime, tz=timezone.utc)
            return storage.ObjectInfo.build(path, info.st_size, moment)

        def last_modified(self, path):
            self.calls["last_modified"] += 1
            return self.disk.last_modified(path)

    return MeteredLake


# ---------------------------------------------------------------------------
# O contrato: last_modified não lê o arquivo; stat, no disco, lê (etag pelo conteúdo)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("kind", ["local", "volume_mounted"])
def test_last_modified_never_reads_the_file(kind, tmp_path, monkeypatch):
    """``Path.read_bytes`` vira armadilha: é por ele que o ``stat`` do disco lê o conteúdo para o etag."""
    if kind == "local":
        provider = LocalStorageProvider(tmp_path, container="datalake")
        client = provider.client()
    else:
        (tmp_path / "main" / "lake" / "datalake").mkdir(parents=True)
        provider = DatabricksStorageProvider("main.lake.datalake")
        client = DatabricksVolume("main.lake.datalake", mount_root=tmp_path)
    provider.save_data_buffer(b"0" * 4096, "clear/x/2026/12/2026.12.18/x.parquet", client)
    expected = provider.stat("clear/x/2026/12/2026.12.18/x.parquet", client).last_modified

    def refuse(self):
        raise AssertionError(f"leu o conteúdo de {self}")

    monkeypatch.setattr(Path, "read_bytes", refuse)
    assert provider.last_modified("clear/x/2026/12/2026.12.18/x.parquet", client) == expected
    with pytest.raises(Exception, match="leu o conteúdo"):  # a armadilha pega o stat, que lê para o etag
        provider.stat("clear/x/2026/12/2026.12.18/x.parquet", client)


# ---------------------------------------------------------------------------
# FRS-05: freshness lista e lê só a data de gravação
# ---------------------------------------------------------------------------
class Saldo(BaseEntity):
    """Saldo diário por conta."""

    class Columns:
        CONTA = Column("conta", str, nullable=False)
        VALOR = Column("valor", float)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "financeiro/saldo"
        self.filename = "saldo"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.freshness = Freshness(warn_after_hours=26, error_after_hours=50)


class Fechamento(BaseEntity):
    """Fechamento mensal por conta."""

    class Columns:
        CONTA = Column("conta", str, nullable=False)
        VALOR = Column("valor", float)

    def __init__(self, path_sufix: str):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.MODEL
        self.path_prefix = "financeiro/fechamento"
        self.filename = "fechamento"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveBySufix(path_sufix)
        self.freshness = Freshness(warn_after_hours=24 * 40)


def _rows(n):
    return pl.DataFrame({"conta": [f"c{i:06d}" for i in range(n)], "valor": [float(i) for i in range(n)]})


@pytest.mark.parametrize("layout", ["date", "sufix"])
def test_freshness_lists_and_reads_only_the_write_time(layout, tmp_path, monkeypatch):
    disk = template_storage.LocalContainer(tmp_path, "datalake")
    if layout == "date":
        for day in (17, 18):
            Saldo(datetime(2026, 12, day)).write_data_by_date(_rows(5000), disk)
        entity, partition = Saldo(datetime(2026, 12, 18)), "2026-12-18"
    else:
        for month in ("2026_11", "2026_12"):
            Fechamento(month).write_data_by_sufix(_rows(5000), disk)
        entity, partition = Fechamento("2026_12"), "2026_12"
    lake = metered(template_storage.LocalContainer)(tmp_path, "datalake")

    def refuse(self):
        raise AssertionError(f"leu o conteúdo de {self}")

    monkeypatch.setattr(Path, "read_bytes", refuse)
    status = entity.freshness_status(lake, NOW)

    assert status.partition == partition and status.files == 1
    assert lake.bodies == [] and lake.writes == []
    assert set(lake.calls) == {"list_paths", "last_modified"}, lake.calls  # nem stat, nem faixa, nem corpo
    assert sum(lake.read.values()) == 0


# ---------------------------------------------------------------------------
# AUD-02: audit lake lê a listagem, o rodapé do Parquet e o cabeçalho do CSV
# ---------------------------------------------------------------------------
@pytest.fixture
def example(tmp_path, monkeypatch, cli_runner):
    """Exemplo vendas com o pipeline rodado e o Parquet do clear e o CSV do raw inflados (MiB)."""
    root = copy_example(tmp_path, monkeypatch, MASK_KEY)
    seed(root)
    result = cli_runner(["run", PIPELINE, "--date", DAY.isoformat()], cwd=root)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    datalake = tmp_path / "lake" / "datalake"
    parquet = next(datalake.glob("clear/**/*.parquet"))
    table = pq.read_table(parquet)
    big = pa.concat_tables([table] * max(1, 20000 // max(1, table.num_rows)))
    pq.write_table(big, parquet, compression="none", use_dictionary=False)  # rodapé com o mesmo metadata
    csv = next(p for p in datalake.glob("raw/**/*.csv") if "cliente" in p.parts)
    header, body = csv.read_text(encoding="utf-8").split("\n", 1)
    csv.write_text(header + "\n" + body * ((1 << 20) // max(1, len(body)) + 2), encoding="utf-8")
    yield {"root": root, "lake": tmp_path / "lake", "parquet": parquet, "csv": csv}
    purge_modules("corp_data")
    purge_modules(PIPELINE)


def _findings(report):
    return sorted((f.code, f.severity, f.entity or "", f.column or "", f.path or "") for f in report.findings)


def test_audit_reads_only_footer_and_header_by_range(example):
    from daedaluspy.project.project import Project

    project = Project.load(example["root"])
    entities = [(i.lib, i.instance) for i in project.graph.entities.values() if i.instance is not None]
    local_cls = sys.modules["corp_data.data.base"].LocalContainer
    lake = metered(local_cls)(example["lake"], "datalake")
    disk = local_cls(example["lake"], "datalake")

    by_range = LakeAudit(entities, lambda _entity: lake, DAY).run()
    on_disk = LakeAudit(entities, lambda _entity: disk, DAY).run()

    datalake = example["lake"] / "datalake"
    parquet = example["parquet"].relative_to(datalake).as_posix()
    csv = example["csv"].relative_to(datalake).as_posix()
    parquet_size, csv_size = example["parquet"].stat().st_size, example["csv"].stat().st_size
    assert parquet_size > 1 << 20 and csv_size > 1 << 20
    assert lake.bodies == [] and lake.writes == []  # nenhum arquivo de dado lido inteiro, nada gravado
    assert 0 < lake.read[parquet] <= 3 * TAIL_BYTES and lake.read[parquet] < parquet_size // 10  # só o rodapé
    assert 0 < lake.read[csv] <= HEADER_CHUNK  # só o começo, até achar a primeira linha
    assert by_range.files_read == on_disk.files_read > 0
    assert _findings(by_range) == _findings(on_disk)  # pela faixa ou pelo disco, a mesma auditoria


def test_audit_and_freshness_commands_never_read_rows(example, cli_runner, monkeypatch):
    """Pela CLI, no lake local: nenhum leitor de linhas é chamado e nenhum arquivo de dado é lido inteiro."""
    datalake = (example["lake"] / "datalake").resolve()
    touched = []

    def is_data(target):
        path = Path(target).resolve()
        return datalake in path.parents and "_control" not in path.relative_to(datalake).parts

    def trap(name):
        def reader(*args, **kwargs):
            raise AssertionError(f"{name} leu linhas do lake")
        return reader

    for module, name in ((pl, "read_parquet"), (pl, "read_csv"), (pq, "read_table"), (pq.ParquetFile, "read"),
                         (pq.ParquetFile, "read_row_group"), (pq.ParquetFile, "iter_batches")):
        monkeypatch.setattr(module, name, trap(name))
    real_read_bytes = Path.read_bytes

    def read_bytes(self):
        if is_data(self):
            touched.append(str(self))
        return real_read_bytes(self)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    audit = cli_runner(["audit", "lake", "--date", DAY.isoformat(), "--json"], cwd=example["root"])
    assert audit["returncode"] in (0, 3), audit["stdout"] + audit["stderr"]
    assert "leu linhas" not in audit["stdout"] + audit["stderr"]
    assert touched == []

    real_open = builtins.open

    def opened(file, *args, **kwargs):
        if isinstance(file, (str, Path)) and is_data(file):
            touched.append(str(file))
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", opened)
    fresh = cli_runner(["freshness", "--select", "VendaCliente", "--now", "2026-12-18T12:00:00Z", "--json"],
                       cwd=example["root"])
    assert fresh["returncode"] == 0, fresh["stdout"] + fresh["stderr"]
    measured = json.loads(fresh["stdout"])["data"]["entities"]
    assert [(m["entity"], m["partition"], m["files"]) for m in measured] == [("VendaCliente", DAY.isoformat(), 1)]
    assert touched == []  # nem o stat que faz hash do conteúdo, nem open de arquivo de dado
