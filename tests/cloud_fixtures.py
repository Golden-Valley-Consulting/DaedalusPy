"""
Emuladores e dublês das nuvens para os testes de storage, segredos, Spark e doctor.

Emuladores reais quando existem (e o teste é pulado com o motivo quando não):

* Azurite (Azure Blob): ``AZURITE_CONNECTION_STRING`` para um Azurite já rodando, ou
  ``AZURITE_BLOB_BIN`` / ``azurite-blob`` no PATH (``npm install azurite``) para o teste subir um.
* moto (AWS S3 e Secrets Manager), em processo.
* gcp-storage-emulator (Google Cloud Storage), em processo, falando HTTP com o SDK real.

Databricks Files API e Snowflake não têm emulador: os dublês abaixo seguem a assinatura
do databricks-sdk 0.178 (``FilesAPI``) e do snowflake-connector-python 5.x
(``cursor.execute(sql, file_stream=...)``), interpretando PUT/GET/LIST/REMOVE.
"""
from __future__ import annotations

import io
import os
import re
import shutil
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, Iterator, List, Optional, Tuple

import pytest

AZURITE_ACCOUNT = "devstoreaccount1"
# Chave pública e documentada do emulador (não é segredo): https://learn.microsoft.com/azure/storage/common/storage-use-azurite
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_port(port: int, process: subprocess.Popen, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stderr = process.stderr.read().decode("utf-8", "replace") if process.stderr else ""
            pytest.skip(f"Azurite saiu ao iniciar (código {process.returncode}): {stderr[:300]}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    process.terminate()
    pytest.skip(f"Azurite não abriu a porta {port} em {timeout:.0f}s")


def azurite_connection_string(port: int) -> str:
    return (
        f"DefaultEndpointsProtocol=http;AccountName={AZURITE_ACCOUNT};AccountKey={AZURITE_KEY};"
        f"BlobEndpoint=http://127.0.0.1:{port}/{AZURITE_ACCOUNT};"
    )


@pytest.fixture(scope="session")
def azurite(tmp_path_factory) -> Iterator[str]:
    """Connection string de um Azurite (o teste sobe e derruba o processo). Pulado sem Azurite."""
    pytest.importorskip("azure.storage.blob", reason="azure-storage-blob não instalado (pip install azure-storage-blob)")
    running = os.environ.get("AZURITE_CONNECTION_STRING")
    if running:
        yield running
        return
    binary = os.environ.get("AZURITE_BLOB_BIN") or shutil.which("azurite-blob")
    if not binary or not Path(binary).exists():
        pytest.skip(
            "Azurite não encontrado: rode 'npm install azurite' e defina AZURITE_BLOB_BIN=<pasta>/node_modules/.bin/azurite-blob "
            "(ou ponha azurite-blob no PATH), ou aponte AZURITE_CONNECTION_STRING para um Azurite rodando."
        )
    port = free_port()
    location = tmp_path_factory.mktemp("azurite")
    process = subprocess.Popen(
        [binary, "--silent", "--location", str(location), "--blobHost", "127.0.0.1", "--blobPort", str(port),
         "--skipApiVersionCheck", "--disableTelemetry", "--loose"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    try:
        wait_port(port, process)
        yield azurite_connection_string(port)
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
        if process.stderr:
            process.stderr.close()


def azurite_container(connection_string: str, name: str):
    """``ContainerClient`` de um container novo no Azurite."""
    from azure.storage.blob import BlobServiceClient

    service = BlobServiceClient.from_connection_string(connection_string)
    container = service.get_container_client(name)
    if not container.exists():
        container.create_container()
    return container


@pytest.fixture(scope="session")
def s3_server(tmp_path_factory) -> Iterator[str]:
    """Endpoint S3 do moto em outro processo: o delta-rs segura o GIL enquanto lê, e um servidor na thread travaria."""
    pytest.importorskip("flask")
    pytest.importorskip("moto")
    port = free_port()
    log = (tmp_path_factory.mktemp("moto") / "moto.log").open("wb")
    process = subprocess.Popen([sys.executable, "-m", "moto.server", "-H", "127.0.0.1", "-p", str(port)], stdout=log, stderr=log)
    try:
        wait_port(port, process)
        yield f"http://127.0.0.1:{port}"
    finally:
        process.terminate()
        process.wait(timeout=10)
        log.close()


@pytest.fixture
def aws_env(monkeypatch):
    """Credenciais falsas para o moto (nada sai do processo)."""
    for name in ("AWS_PROFILE", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_REGION", "us-east-1")


@pytest.fixture
def gcs_bucket(monkeypatch):
    """``Bucket`` do google-cloud-storage real, falando com o gcp-storage-emulator em processo."""
    storage = pytest.importorskip("google.cloud.storage", reason="google-cloud-storage não instalado")
    server_module = pytest.importorskip("gcp_storage_emulator.server", reason="gcp-storage-emulator não instalado")
    from google.auth.credentials import AnonymousCredentials

    port = free_port()
    server = server_module.create_server("127.0.0.1", port, in_memory=True, default_bucket="datalake")
    server.start()
    monkeypatch.setenv("STORAGE_EMULATOR_HOST", f"http://127.0.0.1:{port}")
    try:
        client = storage.Client(project="test", credentials=AnonymousCredentials())
        yield client.bucket("datalake")
    finally:
        server.stop()


# ---------------------------------------------------------------------------
# Databricks Files API (databricks-sdk 0.178)
# ---------------------------------------------------------------------------
class NotFound(Exception):
    """Mesmo nome do erro do databricks-sdk (databricks.sdk.errors.NotFound)."""


class PermissionDenied(Exception):
    """Mesmo nome do erro do databricks-sdk (databricks.sdk.errors.PermissionDenied)."""


class FakeFilesAPI:
    """``WorkspaceClient().files`` em memória, com as assinaturas do databricks-sdk 0.178."""

    def __init__(self, volumes: Tuple[str, ...] = ("/Volumes/main/lake/datalake",), denied: bool = False):
        self.files: Dict[str, Tuple[bytes, datetime]] = {}
        self.volumes = volumes
        self.denied = denied
        self.calls: List[str] = []

    def _guard(self, path: str) -> None:
        if self.denied:
            raise PermissionDenied(f"User does not have READ VOLUME on {path}")
        if not any(path == v or path.startswith(v + "/") for v in self.volumes):
            raise NotFound(f"Volume for {path} does not exist")

    def upload(self, file_path: str, contents, *, overwrite: Optional[bool] = None) -> None:
        self.calls.append(f"upload {file_path}")
        self._guard(file_path)
        if not overwrite and file_path in self.files:
            raise RuntimeError("already exists")
        self.files[file_path] = (contents.read(), datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc))

    def download(self, file_path: str):
        self.calls.append(f"download {file_path}")
        self._guard(file_path)
        if file_path not in self.files:
            raise NotFound(f"The file {file_path} does not exist")
        return SimpleNamespace(contents=io.BytesIO(self.files[file_path][0]))

    def get_metadata(self, file_path: str):
        self._guard(file_path)
        if file_path not in self.files:
            raise NotFound(f"The file {file_path} does not exist")
        data, modified = self.files[file_path]
        return SimpleNamespace(content_length=len(data), last_modified=format_datetime(modified, usegmt=True))

    def list_directory_contents(self, directory_path: str) -> Iterator[SimpleNamespace]:
        self._guard(directory_path)
        base = directory_path.rstrip("/") + "/"
        children = set()
        for path in self.files:
            if path.startswith(base):
                head = path[len(base):].split("/", 1)
                children.add((base + head[0], len(head) > 1))
        if not children and not any(directory_path.rstrip("/") == v for v in self.volumes):
            raise NotFound(f"The directory {directory_path} does not exist")
        for path, is_dir in sorted(children):
            yield SimpleNamespace(path=path, is_directory=is_dir)

    def delete(self, file_path: str) -> None:
        self._guard(file_path)
        if file_path not in self.files:
            raise NotFound(f"The file {file_path} does not exist")
        del self.files[file_path]

    def get_directory_metadata(self, directory_path: str) -> None:
        self._guard(directory_path)


# ---------------------------------------------------------------------------
# Snowflake (snowflake-connector-python 5.x): PUT/GET/LIST/REMOVE num stage interno
# ---------------------------------------------------------------------------
class SnowflakeProgrammingError(Exception):
    """Como snowflake.connector.errors.ProgrammingError."""


_PUT = re.compile(r"^PUT 'file:///([^'/]+)' '@([A-Z0-9_.$]+)/(.*)' AUTO_COMPRESS=FALSE OVERWRITE=TRUE$")
_GET = re.compile(r"^GET '@([A-Z0-9_.$]+)/([^']+)' 'file://([^']+)/'$")
_LIST = re.compile(r"^LIST '@([A-Z0-9_.$]+)(?:/([^']*))?'$")
_REMOVE = re.compile(r"^REMOVE '@([A-Z0-9_.$]+)/([^']+)'$")


class FakeSnowflakeConnection:
    """Conexão em memória que entende só o SQL que a lib gera (e recusa o resto)."""

    def __init__(self, stages: Tuple[str, ...] = ("CORP_DB.LAKE.DATALAKE",), denied: bool = False):
        self.stages = {s: {} for s in stages}
        self.denied = denied
        self.statements: List[str] = []

    def cursor(self) -> "FakeCursor":
        return FakeCursor(self)

    def _stage(self, name: str) -> Dict[str, bytes]:
        if self.denied or name not in self.stages:
            raise SnowflakeProgrammingError(f"002003 (02000): SQL compilation error: Stage '{name}' does not exist or not authorized.")
        return self.stages[name]


class FakeCursor:
    def __init__(self, connection: FakeSnowflakeConnection):
        self.connection = connection
        self.rows: List[tuple] = []

    def execute(self, sql: str, file_stream=None, **kwargs):
        self.connection.statements.append(sql)
        if match := _PUT.match(sql):
            name, stage, folder = match.groups()
            if file_stream is None:
                raise SnowflakeProgrammingError("PUT sem arquivo local")
            files = self.connection._stage(stage)
            files[f"{folder.rstrip('/')}/{name}".lstrip("/")] = file_stream.read()
            self.rows = [(name, name, 1, 1, "NONE", "NONE", "UPLOADED", "")]
        elif match := _GET.match(sql):
            stage, path, local = match.groups()
            files = self.connection._stage(stage)
            self.rows = []
            for key, data in files.items():
                if key.startswith(path):
                    Path(local, key.rsplit("/", 1)[-1]).write_bytes(data)
                    self.rows.append((key, len(data), "DOWNLOADED", ""))
        elif match := _LIST.match(sql):
            stage, prefix = match.groups()
            files = self.connection._stage(stage)
            short = stage.rsplit(".", 1)[-1].lower()
            self.rows = [
                (f"{short}/{key}", len(data), f"md5-{len(data)}", "Fri, 18 Dec 2026 10:00:00 GMT")
                for key, data in sorted(files.items()) if key.startswith(prefix or "")
            ]
        elif match := _REMOVE.match(sql):
            stage, prefix = match.groups()
            files = self.connection._stage(stage)
            removed = [key for key in files if key.startswith(prefix)]
            for key in removed:
                del files[key]
            self.rows = [(key, "removed") for key in removed]
        else:
            raise SnowflakeProgrammingError(f"SQL não esperado pelo dublê: {sql}")
        return self

    def fetchall(self) -> List[tuple]:
        return self.rows

    def close(self) -> None:
        pass
