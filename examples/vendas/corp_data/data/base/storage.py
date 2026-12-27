# daedaluspy-template: data/base/storage.py v2.2.0 sha256:9f124c5468ebf50f
"""
Storage: o contrato do provedor (``StorageProvider``), o cliente, os erros, o disco local e o Spark. As nuvens
ficam em ``clouds.py``.
"""

from __future__ import annotations

import hashlib
import os
import re
import tempfile
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from io import BytesIO
from pathlib import Path, PurePosixPath
from typing import Any, Callable, ClassVar, Dict, List, Optional, Tuple, TypeVar, Union
from urllib.parse import unquote, urlsplit

T = TypeVar("T")


class StorageError(RuntimeError):
    """Falha de leitura ou gravação no storage. A mensagem nunca traz segredo."""


class StorageClientError(StorageError):
    """O cliente recebido não é do provedor ou do container da entidade."""


class StorageNotFound(StorageError, FileNotFoundError):
    """O caminho procurado não existe no storage."""


class StoragePermissionError(StorageError, PermissionError):
    """A identidade em uso não tem permissão (ou a credencial é inválida)."""


class StorageContainerMissing(StorageError):
    """O container (ou bucket) não existe ou não é visível para a identidade em uso."""


class StorageUnsupported(StorageError):
    """A operação não existe para este storage (ex.: Spark lendo stage do Snowflake)."""


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class ObjectInfo:
    """Metadado de um arquivo no storage, lido sem baixar o conteúdo."""

    path: str
    size: int
    last_modified: datetime  # horário de gravação, em UTC
    etag: str  # muda quando o conteúdo muda (controle do pipeline arquivo a arquivo)

    @classmethod
    def build(cls, path: str, size: Any, last_modified: Optional[datetime], etag: Optional[str] = None) -> "ObjectInfo":
        """Normaliza: horário em UTC e etag sempre preenchido (tamanho + horário quando o storage não dá etag)."""
        moment = _utc(last_modified) or _EPOCH
        size = int(size or 0)
        tag = str(etag).strip('"') if etag else f"{size:x}-{int(moment.timestamp() * 1000):x}"
        return cls(path=path, size=size, last_modified=moment, etag=tag)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "path": self.path, "size": self.size, "etag": self.etag,
            "last_modified": self.last_modified.astimezone(timezone.utc).isoformat(),
        }


@dataclass(frozen=True)
class DatasetAddress:
    """O endereço de uma entidade para os catálogos, sem a partição, no padrão de nomes do OpenLineage."""

    namespace: str  # onde mora: abfss://<container>@<conta>.dfs.core.windows.net, s3://<bucket>, postgres://<host>:5432
    name: str  # o nome lá dentro: clear/vendas/venda_cliente, ou <banco>.<schema>.<tabela>


_SECRET_PATTERNS: Tuple[Tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b(AccountKey|SharedAccessSignature|SharedAccessKey|password|pwd|secret|token|client_secret|private_key|sig)=([^;&\s'\"]+)"), r"\1=***"),
    (re.compile(r"(?i)([?&](?:sig|se|sp|sv|skoid|sktid|skt|ske|sks|skv|st|spr|srt|ss|X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|X-Goog-Signature|X-Goog-Credential|access_token|code))=([^&\s'\"]+)"), r"\1=***"),
    (re.compile(r"(?i)(Authorization:\s*)(Bearer|Basic|SharedKey)\s+\S+"), r"\1\2 ***"),
    (re.compile(r"(?i)\b(Bearer)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 ***"),
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S), "***"),
    (re.compile(r"\b(AKIA|ASIA)[A-Z0-9]{16}\b"), "***"),
    (re.compile(r"\bdapi[0-9a-f]{32}(-\d+)?\b"), "***"),
)


def redact_secrets(text: str) -> str:
    """Troca por ``***`` padrões de segredo (SAS, AccountKey, token, chave AWS, PAT do Databricks)."""
    for pattern, replacement in _SECRET_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def _short(exc: BaseException, limit: int = 300) -> str:
    """Primeira linha útil da mensagem do SDK, sem segredo e sem despejar o corpo da resposta."""
    text = " ".join(str(exc).split())
    text = redact_secrets(text)
    return text if len(text) <= limit else text[: limit - 1] + "…"


_UNSAFE_PATH = re.compile(r"[\x00-\x1f\x7f\\]")


def _clean_path(path: str) -> str:
    """Caminho relativo ao container: sem barra inicial, sem ``..``, sem caractere de controle."""
    if not isinstance(path, str) or not path.strip("/"):
        raise StorageError("Caminho vazio: informe um caminho relativo ao container.")
    if _UNSAFE_PATH.search(path):
        raise StorageError(f"Caminho inválido: {path!r}. Caractere de controle ou barra invertida não é aceito.")
    pure = PurePosixPath(path)
    if pure.is_absolute() or ".." in pure.parts:
        raise StorageError(f"Caminho inválido: '{path}'. Use um caminho relativo ao container, sem '..'.")
    return str(pure)


def _clean_prefix(prefix: str) -> str:
    """Pasta relativa ao container (vazio = o container inteiro)."""
    if prefix is None:
        return ""
    if not isinstance(prefix, str):
        raise StorageError(f"Prefixo inválido: {prefix!r}.")
    stripped = prefix.strip("/")
    return _clean_path(stripped) if stripped else ""


def _check_range(offset: Any, length: Any) -> None:
    for name, value in (("offset", offset), ("length", length)):
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise StorageError(f"read_range: {name} deve ser inteiro >= 0, recebeu {value!r}.")


def _utc(value: Optional[datetime]) -> Optional[datetime]:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _http_date(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return _utc(parsedate_to_datetime(value))
    except (TypeError, ValueError):
        return None


def _is_work_file(name: str) -> bool:
    """Arquivo de trabalho que não é dado: temporário da gravação atômica ou checksum do Hadoop (``.crc``)."""
    return name.startswith(".") and name.endswith((".tmp", ".bak", ".crc"))


class StorageClient(ABC):
    """Cliente que sabe ler e gravar sozinho."""

    kind: ClassVar[str] = ""
    container_name: str = ""

    @abstractmethod
    def read_bytes(self, path: str) -> bytes: ...

    @abstractmethod
    def write_bytes(self, path: str, data: bytes) -> None: ...

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        """Faixa ``[offset, offset + length)``. Padrão (storage sem faixa): lê o arquivo inteiro e corta."""
        return self.read_bytes(path)[offset:offset + length]

    @abstractmethod
    def list_paths(self, prefix: str) -> List[str]: ...

    @abstractmethod
    def exists(self, path: str) -> bool: ...

    @abstractmethod
    def stat(self, path: str) -> ObjectInfo: ...

    def last_modified(self, path: str) -> datetime:
        """Data de gravação (UTC). Padrão: a do ``stat``; quem calcula o etag pelo conteúdo sobrescreve."""
        return self.stat(path).last_modified

    @abstractmethod
    def delete(self, path: str) -> None: ...

    @abstractmethod
    def url(self, path: str) -> str: ...

    def spark_uri(self, path: str) -> str:
        """Endereço que o Spark lê. Nem todo storage tem (o stage do Snowflake não tem)."""
        raise StorageUnsupported(f"{type(self).__name__} não tem endereço que o Spark leia.")

    def check_access(self) -> None:
        """Confere que o container existe e é alcançável (padrão: listar a raiz)."""
        self.list_paths("")


class LocalContainer(StorageClient):
    """Container em disco: ``<root>/<container_name>/<path>``. Cliente de dev e CI, aceito por todo provedor."""

    kind = "local"

    def __init__(self, root: Union[str, Path], container_name: str):
        if not container_name or not isinstance(container_name, str):
            raise StorageError("LocalContainer precisa de container_name.")
        if "/" in container_name or "\\" in container_name or container_name in (".", ".."):
            raise StorageError(f"container_name inválido: {container_name!r}.")
        self.root = Path(root).resolve()
        self.container_name = container_name
        self.base = self.root / container_name

    @property
    def base_url(self) -> str:
        return self.base.as_uri()

    def _file(self, path: str) -> Path:
        target = (self.base / _clean_path(path)).resolve()
        if self.base != target and self.base not in target.parents:
            raise StorageError(f"Caminho '{path}' sai do container local.")
        return target

    def read_bytes(self, path: str) -> bytes:
        target = self._file(path)
        if not target.is_file():
            raise StorageNotFound(f"Arquivo não encontrado: {self.container_name}/{path}")
        return target.read_bytes()

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        target = self._file(path)
        if not target.is_file():
            raise StorageNotFound(f"Arquivo não encontrado: {self.container_name}/{path}")
        with open(target, "rb") as stream:
            stream.seek(offset)
            return stream.read(length)

    def write_bytes(self, path: str, data: bytes) -> None:
        """Grava num arquivo temporário e troca de uma vez: interrupção não deixa arquivo pela metade."""
        target = self._file(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        handle, temp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=target.parent)
        try:
            with os.fdopen(handle, "wb") as stream:
                stream.write(data)
            os.replace(temp_name, target)
        except BaseException:
            Path(temp_name).unlink(missing_ok=True)
            raise

    def list_paths(self, prefix: str) -> List[str]:
        prefix = _clean_prefix(prefix)
        start = self._file(prefix) if prefix else self.base
        if start.is_file():
            return [start.relative_to(self.base).as_posix()]
        if not start.is_dir():
            return []
        return sorted(
            p.relative_to(self.base).as_posix()
            for p in start.rglob("*")
            if p.is_file() and not _is_work_file(p.name)
        )

    def exists(self, path: str) -> bool:
        return self._file(path).is_file()

    def stat(self, path: str) -> ObjectInfo:
        target = self._file(path)
        if not target.is_file():
            raise StorageNotFound(f"Arquivo não encontrado: {self.container_name}/{path}")
        info = target.stat()
        digest = hashlib.sha256(target.read_bytes()).hexdigest()[:32]  # etag pelo conteúdo: mesmo arquivo regravado não roda de novo
        return ObjectInfo.build(_clean_path(path), info.st_size, datetime.fromtimestamp(info.st_mtime, tz=timezone.utc), digest)

    def last_modified(self, path: str) -> datetime:
        """Só o ``os.stat`` do arquivo: o ``stat`` lê o conteúdo para o etag, o freshness não precisa dele."""
        target = self._file(path)
        if not target.is_file():
            raise StorageNotFound(f"Arquivo não encontrado: {self.container_name}/{path}")
        return datetime.fromtimestamp(target.stat().st_mtime, tz=timezone.utc)

    def delete(self, path: str) -> None:
        target = self._file(path)
        if not target.is_file():
            raise StorageNotFound(f"Arquivo não encontrado: {self.container_name}/{path}")
        target.unlink()

    def url(self, path: str) -> str:
        return f"{self.base_url}/{_clean_path(path)}"

    def spark_uri(self, path: str) -> str:
        return self.url(path)

    def check_access(self) -> None:
        if self.base.exists() and not self.base.is_dir():
            raise StorageError(f"{self.base} existe e não é uma pasta.")
        existing = self.base
        while not existing.exists() and existing != existing.parent:
            existing = existing.parent
        if not os.access(existing, os.W_OK):
            raise StoragePermissionError(f"Sem permissão de escrita em {existing} (lake local em {self.base}).")

    def __repr__(self) -> str:
        return f"LocalContainer(root={str(self.root)!r}, container_name={self.container_name!r})"


# Esquemas de URI do Spark/Hadoop por nuvem.
_SPARK_SCHEMES: Dict[str, Tuple[str, ...]] = {
    "azure": ("abfss", "abfs"),
    "aws": ("s3a", "s3", "s3n"),
    "google": ("gs",),
    "databricks": ("dbfs", ""),
    "local": ("file",),
}


_VOLUME_PATH = re.compile(r"^/Volumes/([^/]+)/([^/]+)/([^/]+)(?:/(.*))?$")


def _container_from_uri(base_uri: str) -> Tuple[str, str, str]:
    """``(esquema, container, raiz)`` de uma URI do Spark (abfss, s3a, gs, /Volumes, file)."""
    parts = urlsplit(base_uri)
    scheme = parts.scheme.lower()
    if scheme in ("abfss", "abfs"):
        container, _, account = parts.netloc.partition("@")
        if not container or not account:
            raise StorageClientError(f"URI do Azure sem container@conta: {base_uri}")
        return scheme, container, parts.path.strip("/")
    if scheme in ("s3a", "s3", "s3n", "gs"):
        if not parts.netloc:
            raise StorageClientError(f"URI sem bucket: {base_uri}")
        return scheme, parts.netloc, parts.path.strip("/")
    if scheme in ("dbfs", ""):
        match = _VOLUME_PATH.match(parts.path.rstrip("/"))
        if not match:
            raise StorageClientError(f"Caminho do Databricks deve ser /Volumes/<catálogo>/<schema>/<volume>: {base_uri}")
        return scheme, ".".join(match.group(1, 2, 3)), (match.group(4) or "").strip("/")
    if scheme == "file":
        path = PurePosixPath(parts.path.rstrip("/"))
        return scheme, path.name, ""
    raise StorageClientError(f"Esquema de URI não suportado: '{scheme}' ({base_uri}).")


class SparkFileSystem(StorageClient):
    """O sistema de arquivos do Spark (Hadoop FileSystem) numa pasta base."""

    kind = "spark"

    def __init__(self, spark: Any, base_uri: str):
        if not isinstance(base_uri, str) or not base_uri:
            raise StorageClientError("SparkFileSystem precisa de base_uri.")
        self.scheme, self.container_name, self.root = _container_from_uri(base_uri)
        self.base_uri = base_uri.rstrip("/")
        self._spark = spark
        self._fs: Any = None

    # --- acesso ao Hadoop FileSystem -------------------------------------------
    @property
    def _jvm(self) -> Any:
        try:
            jvm = self._spark.sparkContext._jvm
        except Exception:  # Spark Connect não tem sparkContext (PySparkNotImplementedError): erro claro abaixo
            jvm = None
        if jvm is None:
            raise StorageUnsupported(
                "SparkFileSystem precisa do Spark clássico (py4j). No Spark Connect/serverless use "
                "DatabricksVolume ou o cliente do SDK da nuvem (AzureConfig.from_env etc.)."
            )
        return jvm

    def _path(self, path: str = "") -> Any:
        target = f"{self.base_uri}/{_clean_path(path)}" if path else self.base_uri
        return self._jvm.org.apache.hadoop.fs.Path(target)

    def _filesystem(self) -> Any:
        if self._fs is None:
            base = self._path()  # confere o py4j antes de tocar no sparkContext
            conf = self._spark.sparkContext._jsc.hadoopConfiguration()
            self._fs = base.getFileSystem(conf)
        return self._fs

    def _call(self, operation: str, path: str, func: Callable[[], T]) -> T:
        try:
            return func()
        except StorageError:
            raise
        except Exception as exc:  # erro do py4j/Hadoop: classifica pela classe Java
            text = str(exc)
            location = f"{self.base_uri}/{path}" if path else self.base_uri
            if "FileNotFoundException" in text:
                raise StorageNotFound(f"Arquivo não encontrado: {location}") from exc
            if "AccessDeniedException" in text or "AccessControlException" in text or "403" in text:
                raise StoragePermissionError(
                    f"Sem permissão para {operation} em {location}: confira a identidade do cluster ({_short(exc, 160)})."
                ) from exc
            raise StorageError(f"Falha ao {operation} {location} pelo Spark: {_short(exc)}") from exc

    # --- interface --------------------------------------------------------------
    def read_bytes(self, path: str) -> bytes:
        def run() -> bytes:
            stream = self._filesystem().open(self._path(path))
            try:
                data = self._jvm.org.apache.commons.io.IOUtils.toByteArray(stream)
            finally:
                stream.close()
            return bytes(data)

        return self._call("ler", path, run)

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        def run() -> bytes:
            fs = self._filesystem()
            target = self._path(path)
            size = int(fs.getFileStatus(target).getLen())
            wanted = max(0, min(length, size - offset))
            if wanted == 0:
                return b""
            stream = fs.open(target)
            try:
                stream.seek(offset)
                data = self._jvm.org.apache.commons.io.IOUtils.toByteArray(stream, wanted)
            finally:
                stream.close()
            return bytes(data)

        return self._call("ler", path, run)

    def write_bytes(self, path: str, data: bytes) -> None:
        """Grava num temporário ao lado e renomeia."""
        clean = _clean_path(path)
        parent, _, name = clean.rpartition("/")
        work = f"{parent + '/' if parent else ''}.{name}.{uuid.uuid4().hex}"
        temp, backup = f"{work}.tmp", f"{work}.bak"

        def run() -> None:
            fs = self._filesystem()
            temp_path, final_path, backup_path = self._path(temp), self._path(clean), self._path(backup)
            moved = False
            try:
                stream = fs.create(temp_path, True)
                try:
                    stream.write(bytearray(data))
                finally:
                    stream.close()
                if fs.exists(final_path):
                    if not fs.rename(final_path, backup_path):
                        raise StorageError(f"O Spark não conseguiu tirar {clean} do caminho para gravar a versão nova.")
                    moved = True
                if not fs.rename(temp_path, final_path):
                    raise StorageError(f"O Spark não conseguiu renomear {temp} para {clean}.")
            except BaseException:  # falha ou Ctrl-C em qualquer ponto: o anterior volta e o temporário some
                if moved and not fs.exists(final_path):
                    fs.rename(backup_path, final_path)
                    moved = False
                if fs.exists(temp_path):
                    fs.delete(temp_path, False)
                raise
            finally:
                if moved and fs.exists(backup_path):
                    fs.delete(backup_path, False)

        self._call("gravar", clean, run)

    def list_paths(self, prefix: str) -> List[str]:
        prefix = _clean_prefix(prefix)

        def run() -> List[str]:
            fs = self._filesystem()
            start = self._path(prefix) if prefix else self._path()
            if not fs.exists(start):
                return []
            base = str(self._path().toUri().getPath()).rstrip("/")
            found = []
            iterator = fs.listFiles(start, True)
            while iterator.hasNext():
                full = str(iterator.next().getPath().toUri().getPath())
                relative = full[len(base):].lstrip("/") if full.startswith(base) else full
                if not _is_work_file(relative.rsplit("/", 1)[-1]):
                    found.append(relative)
            return sorted(found)

        return self._call("listar", prefix, run)

    def exists(self, path: str) -> bool:
        def run() -> bool:
            fs = self._filesystem()
            target = self._path(path)
            return bool(fs.exists(target) and fs.getFileStatus(target).isFile())

        return self._call("conferir", path, run)

    def stat(self, path: str) -> ObjectInfo:
        def run() -> ObjectInfo:
            status = self._filesystem().getFileStatus(self._path(path))
            modified = datetime.fromtimestamp(int(status.getModificationTime()) / 1000, tz=timezone.utc)
            return ObjectInfo.build(_clean_path(path), int(status.getLen()), modified)

        return self._call("ler metadados de", path, run)

    def delete(self, path: str) -> None:
        def run() -> None:
            fs = self._filesystem()
            target = self._path(path)
            if not fs.exists(target):
                raise StorageNotFound(f"Arquivo não encontrado: {self.base_uri}/{path}")
            fs.delete(target, False)

        self._call("apagar", path, run)

    def url(self, path: str) -> str:
        return f"{self.base_uri}/{_clean_path(path)}"

    def spark_uri(self, path: str) -> str:
        return self.url(path)

    def check_access(self) -> None:
        self._call("acessar", "", lambda: self._filesystem().exists(self._path()))

    def __repr__(self) -> str:
        return f"SparkFileSystem(base_uri={self.base_uri!r})"


class StorageProvider:
    """Nuvem e container da entidade: confere o cliente, move bytes e traduz os erros do SDK."""

    provider_name: ClassVar[str] = ""
    client_description: ClassVar[str] = ""
    extra: ClassVar[str] = ""  # extra da lib gerada que instala o SDK: pip install <lib>[extra]
    portable_kinds: ClassVar[Tuple[str, ...]] = ()  # clientes portáteis aceitos além do LocalContainer
    spark_schemes: ClassVar[Tuple[str, ...]] = ()  # esquemas de SparkFileSystem aceitos além de file://
    note_size: ClassVar[int] = 1000  # a descrição de coluna que o catálogo aceita (o BigQuery vai até 1.024)
    stores_files: ClassVar[bool] = True  # banco e catálogo Iceberg guardam só tabela

    def __init__(self, container: Optional[str] = None):
        if container is not None and (not isinstance(container, str) or not container.strip()):
            raise StorageError(f"{type(self).__name__}: container inválido: {container!r}.")
        self.container = container
        self.root = ""  # pasta dentro do container onde o lake começa (OneLake: <lakehouse>.Lakehouse/Files)

    # --- 1.x: ler, gravar e conferir o cliente -----------------------------------
    def validate_client(self, storage_client: Any) -> None:
        """Cliente desta nuvem e do container declarado; senão StorageClientError."""
        if storage_client is None:
            raise StorageClientError(
                f"{type(self).__name__}: nenhum cliente de storage recebido. Passe {self.client_description}."
            )
        if isinstance(storage_client, StorageClient):
            self._check_portable(storage_client)
            return
        self._check_native_client(storage_client)

    def get_data_buffer(self, path: str, storage_client: Any) -> BytesIO:
        """Conteúdo do arquivo; StorageNotFound quando não existe."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            return BytesIO(storage_client.read_bytes(path))
        key = self._key(path)
        return BytesIO(self._native("ler", storage_client, path, lambda: self._read_native(storage_client, key)))

    def save_data_buffer(self, buffer: Union[BytesIO, bytes], path: str, storage_client: Any) -> None:
        """Grava o arquivo inteiro ou falha alto (nunca fica pela metade)."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(buffer, BytesIO):
            data = buffer.getvalue()
        elif isinstance(buffer, (bytes, bytearray)):
            data = bytes(buffer)
        else:
            raise StorageError(f"save_data_buffer espera BytesIO ou bytes, recebeu {type(buffer).__name__}.")
        if isinstance(storage_client, StorageClient):
            storage_client.write_bytes(path, data)
            return
        self._native("gravar", storage_client, path, lambda: self._write_native(storage_client, self._key(path), data))

    # --- caminhos e metadados ------------------------------------------------------
    def list_paths(self, prefix: str, storage_client: Any) -> List[str]:
        """Arquivos dentro da pasta ``prefix`` (recursivo), relativos ao container, em ordem."""
        self.validate_client(storage_client)
        prefix = _clean_prefix(prefix)
        if isinstance(storage_client, StorageClient):
            return sorted(storage_client.list_paths(prefix))
        key = self._key(prefix) if prefix else self.root
        keys = self._native("listar", storage_client, prefix,
                            lambda: self._list_native(storage_client, f"{key}/" if key else ""))
        return sorted(self._unkey(k) for k in keys if not k.endswith("/"))

    def exists(self, path: str, storage_client: Any) -> bool:
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            return storage_client.exists(path)
        return self._native("conferir", storage_client, path, lambda: self._exists_native(storage_client, self._key(path)))

    def stat(self, path: str, storage_client: Any) -> ObjectInfo:
        """Tamanho, data de gravação (UTC) e etag; StorageNotFound se não existe."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            return storage_client.stat(path)
        info = self._native("ler metadados de", storage_client, path,
                            lambda: self._stat_native(storage_client, self._key(path)))
        return ObjectInfo.build(path, info.size, info.last_modified, info.etag)

    def last_modified(self, path: str, storage_client: Any) -> datetime:
        """Só a data de gravação (UTC), sem ler o conteúdo."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            return storage_client.last_modified(path)
        return self.stat(path, storage_client).last_modified

    def read_range(self, path: str, offset: int, length: int, storage_client: Any) -> bytes:
        """Bytes ``[offset, offset + length)`` sem baixar o resto (rodapé do Parquet, cabeçalho do CSV)."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        _check_range(offset, length)
        if length == 0:
            return b""
        if isinstance(storage_client, StorageClient):
            return storage_client.read_range(path, offset, length)
        key = self._key(path)
        return self._native("ler", storage_client, path,
                            lambda: self._read_range_native(storage_client, key, offset, length))

    def delete(self, path: str, storage_client: Any) -> None:
        """Apaga um arquivo; StorageNotFound se não existe."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            storage_client.delete(path)
            return
        self._native("apagar", storage_client, path, lambda: self._delete_native(storage_client, self._key(path)))

    def url(self, path: str, storage_client: Any) -> str:
        """Endereço completo do arquivo (abfss://, s3://, gs://, /Volumes/..., @stage, file://)."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            return storage_client.url(path)
        return self._url_native(storage_client, self._key(path))

    def address(self, path: str, storage_client: Any) -> DatasetAddress:
        """O endereço do ``path`` para os catálogos, tirado do cliente recebido."""
        by_spark = isinstance(storage_client, SparkFileSystem)
        parts = urlsplit(self.spark_uri(path, storage_client) if by_spark else self.url(path, storage_client))
        if parts.scheme == "file":
            return DatasetAddress("file", unquote(parts.path))
        if not parts.netloc:  # volume do Databricks e stage do Snowflake: o endereço não tem servidor
            return DatasetAddress(f"{self.provider_name}://{self.container}", path)
        scheme = "s3" if parts.scheme in ("s3a", "s3n") else parts.scheme
        return DatasetAddress(f"{scheme}://{parts.netloc}", unquote(parts.path).lstrip("/"))

    def spark_uri(self, path: str, storage_client: Any) -> str:
        """Endereço que o Spark lê e grava (abfss://, s3a://, gs://, /Volumes/..., file://)."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, StorageClient):
            return storage_client.spark_uri(path)
        return self._spark_uri_native(storage_client, self._key(path))

    def table_location(self, path: str, storage_client: Any) -> Tuple[str, Dict[str, str]]:
        """Endereço e credencial de uma tabela Delta para o delta-rs, tirados do cliente recebido."""
        self.validate_client(storage_client)
        path = _clean_path(path)
        if isinstance(storage_client, LocalContainer):
            return str(storage_client._file(path)), {}
        if isinstance(storage_client, StorageClient):
            raise StorageUnsupported(
                f"{type(storage_client).__name__} não guarda tabela Delta. Use a entidade num lake Azure, OneLake, S3 ou "
                "GCS, ou declare a tabela com IcebergStorageProvider ou SQLStorageProvider."
            )
        return self._native("abrir", storage_client, path,
                            lambda: self._table_location_native(storage_client, self._key(path)))

    def table_path(self, path: str, name: str) -> str:
        """Onde mora a tabela Delta ``name``: o ``path`` do lake, ou a pasta que o catálogo da plataforma registra."""
        return path

    def table_client(self, storage_client: Any) -> Any:
        """O cliente que enxerga ``table_path`` (o mesmo do lake, salvo quando a tabela mora fora da raiz dele)."""
        return storage_client

    def _table_location_native(self, client: Any, key: str) -> Tuple[str, Dict[str, str]]:
        raise StorageUnsupported(f"{type(self).__name__} não guarda tabela Delta.")

    def check_access(self, storage_client: Any) -> None:
        """Alcance e permissão de leitura no container (``daedaluspy doctor --connection``)."""
        self.validate_client(storage_client)
        if isinstance(storage_client, StorageClient):
            storage_client.check_access()
            return
        self._native("acessar", storage_client, "", lambda: self._check_access_native(storage_client))

    def describe(self) -> Dict[str, Any]:
        info: Dict[str, Any] = {"provider": self.provider_name, "container": self.container, "extra": self.extra}
        if self.root:
            info["root"] = self.root
        return info

    # --- conferência do cliente ------------------------------------------------
    def _check_container_name(self, name: Optional[str]) -> None:
        if self.container is not None and not self._same_container(name, self.container):
            raise StorageClientError(
                f"O cliente aponta para o container '{name}', mas a entidade mora em "
                f"'{self.container}' ({type(self).__name__}). Nada foi lido nem gravado."
            )

    def _same_container(self, received: Optional[str], declared: str) -> bool:
        return received == declared

    def _check_portable(self, client: StorageClient) -> None:
        if isinstance(client, LocalContainer):
            self._check_container_name(client.container_name)
            return
        if isinstance(client, SparkFileSystem):
            if client.scheme == "file":
                self._check_container_name(client.container_name)
                return
            if client.scheme not in self.spark_schemes:
                expected = ", ".join(s + "://" for s in self.spark_schemes if s) or "(nenhuma)"
                raise StorageClientError(f"{type(self).__name__} não aceita {client!r}: esperava URI {expected}.")
            self._check_container_name(client.container_name)
            if client.root.strip("/") != self.root:
                raise StorageClientError(
                    f"O cliente Spark começa em '{client.root or '/'}', mas o lake desta entidade começa em "
                    f"'{self.root or '/'}' ({type(self).__name__})."
                )
            return
        if client.kind not in self.portable_kinds:
            raise StorageClientError(f"{type(self).__name__} espera {self.client_description}; recebeu {client!r}.")
        self._check_container_name(client.container_name)

    def _key(self, path: str) -> str:
        return f"{self.root}/{path}" if self.root else path

    def _unkey(self, key: str) -> str:
        if self.root and key.startswith(self.root + "/"):
            return key[len(self.root) + 1:]
        return key

    # --- tradução de erros -------------------------------------------------------
    def _native(self, operation: str, client: Any, path: str, func: Callable[[], T]) -> T:
        try:
            return func()
        except StorageError:
            raise
        except Exception as exc:  # erro do SDK: vira erro da lib, com o que fazer e sem segredo
            raise self._translate(operation, client, path, exc) from exc

    def _location(self, client: Any, path: str) -> str:
        try:
            return self._url_native(client, self._key(path)) if path else f"{self.provider_name}:{self.container}"
        except Exception:  # endereço é só para a mensagem; sem ele a mensagem usa o container
            return f"{self.container}/{path}"

    def _translate(self, operation: str, client: Any, path: str, exc: BaseException) -> StorageError:
        kind = self._classify(exc)
        if kind == "not_found" and not path:  # listar ou acessar a raiz: quem falta é o container
            kind = "missing_container"
        location = self._location(client, path)
        if kind == "not_found":
            return StorageNotFound(f"Arquivo não encontrado: {location}")
        if kind == "permission":
            return StoragePermissionError(
                f"Sem permissão para {operation} em {location} ({type(exc).__name__}). {self._permission_hint()}"
            )
        if kind == "missing_container":
            return StorageContainerMissing(
                f"O container '{self.container}' não existe ou não é visível para a identidade em uso ({location})."
            )
        if kind == "network":
            return StorageError(f"Sem conexão com o storage ao {operation} {location}: {_short(exc)}")
        return StorageError(f"Falha ao {operation} {location}: {type(exc).__name__}: {_short(exc)}")

    def _classify(self, exc: BaseException) -> str:
        """``not_found``, ``permission``, ``missing_container``, ``network`` ou ``other``."""
        return "other"

    def _permission_hint(self) -> str:
        return "Confira a identidade e o papel de menor privilégio em docs/clouds.md."

    # --- SDK da nuvem: Azure, OneLake, AWS e Google sobrescrevem -------------------
    def _check_native_client(self, client: Any) -> None:
        raise StorageClientError(f"{type(self).__name__} espera {self.client_description}; recebeu {type(client).__name__}.")

    def _read_native(self, client: Any, key: str) -> bytes:
        raise NotImplementedError

    def _read_range_native(self, client: Any, key: str, offset: int, length: int) -> bytes:
        return self._read_native(client, key)[offset:offset + length]  # SDK sem faixa: baixa e corta

    def _write_native(self, client: Any, key: str, data: bytes) -> None:
        raise NotImplementedError

    def _list_native(self, client: Any, prefix: str) -> List[str]:
        raise NotImplementedError

    def _exists_native(self, client: Any, key: str) -> bool:
        raise NotImplementedError

    def _stat_native(self, client: Any, key: str) -> ObjectInfo:
        raise NotImplementedError

    def _delete_native(self, client: Any, key: str) -> None:
        raise NotImplementedError

    def _url_native(self, client: Any, key: str) -> str:
        raise NotImplementedError

    def _spark_uri_native(self, client: Any, key: str) -> str:
        return self._url_native(client, key)

    def _check_access_native(self, client: Any) -> None:
        raise NotImplementedError

    def __repr__(self) -> str:
        return f"{type(self).__name__}(container={self.container!r})"


class LocalStorageProvider(StorageProvider):
    """Storage em disco local, para dev e CI: ``<root>/<container>/<caminho>``."""

    provider_name = "local"
    client_description = "o LocalContainer de LocalStorageProvider(root).client()"

    def __init__(self, root: Union[str, Path], container: str):
        if not isinstance(container, str) or not container.strip():
            raise StorageClientError("LocalStorageProvider pede o container: LocalStorageProvider(root, container=\"datalake\").")
        super().__init__(container=container)
        self.local_root = Path(root)
        self.local_container = container

    def client(self) -> LocalContainer:
        """Cliente do container local (a pasta nasce na primeira gravação)."""
        return LocalContainer(self.local_root, self.local_container)

    def _check_native_client(self, client: Any) -> None:
        raise StorageClientError(
            f"LocalStorageProvider aceita só LocalContainer (ou SparkFileSystem file://); recebeu {type(client).__name__}."
        )

    def __repr__(self) -> str:
        return f"LocalStorageProvider(root={str(self.local_root)!r}, container={self.container!r})"
