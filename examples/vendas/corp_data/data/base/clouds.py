# daedaluspy-template: data/base/clouds.py v2.2.0 sha256:e9fd4e57d9f3e5f9
"""Um provedor de storage por nuvem: Azure, OneLake, AWS, Google, Databricks e Snowflake. O dev configura a dele."""

from __future__ import annotations

import re
import shutil
import tempfile
from datetime import datetime
from io import BytesIO
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ClassVar,
    Dict,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)
from urllib.parse import quote, urlsplit

from .storage import (
    _SPARK_SCHEMES,
    LocalContainer,
    ObjectInfo,
    SparkFileSystem,
    StorageClient,
    StorageClientError,
    StorageError,
    StorageNotFound,
    StoragePermissionError,
    StorageProvider,
    StorageUnsupported,
    _clean_path,
    _clean_prefix,
    _http_date,
    _short,
)

if TYPE_CHECKING:
    from .storage import T


_VOLUME_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*\.[A-Za-z_][A-Za-z0-9_-]*\.[A-Za-z_][A-Za-z0-9_-]*$")


def _check_volume_name(name: str) -> str:
    if not isinstance(name, str) or not _VOLUME_NAME.match(name):
        raise StorageError(f"Volume inválido: {name!r}. Use o nome completo do Unity Catalog: catalogo.schema.volume.")
    return name


class DatabricksVolume(StorageClient):
    """Um Volume do Unity Catalog (``catalogo.schema.volume``)."""

    kind = "databricks_volume"

    def __init__(self, volume: str, workspace: Any = None, mount_root: Union[str, Path] = "/Volumes"):
        self.container_name = _check_volume_name(volume)
        catalog, schema, name = volume.split(".")
        self.volume_path = f"/Volumes/{catalog}/{schema}/{name}"
        self._workspace = workspace
        self._local = Path(mount_root).joinpath(catalog, schema, name) if workspace is None else None

    @property
    def uses_files_api(self) -> bool:
        return self._workspace is not None

    def _remote(self, path: str) -> str:
        return f"{self.volume_path}/{_clean_path(path)}"

    def _mounted(self, path: str) -> Path:
        if self._local is None:  # verificação explícita (com python -O um assert some)
            raise StorageError(
                f"O volume {self.volume_path} foi aberto pelo Files API (workspace=...) e o caminho '{path}' foi pedido "
                "como caminho montado. Onde: DatabricksVolume. Como corrigir: use DatabricksVolume sem workspace no "
                "cluster (caminho /Volumes montado) ou as operações do Files API fora dele. Nada foi lido nem gravado."
            )
        local = self._local
        target = (local / _clean_path(path)).resolve()
        base = local.resolve()
        if target != base and base not in target.parents:
            raise StorageError(f"Caminho '{path}' sai do volume.")
        return target

    def _call(self, operation: str, path: str, func: Callable[[], T]) -> T:
        try:
            return func()
        except StorageError:
            raise
        except FileNotFoundError as exc:
            raise StorageNotFound(f"Arquivo não encontrado: {self.volume_path}/{path}") from exc
        except PermissionError as exc:
            raise StoragePermissionError(
                f"Sem permissão para {operation} em {self.volume_path}/{path}: a identidade precisa de READ VOLUME "
                "(ler) ou WRITE VOLUME (gravar) no volume."
            ) from exc
        except Exception as exc:  # erros do databricks-sdk: classifica pelo nome, sem importar o SDK aqui
            name = type(exc).__name__
            location = f"{self.volume_path}/{path}" if path else self.volume_path
            if name in ("NotFound", "ResourceDoesNotExist"):
                raise StorageNotFound(f"Arquivo não encontrado: {location}") from exc
            if name in ("PermissionDenied", "Unauthenticated"):
                raise StoragePermissionError(
                    f"Sem permissão para {operation} em {location} ({name}): confira a identidade e os privilégios "
                    "READ VOLUME/WRITE VOLUME."
                ) from exc
            raise StorageError(f"Falha ao {operation} {location} no Databricks: {name}: {_short(exc)}") from exc

    def read_bytes(self, path: str) -> bytes:
        if self._local is not None:
            return self._call("ler", path, lambda: self._mounted(path).read_bytes())
        workspace = self._workspace

        def run() -> bytes:
            response = workspace.files.download(self._remote(path))
            contents = response.contents
            if contents is None:
                raise StorageError(f"O Files API devolveu resposta vazia para {self._remote(path)}.")
            try:
                return bytes(contents.read())
            finally:
                contents.close()

        return self._call("ler", path, run)

    def read_range(self, path: str, offset: int, length: int) -> bytes:
        """Montado: ``seek`` no arquivo. Files API não tem faixa: baixa e corta."""
        if self._local is not None:
            local = self._local
            return self._call("ler", path, lambda: LocalContainer(local.parent, local.name).read_range(path, offset, length))
        return super().read_range(path, offset, length)

    def write_bytes(self, path: str, data: bytes) -> None:
        if self._local is not None:
            container = LocalContainer(self._local.parent, self._local.name)
            self._call("gravar", path, lambda: container.write_bytes(path, data))
            return
        workspace = self._workspace
        self._call("gravar", path, lambda: workspace.files.upload(self._remote(path), BytesIO(data), overwrite=True))

    def list_paths(self, prefix: str) -> List[str]:
        prefix = _clean_prefix(prefix)
        if self._local is not None:
            local = self._local
            return self._call("listar", prefix, lambda: LocalContainer(local.parent, local.name).list_paths(prefix))
        workspace = self._workspace
        start = f"{self.volume_path}/{prefix}" if prefix else self.volume_path

        def walk(directory: str) -> Iterator[str]:
            for entry in workspace.files.list_directory_contents(directory):
                full = str(entry.path).rstrip("/")
                if entry.is_directory:
                    yield from walk(full)
                else:
                    yield full[len(self.volume_path):].lstrip("/")

        def run() -> List[str]:
            try:
                return sorted(walk(start))
            except Exception as exc:  # pasta que não existe = lista vazia, como nos outros storages
                if type(exc).__name__ in ("NotFound", "ResourceDoesNotExist"):
                    return []
                raise

        return self._call("listar", prefix, run)

    def exists(self, path: str) -> bool:
        if self._local is not None:
            return self._mounted(path).is_file()
        try:
            self.stat(path)
        except StorageNotFound:
            return False
        return True

    def stat(self, path: str) -> ObjectInfo:
        if self._local is not None:
            local = self._local
            return self._call("ler metadados de", path, lambda: LocalContainer(local.parent, local.name).stat(path))
        workspace = self._workspace

        def run() -> ObjectInfo:
            meta = workspace.files.get_metadata(self._remote(path))
            return ObjectInfo.build(_clean_path(path), meta.content_length, _http_date(meta.last_modified))

        return self._call("ler metadados de", path, run)

    def last_modified(self, path: str) -> datetime:
        if self._local is not None:  # montado: os.stat, sem o hash do conteúdo que o stat faz
            local = self._local
            return self._call("ler metadados de", path, lambda: LocalContainer(local.parent, local.name).last_modified(path))
        return self.stat(path).last_modified

    def delete(self, path: str) -> None:
        if self._local is not None:
            local = self._local
            self._call("apagar", path, lambda: LocalContainer(local.parent, local.name).delete(path))
            return
        workspace = self._workspace
        self._call("apagar", path, lambda: workspace.files.delete(self._remote(path)))

    def url(self, path: str) -> str:
        return self._remote(path)

    def spark_uri(self, path: str) -> str:
        return self._remote(path)

    def check_access(self) -> None:
        if self._local is not None:
            if not self._local.is_dir():
                raise StorageNotFound(f"Volume não montado em {self._local}: confira o nome e o acesso ao volume.")
            return
        workspace = self._workspace
        self._call("acessar", "", lambda: workspace.files.get_directory_metadata(self.volume_path))

    def __repr__(self) -> str:
        mode = "files_api" if self.uses_files_api else "montado"
        return f"DatabricksVolume({self.container_name!r}, modo={mode})"


_STAGE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*(\.[A-Za-z_][A-Za-z0-9_$]*){0,2}$")


_STAGE_PATH = re.compile(r"^[A-Za-z0-9_./=+-]+$")


def _check_stage_name(stage: str) -> str:
    if not isinstance(stage, str) or not _STAGE_NAME.match(stage):
        raise StorageError(f"Stage inválido: {stage!r}. Use banco.schema.stage (identificadores sem aspas).")
    return stage.upper()


class SnowflakeStage(StorageClient):
    """Um stage interno do Snowflake."""

    kind = "snowflake_stage"

    def __init__(self, connection: Any, stage: str):
        self.container_name = _check_stage_name(stage)
        self._connection = connection

    def _stage_path(self, path: str) -> str:
        clean = _clean_path(path) if path else ""
        if clean and not _STAGE_PATH.match(clean):
            raise StorageError(f"Caminho inválido para stage: {path!r}. Use letras, números e _ . / = + -.")
        return f"@{self.container_name}/{clean}" if clean else f"@{self.container_name}"

    def _execute(self, operation: str, path: str, sql: str, **kwargs: Any) -> List[Tuple[Any, ...]]:
        try:
            cursor = self._connection.cursor()
            try:
                cursor.execute(sql, **kwargs)
                return list(cursor.fetchall() or [])
            finally:
                cursor.close()
        except StorageError:
            raise
        except Exception as exc:  # erro do conector: sem SQL completo nem credencial na mensagem
            text = _short(exc)
            location = self._stage_path(path) if path else f"@{self.container_name}"
            if "does not exist or not authorized" in text or "Insufficient privileges" in text:
                raise StoragePermissionError(
                    f"Sem acesso ao stage {location}: o papel precisa de READ (ler) e WRITE (gravar) no stage. {text}"
                ) from exc
            raise StorageError(f"Falha ao {operation} {location} no Snowflake: {type(exc).__name__}: {text}") from exc

    def _list_rows(self, prefix: str) -> List[Tuple[str, int, Optional[str], Optional[datetime]]]:
        rows = self._execute("listar", prefix, f"LIST '{self._stage_path(prefix)}'")
        found = []
        for row in rows:
            name = str(row[0])
            relative = name.split("/", 1)[1] if "/" in name else ""
            if not relative:
                continue
            size = int(row[1]) if len(row) > 1 and row[1] is not None else 0
            etag = str(row[2]) if len(row) > 2 and row[2] is not None else None
            modified = _http_date(str(row[3])) if len(row) > 3 and row[3] is not None else None
            found.append((relative, size, etag, modified))
        return found

    def read_bytes(self, path: str) -> bytes:
        clean = _clean_path(path)
        name = clean.rsplit("/", 1)[-1]
        folder = tempfile.mkdtemp(prefix="daedalus-stage-")
        try:
            local = Path(folder).as_posix()
            self._execute("ler", clean, f"GET '{self._stage_path(clean)}' 'file://{local}/'")
            target = Path(folder) / name
            if not target.is_file():
                raise StorageNotFound(f"Arquivo não encontrado: {self._stage_path(clean)}")
            return target.read_bytes()
        finally:
            shutil.rmtree(folder, ignore_errors=True)

    def write_bytes(self, path: str, data: bytes) -> None:
        clean = _clean_path(path)
        stage_path = self._stage_path(clean)
        folder, _, name = stage_path.rpartition("/")
        self._execute(
            "gravar", clean,
            f"PUT 'file:///{name}' '{folder}/' AUTO_COMPRESS=FALSE OVERWRITE=TRUE",
            file_stream=BytesIO(data),
        )

    def list_paths(self, prefix: str) -> List[str]:
        prefix = _clean_prefix(prefix)
        wanted = f"{prefix}/" if prefix else ""
        return sorted(name for name, *_ in self._list_rows(wanted) if name.startswith(wanted))

    def _row(self, path: str) -> Optional[Tuple[str, int, Optional[str], Optional[datetime]]]:
        clean = _clean_path(path)
        for row in self._list_rows(clean):
            if row[0] == clean:
                return row
        return None

    def exists(self, path: str) -> bool:
        return self._row(path) is not None

    def stat(self, path: str) -> ObjectInfo:
        row = self._row(path)
        if row is None:
            raise StorageNotFound(f"Arquivo não encontrado: {self._stage_path(path)}")
        return ObjectInfo.build(row[0], row[1], row[3], row[2])

    def delete(self, path: str) -> None:
        clean = _clean_path(path)
        names = [row[0] for row in self._list_rows(clean)]
        if clean not in names:
            raise StorageNotFound(f"Arquivo não encontrado: {self._stage_path(clean)}")
        if names != [clean]:
            raise StorageError(
                f"REMOVE no Snowflake apaga por prefixo e {len(names) - 1} outro(s) arquivo(s) começam com "
                f"'{clean}'. Nada foi apagado."
            )
        self._execute("apagar", clean, f"REMOVE '{self._stage_path(clean)}'")

    def url(self, path: str) -> str:
        return self._stage_path(path)

    def spark_uri(self, path: str) -> str:
        raise StorageUnsupported(
            "O Spark não lê stage do Snowflake. Use engine=Engine.POLARS com SnowflakeStageProvider, ou leia a tabela "
            "pelo conector Spark do Snowflake fora da lib."
        )

    def check_access(self) -> None:
        self._list_rows("")

    def __repr__(self) -> str:
        return f"SnowflakeStage(stage={self.container_name!r})"


class AzureStorageProvider(StorageProvider):
    """Azure Blob Storage e ADLS Gen2 (o mesmo Blob API vale para conta com namespace hierárquico)."""

    provider_name = "azure"
    client_description = "o ContainerClient do container (AzureConfig.from_env(environ, container)) ou SparkFileSystem abfss://"
    extra = "azure"
    spark_schemes = _SPARK_SCHEMES["azure"]

    def _check_native_client(self, client: Any) -> None:
        if type(client).__module__.startswith("azure.storage.blob.aio"):
            raise StorageClientError(f"{type(self).__name__} usa o ContainerClient síncrono, não o de azure.storage.blob.aio.")
        if not all(hasattr(client, attr) for attr in ("get_blob_client", "container_name", "list_blobs", "account_name")):
            raise StorageClientError(
                f"{type(self).__name__} espera um ContainerClient do azure-storage-blob; recebeu {type(client).__name__}."
            )
        self._check_container_name(client.container_name)

    def _read_native(self, client: Any, key: str) -> bytes:
        return bytes(client.get_blob_client(key).download_blob().readall())

    def _read_range_native(self, client: Any, key: str, offset: int, length: int) -> bytes:
        try:
            return bytes(client.get_blob_client(key).download_blob(offset=offset, length=length).readall())
        except Exception as exc:  # 416 InvalidRange: começo além do fim do blob
            if getattr(exc, "status_code", None) == 416:
                return b""
            raise

    def _write_native(self, client: Any, key: str, data: bytes) -> None:
        # Acima de max_single_put_size o SDK manda blocos (Put Block) e só o Put Block List
        # publica o blob: interrupção no meio deixa o blob anterior intacto.
        client.get_blob_client(key).upload_blob(data, overwrite=True)

    def _list_native(self, client: Any, prefix: str) -> List[str]:
        # Conta com namespace hierárquico (ADLS Gen2) lista as pastas como blobs vazios com
        # metadata hdi_isfolder=true: pasta não é arquivo.
        return [
            str(blob.name) for blob in client.list_blobs(name_starts_with=prefix or None, include=["metadata"])
            if str((getattr(blob, "metadata", None) or {}).get("hdi_isfolder", "")).lower() != "true"
        ]

    def _exists_native(self, client: Any, key: str) -> bool:
        return bool(client.get_blob_client(key).exists())

    def _stat_native(self, client: Any, key: str) -> ObjectInfo:
        props = client.get_blob_client(key).get_blob_properties()
        return ObjectInfo.build(key, props.size, props.last_modified, props.etag)

    def _delete_native(self, client: Any, key: str) -> None:
        client.get_blob_client(key).delete_blob()

    def _check_access_native(self, client: Any) -> None:
        next(iter(client.list_blobs(results_per_page=1)), None)

    @staticmethod
    def _dfs_host(client: Any) -> Optional[str]:
        """Host do endpoint DFS (ADLS Gen2/OneLake) ou ``None`` quando o endpoint não é da nuvem (emulador)."""
        host = str(getattr(client, "primary_hostname", "") or urlsplit(str(client.url)).netloc).split("/")[0]
        if ".blob." in host:
            return host.replace(".blob.", ".dfs.", 1)
        if ".dfs." in host:
            return host
        return None

    def _url_native(self, client: Any, key: str) -> str:
        host = self._dfs_host(client)
        if host is None:  # Azurite e endpoints sem DFS: endereço HTTP do blob, sem a query (SAS)
            parts = urlsplit(str(client.url))
            return f"{parts.scheme}://{parts.netloc}{parts.path.rstrip('/')}/{quote(key)}"
        return f"abfss://{client.container_name}@{host}/{key}"

    def _spark_uri_native(self, client: Any, key: str) -> str:
        if self._dfs_host(client) is None:
            raise StorageUnsupported(
                f"O endpoint {client.url} não tem DFS (emulador?): o Spark não lê esse endereço. "
                "Rode Spark com LAKE_LOCAL_ROOT ou numa conta ADLS Gen2."
            )
        return self._url_native(client, key)

    def _table_location_native(self, client: Any, key: str) -> Tuple[str, Dict[str, str]]:
        parts = urlsplit(str(client.url))
        options = {"azure_storage_account_name": str(client.account_name)}
        credential = client.credential
        if parts.query:  # SAS na URL do cliente
            options["azure_storage_sas_key"] = parts.query
        elif hasattr(credential, "account_key"):
            options["azure_storage_account_key"] = str(credential.account_key)
        elif hasattr(credential, "signature"):
            options["azure_storage_sas_key"] = str(credential.signature)
        elif hasattr(credential, "get_token"):
            options["azure_storage_token"] = str(credential.get_token("https://storage.azure.com/.default").token)
        else:
            raise StorageUnsupported("O ContainerClient não tem credencial que a tabela Delta possa usar.")
        if self._dfs_host(client) is None:  # Azurite
            account = parts.path.strip("/").split("/")[0]
            options.update(azure_storage_endpoint=f"{parts.scheme}://{parts.netloc}/{account}",
                           allow_http=str(parts.scheme == "http").lower())
            return f"az://{client.container_name}/{key}", options
        return self._url_native(client, key), options

    def _classify(self, exc: BaseException) -> str:
        name = type(exc).__name__
        code = str(getattr(exc, "error_code", "") or "")
        status = getattr(exc, "status_code", None)
        if code == "ContainerNotFound":
            return "missing_container"
        if name in ("ResourceNotFoundError",) or code == "BlobNotFound" or status == 404:
            return "not_found"
        if name in ("ClientAuthenticationError", "CredentialUnavailableError") or status in (401, 403):
            return "permission"
        if name in ("ServiceRequestError", "ServiceResponseError"):
            return "network"
        return "other"

    def _permission_hint(self) -> str:
        return (
            "Dê à identidade (managed identity do Synapse/Fabric/AKS ou service principal) o papel "
            "'Storage Blob Data Reader' (ler) ou 'Storage Blob Data Contributor' (gravar) só neste container."
        )


_GUID = re.compile(r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")


def onelake_item(workspace: str, lakehouse: str) -> str:
    """A pasta do lakehouse no OneLake: ``<nome>.Lakehouse``, ou só o GUID quando os dois são GUID (regra da Microsoft)."""
    guids = [bool(_GUID.fullmatch(name)) for name in (workspace, lakehouse)]
    if any(guids) and not all(guids):
        raise StorageError("OneLake: use o nome do workspace e o do lakehouse, ou o GUID dos dois; a mistura não funciona.")
    return lakehouse if all(guids) else f"{lakehouse}.Lakehouse"


def require_plain_workspace(workspace: str) -> str:
    """O Spark e o Delta não abrem workspace com espaço no nome."""
    if re.search(r"\s", workspace):
        raise StorageError(
            f"O workspace '{workspace}' tem espaço no nome, e o Spark e o Delta não abrem esse endereço no OneLake. Como "
            "corrigir: use o GUID do workspace e o do lakehouse (estão na URL do Fabric)."
        )
    return workspace


class OneLakeStorageProvider(AzureStorageProvider):
    """
    OneLake do Microsoft Fabric, que fala o mesmo Blob/ADLS API. Com ``schema``, a tabela Delta da entidade vai para
    ``Tables/<schema>/<tabela>``, que o lakehouse registra sozinho no catálogo; sem ele, fica em ``Files``.
    """

    TABLES: ClassVar[str] = "Tables/"

    provider_name = "onelake"
    client_description = "o ContainerClient do workspace no OneLake (OneLakeConfig.from_env(environ, workspace)) ou SparkFileSystem abfss://"

    def __init__(self, workspace: str, lakehouse: str, schema: Optional[str] = None):
        super().__init__(container=workspace)
        if not isinstance(lakehouse, str) or not re.match(r"^[A-Za-z0-9_-]+$", lakehouse):
            raise StorageError(f"Lakehouse inválido: {lakehouse!r}. Use o nome do item, sem '.Lakehouse'.")
        self.lakehouse = lakehouse
        if schema is not None and (not isinstance(schema, str) or not re.match(r"^[A-Za-z0-9_]+$", schema)):
            raise StorageError(f"Schema inválido: {schema!r}. Use letras, números e '_' (ex.: dbo).")
        self.schema = schema
        self.item = onelake_item(workspace, lakehouse)
        self.root = f"{self.item}/Files"

    def describe(self) -> Dict[str, Any]:
        info = {**super().describe(), "workspace": self.container, "lakehouse": self.lakehouse}
        return {**info, "schema": self.schema} if self.schema else info

    def table_path(self, path: str, name: str) -> str:
        return f"{self.TABLES}{self.schema}/{name}" if self.schema else path

    def table_client(self, storage_client: Any) -> Any:
        """O cliente do Spark começa em ``Files``; ``Tables`` é a pasta ao lado."""
        if not self.schema or not isinstance(storage_client, SparkFileSystem) or storage_client.scheme == "file":
            return storage_client
        return SparkFileSystem(storage_client._spark, storage_client.base_uri.removesuffix("/Files"))

    def _key(self, path: str) -> str:
        if self.schema and path.startswith(self.TABLES):
            return f"{self.item}/{path}"
        return super()._key(path)

    def _unkey(self, key: str) -> str:
        home = f"{self.item}/"
        return key[len(home):] if self.schema and key.startswith(home + self.TABLES) else super()._unkey(key)

    def _url_native(self, client: Any, key: str) -> str:
        require_plain_workspace(self.container or "")
        return super()._url_native(client, key)

    def spark_uri(self, path: str, storage_client: Any) -> str:
        if self.schema and path.startswith(self.TABLES):
            self.validate_client(storage_client)
            storage_client = self.table_client(storage_client)
            if isinstance(storage_client, SparkFileSystem):
                return storage_client.spark_uri(path)
        return super().spark_uri(path, storage_client)

    def _permission_hint(self) -> str:
        return (
            "Dê à identidade o papel Contributor no workspace (gravar) ou Viewer com acesso ao item "
            "(ler), ou uma regra de OneLake security que cubra as pastas Files e Tables."
        )

    def __repr__(self) -> str:
        return f"OneLakeStorageProvider(workspace={self.container!r}, lakehouse={self.lakehouse!r})"


class AWSStorageProvider(StorageProvider):
    """AWS S3. O cliente é o ``Bucket`` do boto3 (``AWSConfig.from_env``) ou um ``SparkFileSystem`` em ``s3a://``."""

    provider_name = "aws"
    client_description = "o Bucket do boto3 (AWSConfig.from_env(environ, bucket)) ou SparkFileSystem s3a://"
    extra = "aws"
    spark_schemes = _SPARK_SCHEMES["aws"]

    def _check_native_client(self, client: Any) -> None:
        meta = getattr(client, "meta", None)
        service = getattr(meta, "service_name", None)
        if service != "s3" or type(client).__name__ != "s3.Bucket" or not hasattr(client, "name"):
            raise StorageClientError(
                f"{type(self).__name__} espera o Bucket do boto3 (boto3.resource('s3').Bucket(nome)); "
                f"recebeu {type(client).__name__}."
            )
        self._check_container_name(client.name)

    def _read_native(self, client: Any, key: str) -> bytes:
        body = client.Object(key).get()["Body"]
        try:
            return bytes(body.read())
        finally:
            body.close()

    def _read_range_native(self, client: Any, key: str, offset: int, length: int) -> bytes:
        try:
            body = client.Object(key).get(Range=f"bytes={offset}-{offset + length - 1}")["Body"]
        except Exception as exc:  # InvalidRange (416): começo além do fim do objeto
            response = getattr(exc, "response", None) or {}
            code = str(response.get("Error", {}).get("Code", "")) if isinstance(response, dict) else ""
            if code == "InvalidRange":
                return b""
            raise
        try:
            return bytes(body.read())
        finally:
            body.close()

    def _write_native(self, client: Any, key: str, data: bytes) -> None:
        # Um PutObject só: o objeto aparece inteiro quando a requisição termina, nunca pela metade.
        client.put_object(Key=key, Body=data)

    def _list_native(self, client: Any, prefix: str) -> List[str]:
        return [str(obj.key) for obj in client.objects.filter(Prefix=prefix)]

    def _head(self, client: Any, key: str) -> Dict[str, Any]:
        result: Dict[str, Any] = client.meta.client.head_object(Bucket=client.name, Key=key)
        return result

    def _exists_native(self, client: Any, key: str) -> bool:
        try:
            self._head(client, key)
        except Exception as exc:
            if self._classify(exc) == "not_found":
                return False
            raise
        return True

    def _stat_native(self, client: Any, key: str) -> ObjectInfo:
        head = self._head(client, key)
        return ObjectInfo.build(key, head.get("ContentLength"), head.get("LastModified"), head.get("ETag"))

    def _delete_native(self, client: Any, key: str) -> None:
        if not self._exists_native(client, key):
            raise StorageNotFound(f"Arquivo não encontrado: s3://{client.name}/{key}")
        client.Object(key).delete()

    def _check_access_native(self, client: Any) -> None:
        client.meta.client.head_bucket(Bucket=client.name)

    def _url_native(self, client: Any, key: str) -> str:
        return f"s3://{client.name}/{key}"

    def _spark_uri_native(self, client: Any, key: str) -> str:
        return f"s3a://{client.name}/{key}"

    def _table_location_native(self, client: Any, key: str) -> Tuple[str, Dict[str, str]]:
        api = client.meta.client
        options = {"aws_region": str(api.meta.region_name or "us-east-1")}
        endpoint = str(api.meta.endpoint_url or "")
        if endpoint and not urlsplit(endpoint).netloc.endswith((".amazonaws.com", ".amazonaws.com.cn")):  # MinIO
            options.update(aws_endpoint_url=endpoint, allow_http=str(endpoint.startswith("http://")).lower())
        found = api._request_signer._credentials
        if found is not None:
            frozen = found.get_frozen_credentials()
            options.update(aws_access_key_id=frozen.access_key, aws_secret_access_key=frozen.secret_key)
            if frozen.token:
                options["aws_session_token"] = frozen.token
        return self._url_native(client, key), options

    def _classify(self, exc: BaseException) -> str:
        name = type(exc).__name__
        response = getattr(exc, "response", None) or {}
        error = response.get("Error", {}) if isinstance(response, dict) else {}
        code = str(error.get("Code", ""))
        if code == "NoSuchBucket":
            return "missing_container"
        if code in ("NoSuchKey", "404", "NotFound"):
            return "not_found"
        if code in ("AccessDenied", "403", "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken"):
            return "permission"
        if name in ("NoCredentialsError", "PartialCredentialsError", "CredentialRetrievalError"):
            return "permission"
        if name in ("EndpointConnectionError", "ConnectTimeoutError", "ReadTimeoutError"):
            return "network"
        return "other"

    def _permission_hint(self) -> str:
        return (
            "Dê ao papel IAM do job (Glue/EMR/Lambda) s3:ListBucket no bucket e s3:GetObject/s3:PutObject/s3:DeleteObject "
            "nos prefixos do lake (com KMS, kms:Decrypt e kms:GenerateDataKey na chave). Credencial pela cadeia padrão do boto3, nunca no código."
        )


class GoogleStorageProvider(StorageProvider):
    """Google Cloud Storage: cliente ``Bucket`` (``GoogleConfig.from_env``) ou SparkFileSystem ``gs://``."""

    provider_name = "google"
    client_description = "o Bucket do google-cloud-storage (GoogleConfig.from_env(environ, bucket)) ou SparkFileSystem gs://"
    extra = "gcp"
    spark_schemes = _SPARK_SCHEMES["google"]

    def _check_native_client(self, client: Any) -> None:
        if not all(hasattr(client, attr) for attr in ("blob", "list_blobs", "get_blob", "name", "client")):
            raise StorageClientError(
                f"{type(self).__name__} espera o Bucket do google-cloud-storage; recebeu {type(client).__name__}."
            )
        self._check_container_name(client.name)

    def _read_native(self, client: Any, key: str) -> bytes:
        return bytes(client.blob(key).download_as_bytes())

    def _read_range_native(self, client: Any, key: str, offset: int, length: int) -> bytes:
        try:
            return bytes(client.blob(key).download_as_bytes(start=offset, end=offset + length - 1))
        except Exception as exc:  # RequestRangeNotSatisfiable (416): começo além do fim do objeto
            if getattr(exc, "code", None) == 416:
                return b""
            raise

    def _write_native(self, client: Any, key: str, data: bytes) -> None:
        # Upload simples ou resumable: o objeto só existe quando o upload é finalizado.
        client.blob(key).upload_from_string(data, content_type="application/octet-stream")

    def _list_native(self, client: Any, prefix: str) -> List[str]:
        return [str(blob.name) for blob in client.list_blobs(prefix=prefix or None)]

    def _exists_native(self, client: Any, key: str) -> bool:
        return bool(client.blob(key).exists())

    def _stat_native(self, client: Any, key: str) -> ObjectInfo:
        blob = client.get_blob(key)
        if blob is None:
            raise StorageNotFound(f"Arquivo não encontrado: gs://{client.name}/{key}")
        return ObjectInfo.build(key, blob.size, blob.updated, blob.etag)

    def _delete_native(self, client: Any, key: str) -> None:
        client.blob(key).delete()

    def _check_access_native(self, client: Any) -> None:
        next(iter(client.list_blobs(max_results=1)), None)

    def _url_native(self, client: Any, key: str) -> str:
        return f"gs://{client.name}/{key}"

    def _table_location_native(self, client: Any, key: str) -> Tuple[str, Dict[str, str]]:
        return self._url_native(client, key), {}  # o delta-rs usa a identidade do ambiente (ADC), a mesma do job

    def _classify(self, exc: BaseException) -> str:
        name = type(exc).__name__
        code = getattr(exc, "code", None)
        if name == "NotFound" or code == 404:
            return "not_found"
        if name in ("Forbidden", "Unauthorized", "DefaultCredentialsError", "RefreshError") or code in (401, 403):
            return "permission"
        if name in ("ConnectionError", "ServiceUnavailable", "RetryError", "TransportError"):
            return "network"
        return "other"

    def _permission_hint(self) -> str:
        return (
            "Dê à service account do job roles/storage.objectViewer (ler) ou roles/storage.objectUser (gravar) "
            "só neste bucket. Credencial pelo ADC/Workload Identity, nunca em arquivo versionado."
        )


class DatabricksStorageProvider(StorageProvider):
    """Volume do Unity Catalog no Databricks."""

    provider_name = "databricks"
    client_description = "o DatabricksVolume do volume (DatabricksConfig.from_env(environ, volume)) ou SparkFileSystem /Volumes/..."
    extra = "databricks"
    portable_kinds = ("databricks_volume",)
    spark_schemes = _SPARK_SCHEMES["databricks"]

    def __init__(self, container: str):
        super().__init__(container=_check_volume_name(container))

    def _permission_hint(self) -> str:
        return "Conceda READ VOLUME (ler) ou WRITE VOLUME (gravar) neste volume e USE CATALOG/USE SCHEMA no caminho."


class SnowflakeStageProvider(StorageProvider):
    """Stage interno do Snowflake."""

    provider_name = "snowflake"
    client_description = "o SnowflakeStage do stage (SnowflakeConfig.from_env(environ, stage, secrets))"
    extra = "snowflake"
    portable_kinds = ("snowflake_stage",)

    def __init__(self, container: str):
        super().__init__(container=_check_stage_name(container))

    def _same_container(self, received: Optional[str], declared: str) -> bool:
        return (received or "").upper() == declared.upper()
