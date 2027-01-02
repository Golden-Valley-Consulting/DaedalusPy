# daedaluspy-template: data/base/tables.py v2.4.0 sha256:7405dc8852cae5bc
"""
Tabelas: Delta, Iceberg e bancos SQL (PostgreSQL e outros, SQL Server), com o handler e o provedor de cada
uma.
"""

from __future__ import annotations

import importlib
import re
import uuid
import warnings
from abc import abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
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
    Sequence,
    Set,
    Tuple,
)

import polars as pl

from ...tools.frames import is_null, rows_frame
from ...tools.logger.redact import verbose_log, verbose_text
from ...tools.text import plural
from .columns import (
    EntityDeclarationError,
)
from .handlers import FileExtensionHandler
from .save_by import (
    SaveBy,
)
from .storage import (
    DatasetAddress,
    SparkFileSystem,
    StorageClient,
    StorageClientError,
    StorageError,
    StorageNotFound,
    StoragePermissionError,
    StorageProvider,
    StorageUnsupported,
    _utc,
)

if TYPE_CHECKING:
    from .entity import BaseEntity
    from .storage import T


class _TableStoreProvider(StorageProvider):
    """Base de quem guarda tabelas por nome (banco ou catálogo), e não arquivos por caminho."""

    stores_files = False

    def __init__(self, container: str, schema: str, table: Optional[str] = None):
        super().__init__(container=container)
        for label, value in (("schema", schema), ("table", table)):
            if value is None and label == "table":
                continue
            if not isinstance(value, str) or not re.match(r"[A-Za-z_][A-Za-z0-9_$]*\Z", value):
                raise StorageError(f"{type(self).__name__}: {label} inválido: {value!r}. Use letras, números e '_'.")
        self.schema = schema
        self.table = table  # só para tabela que já existe com nome fora do snake_case (ex.: SC5010)

    def table_name(self, filename: Optional[str]) -> str:
        """``<banco ou catálogo>.<schema>.<tabela>``: o ``filename`` da entidade, ou ``table``."""
        return f"{self.container}.{self.schema}.{self.table or filename}"

    def url(self, path: str, storage_client: Any) -> str:
        self.validate_client(storage_client)
        return path

    def address(self, path: str, storage_client: Any) -> DatasetAddress:
        self.validate_client(storage_client)
        return self._address(path, storage_client)

    def _address(self, path: str, client: Any) -> DatasetAddress:
        return DatasetAddress(f"{self.provider_name}://{self.container}", path)

    def table_handler(self, client: Any) -> Optional["TableHandler"]:
        """O handler próprio da plataforma; ``None`` usa o do ``file_handler`` da entidade."""
        return None

    def _native(self, operation: str, client: Any, path: str, func: Callable[[], T]) -> T:
        try:
            return func()
        except StorageError:
            raise
        except NotImplementedError:
            raise StorageUnsupported(
                f"{type(self).__name__} guarda tabelas, não arquivos: não dá para {operation} '{path}'.") from None
        except Exception as exc:
            verbose_log.debug("%s ao %s %s: %s", type(exc).__name__, operation, self.container, verbose_text(str(exc)))
            raise StorageError(f"Falha ao {operation} {self.provider_name}:{self.container} ({type(exc).__name__}); "
                               "rode com --verbose para ver o texto do erro.") from None

    def describe(self) -> Dict[str, Any]:
        info = {**super().describe(), "schema": self.schema}
        return {**info, "table": self.table} if self.table else info


class SQLStorageProvider(_TableStoreProvider):
    """Banco relacional pelo SQLAlchemy (PostgreSQL e outros). SQL Server é ``TSQLStorageProvider``."""

    provider_name = "sql"
    client_description = "o Engine do SQLAlchemy do banco (DatabaseConfig.from_env(environ, database, secrets))"
    extra = "sql"

    def __init__(self, database: str, schema: str, table: Optional[str] = None):
        super().__init__(database, schema, table)

    def _accepts_dialect(self, name: str) -> bool:
        return name != "mssql"

    def _check_native_client(self, client: Any) -> None:
        dialect = getattr(getattr(client, "dialect", None), "name", None)
        if dialect is None or not hasattr(client, "connect") or not hasattr(client, "url"):
            super()._check_native_client(client)
        if dialect == "sqlite":  # o banco local do dev e do CI, aceito por todo provedor como o LocalContainer
            self._check_container_name(Path(str(client.url.database or "")).stem)
            return
        if not self._accepts_dialect(str(dialect)):
            raise StorageClientError(
                f"{type(self).__name__} não aceita um Engine de {dialect}: SQL Server é TSQLStorageProvider e os outros "
                "bancos são SQLStorageProvider."
            )
        self._check_container_name(client.url.database)

    def _address(self, path: str, client: Any) -> DatasetAddress:
        url, dialect = client.url, str(client.dialect.name)
        if dialect == "sqlite":
            return DatasetAddress("file", f"{url.database}/{path}")
        scheme, port = {"postgresql": ("postgres", 5432), "mssql": ("mssql", 1433), "mysql": ("mysql", 3306),
                        "oracle": ("oracle", 1521)}.get(dialect, (dialect, None))
        port = url.port or port
        return DatasetAddress(f"{scheme}://{url.host}" + (f":{port}" if port else ""), path)

    def _check_access_native(self, client: Any) -> None:
        import sqlalchemy as sa

        with client.connect() as connection:
            connection.execute(sa.select(1))

    def _permission_hint(self) -> str:
        return (f"Dê ao usuário SELECT, INSERT e DELETE no schema {self.schema} (e CREATE TABLE e ALTER para a lib criar a "
                "tabela), e nada fora dele.")


class TSQLStorageProvider(SQLStorageProvider):
    """SQL Server e Azure SQL (T-SQL)."""

    provider_name = "tsql"
    client_description = "o Engine do SQLAlchemy do SQL Server (TSQLConfig.from_env(environ, database, secrets))"
    extra = "tsql"

    def _accepts_dialect(self, name: str) -> bool:
        return name == "mssql"


class IcebergStorageProvider(_TableStoreProvider):
    """Catálogo Iceberg (REST, Glue, Hive ou SQL). O arquivo fica onde o catálogo diz."""

    provider_name = "iceberg"
    client_description = "o Catalog do pyiceberg (IcebergConfig.from_env(environ, catalog, secrets))"
    extra = "iceberg"

    def __init__(self, catalog: str, namespace: str, table: Optional[str] = None):
        super().__init__(catalog, namespace, table)

    def _check_native_client(self, client: Any) -> None:
        if not all(hasattr(client, name) for name in ("load_table", "create_table_transaction", "name")):
            super()._check_native_client(client)
        self._check_container_name(client.name)

    def _check_access_native(self, client: Any) -> None:
        client.list_namespaces()

    def _permission_hint(self) -> str:
        return f"Dê à identidade leitura e escrita nas tabelas do namespace {self.schema} do catálogo {self.container}."


ICEBERG_PROVIDERS = ("iceberg", "glue")  # provedores que guardam tabela Iceberg num catálogo


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
WRITTEN_AT = "_written_at"  # coluna da lib em toda tabela que ela grava: o instante (UTC), para o freshness


LIB_TABLE_COLUMNS = ("_date_reference", "_path_sufix", WRITTEN_AT)


TABLE_MODES = ("overwrite", "append", "merge")


class TableSchemaError(StorageError):
    """A tabela que já existe não bate com o contrato da entidade (ou não foi criada pela lib)."""


@dataclass(frozen=True)
class TableRef:
    """A tabela de uma entidade e o que os handlers precisam saber dela."""

    name: str  # o caminho no container (delta) ou banco.schema.tabela (sql) e catalogo.namespace.tabela (iceberg)
    provider: StorageProvider
    client: Any
    schema: Any  # pyarrow.Schema: colunas do contrato e as da lib, na ordem em que a tabela é criada
    contract: Tuple[str, ...]
    personal: Tuple[str, ...]
    partition: Optional[str]  # coluna da lib que separa as partes; None: a tabela inteira (SaveByTable)
    about: str = ""  # a descrição da entidade, para o catálogo
    notes: Dict[str, str] = field(default_factory=dict)  # coluna → descrição e marca de dado pessoal, para o catálogo
    spark: Any = None  # sessão do Spark que grava direto do cluster; None: quem grava é o cliente

    def part_name(self, value: Any) -> str:
        return self.name if value is None else f"{self.name}/{self.partition}={SaveBy.partition_text(value)}"


@dataclass(frozen=True)
class TablePart:
    """Uma parte gravada da tabela: o valor da coluna de partição, as linhas e o instante da gravação."""

    value: Any
    rows: int
    written_at: Optional[datetime]


def _table_package(module: str, extra: str, package: str) -> Any:
    try:
        return importlib.import_module(module)
    except ImportError as exc:
        raise StorageUnsupported(f"Instale {package} para usar esta tabela: pip install <sua_lib>[{extra}].") from exc


def _type_kind(arrow_type: Any) -> str:
    """O tipo sem o que muda de um formato para outro (string e large_string, int32 e int64...)."""
    import pyarrow.types as pt

    if pt.is_decimal(arrow_type):
        return f"decimal({arrow_type.precision},{arrow_type.scale})"
    if pt.is_integer(arrow_type):
        return "inteiro"
    if pt.is_floating(arrow_type):
        return "real"
    if pt.is_boolean(arrow_type):
        return "booleano"
    if pt.is_timestamp(arrow_type):
        return "data e hora"
    if pt.is_date(arrow_type):
        return "data"
    return "texto" if "string" in str(arrow_type) else str(arrow_type)


class TableHandler(FileExtensionHandler):
    """Lê e grava uma tabela. Cada gravação é uma transação: quem lê vê o antes ou o depois, nunca o meio."""

    tabular = True
    provider_names: ClassVar[Tuple[str, ...]] = ()  # vazio: qualquer provedor de lake

    def read_data(self, buffer: BytesIO, dtypes: Optional[Dict[str, Any]] = None) -> Any:
        raise StorageUnsupported(f"{type(self).__name__}: tabela não é lida como arquivo; use read_data_by_*.")

    def write_data(self, data: Any, buffer: BytesIO, schema: Any = None) -> None:
        raise StorageUnsupported(f"{type(self).__name__}: tabela não é gravada como arquivo; use write_data_by_*.")

    def accepts(self, provider: StorageProvider) -> bool:
        if self.provider_names:
            return provider.provider_name in self.provider_names
        return provider.stores_files

    def table_name(self, entity: "BaseEntity") -> str:
        """Onde a tabela mora no container: ``<camada>/<path_prefix>/<filename>``, ou o lugar que o provedor dá a ela."""
        path = f"{entity.data_layer.value}/{entity.path_prefix}/{entity.filename}"
        return str(entity.storage_provider.table_path(path, str(entity.filename)))

    def for_client(self, provider: StorageProvider, client: Any) -> "TableHandler":
        """Quem lê e grava com este cliente: o próprio handler, ou o da plataforma quando o provedor traz um."""
        return self

    # --- operações que a entidade chama ---------------------------------------------
    def load(self, t: TableRef, part: Any) -> pl.DataFrame:
        """As linhas da parte, só com as colunas do contrato; ``StorageNotFound`` sem tabela ou sem linhas na parte."""
        with self._errors("ler", t), self._session(t) as session:
            existing = self._columns(session, t)
            if existing is None:
                raise StorageNotFound(f"Tabela não encontrada: {t.name}")
            if part is not None:
                self._require_lib_columns(t, existing)
            missing = [c for c in t.contract if c not in existing]
            if missing and WRITTEN_AT not in existing:  # tabela de outro sistema: nome errado no contrato
                raise TableSchemaError(
                    f"{t.name}: a tabela não tem {', '.join(missing)}, que o contrato declara. Como corrigir: acerte o nome em "
                    f"Columns. A tabela tem: {', '.join(existing)}. Nada foi lido."
                )
            frame = self._read(session, t, [c for c in t.contract if c in existing], part)
        if part is not None and frame.is_empty():
            raise StorageNotFound(f"Nenhuma linha em {t.part_name(part)}")
        if missing:  # coluna nova do contrato que a tabela só ganha na próxima gravação
            frame = frame.with_columns([pl.lit(None).alias(c) for c in missing]).select(t.contract)
        return frame

    def parts(self, t: TableRef) -> List[TablePart]:
        """As partes gravadas, sem ler o contrato (só a coluna de partição e o instante da gravação)."""
        with self._errors("listar", t), self._session(t) as session:
            existing = self._columns(session, t)
            if existing is None:
                return []
            if t.partition is not None:
                self._require_lib_columns(t, existing)
            return self._known_parts(t, self._parts(session, t, WRITTEN_AT in existing))

    def columns(self, t: TableRef) -> Optional[Dict[str, str]]:
        """Coluna → tipo da tabela gravada, sem ler linha; ``None`` se ela não existe."""
        with self._errors("conferir", t), self._session(t) as session:
            return self._columns(session, t)

    def exists(self, t: TableRef, part: Any) -> bool:
        if part is not None:
            return any(item.value == part for item in self.parts(t))
        return self.columns(t) is not None

    def save(self, t: TableRef, data: Any, part: Any, mode: str = "overwrite", keys: Sequence[str] = ()) -> None:
        """Cria a tabela se faltar, acrescenta coluna nova do contrato e grava a parte numa transação."""
        if mode not in TABLE_MODES:
            raise ValueError(f"mode '{mode}' inválido: use {', '.join(TABLE_MODES)}.")
        with self._errors("gravar", t), self._session(t) as session:
            existing = self._columns(session, t)
            if existing is None:
                self._create(session, t)
            else:
                self._evolve(session, t, existing)
            self._write(session, t, data, part, mode, tuple(keys))

    def delete(self, t: TableRef, part: Any) -> None:
        with self._errors("apagar", t), self._session(t) as session:
            existing = self._columns(session, t)
            if existing is None:
                raise StorageNotFound(f"Tabela não encontrada: {t.name}")
            self._require_lib_columns(t, existing)
            self._delete(session, t, part)

    def purge(self, t: TableRef) -> None:
        """Apaga do disco as versões antigas da tabela (retenção e anonimização: o histórico guarda o dado apagado)."""
        with self._errors("limpar o histórico de", t), self._session(t) as session:
            if self._columns(session, t) is not None:
                self._purge(session, t)

    def catalog(self, t: TableRef) -> Optional[Tuple[str, Dict[str, str]]]:
        """A descrição da tabela e a de cada coluna, como estão no catálogo; ``None`` onde não há onde guardar."""
        with self._errors("conferir o catálogo de", t), self._session(t) as session:
            return self._catalog(session, t) if self._columns(session, t) is not None else None

    def neighbors(self, t: TableRef) -> Optional[List[str]]:
        """As tabelas do mesmo schema, pelo nome; ``None`` na tabela que mora numa pasta do lake."""
        with self._errors("listar o schema de", t), self._session(t) as session:
            return self._neighbors(session, t)

    # --- conferência da tabela que já existe -----------------------------------------
    def _require_lib_columns(self, t: TableRef, existing: Dict[str, str]) -> None:
        missing = [c for c in (t.partition, WRITTEN_AT) if c is not None and c not in existing]
        if missing:
            raise TableSchemaError(
                f"{t.name}: a tabela existe e não tem {', '.join(missing)}, que a lib põe em toda tabela que cria com este "
                "save_by. Como corrigir: para só ler uma tabela de outro sistema, use SaveByTable(); para gravar, use "
                "outro nome de tabela. Nada foi gravado."
            )

    def _evolve(self, session: Any, t: TableRef, existing: Dict[str, str]) -> None:
        self._require_lib_columns(t, existing)
        extra = [c for c in existing if c not in t.schema.names]
        if extra:
            raise TableSchemaError(
                f"{t.name}: a tabela tem coluna(s) que o contrato não declara: {', '.join(extra)}. Como corrigir: declare "
                "em Columns ou tire da tabela. Nada foi gravado."
            )
        changed = [
            f"{f.name} ({existing[f.name]} na tabela, {_type_kind(f.type)} no contrato)"
            for f in t.schema if existing.get(f.name) and not self._same_kind(existing[f.name], _type_kind(f.type))
        ]
        if changed:
            raise TableSchemaError(
                f"{t.name}: tipo diferente do contrato em {'; '.join(changed)}. Como corrigir: volte o tipo no contrato ou "
                "migre a tabela e regrave com backfill. Nada foi gravado."
            )
        new = [f for f in t.schema if f.name not in existing]
        if new:
            self._add_columns(session, t, new)

    @staticmethod
    def _same_kind(existing: str, declared: str) -> bool:
        """O tipo da tabela é o do contrato?"""
        return existing == declared

    @staticmethod
    def _known_parts(t: TableRef, found: Sequence[TablePart]) -> List[TablePart]:
        """As partes que têm valor. Linha gravada por fora da lib, sem a coluna de partição, não é parte: tratá-la como uma seria mexer
        na tabela inteira."""
        if t.partition is None:
            return list(found)
        known = [part for part in found if part.value is not None]
        loose = sum(part.rows for part in found if part.value is None)
        if loose:
            warnings.warn(f"{t.name}: {plural(loose, 'linha')} sem valor em {t.partition}, gravada por fora da lib. A leitura por data, a "
                          "retenção, a busca de titular, a auditoria e o MERGE não chegam a ela: preencha a coluna ou apague a linha.", LooseRowsWarning,
                          stacklevel=3)
        return known

    # --- o que cada formato implementa -----------------------------------------------
    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        yield None

    @contextmanager
    def _errors(self, operation: str, t: TableRef) -> Iterator[None]:
        """Erro do formato vira erro da lib, sem o texto (o driver repete valores da linha): ele só sai no --verbose."""
        try:
            yield
        except (StorageError, EntityDeclarationError):
            raise
        except Exception as exc:
            verbose_log.debug("%s ao %s %s: %s", type(exc).__name__, operation, t.name, verbose_text(str(exc)))
            origin = getattr(exc, "orig", None)
            code = str(getattr(origin, "sqlstate", None) or next(iter(getattr(origin, "args", ())), ""))
            code = code if re.fullmatch(r"[0-9A-Z]{5}", code) else ""
            detail = f"{type(exc).__name__}{f', SQLSTATE {code}' if code else ''}"
            message = f"Falha ao {operation} {t.name} ({detail}); rode com --verbose para ver o texto do erro."
            denied = re.search(r"\b(401|403)\b|unauthorized|forbidden|access ?denied|permission|insufficient privilege", str(exc), re.I)
            if denied or code == "42501" or code.startswith("28"):
                raise StoragePermissionError(
                    f"Sem permissão para {operation} {t.name} ({detail}). {t.provider._permission_hint()}") from None
            raise StorageError(message) from None

    @abstractmethod
    def _columns(self, session: Any, t: TableRef) -> Optional[Dict[str, str]]:
        """Coluna → tipo (``_type_kind``; vazio: não comparar), ou ``None`` se a tabela não existe."""

    @abstractmethod
    def _create(self, session: Any, t: TableRef) -> None: ...

    @abstractmethod
    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None: ...

    @abstractmethod
    def _read(self, session: Any, t: TableRef, columns: Sequence[str], part: Any) -> pl.DataFrame: ...

    @abstractmethod
    def _write(self, session: Any, t: TableRef, data: Any, part: Any, mode: str, keys: Tuple[str, ...]) -> None: ...

    @abstractmethod
    def _delete(self, session: Any, t: TableRef, part: Any) -> None: ...

    def _purge(self, session: Any, t: TableRef) -> None:
        """Formato sem histórico não tem o que limpar."""

    def _catalog(self, session: Any, t: TableRef) -> Optional[Tuple[str, Dict[str, str]]]:
        return None

    def _neighbors(self, session: Any, t: TableRef) -> Optional[List[str]]:
        return None

    def _parts(self, session: Any, t: TableRef, stamped: bool) -> List[TablePart]:
        """Lê só as colunas da lib e agrupa (Delta e Iceberg; o SQL agrupa no banco)."""
        columns = [c for c in (t.partition, WRITTEN_AT if stamped else None) if c is not None]
        frame = self._read(session, t, columns or list(t.contract[:1]), None)
        if t.partition is None:
            written = frame[WRITTEN_AT].max() if stamped and len(frame) else None
            return [TablePart(None, len(frame), _moment(written))]
        return [
            TablePart(value, rows, _moment(written))
            for value, rows, written in frame.group_by(t.partition).agg(pl.len(), pl.col(WRITTEN_AT).max()).sort(
                t.partition).iter_rows()
        ]


class CatalogWarning(UserWarning):
    """O dado foi gravado, mas algo do catálogo da plataforma não pôde ser feito."""


class LooseRowsWarning(CatalogWarning):
    """A tabela tem linha sem valor na coluna de partição, aonde a lib não chega."""


def publish_notes(handler: Any, t: TableRef) -> None:
    """Leva as descrições ao catálogo depois da gravação. Falha aqui vira aviso: o dado já está gravado e certo."""
    try:
        with handler._session(t) as session:
            handler._publish_notes(session, t)
    except Exception as exc:
        verbose_log.debug("%s ao descrever %s: %s", type(exc).__name__, t.name, verbose_text(str(exc)))
        warnings.warn(f"{t.name}: o dado foi gravado, mas a descrição não foi para o catálogo ({type(exc).__name__}). "
                      "Confira se a identidade pode alterar a tabela; rode com --verbose para ver o texto do erro.",
                      CatalogWarning, stacklevel=2)


def _moment(value: Any) -> Optional[datetime]:
    """O instante da gravação em UTC, venha do Polars, do driver do banco ou como texto (sqlite)."""
    return None if is_null(value) else _utc(datetime.fromisoformat(value) if isinstance(value, str) else value)


class DeltaHandler(TableHandler):
    """Tabela Delta no lake: delta-rs com o cliente da nuvem, ou o Spark quando o cliente é ``SparkFileSystem``."""

    @property
    def extension(self) -> str:
        return "delta"

    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        t.provider.validate_client(t.client)
        if t.spark is not None or isinstance(t.client, SparkFileSystem):
            yield _SparkDelta(t)
            return
        deltalake = _table_package("deltalake", "delta", "deltalake")
        uri, options = t.provider.table_location(t.name, t.client)
        yield _DeltaRs(deltalake, uri, options)

    def _columns(self, session: Any, t: TableRef) -> Optional[Dict[str, str]]:
        found: Optional[Dict[str, str]] = session.columns()
        return found

    def _create(self, session: Any, t: TableRef) -> None:
        # O log do Delta guarda min e max de cada coluna: o de coluna pessoal seria dado aberto no log.
        # O booleano fica de fora porque o Delta do Spark o recusa nesta lista.
        shown = [f.name for f in t.schema if f.name not in t.personal and f.name != t.partition
                 and _type_kind(f.type) != "booleano"]
        session.create(t.schema, t.partition, {"delta.dataSkippingStatsColumns": ",".join(f"`{c}`" for c in shown)})

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        session.add_columns(new)

    def _read(self, session: Any, t: TableRef, columns: Sequence[str], part: Any) -> pl.DataFrame:
        frame: pl.DataFrame = session.read(columns, session.where(t.partition, part))
        return frame

    def _write(self, session: Any, t: TableRef, data: Any, part: Any, mode: str, keys: Tuple[str, ...]) -> None:
        if mode == "merge":
            on = [*keys, *([t.partition] if t.partition else [])]
            session.merge(data, " AND ".join(f"t.`{c}` = s.`{c}`" for c in on))
        elif mode == "append":
            session.append(data)
        else:
            session.overwrite(data, session.where(t.partition, part))

    def _parts(self, session: Any, t: TableRef, stamped: bool) -> List[TablePart]:
        if isinstance(session, _SparkDelta):
            return session.parts(t.partition, stamped)
        return super()._parts(session, t, stamped)

    def _delete(self, session: Any, t: TableRef, part: Any) -> None:
        session.delete(session.where(t.partition, part))

    def _purge(self, session: Any, t: TableRef) -> None:
        session.vacuum()


def _quoted(value: Any) -> str:
    """O texto dentro de aspas simples do SQL: o valor pode ter vindo de uma tabela gravada por fora."""
    return str(value).replace("'", "''")


class _DeltaRs:
    """A tabela Delta pelo delta-rs (pacote ``deltalake``), sem Spark."""

    def __init__(self, deltalake: Any, uri: str, options: Dict[str, str]):
        self._lib = deltalake
        self._uri = uri
        self._options = options or None

    def _table(self) -> Any:
        return self._lib.DeltaTable(self._uri, storage_options=self._options)

    @staticmethod
    def where(column: Optional[str], value: Any) -> Optional[str]:
        if column is None or value is None:
            return None
        if isinstance(value, datetime):
            return f"`{column}` = arrow_cast('{value.isoformat()}', 'Timestamp(Microsecond, None)')"
        if isinstance(value, date):
            return f"`{column}` = DATE '{value.isoformat()}'"
        return f"`{column}` = '{_quoted(value)}'"

    def columns(self) -> Optional[Dict[str, str]]:
        import pyarrow as pa

        if not self._lib.DeltaTable.is_deltatable(self._uri, self._options):
            return None
        return {f.name: _type_kind(f.type) for f in pa.schema(self._table().schema().to_arrow())}

    def create(self, schema: Any, partition: Optional[str], properties: Dict[str, str]) -> None:
        self._lib.DeltaTable.create(
            self._uri, schema=self._lib.Schema.from_arrow(schema), partition_by=[partition] if partition else None,
            configuration=properties, storage_options=self._options,
        )

    def add_columns(self, new: Sequence[Any]) -> None:
        import pyarrow as pa

        self._table().alter.add_columns(list(self._lib.Schema.from_arrow(pa.schema(list(new))).fields))

    def read(self, columns: Sequence[str], where: Optional[str]) -> pl.DataFrame:
        import pyarrow as pa

        names = ", ".join(f"`{c}`" for c in columns)
        query = f"SELECT {names} FROM t" + (f" WHERE {where}" if where else "")  # noqa: S608 - nomes do contrato
        found = pa.table(self._lib.QueryBuilder().register("t", self._table()).execute(query.replace("`", '"')).read_all())
        return pl.from_arrow(found)  # type: ignore[return-value]

    def overwrite(self, data: Any, where: Optional[str]) -> None:
        self._lib.write_deltalake(self._table(), data, mode="overwrite", predicate=where)

    def append(self, data: Any) -> None:
        self._lib.write_deltalake(self._table(), data, mode="append")

    def merge(self, data: Any, on: str) -> None:
        (self._table().merge(data, predicate=on, source_alias="s", target_alias="t")
         .when_matched_update_all().when_not_matched_insert_all().execute())

    def delete(self, where: Optional[str]) -> None:
        self._table().delete(where)

    def vacuum(self) -> None:
        self._table().vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)


def _spark_rows(spark: Any, data: Any) -> Any:
    """As linhas como DataFrame do Spark (o que já é do Spark passa direto, sem vir para o driver)."""
    if hasattr(data, "sparkSession"):
        return data
    from pyspark.sql.pandas.types import from_arrow_schema

    rows = [tuple(row.values()) for row in data.to_pylist()]
    return spark.createDataFrame(rows, from_arrow_schema(data.schema, prefer_timestamp_ntz=True))


class _SparkDelta:
    """A tabela Delta pela sessão do Spark do notebook (Fabric, Synapse e Databricks já trazem o Delta)."""

    KINDS = {  # tipo do Spark → ``_type_kind`` (decimal(p,s) já tem o mesmo nome)
        **dict.fromkeys(("tinyint", "smallint", "int", "bigint"), "inteiro"), "float": "real", "double": "real",
        "boolean": "booleano", "date": "data", "timestamp": "data e hora", "timestamp_ntz": "data e hora", "string": "texto",
    }

    def __init__(self, t: TableRef):
        self._t = t
        self._files = t.provider.table_client(t.client)
        self._spark = t.spark if t.spark is not None else t.client._spark
        self._uri = t.provider.spark_uri(t.name, t.client)
        self._sql_name = f"delta.`{self._uri}`"

    @staticmethod
    def where(column: Optional[str], value: Any) -> Optional[str]:
        if column is None or value is None:
            return None
        if isinstance(value, datetime):
            return f"`{column}` = TIMESTAMP_NTZ '{value.isoformat(sep=' ')}'"
        if isinstance(value, date):
            return f"`{column}` = DATE '{value.isoformat()}'"
        escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
        return f"`{column}` = '{escaped}'"

    def _frame(self, data: Any) -> Any:
        return _spark_rows(self._spark, data)

    def columns(self) -> Optional[Dict[str, str]]:
        log = f"{self._t.name}/_delta_log"
        native = not isinstance(self._files, StorageClient)
        if not (self._t.provider.list_paths(log, self._files) if native else self._files.list_paths(log)):
            return None
        fields = self._spark.read.format("delta").load(self._uri).schema.fields
        return {f.name: self.KINDS.get(f.dataType.simpleString(), f.dataType.simpleString()) for f in fields}

    def create(self, schema: Any, partition: Optional[str], properties: Dict[str, str]) -> None:
        writer = self._frame(schema.empty_table()).write.format("delta").options(**properties)
        (writer.partitionBy(partition) if partition else writer).save(self._uri)

    def add_columns(self, new: Sequence[Any]) -> None:
        from pyspark.sql.pandas.types import from_arrow_type

        names = ", ".join(f"`{f.name}` {from_arrow_type(f.type, prefer_timestamp_ntz=True).simpleString()}" for f in new)
        self._spark.sql(f"ALTER TABLE {self._sql_name} ADD COLUMNS ({names})")

    def read(self, columns: Sequence[str], where: Optional[str]) -> pl.DataFrame:
        frame = self._spark.read.format("delta").load(self._uri)
        rows = (frame.where(where) if where else frame).select(*columns).collect()
        return rows_frame([tuple(row) for row in rows], columns)

    def parts(self, column: Optional[str], stamped: bool) -> List[TablePart]:
        """As partes, contadas no cluster."""
        from pyspark.sql import functions as F  # noqa: N812

        written = F.expr(f"unix_micros(max(`{WRITTEN_AT}`))" if stamped else "NULL")  # número: o fuso da sessão não muda
        frame = self._spark.read.format("delta").load(self._uri)
        found = frame.groupBy(*([column] if column else [])).agg(F.count(F.lit(1)), written).collect()
        moments = [None if row[-1] is None else _EPOCH + timedelta(microseconds=int(row[-1])) for row in found]
        parts = [TablePart(row[0] if column else None, int(row[-2]), at) for row, at in zip(found, moments, strict=True)]
        return sorted(parts, key=lambda p: str(p.value))

    def overwrite(self, data: Any, where: Optional[str]) -> None:
        writer = self._frame(data).write.format("delta").mode("overwrite")
        (writer.option("replaceWhere", where) if where else writer).save(self._uri)

    def append(self, data: Any) -> None:
        self._frame(data).write.format("delta").mode("append").save(self._uri)

    def merge(self, data: Any, on: str) -> None:
        source = self._frame(data)
        view = f"daedalus_{uuid.uuid4().hex}"
        source.createOrReplaceTempView(view)
        try:
            self._spark.sql(f"MERGE INTO {self._sql_name} t USING {view} s ON {on} "  # noqa: S608 - nomes da lib
                            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        finally:
            self._spark.catalog.dropTempView(view)

    def delete(self, where: Optional[str]) -> None:
        self._spark.sql(f"DELETE FROM {self._sql_name}" + (f" WHERE {where}" if where else ""))  # noqa: S608

    def vacuum(self) -> None:
        check = "spark.databricks.delta.retentionDurationCheck.enabled"
        previous = self._spark.conf.get(check, "true")
        self._spark.conf.set(check, "false")
        try:
            self._spark.sql(f"VACUUM {self._sql_name} RETAIN 0 HOURS")
        finally:
            self._spark.conf.set(check, previous)


class IcebergHandler(TableHandler):
    """Tabela Iceberg num catálogo (REST, Glue, Hive ou SQL), pelo pyiceberg."""

    provider_names = ICEBERG_PROVIDERS

    @property
    def extension(self) -> str:
        return "iceberg"

    def table_name(self, entity: "BaseEntity") -> str:
        return str(entity.storage_provider.table_name(entity.filename))  # type: ignore[attr-defined]

    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        t.provider.validate_client(t.client)
        _table_package("pyiceberg", "iceberg", "pyiceberg[pyarrow]")
        yield tuple(t.name.rsplit(".", 2)[1:])  # (namespace, tabela): antes deles vem o catálogo ou o bucket

    @staticmethod
    def _where(t: TableRef, part: Any) -> Any:
        from pyiceberg.expressions import AlwaysTrue, EqualTo

        if part is None or t.partition is None:
            return AlwaysTrue()
        value = part.isoformat() if isinstance(part, date) else part
        return EqualTo(t.partition, value)  # type: ignore[call-arg, arg-type, misc]

    def _columns(self, session: Any, t: TableRef) -> Optional[Dict[str, str]]:
        if not t.client.table_exists(session):
            return None
        return {f.name: _type_kind(f.type) for f in t.client.load_table(session).schema().as_arrow()}

    def _create(self, session: Any, t: TableRef) -> None:
        properties = self._closed_metrics(t.personal)
        try:
            t.client.load_namespace_properties(session[:-1])
        except Exception:  # não existe, ou a identidade não o vê: a criação diz qual dos dois
            t.client.create_namespace_if_not_exists(session[:-1])
        with t.client.create_table_transaction(session, schema=t.schema, properties=properties) as transaction:
            if t.partition is not None:
                with transaction.update_spec() as spec:
                    spec.add_identity(t.partition)

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        import pyarrow as pa

        with t.client.load_table(session).transaction() as transaction:
            with transaction.update_schema() as update:
                update.union_by_name(pa.schema(list(new)))
            transaction.set_properties(self._closed_metrics([f.name for f in new if f.name in t.personal]))

    @staticmethod
    def _closed_metrics(personal: Sequence[str]) -> Dict[str, str]:
        """Sem min e max de coluna pessoal nos manifestos: eles seriam dado aberto fora do arquivo de dados."""
        return {f"write.metadata.metrics.column.{c}": "none" for c in personal}

    def save(self, t: TableRef, data: Any, part: Any, mode: str = "overwrite", keys: Sequence[str] = ()) -> None:
        super().save(t, data, part, mode, keys)
        publish_notes(self, t)

    @staticmethod
    def _about_key(t: TableRef) -> str:
        return "Description" if t.provider.provider_name == "glue" else "comment"

    def _catalog(self, session: Any, t: TableRef) -> Tuple[str, Dict[str, str]]:
        table = t.client.load_table(session)
        return str(table.properties.get(self._about_key(t)) or ""), {f.name: f.doc or "" for f in table.schema().fields}

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        return sorted(str(name[-1]) for name in t.client.list_tables(session[:-1]))

    def _publish_notes(self, session: Any, t: TableRef) -> None:
        """Descrição no ``doc`` das colunas e na propriedade que cada catálogo mostra como descrição da tabela."""
        table, key = t.client.load_table(session), self._about_key(t)
        about_now, notes_now = self._catalog(session, t)
        changed = {c: t.notes[c] for c, note in notes_now.items() if t.notes.get(c, note) != note}
        about = {key: t.about} if t.about and about_now != t.about else {}
        if not changed and not about:
            return
        with table.transaction() as transaction:
            if about:
                transaction.set_properties(about)
            if changed:
                with transaction.update_schema() as update:
                    for name, text in changed.items():
                        update.update_column(name, doc=text)

    def _read(self, session: Any, t: TableRef, columns: Sequence[str], part: Any) -> pl.DataFrame:
        scan = t.client.load_table(session).scan(row_filter=self._where(t, part), selected_fields=tuple(columns))
        frame: Any = pl.from_arrow(scan.to_arrow())
        return frame.select(columns)  # type: ignore[no-any-return]

    def _write(self, session: Any, t: TableRef, data: Any, part: Any, mode: str, keys: Tuple[str, ...]) -> None:
        table = t.client.load_table(session)
        if mode == "merge":
            if data.num_rows:  # o table.upsert recusa arquivo gravado antes de uma coluna nova do contrato
                from pyiceberg.expressions import And
                from pyiceberg.table.upsert_util import create_match_filter

                with table.transaction() as transaction:
                    transaction.delete(And(create_match_filter(data, list(keys)), self._where(t, part)))
                    transaction.append(data)
        elif mode == "append":
            table.append(data)
        else:
            table.overwrite(data, overwrite_filter=self._where(t, part))

    def _delete(self, session: Any, t: TableRef, part: Any) -> None:
        t.client.load_table(session).delete(self._where(t, part))

    def _purge(self, session: Any, t: TableRef) -> None:
        """Expira os snapshots antigos e apaga os arquivos de dados que só eles usavam."""
        table = t.client.load_table(session)
        current = table.current_snapshot()
        if current is None:
            return

        def data_files(snapshot: Any) -> Set[str]:
            return {e.data_file.file_path for m in snapshot.manifests(table.io) for e in m.fetch_manifest_entry(table.io)}

        old = [s for s in table.snapshots() if s.snapshot_id != current.snapshot_id]
        if not old:
            return
        unused = set().union(*(data_files(s) for s in old)) - data_files(current)
        table.maintenance.expire_snapshots().by_ids([s.snapshot_id for s in old]).commit()
        for path in sorted(unused):
            table.io.delete(path)


class SQLHandler(TableHandler):
    """
    Tabela que se lê e grava com SQL. Aqui ficam os bancos relacionais, pelo SQLAlchemy: SQL Server e Azure SQL
    (T-SQL), PostgreSQL e outros. As plataformas com catálogo próprio estão em ``warehouses.py``.
    """

    provider_names = ("sql", "tsql", "unity", "snowflake_db", "bigquery", "redshift", "synapse_sql", "fabric_warehouse")
    BATCH_ROWS = 5000

    @property
    def extension(self) -> str:
        return "sql"

    def table_name(self, entity: "BaseEntity") -> str:
        return str(entity.storage_provider.table_name(entity.filename))  # type: ignore[attr-defined]

    def for_client(self, provider: StorageProvider, client: Any) -> TableHandler:
        handler: Optional[TableHandler] = provider.table_handler(client)  # type: ignore[attr-defined]
        return handler or self

    @contextmanager
    def _session(self, t: TableRef) -> Iterator[Any]:
        """Uma transação só: criar, apagar e inserir valem juntos ou não valem."""
        t.provider.validate_client(t.client)
        _table_package("sqlalchemy", "sql", "sqlalchemy")
        with t.client.connect() as connection:
            if t.client.dialect.name in ("postgresql", "mssql", "mysql", "mariadb"):  # dois runs na mesma parte não se misturam
                connection = connection.execution_options(isolation_level="SERIALIZABLE")
            with connection.begin():
                yield connection

    @staticmethod
    def _type(arrow_type: Any, short: bool = False) -> Any:
        import sqlalchemy as sa
        from sqlalchemy.dialects import mssql, mysql

        kind = _type_kind(arrow_type)
        if kind.startswith("decimal"):  # o sqlite do dev não tem decimal: guarda o texto exato
            return sa.Numeric(arrow_type.precision, arrow_type.scale).with_variant(sa.String(), "sqlite")
        if kind == "data e hora":
            zoned = arrow_type.tz is not None
            return (sa.DateTime(timezone=zoned)
                    .with_variant(mssql.DATETIMEOFFSET(6) if zoned else mssql.DATETIME2(6), "mssql")
                    .with_variant(mysql.DATETIME(fsp=6), "mysql"))
        types = {"inteiro": sa.BigInteger(), "real": sa.Double(), "booleano": sa.Boolean(), "data": sa.Date()}
        if kind in types:
            return types[kind]
        return sa.Unicode(400) if short else sa.Unicode().with_variant(mysql.LONGTEXT(), "mysql")

    def _table(self, t: TableRef) -> Any:
        import sqlalchemy as sa

        schema, name = t.provider.schema, t.provider.table or t.name.rsplit(".", 1)[-1]  # type: ignore[attr-defined]
        if t.client.dialect.name == "sqlite":  # o banco local do dev não tem schema: ele entra no nome
            schema, name = None, f"{schema}.{name}"
        columns = [sa.Column(f.name, self._type(f.type, short=f.name == t.partition), index=f.name == t.partition,
                             key=f.name) for f in t.schema]
        return sa.Table(name, sa.MetaData(), *columns, schema=schema)

    @staticmethod
    def _where(t: TableRef, table: Any, part: Any) -> Any:
        import sqlalchemy as sa

        return sa.true() if part is None or t.partition is None else table.c[t.partition] == part

    def _neighbors(self, session: Any, t: TableRef) -> List[str]:
        import sqlalchemy as sa

        schema = t.provider.schema  # type: ignore[attr-defined]
        if t.client.dialect.name != "sqlite":
            return sorted(sa.inspect(session).get_table_names(schema=schema))
        names = sa.inspect(session).get_table_names()
        return sorted(n.partition(".")[2] for n in names if n.startswith(f"{schema}."))

    def _columns(self, session: Any, t: TableRef) -> Optional[Dict[str, str]]:
        import sqlalchemy as sa

        table = self._table(t)
        inspector = sa.inspect(session)
        if not inspector.has_table(table.name, schema=table.schema):
            return None
        return {str(c["name"]): self._kind(c["type"], t.client.dialect.name)
                for c in inspector.get_columns(table.name, schema=table.schema)}

    @staticmethod
    def _kind(column_type: Any, dialect: str) -> str:
        """O tipo do banco nos nomes de ``_type_kind``; vazio quando o banco guarda o tipo de outro jeito."""
        import sqlalchemy as sa

        if isinstance(column_type, sa.Float):
            return "real"
        if isinstance(column_type, sa.Numeric):
            return f"decimal({column_type.precision},{column_type.scale})"
        if (dialect == "sqlite" and isinstance(column_type, sa.String)) or type(column_type).__name__ == "TINYINT":
            return ""  # o decimal do sqlite é texto e o booleano do MySQL é TINYINT
        kinds = ((sa.Boolean, "booleano"), (sa.Integer, "inteiro"), (sa.DateTime, "data e hora"), (sa.Date, "data"),
                 (sa.String, "texto"))
        return next((kind for base, kind in kinds if isinstance(column_type, base)), "")

    def _create(self, session: Any, t: TableRef) -> None:
        import sqlalchemy as sa

        table = self._table(t)
        if table.schema and table.schema not in sa.inspect(session).get_schema_names():
            session.execute(sa.schema.CreateSchema(table.schema))
        table.create(session)

    def _add_columns(self, session: Any, t: TableRef, new: Sequence[Any]) -> None:
        import sqlalchemy as sa

        table = self._table(t)
        name = session.dialect.identifier_preparer.format_table(table)
        for item in new:
            column = sa.schema.CreateColumn(table.c[item.name]).compile(dialect=session.dialect)
            session.execute(sa.DDL(f"ALTER TABLE {name} ADD {column}".replace("%", "%%")))

    def _read(self, session: Any, t: TableRef, columns: Sequence[str], part: Any) -> pl.DataFrame:
        import sqlalchemy as sa

        table = self._table(t)
        rows = session.execute(sa.select(*[table.c[c] for c in columns]).where(self._where(t, table, part)))
        return rows_frame([tuple(row) for row in rows], columns)

    def _parts(self, session: Any, t: TableRef, stamped: bool) -> List[TablePart]:
        import sqlalchemy as sa

        table = self._table(t)
        written = sa.func.max(table.c[WRITTEN_AT]) if stamped else sa.null()
        if t.partition is None:
            rows, moment = session.execute(sa.select(sa.func.count(), written).select_from(table)).one()
            return [TablePart(None, int(rows), _moment(moment))]
        column = table.c[t.partition]
        found = session.execute(sa.select(column, sa.func.count(), written).group_by(column).order_by(column))
        return [TablePart(value, int(rows), _moment(moment)) for value, rows, moment in found]

    def _insert(self, session: Any, table: Any, data: Any) -> None:
        import pyarrow as pa

        if session.dialect.name == "sqlite":
            for index, item in enumerate(data.schema):
                if pa.types.is_decimal(item.type):
                    data = data.set_column(index, item.name, data.column(index).cast(pa.string()))
        for batch in data.to_batches(max_chunksize=self.BATCH_ROWS):
            if batch.num_rows:
                session.execute(table.insert(), batch.to_pylist())

    def _write(self, session: Any, t: TableRef, data: Any, part: Any, mode: str, keys: Tuple[str, ...]) -> None:
        import sqlalchemy as sa

        table = self._table(t)
        if mode == "overwrite":
            session.execute(table.delete().where(self._where(t, table, part)))
        elif mode == "merge":
            incoming = self._staging(session, t, data.select(list(keys)))
            same = sa.and_(*[condition for k in keys for condition in self._same_value(session, table.c[k], incoming.c[k])])
            session.execute(table.delete().where(self._where(t, table, part), sa.exists().where(same)))
            if session.dialect.name in ("mysql", "mariadb"):  # sem o TEMPORARY, o DROP do MySQL confirma o DELETE antes do INSERT
                session.execute(sa.DDL(f"DROP TEMPORARY TABLE {session.dialect.identifier_preparer.format_table(incoming)}"))
            else:
                incoming.drop(session)
        self._insert(session, table, data)

    @staticmethod
    def _same_value(session: Any, saved: Any, arrived: Any) -> List[Any]:
        """
        A chave é a mesma? No SQL Server e no MySQL, ``=`` não vê a maiúscula nem o acento. A coluna que já existia pode ser
        ``VARCHAR`` ou ``CHAR``, e a que chegou é Unicode: os dois lados vão para Unicode antes de comparar.
        """
        import sqlalchemy as sa

        found, kind = [saved == arrived], session.dialect.name
        one: Any
        other: Any
        if not isinstance(arrived.type, sa.String):
            return found
        if kind == "mssql":
            found = [saved == sa.collate(arrived, "DATABASE_DEFAULT")]  # a tabela temporária nasce com o collation do tempdb
            one, other = (sa.collate(sa.cast(side, sa.Unicode()), "Latin1_General_100_BIN2") for side in (saved, arrived))
        elif kind in ("mysql", "mariadb"):
            unicode_text = sa.text("utf8mb4")
            one, other = (sa.cast(sa.func.convert(side.op("USING")(unicode_text)), sa.LargeBinary) for side in (saved, arrived))
        elif kind == "sqlite":
            one, other = (sa.cast(side, sa.LargeBinary) for side in (saved, arrived))
        else:
            return found
        return [*found, one == other]

    def _staging(self, session: Any, t: TableRef, keys: Any) -> Any:
        """As chaves que chegaram, numa tabela temporária da transação: o MERGE apaga por elas e insere o novo."""
        import sqlalchemy as sa

        server = session.dialect.name == "mssql"
        text = sa.Unicode(collation="DATABASE_DEFAULT") if server else None  # a tempdb pode ter outro collation
        columns = [sa.Column(f.name, text if text is not None and _type_kind(f.type) == "texto" else self._type(f.type))
                   for f in keys.schema]
        name = f"daedalus_{uuid.uuid4().hex[:12]}"
        staging = sa.Table(f"#{name}" if server else name, sa.MetaData(), *columns, prefixes=[] if server else ["TEMPORARY"])
        staging.create(session)
        self._insert(session, staging, keys)
        return staging

    def _delete(self, session: Any, t: TableRef, part: Any) -> None:
        table = self._table(t)
        session.execute(table.delete().where(self._where(t, table, part)))
