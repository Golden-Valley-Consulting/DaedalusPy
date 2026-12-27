"""
Leitura do dado gravado de uma entidade, sempre pelo ``read_data_by_*`` da lib (que devolve
o dado pessoal mascarado). É a mesma leitura no ``show``, no ``test`` e no teste do alvo
do ``build``: o caminho procurado entra em toda mensagem de partição ausente.
"""
import contextlib
import warnings
from dataclasses import dataclass, field
from typing import Any, Iterator, List, Optional, Sequence

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.lib_template.governance.masks import hide_source_names, shown_entity_path
from daedaluspy.lib_template.tools.frames import concat_frames, is_frame, is_pandas, to_pandas, to_polars
from daedaluspy.lib_template.tools.logger.redact import verbose_log, verbose_text

EXIT_FAILURE = 1
_MISSING = ("NoSuchKey", "StorageNotFound", "ResourceNotFoundError", "NotFound")
REDACTED = "***"
LIB_COLUMNS = ("_arquivo",)  # a própria lib acrescenta: o nome da saída do arquivo de origem (nunca o de origem)
UNDECLARED_WARNING = "UndeclaredColumns"


def layout_of(entity: Any) -> str:
    """``date``, ``datetime``, ``sufix``, ``table`` ou ``file`` (entidade 1.x sem ``save_by`` lê por data)."""
    return "date" if entity.is_legacy else str(entity.save_by.method_suffix)


def partition_path(entity: Any, file: Optional[str] = None) -> str:
    """
    Caminho que a leitura procura (a pasta da data, no arquivo a arquivo sem nome de arquivo), para
    mostrar: trecho pessoal do nome do arquivo sai ``***`` (AUD-30); o arquivo de origem do raw sai
    ``***.<extensão>`` (AUD-36: nome de pessoa não tem padrão) e, fora do raw, o nome da saída
    (``<filename>_<timestamp>.<ext>``) sai como está.
    """
    kind = layout_of(entity)
    try:
        if kind == "file":
            return shown_entity_path(entity, str(entity.path_by_file(file))) if file else entity.path_by_file("x").rsplit("/", 1)[0] + "/"
        return str(getattr(entity, f"path_by_{kind}")())
    except Exception:  # caminho não montou: mostra o prefixo da entidade
        return f"{entity.partition_prefix()}/"


@dataclass
class EntityRead:
    """O que foi lido: o DataFrame mascarado (``None`` se o dado não é tabular) e os caminhos, para mostrar."""

    frame: Any
    paths: List[str] = field(default_factory=list)

    @property
    def tabular(self) -> bool:
        return self.frame is not None


def read_entity(entity: Any, client: Any, mask_key: Any, files: Optional[Sequence[str]] = None,
                limit: Optional[int] = None) -> EntityRead:
    """
    Lê a partição da entidade pelo ``read_data_by_*`` do layout, com a chave da máscara que o
    CLI montou (``Project.mask_key_for``). No arquivo a arquivo,
    ``files`` escolhe os arquivos (padrão: todos os da data) e ``limit`` para de ler quando
    já há linhas suficientes. Partição ausente ou chave de máscara ausente: ``DaedalusError``
    com exit 1 e o caminho procurado.
    """
    kind = layout_of(entity)
    current: Optional[str] = None
    try:
        if kind == "file":
            names = list(files) if files is not None else entity.list_files_by_date(client)
            if not names:
                raise DaedalusError(
                    f"partição ausente: nenhum arquivo em {partition_path(entity)}", EXIT_FAILURE,
                    where=partition_path(entity), code="PARTITION_MISSING",
                    fix=f"daedaluspy freshness --select {entity.name}", not_done="Nada foi lido.",
                )
            frames: List[Any] = []
            paths: List[str] = []
            for name in names:
                current = name
                data = entity.read_data_by_file(name, client, mask_key)
                paths.append(shown_entity_path(entity, str(entity.path_by_file(name))))
                if not is_frame(data):
                    return EntityRead(None, paths)
                frames.append(data)
                if limit is not None and sum(len(f) for f in frames) >= limit:
                    break
            frame = concat_frames([to_polars(f) for f in frames])
            return EntityRead(to_pandas(frame) if is_pandas(frames[0]) else frame, paths)  # lib de antes da 2.2: pandas
        data = getattr(entity, f"read_data_by_{kind}")(client, mask_key)
    except DaedalusError:
        raise
    except Exception as exc:
        raise read_error(exc, entity, current) from exc
    return EntityRead(data if is_frame(data) else None, [partition_path(entity)])


def read_error(exc: BaseException, entity: Any, file: Optional[str] = None) -> DaedalusError:
    """Erro de leitura com o caminho procurado; sem chave de máscara, nada é mostrado (exit 1)."""
    name = type(exc).__name__
    if name == "MaskKeyMissing":
        return DaedalusError(
            f"sem chave de máscara: {describe_exception(exc)}", EXIT_FAILURE, code="MASK_KEY_MISSING",
            fix="configure a chave (DATA_MASK_KEY em dev, cofre em produção) e rode daedaluspy doctor",
            not_done="Nada foi lido nem mostrado.",
        )
    path = partition_path(entity, file)
    missing = isinstance(exc, FileNotFoundError) or any(marker in name for marker in _MISSING)
    detail = describe_exception(exc)
    if file is not None and layout_of(entity) == "file":  # o texto do SDK traz o nome de origem (AUD-45)
        hidden = hide_source_names(detail, {str(entity.path_by_file(file)): path})
        if hidden is None:
            verbose_log.debug("%s ao ler %s: %s", name, path, verbose_text(detail))
        detail = hidden if hidden is not None else (
            f"{name}: o texto da exceção não é guardado (tem o nome do arquivo de origem); rode com --verbose "
            "para vê-lo no terminal")
    return DaedalusError(
        f"{'partição ausente' if missing else 'leitura falhou'}: {path} ({detail})", EXIT_FAILURE,
        where=path, code="PARTITION_MISSING" if missing else "READ_FAILED",
        fix=f"daedaluspy freshness --select {entity.name}", not_done="Nada foi lido nem mostrado.",
    )


@dataclass
class Preview:
    """Amostra pronta para imprimir: pessoal e fora do contrato como ``***``; os avisos da lib."""

    frame: Any
    personal: List[str] = field(default_factory=list)
    undeclared: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


@contextlib.contextmanager
def undeclared_warnings(collected: List[str]) -> Iterator[None]:
    """
    Junta em ``collected`` (sem repetir) os avisos ``UndeclaredColumns`` da lib, para o comando
    mostrar como ``AVISO`` e no ``--json``. Os outros avisos saem como sairiam, uma vez cada.
    Vale também quando o bloco termina com exceção: o aviso de coluna oculta não se perde.
    """
    caught: List[warnings.WarningMessage] = []
    try:
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            try:
                yield
            finally:
                caught = list(recorded or [])
    finally:
        seen = set()
        for item in caught:
            if type(item.message).__name__ == UNDECLARED_WARNING:
                text = str(item.message)
                if text not in collected:
                    collected.append(text)
                continue
            key = (item.category, str(item.message), item.filename, item.lineno)
            if key not in seen:
                seen.add(key)
                warnings.warn_explicit(item.message, item.category, item.filename, item.lineno)


def _masks(entity_cls: Any) -> Any:
    lib = entity_cls.__module__.split(".")[0]
    return __import__(f"{lib}.governance.masks", fromlist=["redact_personal"])


def _hide_source_names(frame: Any) -> Any:
    """``_arquivo`` fora da forma do nome da saída vira ``***``: pode ser o nome de origem (lib anterior à 2.1)."""
    from daedaluspy.lib_template.data.base import SaveByFile

    frame = frame.copy()
    for position, column in enumerate(frame.columns):
        if str(column) != "_arquivo":
            continue
        values = frame.iloc[:, position]
        keep = values.isna() | values.map(lambda v: v == REDACTED or SaveByFile.parse_output_name(str(v)) is not None)
        frame.isetitem(position, values.astype(object).where(keep, REDACTED))
    return frame


def masked_preview(frame: Any, entity_cls: Any, limit: Optional[int] = None) -> Preview:
    """
    O que o CLI imprime de um DataFrame (``show``, ``run --until``). Primeiro a máscara da lib
    (``redact_personal``); depois o próprio CLI confere de novo: coluna pessoal e coluna que o
    contrato não declara saem ``***`` mesmo que a lib do projeto seja de uma versão antiga.
    Só ``_arquivo`` (nome da saída, posto pela lib) sai como está, e só quando tem a forma
    ``<filename>_<timestamp>.<ext>``: outro valor (lib de antes da 2.1, com o nome de origem) sai ``***``.
    """
    masks = _masks(entity_cls)
    head = to_pandas(frame if limit is None else frame.head(limit))
    collected: List[str] = []
    with undeclared_warnings(collected):
        preview = masks.redact_personal(head, entity_cls)
    personal = [str(c) for c in masks.personal_columns(entity_cls)]
    declared = {str(c) for c in entity_cls.columns()}
    undeclared = [str(c) for c in preview.columns if str(c) not in declared and str(c) not in LIB_COLUMNS]
    hidden = set(personal) | set(undeclared)
    if "_arquivo" in {str(c) for c in preview.columns}:
        preview = _hide_source_names(preview)
    if hidden & {str(c) for c in preview.columns}:
        preview = preview.copy()
        for position, column in enumerate(preview.columns):
            if str(column) in hidden:
                values = preview.iloc[:, position]
                preview.isetitem(position, values.astype(object).where(values.isna(), REDACTED))
    if undeclared and not collected:  # lib antiga, sem o aviso: o CLI avisa
        collected.append(
            f"{entity_cls.__name__}: coluna(s) fora do contrato: {', '.join(undeclared)}; saíram como {REDACTED}. "
            f"Onde: {entity_cls.__name__}.Columns não declara essas colunas. Como corrigir: declare cada uma em "
            f"{entity_cls.__name__}.Columns (com personal=Personal(...) se for dado pessoal) e rode "
            "'daedaluspy upgrade' na lib. O valor não saiu aberto."
        )
    return Preview(preview, sorted(c for c in personal if c in {str(x) for x in preview.columns}), undeclared, collected)


__all__ = [
    "EntityRead", "Preview", "layout_of", "masked_preview", "partition_path", "read_entity", "read_error",
    "undeclared_warnings",
]
