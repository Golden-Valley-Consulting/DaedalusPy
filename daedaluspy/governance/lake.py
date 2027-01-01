"""
Acesso ao lake pelos comandos de governança (``privacy subject``, ``retention``, ``audit lake``).

Onde os arquivos de uma entidade moram, sem ler o conteúdo: ``path_pattern(entity)`` reconhece
todo arquivo que a entidade grava (qualquer data ou sufixo) e ``list_partitions(entity, client)``
lista os arquivos (ou as partes da tabela) com a data da partição. Nenhuma das duas lê linhas.

O cliente de storage vem da própria lib, pela fábrica de configuração dela
(``<lib>.config.config.CONFIG_BY_PROVIDER``, via ``daedaluspy.project.connections``),
com as mesmas variáveis de ambiente do pipeline: ``LAKE_LOCAL_ROOT`` aponta um lake em
disco (dev e CI). Credencial nunca passa pelo CLI.
"""
from __future__ import annotations

import re
import warnings
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Dict, Iterable, Iterator, List, Optional, Pattern, Sequence, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.project.connections import open_client

CONTROL_PREFIX = "_control"
_DATE_FOLDER = r"(?P<y>\d{4})/(?P<m>\d{2})/(?P=y)\.(?P=m)\.(?P<d>\d{2})"


@dataclass(frozen=True)
class Partition:
    """Um arquivo da entidade no lake e a data da partição (``None`` no layout por sufixo)."""

    path: str
    day: Optional[date]
    sufix: Optional[str] = None

    @property
    def folder(self) -> str:
        return self.path.rsplit("/", 1)[0]


def _layout_name(entity: Any) -> str:
    save_by = getattr(entity, "save_by", None)
    return "legacy" if save_by is None else type(save_by).__name__


def is_table(entity: Any) -> bool:
    """A entidade grava numa tabela (delta, iceberg ou sql)? Lib de antes da 2.1 só grava arquivo."""
    return bool(getattr(entity, "is_table", False))


def stores_files(entity: Any) -> bool:
    """O storage da entidade guarda arquivos (lake)? Banco e catálogo Iceberg só guardam tabela."""
    return bool(getattr(entity.storage_provider, "stores_files", True))


@contextmanager
def loose_rows() -> Iterator[List[str]]:
    """
    O que a lib avisou, no bloco, sobre linha sem valor na coluna de partição: ela não aparece em parte nenhuma, e quem
    confere a tabela não pode dizer que viu tudo. O aviso segue para a tela.
    """
    found: List[str] = []
    with warnings.catch_warnings(record=True) as raised:
        warnings.simplefilter("always")
        yield found
    for warning in raised:
        warnings.warn_explicit(warning.message, warning.category, warning.filename, warning.lineno)
        if warning.category.__name__ == "LooseRowsWarning":
            found.append(str(warning.message))


def table_parts(entity: Any, client: Any) -> List[Partition]:
    """As partes gravadas de uma tabela, com o caminho ``<tabela>/<coluna>=<valor>``; só lê as colunas da lib."""
    handler, table = entity._table(client)
    found = []
    for part in handler.parts(table):
        if part.rows:
            value = part.value.date() if isinstance(part.value, datetime) else part.value
            found.append(Partition(path=table.part_name(part.value), day=value if isinstance(value, date) else None,
                                   sufix=value if isinstance(value, str) else None))
    return found


def path_pattern(entity: Any) -> Pattern[str]:
    """Expressão que casa com todo arquivo da entidade: ``<camada>/<prefixo>/<pasta do layout>/<arquivo>``."""
    tier = entity.data_layer.value
    prefix = re.escape(f"{tier}/{entity.path_prefix}/")
    extension = re.escape(entity.file_handler.extension)
    filename = re.escape(entity.filename or "")
    layout = _layout_name(entity)
    end = r"\." + extension
    if entity.file_handler.extension == "parquet":  # um arquivo, ou as partes que o Spark gravou
        end = r"(?:\.parquet|/\d{8}T\d{12}Z/part-[^/]+\.parquet)"
    if is_table(entity):  # os arquivos da tabela Delta (dados e log) são todos dela
        return re.compile("^" + re.escape(entity.partition_prefix()) + "/.+$")
    if layout == "SaveByFile":
        tail = _DATE_FOLDER + r"/(?P<file>[^/]+)"
    elif layout == "SaveBySufix":
        tail = r"(?P<sufix>[a-z0-9_]+(?:/[a-z0-9_]+)*)/" + filename + end
    elif layout == "SaveByDatetimeLegacy":
        tail = _DATE_FOLDER + r"/\d{1,2}\.\d{1,2}" + filename + end
    elif layout == "SaveByDatetime":
        tail = _DATE_FOLDER + r"/\d{2}\.\d{2}_" + filename + end
    elif layout == "SaveByDate":
        tail = _DATE_FOLDER + "/" + filename + end
    else:  # entidade 1.x: data, data e hora (nome antigo) ou sufixo
        tail = (
            r"(?:" + _DATE_FOLDER + r"/(?:\d{1,2}\.\d{1,2})?" + filename + end
            + r"|(?P<sufix>[A-Za-z0-9_/]+)/" + filename + end + r")"
        )
    return re.compile("^" + prefix + tail + "$")


def partition_of(entity: Any, path: str, pattern: Optional[Pattern[str]] = None) -> Optional[Partition]:
    """A partição do caminho, ou ``None`` se o caminho não é desta entidade."""
    match = (pattern or path_pattern(entity)).match(path)
    if match is None:
        return None
    groups = match.groupdict()
    day = None
    if groups.get("y"):
        try:
            day = date(int(groups["y"]), int(groups["m"]), int(groups["d"]))
        except ValueError:  # 2026/13/2026.13.40: nenhuma entidade grava aqui
            return None
    return Partition(path=path, day=day, sufix=groups.get("sufix"))


def entity_root(entity: Any) -> str:
    """Pasta da entidade no container: ``<camada>/<prefixo>``."""
    return f"{entity.data_layer.value}/{entity.path_prefix}"


def list_partitions(
    entity: Any,
    client: Any,
    start: Optional[date] = None,
    end: Optional[date] = None,
    paths: Optional[Iterable[str]] = None,
) -> List[Partition]:
    """Arquivos da entidade (só listagem), em ordem, opcionalmente entre ``start`` e ``end`` (inclusive)."""
    if is_table(entity):
        return [
            p for p in table_parts(entity, client)
            if p.day is None or ((start is None or p.day >= start) and (end is None or p.day <= end))
        ]
    pattern = path_pattern(entity)
    listed = paths if paths is not None else entity.storage_provider.list_paths(entity_root(entity), client)
    found = []
    for path in sorted(listed):
        partition = partition_of(entity, path, pattern)
        if partition is None:
            continue
        if partition.day is not None:
            if start is not None and partition.day < start:
                continue
            if end is not None and partition.day > end:
                continue
        found.append(partition)
    return found


def control_path(kind: str, name: str) -> str:
    """Caminho de controle (fora das camadas): ``_control/<kind>/<name>.json``."""
    return f"{CONTROL_PREFIX}/{kind}/{name}.json"


def entity_labels(entities: Sequence[Any]) -> Dict[int, str]:
    """O nome de cada entidade (por ``id``); com a camada quando outra tem o mesmo nome (``Cliente (raw)``)."""
    names = [entity.name for entity in entities]
    return {id(e): e.name if names.count(e.name) == 1 else f"{e.name} ({e.tier})" for e in entities}


def lib_of(entity: Any) -> str:
    """Nome do pacote da lib a que a entidade pertence."""
    cls = entity if isinstance(entity, type) else type(entity)
    return cls.__module__.split(".", 1)[0]


@dataclass
class LakeAccess:
    """
    Cria (uma vez por lib, provider e container) o cliente de storage das entidades e, uma vez
    por lib, a chave da máscara (``Runtime.mask_key``: cofre, ou ``DATA_MASK_KEY`` em dev e CI).
    """

    manifest: Any
    _clients: Dict[Tuple[str, str, str], Any] = field(default_factory=dict)
    _mask_keys: Dict[str, Any] = field(default_factory=dict)

    def mask_key(self, lib: str) -> Any:
        """A ``MaskKey`` da lib que o CLI monta do ambiente; ``None`` quando nenhuma está configurada."""
        from daedaluspy.project.runtime import Runtime

        if lib not in self._mask_keys:
            def folder_of(name: str) -> Any:
                info = self.manifest.lib(name)
                return info.path.parent if info is not None else None

            self._mask_keys[lib] = Runtime(folder_of).mask_key(lib)
        return self._mask_keys[lib]

    def client_for(self, entity: Any) -> Any:
        provider = entity.storage_provider
        name = getattr(provider, "provider_name", "")
        container = getattr(provider, "container", None) or ""
        lib = lib_of(entity)
        key = (lib, name, container)
        if key not in self._clients:
            info = self.manifest.lib(lib)
            self._clients[key] = open_client(lib, provider, info.path.parent if info is not None else None)
        return self._clients[key]


def select_entities(project: Any, select: Optional[Sequence[str]] = None, exclude: Optional[Sequence[str]] = None,
                    lib: Optional[str] = None) -> List[Any]:
    """EntityInfo das entidades escolhidas pelo seletor único do projeto (``daedaluspy.project.selector``).

    A gramática é a do ``ls``, ``run`` e ``build``: nome, ``tier:``, ``tag:``, ``owner:``, ``+X``,
    ``X+``, espaço para união, vírgula para interseção e ``--exclude``. Só nós de entidade
    contam; seleção vazia é erro de uso (exit 2), com a sugestão do seletor.
    """
    from daedaluspy.project.graph import ENTITY

    if lib is not None and project.manifest.lib(lib) is None:
        libs = ", ".join(sorted(info.name for info in project.manifest.libs)) or "nenhuma"
        raise DaedalusError(f"Lib '{lib}' não encontrada (libs: {libs}).", exit_code=2)
    selection = project.select(select, exclude, types=(ENTITY,))
    chosen = [project.graph.entities[node] for node in selection.nodes if node in project.graph.entities]
    chosen = [info for info in chosen if info.instance is not None and (lib is None or info.lib == lib)]
    if not chosen:
        raise DaedalusError(f"nenhuma entidade da lib '{lib}' na seleção.", exit_code=2, code="SELECTOR_EMPTY")
    return chosen


__all__ = [
    "LakeAccess", "Partition", "control_path", "entity_labels", "entity_root", "is_table", "lib_of", "list_partitions", "loose_rows", "partition_of",
    "path_pattern", "select_entities", "stores_files", "table_parts",
]
