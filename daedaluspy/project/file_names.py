"""
O ``--file`` do ``show`` e do ``path`` no arquivo a arquivo (2.1).

Fora do raw, o arquivo de uma entidade ``SaveByFile`` se chama ``<filename>_<timestamp UTC>.<ext>``
(o nome da saída); o nome de origem fica só no raw. O ``--file`` aceita os dois: o nome da saída
vale direto; o nome de origem é achado no controle do pipeline que grava a entidade
(``_control/<pipeline>/arquivos.parquet``), pela chave do arquivo (HMAC do caminho no raw, com a
chave da máscara), pelo próprio pipeline (``FlowBuilder.files.find``): a regra é a da lib do
projeto, não uma cópia. Nome que não é nenhum dos dois: saída 2, sem repetir o nome digitado
(pode ser o de origem, com dado pessoal).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, List, Optional

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.project.graph import SOURCE_EDGE

EXIT_USAGE = 2
EXIT_FAILURE = 1


@dataclass(frozen=True)
class ResolvedOutput:
    """A saída de um arquivo de origem: o pipeline que a gravou, a entidade e o caminho (sem o nome de origem)."""

    pipeline: str
    entity_id: str
    output_name: str
    output_path: str


def is_output_name(entity: Any, name: str) -> bool:
    """
    ``name`` é ``<filename>_<timestamp UTC>.<extensão>`` da entidade? A regra é a do daedaluspy (uma lib
    de antes da 2.1 não tem ``is_output_name``).
    """
    from daedaluspy.lib_template.data.base import SaveByFile

    extension = getattr(getattr(entity, "file_handler", None), "extension", "") or ""
    return SaveByFile.is_output_name(name, getattr(entity, "filename", "") or "", extension)


def _flow_for(project: Any, pipeline_id: str, day: date) -> Optional[Any]:
    info = project.graph.pipelines.get(pipeline_id)
    if info is None or info.flow is None or not callable(getattr(info.flow, "each_file_source", None)):
        return None
    if not info.flow.each_file_source():
        return None  # pipeline que lê o raw inteiro: não há controle por arquivo
    flow = project.connected_flow(pipeline_id)
    each_file = flow.each_file_source()
    if not each_file or getattr(flow, "files", None) is None:
        return None  # pipeline de antes da 2.1, ou que lê o raw inteiro: não há controle por arquivo
    flow.set_date_reference(day)
    return flow


def _lookup(project: Any, pipeline_id: str, day: date, name: str) -> Optional[ResolvedOutput]:
    """O registro do arquivo no controle do pipeline (pelo nome de origem ou da saída); ``None`` se não está lá."""
    flow = _flow_for(project, pipeline_id, day)
    if flow is None:
        return None
    each_file = flow.each_file_source()
    try:
        item = flow.files.find(flow.config.sources[each_file], name)
    except Exception as exc:
        if type(exc).__name__ == "UnknownFile":
            return None
        raise
    record = flow.files.ledger().get(item.key)
    if record is None or record.status != "success" or not record.output_path:
        return None
    return ResolvedOutput(pipeline_id, project.graph.target_of(pipeline_id) or "?", record.output_name,
                          str(record.output_path))


def resolve_output(project: Any, entity_id: str, entity: Any, day: date, name: str) -> str:
    """
    O nome do arquivo, na pasta da data, de uma entidade ``SaveByFile`` fora do raw, para o ``--file``:
    o próprio nome, se é o nome da saída da entidade; senão, a saída do arquivo de origem com esse
    nome no controle do pipeline que grava a entidade. Nenhum dos dois: ``DaedalusError`` (saída 2).
    """
    if is_output_name(entity, name):
        return name
    with project.importable():
        for pipeline_id in project.graph.producers(entity_id):
            found = _lookup(project, pipeline_id, day, name)
            if found is not None:
                return found.output_path.rsplit("/", 1)[-1]
    raise unknown_file(entity, entity_id, day)


def outputs_of_source(project: Any, entity_id: str, day: date, name: str) -> List[ResolvedOutput]:
    """As saídas, fora do raw, de um arquivo de origem do raw (pelos pipelines que leem a entidade arquivo a arquivo)."""
    found: List[ResolvedOutput] = []
    with project.importable():
        for edge in project.graph.edges:
            if edge.source != entity_id or edge.kind != SOURCE_EDGE:
                continue
            resolved = _lookup(project, edge.target, day, name)
            if resolved is not None:
                found.append(resolved)
    return found


def unknown_file(entity: Any, entity_id: str, day: date) -> DaedalusError:
    """O ``--file`` não é o nome da saída nem um arquivo de origem com saída no controle: saída 2, sem o nome digitado."""
    extension = entity.file_handler.extension
    return DaedalusError(
        f"o arquivo do --file não é um nome de saída de {entity_id} (<filename>_<timestamp UTC>.{extension}) nem o "
        f"nome de um arquivo do raw com saída no controle em {day.isoformat()}",
        exit_code=EXIT_USAGE, code="FILE_UNKNOWN", where=f"{entity.partition_prefix()}/ e _control/<pipeline>/",
        fix=(f"liste as saídas com daedaluspy show {entity_id} --date {day.isoformat()} (ou o run_results.json do "
             "pipeline) e passe o nome da saída, ou o nome do arquivo no raw depois de processado"),
        not_done="Nada foi lido nem mostrado.",
    )


def resolution_error(exc: BaseException) -> DaedalusError:
    """Falha ao ler o controle (sem chave da máscara, sem acesso): exit 1, com o texto já sem o nome de origem."""
    if isinstance(exc, DaedalusError):
        return exc
    if type(exc).__name__ == "MaskKeyMissing":
        from daedaluspy.project.reader import read_error

        return read_error(exc, None)
    return DaedalusError(
        f"não foi possível achar a saída do --file no controle: {describe_exception(exc)}", EXIT_FAILURE,
        code="CONTROL_READ_FAILED", where="_control/<pipeline>/arquivos.parquet",
        fix="confira a conexão e a chave da máscara (daedaluspy doctor)", not_done="Nada foi lido nem mostrado.",
    )


__all__ = ["ResolvedOutput", "is_output_name", "outputs_of_source", "resolution_error", "resolve_output", "unknown_file"]
