"""
Comando show: amostra do dado gravado de uma entidade (ou do alvo de um pipeline).

Lê pelo ``read_data_by_*`` da lib e troca toda coluna pessoal por ``***`` antes
de imprimir, em texto e em JSON, em qualquer tier. Coluna fora do contrato também
sai ``***``, com um aviso que diz como declará-la (a lib não sabe se ela é pessoal).
Não existe opção para abrir o dado. Sem chave de máscara, falha fechado (exit 1)
sem mostrar nada.
"""
import argparse
from typing import Any, List, Optional

from daedaluspy._validation import DaedalusError, did_you_mean
from daedaluspy.commands.base import EXIT_USAGE, Command, CommandResult, arg
from daedaluspy.commands.common import DATE_EXAMPLE, add_project_argument, load_project, parse_moment
from daedaluspy.project.file_names import resolution_error, resolve_output
from daedaluspy.project.reader import masked_preview, read_entity, undeclared_warnings

DEFAULT_LIMIT = 10


def _positive(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{value}' não é um número inteiro") from None
    if number < 1:
        raise argparse.ArgumentTypeError("use um número maior que zero")
    return number


class ShowCommand(Command):
    name = "show"
    help = "Mostra uma amostra do dado gravado, com toda coluna pessoal mascarada"
    description = (
        "Lê a partição pelo read_data_by_* da lib e imprime as primeiras linhas.\n"
        "Coluna pessoal e coluna fora do contrato saem como *** em texto e em JSON, em qualquer tier.\n"
        "Não há opção que abra o dado."
    )
    examples = (
        "daedaluspy show VendaCliente --date 2026-12-18",
        "daedaluspy show vendas_venda_cliente_clear --date 2026-12-18 --limit 5",
        "daedaluspy show Cliente --date 2026-12-18 --columns id_cliente,uf --json",
        "daedaluspy show NotaFiscalItem --date 2026-12-18 --file nota_fiscal_item_20261218T101500123456Z.parquet",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("node", help="Entidade (ex. VendaCliente) ou pipeline (mostra o alvo dele)")
        parser.add_argument("--date", help=f"Data (AAAA-MM-DD) ou data e hora (AAAA-MM-DDTHH:MM), ex. {DATE_EXAMPLE}")
        parser.add_argument("--sufix", help="Sufixo, para entidades SaveBySufix")
        parser.add_argument("--file", help="Arquivo, para entidades SaveByFile (padrão: os arquivos da data). Fora "
                                           "do raw: o nome da saída (<filename>_<timestamp>.<ext>) ou o nome de "
                                           "origem no raw, achado no controle do pipeline")
        parser.add_argument("--limit", type=_positive, default=DEFAULT_LIMIT, help="Linhas (padrão: 10)")
        parser.add_argument("--columns", help="Só estas colunas, separadas por vírgula")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args)
        info = project.entity_or_pipeline_target(args.node)
        if info.cls is None or info.instance is None:
            raise DaedalusError(f"{info.class_name} não carregou: {info.error}", code="ENTITY_BROKEN",
                                fix=f"daedaluspy check {info.class_name}")
        kind = info.instance.save_by.method_suffix if not info.instance.is_legacy else "date"
        columns = self._columns(info, arg(args, "columns"))
        sufix = arg(args, "sufix")
        when = None
        if kind == "sufix":
            if not sufix:
                raise DaedalusError(f"{info.class_name} grava por sufixo: informe --sufix.", exit_code=EXIT_USAGE,
                                    code="SUFIX_REQUIRED", fix=f"daedaluspy show {args.node} --sufix <sufixo>")
        elif kind != "table":  # tabela inteira (SaveByTable): não há data para escolher
            when = parse_moment(arg(args, "date"))
        limit = int(arg(args, "limit", DEFAULT_LIMIT))
        entity = info.cls.sample(date_reference=when, path_sufix=sufix)

        warned: List[str] = []
        with project.importable(), undeclared_warnings(warned):
            node_id = self._node_id(project, info)
            client, origin = project.client_for(node_id)
            file = arg(args, "file")
            if file and kind == "file" and entity.tier != "raw" and when is not None:
                file = self._output_file(project, node_id, entity, when.date(), file)
            read = read_entity(entity, client, project.mask_key_for(entity),
                               [file] if file and kind == "file" else None, limit)
            frame, paths = read.frame, read.paths
            if frame is None:
                return CommandResult(
                    message=f"{info.class_name}: {paths[0]} não é tabular; o show só mostra dado tabular mascarado.",
                    data={"entity": info.class_name, "paths": paths, "rows": [], "tabular": False},
                )
            shown = masked_preview(frame, info.cls, limit)
        preview = shown.frame[columns] if columns else shown.frame
        personal = sorted(c for c in shown.personal if c in preview.columns)
        undeclared = [c for c in shown.undeclared if c in preview.columns]
        header = f"{info.class_name} ({entity.tier}) · {', '.join(paths)} · {len(preview)} linha(s)"
        note = f"colunas pessoais mascaradas: {', '.join(personal)}" if personal else "sem coluna pessoal na amostra"
        if undeclared:
            note += (f"\ncolunas fora do contrato, ocultas: {', '.join(undeclared)} "
                     f"(declare em {info.class_name}.Columns para ver o valor)")
        text = preview.astype(str).to_string(index=False) if len(preview) else "(sem linhas)"
        return CommandResult(
            message="\n".join([header, text, note]),
            warnings=[*warned, *(w for w in shown.warnings if w not in warned)],
            data={
                "entity": info.class_name, "tier": entity.tier, "paths": paths, "connection": origin,
                "limit": limit, "columns": list(preview.columns), "masked_columns": personal,
                "undeclared_columns": undeclared,
                "rows": preview.astype(str).to_dict(orient="records"),
            },
        )

    @staticmethod
    def _node_id(project: Any, info: Any) -> str:
        for node_id, candidate in project.graph.entities.items():
            if candidate is info:
                return str(node_id)
        return str(info.class_name)

    @staticmethod
    def _output_file(project: Any, node_id: str, entity: Any, day: Any, name: str) -> str:
        """
        Fora do raw, o ``--file`` é o nome da saída (``<filename>_<timestamp>.<ext>``) ou o nome de origem
        no raw, achado no controle do pipeline que grava a entidade. Nenhum dos dois: saída 2.
        """
        try:
            return resolve_output(project, node_id, entity, day, name)
        except Exception as exc:
            raise resolution_error(exc) from None

    @staticmethod
    def _columns(info: Any, value: Optional[str]) -> List[str]:
        if not value:
            return []
        known = [str(c) for c in info.instance.columns()]
        chosen = [c.strip() for c in value.split(",") if c.strip()]
        for column in chosen:
            if column not in known:
                raise DaedalusError(
                    f"{info.class_name} não tem a coluna '{column}'.{did_you_mean(column, known, 'Colunas')}",
                    exit_code=EXIT_USAGE, code="COLUMN_UNKNOWN", fix=f"daedaluspy ls --select {info.class_name} --json",
                    not_done="Nada foi lido.",
                )
        return chosen



def register(subparsers: Any) -> None:
    ShowCommand.register(subparsers)
