"""
Comando seed: grava dado falso de uma entidade no lake local, para rodar um pipeline sem dado real.

O dado vem do ``fake()`` da entidade (respeita tipos, chave e regras do contrato) e é gravado
pelo ``write_data_by_*`` da lib, no mesmo caminho que o ``run`` lê. Só grava em lake local
(``LAKE_LOCAL_ROOT`` ou ``LocalStorageProvider``): em storage de nuvem o comando recusa. Partição
que já existe só é trocada com ``--force``.
"""
import argparse
from datetime import datetime, timezone
from typing import Any, Optional

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.commands.base import EXIT_USAGE, Command, CommandResult, arg
from daedaluspy.commands.common import DATE_EXAMPLE, add_project_argument, load_project, parse_moment
from daedaluspy.project.connections import LOCAL_ROOT_ENV, local_lake, local_place
from daedaluspy.project.reader import layout_of

DEFAULT_ROWS = 10
DEFAULT_SEED = 1
FRAME_EXTENSIONS = ("csv", "json", "parquet", "xlsx", "delta", "iceberg", "sql")
NOTHING_WRITTEN = "Nada foi gravado."


def _rows(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{value}' não é um número inteiro") from None
    if number < 1:
        raise argparse.ArgumentTypeError("use um número maior que zero")
    return number


class SeedCommand(Command):
    name = "seed"
    help = "Grava dado falso de uma entidade no lake local, para testar o pipeline"
    description = (
        "Gera linhas falsas com o fake() da entidade e grava no lake local, no caminho que o run lê.\n"
        f"Só funciona em lake local: defina {LOCAL_ROOT_ENV} com uma pasta. Nunca grava na nuvem."
    )
    examples = (
        "daedaluspy seed PedidoVenda --date 2026-12-18",
        "daedaluspy seed PedidoVenda --date 2026-12-18 --rows 100 --seed 7 --force",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("entity", help="Classe da entidade, ex.: PedidoVenda (ou corp_data.PedidoVenda)")
        parser.add_argument("--date", help=f"Data (AAAA-MM-DD) ou data e hora (AAAA-MM-DDTHH:MM), ex. {DATE_EXAMPLE}")
        parser.add_argument("--sufix", help="Sufixo, para entidades SaveBySufix")
        parser.add_argument("--rows", type=_rows, default=DEFAULT_ROWS, help=f"Linhas (padrão: {DEFAULT_ROWS})")
        parser.add_argument("--seed", type=int, default=DEFAULT_SEED,
                            help=f"Semente do gerador: a mesma semente gera o mesmo dado (padrão: {DEFAULT_SEED})")
        parser.add_argument("--force", action="store_true", help="Troca o dado que já existe na partição")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args)
        info = project.entity(args.entity)
        if info.cls is None or info.instance is None:
            raise DaedalusError(f"{info.class_name} não carregou: {info.error}", code="ENTITY_BROKEN",
                                fix=f"daedaluspy check {info.class_name}", not_done=NOTHING_WRITTEN)
        kind = layout_of(info.instance)
        sufix = arg(args, "sufix")
        when: Optional[datetime] = None
        if kind not in ("sufix", "table"):
            when = parse_moment(arg(args, "date"))
        elif kind == "sufix" and not sufix:
            raise DaedalusError(f"{info.class_name} grava por sufixo: informe --sufix.", exit_code=EXIT_USAGE,
                                code="SUFIX_REQUIRED", fix=f"daedaluspy seed {args.entity} --sufix <sufixo>",
                                not_done=NOTHING_WRITTEN)
        extension = info.instance.file_handler.extension
        if extension not in FRAME_EXTENSIONS:
            raise DaedalusError(
                f"{info.class_name} grava {extension}, que não é tabela: o seed não gera esse arquivo.",
                exit_code=EXIT_USAGE, code="SEED_NOT_TABULAR", not_done=NOTHING_WRITTEN,
                fix=f"copie um arquivo de exemplo para a pasta que daedaluspy path {info.class_name} mostra",
            )
        if not info.cls.is_typed():
            raise DaedalusError(f"{info.class_name} não declara Column com tipo: o seed não sabe o que gerar.",
                                exit_code=EXIT_USAGE, code="SEED_UNTYPED", not_done=NOTHING_WRITTEN,
                                fix='declare as colunas, ex.: ID = Column("id", int)')
        lib = project.manifest.lib(info.lib)
        client = local_lake(info.lib, info.instance.storage_provider, lib.path.parent if lib is not None else None)
        if client is None:
            raise DaedalusError(
                "o seed só grava em lake local, nunca na nuvem.", exit_code=EXIT_USAGE, code="SEED_NOT_LOCAL",
                where=f"{LOCAL_ROOT_ENV} não está definida", not_done=NOTHING_WRITTEN,
                fix=f"export {LOCAL_ROOT_ENV}=./lake (PowerShell: $env:{LOCAL_ROOT_ENV} = \"./lake\")",
            )
        try:
            entity = info.cls.sample(date_reference=when, path_sufix=sufix)
        except ValueError as exc:  # sufixo fora do padrão da lib
            raise DaedalusError(describe_exception(exc), exit_code=EXIT_USAGE, code="SUFIX_INVALID", where=sufix,
                                fix=f"daedaluspy seed {args.entity} --sufix loja_01", not_done=NOTHING_WRITTEN) from exc
        file = self._file_name(entity, when) if kind == "file" and when is not None else None
        target = str(entity.path_by_file(file)) if file else str(getattr(entity, f"path_by_{kind}")())
        shown = local_place(entity.storage_provider, client, target)
        force = bool(arg(args, "force", False))
        if not force and entity.path_exists(target, client):
            raise DaedalusError(f"já existe dado de {info.class_name} nesta partição.", where=shown,
                                code="PARTITION_EXISTS", not_done=NOTHING_WRITTEN,
                                fix="rode de novo com --force para trocar pelo dado falso, ou use outra partição")
        rows = int(arg(args, "rows", DEFAULT_ROWS))
        seed = int(arg(args, "seed", DEFAULT_SEED))
        self._write(entity, self._fake(info.cls, rows, seed), kind, file, client, project.mask_key_for(entity))
        return CommandResult(
            message=f"{info.class_name}: {rows} linha(s) de dado falso gravadas em {shown}",
            data={"entity": info.class_name, "lib": info.lib, "rows": rows, "seed": seed, "path": target,
                  "local_path": shown},
        )

    @staticmethod
    def _file_name(entity: Any, when: datetime) -> str:
        """No raw, um nome de arquivo recebido; fora do raw, o nome de saída da própria entidade."""
        if entity.tier == "raw":
            return f"dado_falso.{entity.file_handler.extension}"
        return str(entity.output_name(when.replace(tzinfo=timezone.utc)))

    @staticmethod
    def _fake(cls: Any, rows: int, seed: int) -> Any:
        try:
            return cls.fake(rows=rows, seed=seed)
        except ValueError as exc:  # regra que o gerador não sabe cumprir, como regex com lookahead
            raise DaedalusError(f"não consegui gerar dado falso de {cls.__name__}: {describe_exception(exc)}",
                                code="SEED_CONTRACT", not_done=NOTHING_WRITTEN,
                                fix="grave um exemplo seu com write_data_by_*") from exc

    @staticmethod
    def _write(entity: Any, frame: Any, kind: str, file: Optional[str], client: Any, mask_key: Any) -> None:
        try:
            if file is not None:
                entity.write_data_by_file(frame, file, client, mask_key)
            else:
                getattr(entity, f"write_data_by_{kind}")(frame, client, mask_key)
        except Exception as exc:
            name = type(exc).__name__
            if isinstance(exc, ModuleNotFoundError):  # ex.: openpyxl, para xlsx
                raise DaedalusError(f"falta o pacote {exc.name} para gravar {entity.name}.", code="PACKAGE_MISSING",
                                    fix=f"pip install {exc.name}", not_done=NOTHING_WRITTEN) from exc
            if name == "MaskKeyMissing":
                raise DaedalusError(
                    f"sem chave de máscara: {describe_exception(exc)}", code="MASK_KEY_MISSING",
                    fix="em dev, defina DAEDALUS_ENV=dev e DATA_MASK_KEY", not_done=NOTHING_WRITTEN,
                ) from exc
            if name == "ContractError":  # regra de tabela ou de várias colunas, que o fake() não conhece
                raise DaedalusError(
                    f"o dado falso não passou no contrato de {entity.name}: {describe_exception(exc)}",
                    code="SEED_CONTRACT", not_done=NOTHING_WRITTEN,
                    fix="grave um exemplo seu com write_data_by_*: há regra que o fake() não consegue cumprir",
                ) from exc
            raise


def register(subparsers: Any) -> None:
    SeedCommand.register(subparsers)
