"""Comando ``audit lake``: compara o lake com o código, só lendo metadado (nunca linhas)."""
from __future__ import annotations

import argparse
import importlib
import sys
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_OK, Command, CommandGroup, CommandResult, arg, quiet
from daedaluspy.commands.common import ReferenceDate, load_project
from daedaluspy.commands.privacy import chosen_entities, common_scope, lib_folders
from daedaluspy.governance.artifacts import artifacts_dir, header, relative_or_str, write_json
from daedaluspy.governance.audit import LakeAudit, TokenVerifier
from daedaluspy.governance.lake import LakeAccess
from daedaluspy.project.discovery import importable

EXAMPLES = """Exemplos:
  daedaluspy audit lake                          # todas as entidades, raw/clear/model
  daedaluspy audit lake --prefix clear/vendas    # só um prefixo
  daedaluspy audit lake --select tier:clear --max-files 500 --json
  daedaluspy audit lake --select owner:vendas --exclude tier:raw

Somente leitura: lista o container e lê o rodapé do Parquet ou o cabeçalho do CSV.
Nunca lê linhas, nunca apaga, move ou reescreve. Resultado em .daedaluspy/audit_lake.json.

Coluna pessoal com o marcador de máscara tem o min/max do rodapé conferido contra a forma da
máscara (LAKE-10; sem estatística, LAKE-11). Com a chave da máscara disponível (cofre, ou
DATA_MASK_KEY em dev), confere também o verificador do token h1; sem ela, só a forma.
"""


def token_verifiers(libs: Iterable[str], runtime: Any) -> Tuple[Dict[str, Optional[TokenVerifier]], Dict[str, str]]:
    """
    Verificador do token ``h1:`` por lib, com a chave que o CLI monta do ambiente (``Runtime.mask_key``:
    o cofre, ou ``DATA_MASK_KEY`` em dev e CI), a mesma que o ``run`` passa à lib. Sem chave, ``None``
    e o motivo (só o nome do erro: a mensagem nunca traz a chave). O audit continua: sem chave confere
    só a forma.
    """
    verifiers: Dict[str, Optional[TokenVerifier]] = {}
    reasons: Dict[str, str] = {}
    for lib in sorted(set(libs)):
        try:
            masks = importlib.import_module(f"{lib}.governance.masks")
            is_token, derive = masks.is_token, masks.key_id
        except Exception as exc:  # lib anterior ao token h1: só a forma
            verifiers[lib], reasons[lib] = None, f"lib sem is_token ({type(exc).__name__}): rode 'daedaluspy upgrade'"
            continue
        try:
            mask_key = runtime.mask_key(lib)
        except Exception as exc:  # MaskKeyMissing, erro do cofre: o nome basta, a mensagem fica de fora
            verifiers[lib], reasons[lib] = None, f"chave da máscara indisponível ({type(exc).__name__})"
            continue
        if mask_key is None:
            verifiers[lib], reasons[lib] = None, "chave da máscara indisponível (nem cofre nem DATA_MASK_KEY em dev)"
            continue
        key = mask_key.value
        verifiers[lib] = TokenVerifier(derive(key), _checker(is_token, key))
    return verifiers, reasons


def _checker(is_token: Callable[[Any, bytes], bool], key: bytes) -> Callable[[Any], bool]:
    def valid(value: Any) -> bool:
        return bool(is_token(value, key))
    return valid


class LakeCommand(Command):
    name = "lake"
    help = "Audita o lake contra o código: órfãos, drift, retenção vencida e arquivo gravado sem a lib (exit 3 com erro)"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        common_scope(parser)
        parser.add_argument("--prefix", help="Só este prefixo do container (ex.: clear/vendas)")
        parser.add_argument("--max-files", dest="max_files", type=int, help="Trava de custo: no máximo N arquivos lidos")
        parser.add_argument("--date", help="Data de referência para freshness e retenção (padrão: hoje, UTC; "
                                           "a saída mostra a data usada e o JSON grava date_reference_source)")
        parser.epilog = EXAMPLES

    def execute(self, args: Any) -> CommandResult:
        when = ReferenceDate.from_args(arg(args, "date"))
        reference = when.value
        max_files = arg(args, "max_files")
        if max_files is not None and max_files < 1:
            raise DaedalusError("--max-files precisa ser maior que zero.", exit_code=2)
        prefix = arg(args, "prefix")
        if prefix and ".." in prefix.split("/"):
            raise DaedalusError("--prefix não pode ter '..'.", exit_code=2)
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        infos = chosen_entities(project, args)
        silent = quiet(args)  # --json ou --quiet: nada de progresso no stderr

        def progress(message: str) -> None:
            if not silent:
                print(message, file=sys.stderr)

        with importable(*lib_folders(manifest)):
            access = LakeAccess(manifest)
            # órfão é contra o projeto inteiro, não só contra o seletor
            declared = [(i.lib, i.instance) for i in project.graph.entities.values() if i.instance is not None]
            verifiers, reasons = token_verifiers((i.lib for i in infos if _personal(i.instance)), project.runtime())
            audit = LakeAudit([(i.lib, i.instance) for i in infos], access.client_for, reference,
                              prefix=prefix, max_files=max_files, progress=progress, declared=declared,
                              verifiers=verifiers)
            report = audit.run()
        payload = {**header(manifest), **when.to_dict(), "prefix": prefix, **report.to_dict()}
        path = write_json(artifacts_dir(manifest.root) / "audit_lake.json", payload)
        lines = [f.format() for f in report.sorted_findings()]
        lines.append("")
        scanned = sum(report.scanned.values())
        lines.append(f"data de referência: {when.label}")
        for lib, verifier in sorted(verifiers.items()):
            lines.append(f"tokens h1 de {lib}: " + (
                f"forma e verificador conferidos com a chave {verifier.key_id}" if verifier is not None
                else f"só a forma conferida, sem o verificador: {reasons.get(lib, 'sem chave')}"
            ))
        lines.append(f"audit lake: {report.errors} erro(s), {report.warnings} aviso(s) · {scanned} arquivo(s) listados, "
                     f"{report.files_read} com metadado lido · {relative_or_str(manifest.root, path)}")
        return CommandResult(
            message="\n".join(lines).lstrip("\n"),
            data=payload,
            exit_code=EXIT_CONTRACT if report.errors else EXIT_OK,
        )


def _personal(entity: Any) -> bool:
    columns = getattr(entity, "columns", None)
    return entity is not None and callable(columns) and any(
        getattr(column, "personal", None) is not None for column in columns()
    )


class AuditCommand(CommandGroup):
    """Grupo ``audit``: ``lake``."""

    name = "audit"
    help = "Auditoria: compara o lake com o código, só por metadado"
    description = ("Auditoria: lake lista o lake e compara com o código (pasta sem entidade, coluna pessoal\n"
                   "sem máscara, retenção vencida), lendo só metadado. Achado de erro sai com 3.")
    examples = (
        "daedaluspy audit lake",
        "daedaluspy audit lake --select tier:clear --max-files 500 --json",
        "daedaluspy audit lake --help",
    )
    subcommands = (LakeCommand,)


def register(subparsers: Any) -> None:
    AuditCommand.register(subparsers)
