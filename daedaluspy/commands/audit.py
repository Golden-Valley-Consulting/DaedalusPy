"""Comandos ``audit cloud`` (a nuvem inteira contra o código) e ``audit lake`` (só metadado do lake)."""
from __future__ import annotations

import argparse
import importlib
import io
import json
import sys
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_OK, Command, CommandGroup, CommandResult, arg, quiet
from daedaluspy.commands.common import ReferenceDate, load_project
from daedaluspy.commands.privacy import chosen_entities, common_scope, lib_folders
from daedaluspy.governance.artifacts import artifacts_dir, header, relative_or_str, write_json
from daedaluspy.governance.audit import AuditReport, LakeAudit, TokenVerifier
from daedaluspy.governance.cloud_audit import BROKEN, OK, UNKNOWN, CloudAudit, CloudReport
from daedaluspy.governance.lake import LakeAccess, control_path, stores_files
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


CLOUD_EXAMPLES = """Exemplos:
  daedaluspy audit cloud                             # todos os containers, bancos e catálogos das entidades
  daedaluspy audit cloud --select tier:clear --json
  daedaluspy audit cloud --metadata-only             # sem ler valor nenhum
  daedaluspy audit cloud --publish                   # guarda o resultado no próprio container

Somente leitura (menos o --publish, que grava só em _control/audit/). Confere o que o audit lake confere e mais: o container
inteiro, tabela sem entidade, descrição e marca de dado pessoal no catálogo e, no clear e no model, se cada valor pessoal
tem a forma da máscara (lê só as colunas pessoais; nenhum valor sai). Um container sem acesso não para os outros.
Sai com 3 com erro ou com entidade não verificada. Resultado em .daedaluspy/audit_cloud.json.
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
        project = _checked_project(args)
        manifest = project.manifest
        with importable(*lib_folders(manifest)):
            audit, reasons = _build(LakeAudit, project, args, when)
            report = audit.run()
        _require_match(audit, report, arg(args, "prefix"))
        payload = {**header(manifest), **when.to_dict(), "prefix": arg(args, "prefix"), **report.to_dict()}
        path = write_json(artifacts_dir(manifest.root) / "audit_lake.json", payload)
        lines = [*_finding_lines(report, when, audit, reasons),
                 f"audit lake: {_totals(report)} · {relative_or_str(manifest.root, path)}"]
        return CommandResult(message="\n".join(lines).lstrip("\n"), data=payload,
                             exit_code=EXIT_CONTRACT if report.errors else EXIT_OK)


class CloudCommand(Command):
    name = "cloud"
    help = "Audita a nuvem inteira contra o código e diz, por entidade, se está conforme (exit 3 com erro)"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        LakeCommand().add_arguments(parser)
        parser.add_argument("--metadata-only", dest="metadata_only", action="store_true",
                            help="Não confere os valores das colunas pessoais (lê só metadado, como o audit lake)")
        parser.add_argument("--publish", action="store_true",
                            help="Grava o resultado de cada container em _control/audit/<instante>.json, no próprio container")
        parser.epilog = CLOUD_EXAMPLES

    def execute(self, args: Any) -> CommandResult:
        when = ReferenceDate.from_args(arg(args, "date"))
        project = _checked_project(args)
        manifest = project.manifest
        with importable(*lib_folders(manifest)):
            audit, reasons = _build(CloudAudit, project, args, when, values=not arg(args, "metadata_only", False))
            report = audit.run()
            _require_match(audit, report, arg(args, "prefix"))
            payload = {**header(manifest), **when.to_dict(), "prefix": arg(args, "prefix"), **report.to_dict()}
            published = _publish(audit, report, payload) if arg(args, "publish", False) else []
        payload["published"] = published
        path = write_json(artifacts_dir(manifest.root) / "audit_cloud.json", payload)
        width = max((len(f"{v.lib}.{v.tier}.{v.entity}") for v in report.verdicts), default=0)
        lines = [*_finding_lines(report, when, audit, reasons), ""]
        lines += [f"{v.lib + '.' + v.tier + '.' + v.entity:<{width}}  {v.status}"
                  + (f"  ({v.errors} erro(s), {v.warnings} aviso(s))" if v.errors or v.warnings else "")
                  for v in report.verdicts]
        lines += ["", *(f"publicado em {place}" for place in published)]
        lines.append(f"audit cloud: {report.count(OK)} conforme(s), {report.count(BROKEN)} não conforme(s), "
                     f"{report.count(UNKNOWN)} não verificada(s) · {_totals(report)} · {relative_or_str(manifest.root, path)}")
        return CommandResult(message="\n".join(lines).lstrip("\n"), data=payload,
                             exit_code=EXIT_CONTRACT if report.errors or report.count(UNKNOWN) else EXIT_OK)


def _checked_project(args: Any) -> Any:
    """O projeto, com as opções da auditoria conferidas antes de abrir qualquer conexão."""
    max_files, prefix = arg(args, "max_files"), arg(args, "prefix")
    if max_files is not None and max_files < 1:
        raise DaedalusError("--max-files precisa ser maior que zero.", exit_code=2)
    if prefix and ".." in prefix.split("/"):
        raise DaedalusError("--prefix não pode ter '..'.", exit_code=2)
    return load_project(args, libs_required=True)


def _build(kind: Callable[..., Any], project: Any, args: Any, when: ReferenceDate, **settings: Any) -> Tuple[Any, Dict[str, str]]:
    """A auditoria das entidades escolhidas e, por lib sem chave da máscara, o motivo."""
    infos = chosen_entities(project, args)
    silent = quiet(args)  # --json ou --quiet: nada de progresso no stderr

    def progress(message: str) -> None:
        if not silent:
            print(message, file=sys.stderr)

    # órfão é contra o projeto inteiro, não só contra o seletor
    declared = [(i.lib, i.instance) for i in project.graph.entities.values() if i.instance is not None]
    verifiers, reasons = token_verifiers((i.lib for i in infos if _personal(i.instance)), project.runtime())
    audit = kind([(i.lib, i.instance) for i in infos], LakeAccess(project.manifest).client_for, when.value,
                 prefix=arg(args, "prefix"), max_files=arg(args, "max_files"), progress=progress, declared=declared,
                 verifiers=verifiers, **settings)
    return audit, reasons


def _require_match(audit: LakeAudit, report: AuditReport, prefix: Optional[str]) -> None:
    """Um ``--prefix`` escrito errado não pode sair como auditoria limpa."""
    reached = not any(f.code == "CLOUD-01" for f in report.findings)
    if prefix and reached and not any(report.scanned.values()) and not any(audit.in_prefix(e) for _, e in audit.entities):
        raise DaedalusError(f"--prefix {prefix}: nenhum arquivo e nenhuma entidade nessa pasta.", exit_code=2,
                            where="--prefix", fix="confira o caminho: daedaluspy path <Entidade>")


def _finding_lines(report: AuditReport, when: ReferenceDate, audit: LakeAudit, reasons: Dict[str, str]) -> List[str]:
    lines = [f.format() for f in report.sorted_findings()]
    lines += ["", f"data de referência: {when.label}"]
    for lib, verifier in sorted(audit.verifiers.items()):
        lines.append(f"tokens h1 de {lib}: " + (
            f"forma e verificador conferidos com a chave {verifier.key_id}" if verifier is not None
            else f"só a forma conferida, sem o verificador: {reasons.get(lib, 'sem chave')}"
        ))
    return lines


def _totals(report: AuditReport) -> str:
    return (f"{report.errors} erro(s), {report.warnings} aviso(s) · {sum(report.scanned.values())} arquivo(s) listados, "
            f"{report.files_read} com metadado lido")


def _publish(audit: CloudAudit, report: CloudReport, payload: Dict[str, Any]) -> List[str]:
    """Um JSON por container de arquivos, com o que é dele: a trilha da auditoria fica ao lado do dado auditado."""
    name = "".join(c for c in payload["generated_at"] if c.isalnum())
    path = control_path("audit", name)
    places = []
    for storage, members in audit.groups().items():
        part, entity = report.storages[storage], members[0][1]
        if not stores_files(entity) or any(f.code == "CLOUD-01" for f in part.findings):
            continue
        content = {**payload, **part.to_dict()}
        entity.storage_provider.save_data_buffer(
            io.BytesIO(json.dumps(content, ensure_ascii=False, indent=2).encode("utf-8")), path, audit.client_for(entity))
        places.append(f"{storage[1] or storage[0]}/{path}")
    return places


def _personal(entity: Any) -> bool:
    columns = getattr(entity, "columns", None)
    return entity is not None and callable(columns) and any(
        getattr(column, "personal", None) is not None for column in columns()
    )


class AuditCommand(CommandGroup):
    """Grupo ``audit``: ``cloud`` e ``lake``."""

    name = "audit"
    help = "Auditoria: compara a nuvem e o lake com o código"
    description = ("Auditoria: cloud confere a nuvem inteira (containers, tabelas, catálogo e a máscara valor por\n"
                   "valor) e dá um veredito por entidade; lake lista o lake e compara com o código (pasta sem entidade, coluna pessoal\n"
                   "sem máscara, retenção vencida), lendo só metadado. Achado de erro sai com 3.")
    examples = (
        "daedaluspy audit cloud",
        "daedaluspy audit cloud --publish --json",
        "daedaluspy audit lake",
        "daedaluspy audit lake --select tier:clear --max-files 500 --json",
        "daedaluspy audit lake --help",
    )
    subcommands = (CloudCommand, LakeCommand)


def register(subparsers: Any) -> None:
    AuditCommand.register(subparsers)
