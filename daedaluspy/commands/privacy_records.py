"""``privacy incident`` e ``privacy ripd``: a parte do código sai pronta, a parte de gente fica num JSON versionado."""
import argparse
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

from daedaluspy._validation import DaedalusError, usage
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_OK, Command, CommandResult, arg
from daedaluspy.commands.common import add_select_arguments, load_project
from daedaluspy.governance import records
from daedaluspy.governance.artifacts import relative_or_str
from daedaluspy.governance.lake import select_entities
from daedaluspy.governance.project import downstream_entities, entity_laws, organization
from daedaluspy.governance.ropa import build_ropa
from daedaluspy.lib_template.tools.logger.redact import scrub_text

_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_NOTHING = "Nada foi gravado."


def _personal(infos: Any) -> List[Any]:
    return [i for i in infos if any(getattr(c, "personal", None) is not None for c in i.instance.columns())]


def _tail(status: records.RecordStatus) -> List[str]:
    return [*(f"  VENCIDO: {item}" for item in status.overdue), *(f"  falta: {item}" for item in status.missing)]


class IncidentCommand(Command):
    name = "incident"
    help = "Registra um incidente com dado pessoal e controla os prazos de comunicação"
    examples = (
        "daedaluspy privacy incident --id INC-2026-01 --discovered 2026-12-20T14:30 --entities Cliente",
        "daedaluspy privacy incident --id INC-2026-01   # relê o JSON preenchido e atualiza o Markdown",
        "daedaluspy privacy incident --check            # todos os registros; sai com 3 se algo falta ou venceu",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--id", dest="number", help="Código do incidente, sem dado pessoal")
        parser.add_argument("--discovered", help="Quando a empresa soube: AAAA-MM-DDTHH:MM (os prazos contam daqui)")
        parser.add_argument("--entities", nargs="+", metavar="ENTIDADE", help="Entidades envolvidas")
        parser.add_argument("--downstream", action="store_true", help="Inclui também as entidades alimentadas por elas")
        parser.add_argument("--check", action="store_true", help="Só confere os registros que existem, sem gravar")
        parser.add_argument("--output", default="privacy/incidents", help="Pasta dos registros (padrão: privacy/incidents)")
        parser.add_argument("--lib", help="Só esta lib")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        check, number = bool(arg(args, "check", False)), arg(args, "number")
        if not check and not number:
            raise usage("diga o código do incidente.", "--id", "--id INC-2026-01, ou --check para conferir todos", "ID_REQUIRED",
                        _NOTHING)
        if number and (not _ID.match(number) or scrub_text(number) != number or re.search(r"\d{11}", number)):
            raise usage("código inválido (não repetido aqui, pode ser dado pessoal).", "--id",
                        "use até 64 letras, números, '.', '_' e '-'", "ID_INVALID", _NOTHING)
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        folder = Path(manifest.root) / arg(args, "output", "privacy/incidents")
        now = datetime.now().astimezone()
        if check:
            paths = [folder / f"{number}.json"] if number else sorted(folder.glob("*.json"))
            found = [(p, records.load_record(p)) for p in paths]
            opened = [(p, r) for p, r in found if r is not None]
            if number and not opened:
                raise usage(f"o incidente {number} não existe em {folder.name}.", "--id", "abra com --discovered e --entities",
                            "INCIDENT_NOT_FOUND", _NOTHING)
        else:
            opened = [self._open(project, args, folder / f"{number}.json", now)]
        lines: List[str] = []
        data: List[Dict[str, Any]] = []
        complete = True
        for path, record in opened:
            deadlines = self._deadlines(manifest, record, path)
            status = records.incident_status(record, deadlines, now)
            complete = complete and status.complete
            state = "PRAZO VENCIDO" if status.overdue else "completo" if status.complete else "em aberto"
            lines.append(f"incidente {record['id']}: {state}")
            lines.extend(f"  {d.law}: comunicar {d.to} até {d.until:%d/%m/%Y %H:%M}" if d.until
                         else f"  {d.law}: comunicar {d.to}: {d.source}" for d in deadlines)
            lines.extend(_tail(status))
            files: Dict[str, str] = {}
            if not check:
                written = records.write_record(folder, record, records.incident_markdown(record, deadlines, status))
                files = {kind: relative_or_str(manifest.root, p) for kind, p in written.items()}
                lines.append(f"Preencha 'respostas' em {files['json']} e rode de novo. Leitura em {files['md']}.")
            data.append({"id": record["id"], "status": state, "deadlines": [d.to_dict() for d in deadlines],
                         "missing": status.missing, "overdue": status.overdue, "files": files})
        if not opened:
            lines.append("Nenhum incidente registrado.")
        return CommandResult(message="\n".join(lines), data={"incidents": data}, exit_code=EXIT_CONTRACT if check and not complete else EXIT_OK)

    @staticmethod
    def _deadlines(manifest: Any, record: Any, path: Path) -> List[records.Deadline]:
        discovered = records.parse_moment(record.get("ciencia_em"))
        if discovered is None:
            raise DaedalusError(f"{path.name}: ciencia_em não é uma data.", exit_code=EXIT_CONTRACT, where=str(path),
                                fix="use AAAA-MM-DDTHH:MM", not_done=_NOTHING, code="PRIVACY_RECORD")
        laws: List[Any] = []
        involved = {(e["lib"], e["entidade"]) for e in record.get("dados", [])}
        for info in manifest.entities:
            if (info.lib, info.class_name) in involved:
                laws.extend(law for law in entity_laws(manifest, info) if law.code() not in {known.code() for known in laws})
        if not laws:  # a entidade saiu do código depois do incidente: valem as leis da empresa
            for lib in sorted({e["lib"] for e in record.get("dados", [])}):
                laws.extend(getattr(organization(manifest, lib), "laws", ()) or ())
        return records.incident_deadlines(laws, discovered)

    @staticmethod
    def _open(project: Any, args: Any, path: Path, now: datetime) -> Any:
        manifest = project.manifest
        found = records.load_record(path)
        given = arg(args, "discovered")
        names = arg(args, "entities")
        if found is None and (not given or not names):
            raise usage("incidente novo precisa da data da ciência e das entidades.", "--discovered e --entities",
                        "--discovered 2026-12-20T14:30 --entities Cliente", "INCIDENT_NEW", _NOTHING)
        discovered = records.parse_moment(given or (found or {}).get("ciencia_em"))
        if discovered is None or discovered > now:
            raise usage("a data da ciência não é válida, ou está no futuro.", "--discovered", "use AAAA-MM-DDTHH:MM",
                        "DISCOVERED_INVALID", _NOTHING)
        if found is not None and given and discovered != records.parse_moment(found.get("ciencia_em")):
            raise usage("a data da ciência já está registrada e os prazos contam dela.", "--discovered",
                        f"tire --discovered, ou corrija ciencia_em em {path.name} com o motivo no commit", "DISCOVERED_CHANGED", _NOTHING)
        entries = (found or {}).get("dados", [])
        from daedaluspy.governance.artifacts import header

        meta = header(manifest)
        if names:
            wanted = set(names)
            if arg(args, "downstream", False):
                for name in names:
                    wanted.update(downstream_entities(manifest, name))
            infos = select_entities(project, names, None, arg(args, "lib"))
            infos += [i for i in manifest.entities if i.class_name in wanted and i not in infos
                      and arg(args, "lib") in (None, i.lib)]
            personal = _personal(infos)
            if not personal:
                raise usage("nenhuma destas entidades tem dado pessoal declarado.", "--entities",
                            "confira o nome com daedaluspy ls; coluna pessoal é declarada com personal=Personal(...)",
                            "NO_PERSONAL_DATA", _NOTHING)
            entries = records.treatment(build_ropa(manifest, personal, []).rows)
        return path, records.new_incident(path.stem, discovered, entries, found, meta)


class RipdCommand(Command):
    name = "ripd"
    help = "Gera o relatório de impacto (RIPD) de cada domínio com dado pessoal e diz o que falta"
    examples = (
        "daedaluspy privacy ripd                      # um relatório por domínio, em privacy/ripd/",
        "daedaluspy privacy ripd --select owner:vendas",
        "daedaluspy privacy ripd --check              # não grava; sai com 3 se falta algo ou o código mudou",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        add_select_arguments(parser)
        parser.add_argument("--check", action="store_true", help="Só confere, sem gravar")
        parser.add_argument("--output", default="privacy/ripd", help="Pasta dos relatórios (padrão: privacy/ripd)")
        parser.add_argument("--lib", help="Só esta lib")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")

    def execute(self, args: Any) -> CommandResult:
        from daedaluspy.governance.artifacts import header

        project = load_project(args, libs_required=True)
        manifest = project.manifest
        folder = Path(manifest.root) / arg(args, "output", "privacy/ripd")
        check, meta = bool(arg(args, "check", False)), header(manifest)
        groups: Dict[str, List[Any]] = {}
        chosen = select_entities(project, arg(args, "select"), arg(args, "exclude"), arg(args, "lib"))
        partial = {i.class_name for i in _personal(chosen)}
        domains = {self._name(i) for i in _personal(chosen)}
        for info in _personal(manifest.entities):  # o relatório é do domínio inteiro, mesmo com --select numa entidade
            if self._name(info) in domains and arg(args, "lib") in (None, info.lib):
                groups.setdefault(self._name(info), []).append(info)
        lines: List[str] = []
        data: List[Dict[str, Any]] = []
        complete = True
        for name, infos in sorted(groups.items()):
            entries = records.treatment(build_ropa(manifest, infos, []).rows)
            minors = [i.class_name for i in infos if self._minors(i.instance)]
            record = records.new_ripd(name, entries, records.attention_points(entries, minors),
                                      records.load_record(folder / f"{name}.json"), meta)
            status = records.ripd_status(record)
            complete = complete and status.complete
            state = "REVISAR" if status.overdue else "completo" if status.complete else "incompleto"
            lines.append(f"RIPD {name}: {state} · versão do tratamento {record['versao_do_tratamento']} · "
                         f"{len(record['pontos_de_atencao'])} ponto(s) de atenção")
            lines.extend(_tail(status))
            files: Dict[str, str] = {}
            if not check:
                written = records.write_record(folder, record, records.ripd_markdown(record, status))
                files = {kind: relative_or_str(manifest.root, p) for kind, p in written.items()}
                lines.append(f"  Preencha 'respostas' em {files['json']}; leitura em {files['md']}.")
            data.append({"id": name, "status": state, "version": record["versao_do_tratamento"], "missing": status.missing,
                         "review": status.overdue, "attention": record["pontos_de_atencao"], "files": files})
        if not partial:
            lines.append("Nenhuma entidade do escopo tem dado pessoal declarado.")
        return CommandResult(message="\n".join(lines), data={"ripd": data}, exit_code=EXIT_CONTRACT if check and not complete else EXIT_OK)

    @staticmethod
    def _name(info: Any) -> str:
        return f"{info.lib}_{getattr(info.instance.domain, 'name', None) or 'sem_dominio'}"

    @staticmethod
    def _minors(instance: Any) -> bool:
        value = getattr(instance, "subjects", None) or ()
        items = value if isinstance(value, (tuple, list, set, frozenset)) else (value,)
        return any(getattr(item, "name", "") in _MINORS for item in items)


_MINORS = ("MINORS",)  # governance.types.Subjects

__all__ = ["IncidentCommand", "RipdCommand"]
