"""Comando ``discover``: o rascunho das entidades a partir do lake ou banco que já existe."""
import argparse
from pathlib import Path
from typing import Any, Dict, List

from daedaluspy._validation import DaedalusError, usage
from daedaluspy.commands.base import EXIT_USAGE, Command, CommandResult, arg
from daedaluspy.commands.common import load_project
from daedaluspy.commands.create import _relative, add_write_flags
from daedaluspy.generators.entity import PROVIDERS, TABLE_STORES, TIERS
from daedaluspy.generators.plan import plan_files, plan_payload
from daedaluspy.generators.render import require_current_base
from daedaluspy.governance.artifacts import artifacts_dir, header, write_json
from daedaluspy.governance.discover import DECLARED, DRAFT, OUTSIDE, Discovery, Found
from daedaluspy.governance.project import lib_module
from daedaluspy.lib_template.tools.text import plural
from daedaluspy.project.connections import open_client
from daedaluspy.project.discovery import importable

_MAX_ROWS = 10_000


class DiscoverCommand(Command):
    name = "discover"
    help = "Lê um lake ou banco que já existe e gera o rascunho das entidades"
    description = (
        "Lista o que existe num container ou schema, sem gravar nada nele, e gera na lib o rascunho de cada entidade que\n"
        "falta. Coluna com cara de dado pessoal sai marcada para revisão; nenhum valor aparece na saída."
    )
    examples = (
        "daedaluspy discover --cloud azure --container datalake --dry-run",
        "daedaluspy discover --cloud azure --container datalake --prefix raw/erp --domain vendas",
        "daedaluspy discover --cloud tsql --container erp --schema dbo --domain vendas",
        "daedaluspy discover --cloud unity --container main --schema vendas --tier clear",
        "daedaluspy discover --cloud tsql --container erp --schema dbo --metadata-only --json",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--cloud", required=True, choices=tuple(PROVIDERS))
        parser.add_argument("--container", required=True, help="Container, bucket, banco ou catálogo (como no create-data)")
        parser.add_argument("--schema", help="Schema, namespace ou dataset: obrigatório em banco e catálogo")
        parser.add_argument("--lakehouse", help="Lakehouse do Fabric (só com --cloud onelake)")
        parser.add_argument("--prefix", default="", help="No lake, só esta pasta, ex.: raw/erp")
        parser.add_argument("--tier", choices=TIERS, default="raw",
                            help="Camada das tabelas encontradas (padrão: raw). No lake, a camada vem da pasta")
        parser.add_argument("--domain", help="Domínio dono de todos os rascunhos, criado com create-domain")
        parser.add_argument("--sample-rows", dest="sample_rows", type=int, default=200,
                            help="Linhas lidas por conjunto para achar dado pessoal e os tipos do CSV (padrão: 200)")
        parser.add_argument("--metadata-only", dest="metadata_only", action="store_true",
                            help="Não lê valor nenhum: dado pessoal só pelo nome da coluna, e CSV sem tipo")
        parser.add_argument("--lib", help="Lib que recebe os rascunhos (padrão: a única do projeto)")
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")
        add_write_flags(parser)

    def execute(self, args: Any) -> CommandResult:
        cloud = args.cloud
        rows = int(arg(args, "sample_rows", 200))
        if not 1 <= rows <= _MAX_ROWS:
            raise usage(f"--sample-rows {rows} fora da faixa.", "--sample-rows", f"use de 1 a {_MAX_ROWS}, ou --metadata-only",
                        "SAMPLE_ROWS")
        if cloud in TABLE_STORES and arg(args, "prefix"):
            raise usage("--prefix vale só para o lake.", "--prefix", "use --schema para escolher as tabelas", "PREFIX_ONLY_LAKE")
        if cloud not in TABLE_STORES and arg(args, "schema"):
            raise usage("--schema vale só para banco e catálogo.", "--schema", "use --prefix para escolher a pasta",
                        "SCHEMA_ONLY_TABLES")
        project = load_project(args, libs_required=True)
        manifest = project.manifest
        lib = self._lib(manifest, arg(args, "lib"))
        require_current_base(lib.path, self.name)
        folder = lib.path.parent
        with importable(folder):
            base = lib_module(manifest, lib.name, "data.base")
            entities = [e.instance for e in manifest.entities if e.lib == lib.name]
            values = not arg(args, "metadata_only", False)
            search = self._search(args, base, entities, rows, values, lambda provider: open_client(lib.name, provider, folder))
            found = search.run()
            files, existing = self._files(search, found, lib, args)
        return self._report(args, manifest, found, files, existing, values)

    @staticmethod
    def _lib(manifest: Any, name: Any) -> Any:
        if name is None and len(manifest.libs) == 1:
            return manifest.libs[0]
        lib = None if name is None else manifest.lib(name)
        if lib is None:
            names = "|".join(sorted(info.name for info in manifest.libs))
            raise DaedalusError("diga em qual lib os rascunhos entram." if name is None else f"lib '{name}' não encontrada.",
                                exit_code=EXIT_USAGE, where="--lib", fix=f"--lib {names}", code="LIB_AMBIGUOUS")
        return lib

    @staticmethod
    def _search(args: Any, base: Any, entities: List[Any], rows: int, values: bool, connect: Any) -> Discovery:
        search = Discovery(args.cloud, args.container, base, None, entities, tier=arg(args, "tier", "raw"),
                           schema=arg(args, "schema"), lakehouse=arg(args, "lakehouse"), prefix=arg(args, "prefix") or "",
                           rows=rows, values=values)
        search.client = connect(search.provider)
        return search

    @staticmethod
    def _files(search: Discovery, found: List[Found], lib: Any, args: Any) -> Any:
        """Os arquivos de cada rascunho. Entidade que já tem arquivo na lib fica como está, a menos que venha ``--force``."""
        force = bool(arg(args, "force", False))
        files: Dict[Path, str] = {}
        existing: List[str] = []
        for item in (f for f in found if f.status == DRAFT):
            sampled = "nomes e amostra" if item.sampled else "nomes"
            generator = search.generator(
                item, lib_dir=lib.path, force=force, domain=arg(args, "domain"),
                description=f"Rascunho do discover: revise as colunas ({sampled} conferidos) e descreva o dado.")
            new = generator.files()
            taken = [p for p in new if p.name != "__init__.py" and p.exists()]
            if taken and not force:
                existing.append(str(item.entity))
                item.reason = f"já existe {_relative(taken[0])}; não foi alterado (--force sobrescreve)"
                continue
            files.update(new)
        return files, existing

    def _report(self, args: Any, manifest: Any, found: List[Found], files: Dict[Path, str], existing: List[str],
                values: bool) -> CommandResult:
        from daedaluspy.generators.render import write_all

        dry_run = bool(arg(args, "dry_run", False))
        by_status = {status: [f for f in found if f.status == status] for status in (DRAFT, OUTSIDE, DECLARED)}
        drafts = by_status[DRAFT]
        plan = plan_files(files, Path.cwd())
        where = f"{args.cloud} {args.container}" + (f".{args.schema}" if arg(args, "schema") else "")
        lines = [f"discover · {where} · " + ("nomes e amostra de valores" if values else "só nomes (--metadata-only)")]
        for item in drafts:
            columns = f"{plural(len(item.columns), 'coluna')}" if item.columns else f"colunas de exemplo (.{item.kind} não é lido)"
            lines.append(f"  rascunho  {item.entity} ({item.tier}) ← {item.where} · {columns}")
            if values and item.columns and not item.sampled:
                lines.append("            só os nomes foram conferidos: procure dado pessoal nos valores")
            if item.personal:
                lines.append(f"            dado pessoal? {', '.join(item.personal)}")
            if item.skipped_columns:
                lines.append(f"            fora do rascunho, nome que o contrato não aceita: {', '.join(item.skipped_columns)}")
            if item.nested_columns:
                lines.append(f"            fora do rascunho, objeto ou lista dentro do JSON: {', '.join(item.nested_columns)}")
            if item.kind == "json" and item.personal:
                lines.append("            JSON com dado pessoal: a lib recusa a leitura, porque só mascara tabela. Traga o dado em CSV ou Parquet")
            if item.reason:
                lines.append(f"            {item.reason}")
        for item in by_status[OUTSIDE]:
            personal = f" · dado pessoal? {', '.join(item.personal)}" if item.personal else ""
            count = f" ({plural(item.files, 'arquivo')})" if item.files else ""
            lines.append(f"  decidir   {item.where} [{item.kind}]{count}: {item.reason}{personal}")
        for item in by_status[DECLARED]:
            lines.append(f"  ok        {item.where}: já declarada em {item.entity}")
        if not found:
            lines.append("  nada encontrado aqui.")
        written = [p for p in files if p.name != "__init__.py"]
        if not dry_run:
            write_all({p: c for p, c in files.items() if p.name != "__init__.py"}, force=bool(arg(args, "force", False)))
            write_all({p: c for p, c in files.items() if p.name == "__init__.py"}, force=True)
        lines.append(f"{plural(len(drafts), 'rascunho')}, {len(by_status[OUTSIDE])} a decidir, {len(by_status[DECLARED])} já "
                     f"declarado(s) · " + ("dry-run: nada foi gravado" if dry_run else f"{plural(len(written), 'arquivo')} gravado(s)"))
        if drafts and not dry_run:
            lines.append("Próximo passo: revise cada rascunho (chave, dono, Category.TODO) e rode daedaluspy check.")
        data: Dict[str, Any] = {
            **header(manifest), "cloud": args.cloud, "container": args.container, "schema": arg(args, "schema"),
            "values_sampled": values, "dry_run": dry_run, "found": [f.to_dict() for f in found], "existing": existing,
        }
        if not dry_run:
            write_json(artifacts_dir(manifest.root) / "discover.json", data)
        return CommandResult(message="\n".join(lines), data={**plan_payload(plan, Path.cwd()), **data})


def register(subparsers: Any) -> None:
    DiscoverCommand.register(subparsers)
