"""Comando doctor: confere Python, dependências, variáveis e o projeto. Nunca mostra valor de segredo."""
import argparse
import importlib.metadata
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from daedaluspy import __version__
from daedaluspy.commands.base import EXIT_FAILURE, EXIT_OK, Command, CommandResult, ErrorInfo, arg
from daedaluspy.generators.render import read_stamp
from daedaluspy.lib_template import TEMPLATE_VERSION
from daedaluspy.project.discovery import find_libs, find_pipelines

MIN_PYTHON = (3, 10)
REQUIRED = ("polars", "pandas", "pyarrow")
OPTIONAL = {
    "pyspark": "engine Spark",
    "azure-storage-blob": "lake no Azure",
    "azure-identity": "Azure com DefaultAzureCredential",
    "boto3": "lake na AWS",
    "google-cloud-storage": "lake no GCP",
    "requests": "serviços de API",
    "psycopg2": "serviços de banco",
    "pytest": "daedaluspy test --unit",
    "build": "daedaluspy build-wheel",
}
# Variáveis conferidas: só dizemos se existem, nunca o valor.
ENV_VARS = {
    "DATA_MASK_KEY": "chave do HMAC que mascara dado pessoal (sem ela a leitura de dado pessoal falha)",
    "LAKE_LOCAL_ROOT": "lake em disco (dev e CI)",
    "LAKE_CONTAINER": "container do lake (padrão: datalake)",
    "AZURE_STORAGE_CONNECTION_STRING": "conexão do Azure por connection string",
    "AZURE_STORAGE_ACCOUNT_URL": "conta do Azure com DefaultAzureCredential",
    "DAEDALUSPY_RUN_RESULTS_DIR": "pasta do run_results.json (padrão: .daedaluspy)",
}
MIN_MASK_KEY = 16


def _version(dist: str) -> Optional[str]:
    try:
        return importlib.metadata.version(dist)
    except importlib.metadata.PackageNotFoundError:
        return None


class DoctorCommand(Command):
    name = "doctor"
    help = "Confere o ambiente: Python, dependências, variáveis (sem valores) e o projeto"
    examples = (
        "daedaluspy doctor",
        "daedaluspy doctor --json",
        "daedaluspy doctor --connection   # lê a chave de máscara no cofre e testa o lake",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--root", default=".", help="Pasta do projeto (padrão: a atual)")
        network = parser.add_mutually_exclusive_group()
        network.add_argument(
            "--connection", action="store_true",
            help="Usa rede: testa o acesso a cada container/bucket do lake e lê a chave de máscara no cofre",
        )
        network.add_argument(
            "--offline", action="store_true",
            help="Não usa rede (o padrão; explícito para scripts): do cofre só confere a configuração",
        )

    def execute(self, args: Any) -> CommandResult:
        problems: List[str] = []
        warnings: List[str] = []
        lines = [f"DaedalusPy {__version__} (base da lib v{TEMPLATE_VERSION})"]

        python = ".".join(str(n) for n in sys.version_info[:3])
        ok_python = sys.version_info[:2] >= MIN_PYTHON
        lines.append(f"  {'ok ' if ok_python else 'ERRO'} Python {python} (mínimo {'.'.join(map(str, MIN_PYTHON))})")
        if not ok_python:
            problems.append(f"Python {python} abaixo do mínimo")

        packages: Dict[str, Optional[str]] = {}
        for dist in REQUIRED:
            packages[dist] = _version(dist)
            status = "ok " if packages[dist] else "ERRO"
            lines.append(f"  {status} {dist} {packages[dist] or 'não instalado'}")
            if not packages[dist]:
                problems.append(f"{dist} não instalado")
        for dist, purpose in OPTIONAL.items():
            packages[dist] = _version(dist)
            lines.append(f"  {'ok ' if packages[dist] else ' - '} {dist} {packages[dist] or 'não instalado'} ({purpose})")

        variables: Dict[str, bool] = {}
        lines.append("Variáveis de ambiente (só presença, nunca o valor):")
        for name, purpose in ENV_VARS.items():
            variables[name] = bool(os.environ.get(name))
            lines.append(f"  {'definida' if variables[name] else 'ausente '}  {name}: {purpose}")
        root = Path(arg(args, "root", ".") or ".").resolve()
        libs = find_libs(root)
        if not libs:  # com lib, o item "máscara" carrega a chave pelo MaskKey da própria lib (ver doctor_cloud)
            mask_key = os.environ.get("DATA_MASK_KEY", "")
            if not mask_key:
                warnings.append("DATA_MASK_KEY ausente: ler entidade com dado pessoal vai falhar (fail closed).")
            elif len(mask_key) < MIN_MASK_KEY:
                problems.append(f"DATA_MASK_KEY curta demais (mínimo {MIN_MASK_KEY} caracteres)")
        pipelines = find_pipelines(root)
        lines.append(f"Projeto em {root}:")
        lib_info = []
        for lib in libs:
            base = lib / "data" / "base" / "__init__.py"
            stamp = read_stamp(base if base.is_file() else lib / "data" / "base.py")
            version = stamp[1] if stamp else None
            lib_info.append({"name": lib.name, "path": str(lib), "template_version": version})
            lines.append(f"  lib {lib.name}: base {'v' + version if version else '1.x (sem carimbo)'}")
            if version != TEMPLATE_VERSION:
                warnings.append(f"lib {lib.name} com base {version or '1.x'}; rode 'daedaluspy upgrade --dry-run'.")
        for pipeline in pipelines:
            lines.append(f"  pipeline {pipeline.name}")
        if not libs and not pipelines:
            lines.append("  nenhuma lib nem pipeline (crie com 'daedaluspy create-lib <nome>')")

        from daedaluspy.commands.doctor_cloud import cloud_checks, summarize

        connect = bool(arg(args, "connection", False)) and not bool(arg(args, "offline", False))
        checks = cloud_checks(root, connect=connect) if libs else []
        if checks:
            lines.append("Nuvem e segredos (só nomes de variáveis, nunca valores):")
            lines.extend(check.format() for check in checks)
            cloud_problems, cloud_warnings = summarize(checks)
            problems.extend(cloud_problems)
            warnings.extend(cloud_warnings)

        lines.append("doctor: " + ("tudo certo" if not problems else f"{len(problems)} problema(s): " + "; ".join(problems)))
        fixes = {f"{c.name}: {c.detail}": c for c in checks if c.fix}
        errors = [  # cada falha também no formato de 4 partes (texto no stderr e errors[] no --json)
            ErrorInfo(
                message=problem, where=fixes[problem].name if problem in fixes else "ambiente",
                fix=fixes[problem].fix if problem in fixes else None,
                not_done="O doctor só confere: nada foi alterado.", code="DOCTOR",
            )
            for problem in problems
        ]
        return CommandResult(
            message="\n".join(lines),
            warnings=warnings,
            errors=errors,
            exit_code=EXIT_FAILURE if problems else EXIT_OK,
            data={
                "version": __version__,
                "template_version": TEMPLATE_VERSION,
                "python": python,
                "packages": packages,
                "env": variables,
                "libs": lib_info,
                "pipelines": [p.name for p in pipelines],
                "problems": problems,
                "checks": [check.to_dict() for check in checks],
            },
        )


def register(subparsers: Any) -> None:
    DoctorCommand.register(subparsers)
