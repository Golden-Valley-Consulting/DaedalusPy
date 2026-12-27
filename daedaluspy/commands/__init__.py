"""
Registro dos comandos do CLI: um grupo por linha.

Cada grupo é um módulo ``daedaluspy.commands.<grupo>`` com
``register(subparsers)``. Para um comando novo, crie a classe ``Command`` no
módulo do grupo; para um grupo novo, acrescente uma linha aqui. Todo comando
entra também em ``SECTIONS``, a ordem em que o ``--help`` os mostra.
"""
import importlib
from typing import Any

GROUPS = (
    "create",
    "discover",
    "packaging",
    "check",
    "run",
    "test",
    "doctor",
    "path",
    "seed",
    "upgrade",
    "ls",
    "lineage",
    "build",
    "backfill",
    "freshness",
    "show",
    "docs",
    "monitor",
    "privacy",
    "governance",
    "audit",
)

SECTIONS = (
    ("Começar", ("create-lib", "create-domain", "discover", "create-data", "create-pipeline", "create-step", "check", "seed",
                 "run", "show", "path", "test")),
    ("Dia a dia", ("build", "backfill", "ls", "lineage", "freshness", "monitor", "docs", "doctor", "create-service",
                   "build-wheel", "install-library", "upgrade")),
    ("Governança", ("governance", "privacy", "retention", "audit")),
)


def register_all(subparsers: Any) -> None:
    for group in GROUPS:
        importlib.import_module(f"{__name__}.{group}").register(subparsers)
    subparsers.sections = SECTIONS  # o DaedalusHelpFormatter separa os comandos do --help por seção
