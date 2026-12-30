"""
Base da biblioteca gerada pelo DaedalusPy, em arquivos ``.py`` reais.

Cada arquivo listado em ``MANAGED_FILES`` é copiado para a lib com o carimbo
``# daedaluspy-template: <arquivo> v<versão> sha256:<hash>`` na primeira
linha; o hash é do conteúdo gerado (sem o carimbo). O ``daedaluspy upgrade``
regenera só esses arquivos e recusa os que foram editados à mão. Os de ``SEED_FILES`` são
gerados uma vez e passam a ser da empresa (domínios, finalidades,
organização e políticas).

Nada aqui importa ``daedaluspy``: a lib gerada roda sozinha em produção.
Os imports entre os arquivos são relativos, então este pacote é testável
importando direto (``daedaluspy.lib_template.data.base``).
"""

import hashlib
from typing import Optional

TEMPLATE_VERSION = "2.4.0"

STAMP_PREFIX = "# daedaluspy-template:"

# Arquivos base: regenerados pelo upgrade, nunca editados à mão na lib.
MANAGED_FILES = (
    "config/__init__.py",
    "config/config.py",
    "config/secrets.py",
    "data/__init__.py",
    "data/base/__init__.py",
    "data/base/entity.py",
    "data/base/columns.py",
    "data/base/save_by.py",
    "data/base/handlers.py",
    "data/base/storage.py",
    "data/base/clouds.py",
    "data/base/tables.py",
    "data/base/warehouses.py",
    "data/base/spark.py",
    "data/base/sql.py",
    "data/base/sql_guard.py",
    "governance/__init__.py",
    "governance/types.py",
    "governance/masks.py",
    "tools/__init__.py",
    "tools/text.py",
    "tools/frames.py",
    "tools/lineage.py",
    "tools/logger/__init__.py",
    "tools/logger/core.py",
    "tools/logger/destinations.py",
    "tools/logger/redact.py",
    "tools/logger/result.py",
)

# Arquivos que a base gerava e não gera mais: o upgrade apaga os que não foram editados à mão.
OBSOLETE_FILES = (
    "data/base.py",
    "data/columns.py",
    "data/save_by.py",
    "data/storage.py",
    "governance/base.py",
    "governance/lake.py",
    "governance/retention.py",
    "governance/subject.py",
    "pipeline/__init__.py",
    "pipeline/base.py",
    "pipeline/engines.py",
)

# A pasta base/ de cada pipeline (fonte em daedaluspy/pipeline_template/base/), um arquivo por tema. O
# pipeline é código separado da lib: a base mora na pasta dele, ao lado de config, steps, flowbuilder e main.
PIPELINE_BASE_FILES = (
    "base/__init__.py",
    "base/errors.py",
    "base/config.py",
    "base/engines.py",
    "base/sql.py",
    "base/data.py",
    "base/step.py",
    "base/cli.py",
    "base/each_file.py",
    "base/lineage.py",
    "base/flow.py",
)

# Arquivos da base do pipeline que não são mais gerados: o upgrade apaga os que não foram editados à mão.
PIPELINE_OBSOLETE_FILES = ("base.py",)

# Arquivos editáveis pela empresa: gerados uma vez pelo create-lib.
SEED_FILES = (
    "governance/domains.py",
    "governance/purposes.py",
    "governance/policies.py",
    "governance/organization.py",
)


def content_digest(body: str) -> str:
    """Hash curto (16 hex do sha256) do conteúdo de um arquivo base, sem o carimbo."""
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:16]


def stamp_line(relative_path: str, version: str = TEMPLATE_VERSION, digest: Optional[str] = None) -> str:
    """Primeira linha de um arquivo base copiado para a lib (com o hash do conteúdo, quando dado)."""
    line = f"{STAMP_PREFIX} {relative_path} v{version}"
    return f"{line} sha256:{digest}" if digest else line
