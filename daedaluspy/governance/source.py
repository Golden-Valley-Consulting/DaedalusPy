"""
O lugar de onde o monitor lê, cadastrado uma vez em ``monitor_source.json``, na raiz do projeto:

    {"cloud": "azure", "account": "corplake", "container": "governanca", "folder": "monitor", "every": 15}

Vale para as seis nuvens da lib, inclusive uma que o projeto ainda não usa no lake. A conta fica no cadastro porque cada
ambiente tem a sua: sem ela, dev publicaria no storage de dev e prod no de prod. O arquivo não guarda segredo e pode ir
para o git; quem entra é a identidade de quem roda, pela configuração da própria lib.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.governance.artifacts import write_atomic
from daedaluspy.governance.collect import INTERVALS

SOURCE_FILE = "monitor_source.json"
_AZURE_URL = re.compile(r"https://([a-z0-9]{3,24})\.blob\.core\.(?:windows\.net|usgovcloudapi\.net|chinacloudapi\.cn)/?")
_FOLDER = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_. -]*(?:/[A-Za-z0-9_-][A-Za-z0-9_. -]*)*")


@dataclass(frozen=True)
class Setting:
    """Um campo do cadastro. ``variable`` é a variável da lib que ele preenche."""

    key: str
    label: str
    example: str
    pattern: str
    required: bool = True
    variable: Optional[str] = None


@dataclass(frozen=True)
class Cloud:
    id: str
    label: str
    place: Setting  # o container, o bucket, o volume...
    settings: Tuple[Setting, ...]
    login: str  # como a pessoa entra no próprio computador
    read: str
    write: str

    @property
    def fields(self) -> Tuple[Setting, ...]:
        return (*self.settings, self.place) if self.id != "onelake" else (self.place, *self.settings)


_BUCKET = r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]"
_THREE = r"[A-Za-z_][A-Za-z0-9_$-]*(?:\.[A-Za-z_][A-Za-z0-9_$-]*){2}"
CLOUDS: Tuple[Cloud, ...] = (
    Cloud("azure", "Azure", Setting("container", "Container", "governanca", r"[a-z0-9](?:-?[a-z0-9]){2,62}"),
          (Setting("account", "Conta de storage", "corplake", rf"[a-z0-9]{{3,24}}|{_AZURE_URL.pattern}", variable="AZURE_STORAGE_ACCOUNT_URL"),),
          "az login", "Storage Blob Data Reader", "Storage Blob Data Contributor"),
    Cloud("onelake", "Microsoft Fabric", Setting("workspace", "Workspace", "Dados", r"[^/\\?#%]{1,256}"),
          (Setting("lakehouse", "Lakehouse", "governanca", r"[A-Za-z0-9_-]+"),),
          "az login", "Viewer no workspace, com acesso ao item", "Contributor no workspace"),
    Cloud("aws", "AWS", Setting("bucket", "Bucket", "corp-governanca", _BUCKET),
          (Setting("region", "Região", "sa-east-1", r"[a-z]{2}(?:-[a-z]+)+-\d", variable="AWS_REGION"),),
          "aws sso login", "s3:ListBucket e s3:GetObject", "s3:ListBucket, s3:GetObject e s3:PutObject"),
    Cloud("google", "Google Cloud", Setting("bucket", "Bucket", "corp-governanca", _BUCKET),
          (Setting("project", "Projeto", "corp-dados", r"[a-z][a-z0-9.:-]{4,60}", variable="GOOGLE_CLOUD_PROJECT"),),
          "gcloud auth application-default login", "Storage Object Viewer", "Storage Object User"),
    Cloud("databricks", "Databricks", Setting("volume", "Volume", "main.governanca.monitor", _THREE),
          (Setting("host", "Workspace", "https://adb-123.4.azuredatabricks.net",
                   r"https://[a-z0-9.-]+\.(?:azuredatabricks\.net|cloud\.databricks\.com|gcp\.databricks\.com)/?", variable="DATABRICKS_HOST"),),
          "databricks auth login --host <workspace>", "READ VOLUME", "READ VOLUME e WRITE VOLUME"),
    Cloud("snowflake", "Snowflake", Setting("stage", "Stage", "GOVERNANCA.PUBLIC.MONITOR", _THREE),
          (Setting("account", "Conta", "corp-dados", r"[A-Za-z0-9][A-Za-z0-9_.-]*", variable="SNOWFLAKE_ACCOUNT"),),
          "as variáveis SNOWFLAKE_USER e SNOWFLAKE_ROLE, com a chave no cofre", "READ no stage", "READ e WRITE no stage"),
)
BY_ID = {cloud.id: cloud for cloud in CLOUDS}


@dataclass(frozen=True)
class Source:
    """Um lugar numa nuvem. ``values`` tem os campos da nuvem; sem ``registered``, a conta é a do ambiente que roda."""

    cloud: Cloud
    values: Mapping[str, str]
    folder: str = ""
    every: int = 0
    registered: bool = field(default=False, compare=False)

    @property
    def container(self) -> str:
        return self.values[self.cloud.place.key]

    @property
    def name(self) -> str:
        """``azure:corplake/governanca/monitor``: o nome do lugar nas mensagens e na página."""
        parts = [self.values[s.key] for s in self.cloud.fields if self.values.get(s.key)]
        return f"{self.cloud.id}:" + "/".join(p.removeprefix("https://").strip("/") for p in [*parts, self.folder] if p)

    def environ(self, base: Mapping[str, str]) -> Dict[str, str]:
        """O ambiente com a conta do cadastro. O lugar cadastrado é sempre o da nuvem: ``LAKE_LOCAL_ROOT`` não vale para ele."""
        found = {k: v for k, v in base.items() if not (self.registered and k == "LAKE_LOCAL_ROOT")}
        for setting in self.cloud.settings:
            value = self.values.get(setting.key)
            if value and setting.variable:
                found[setting.variable] = f"https://{value}.blob.core.windows.net" if self.cloud.id == "azure" and "/" not in value else value
        return found

    def to_dict(self) -> Dict[str, Any]:
        return {"cloud": self.cloud.id, **self.values, "folder": self.folder, "every": self.every}


def _invalid(message: str, fix: str) -> DaedalusError:
    return DaedalusError(message, exit_code=2, code="SOURCE_INVALID", where=SOURCE_FILE, fix=fix, not_done="Nada foi lido nem gravado.")


def parse_folder(value: Any) -> str:
    folder = str(value or "").strip().strip("/")
    if folder and (not _FOLDER.fullmatch(folder) or ".." in folder):
        raise _invalid(f"pasta inválida: '{folder}'.", "use letras, números, '-', '_' e '/', como governanca/monitor")
    return folder


def parse_source(data: Any) -> Source:
    """O cadastro conferido campo a campo. Campo que a nuvem não tem é erro: pode ser um segredo no lugar errado."""
    names = ", ".join(BY_ID)
    if not isinstance(data, Mapping) or data.get("cloud") not in BY_ID:
        raise _invalid("escolha a nuvem do cadastro.", f'"cloud" é uma destas: {names}')
    cloud = BY_ID[data["cloud"]]
    known = [s.key for s in cloud.fields]
    extra = sorted(set(map(str, data)) - {*known, "cloud", "folder", "every"})
    if extra:
        raise _invalid(f"campo desconhecido para {cloud.label}: {', '.join(extra)}.", f"use {', '.join(known)}, folder e every; segredo não entra aqui")
    values = {}
    for setting in cloud.fields:
        value = data.get(setting.key)
        text = value.strip() if isinstance(value, str) else ""
        if not text:
            raise _invalid(f"falta o campo {setting.label} ({setting.key}).", f"por exemplo: {setting.example}")
        if not re.fullmatch(setting.pattern, text):
            raise _invalid(f"{setting.label} ({setting.key}) não tem o formato da {cloud.label}.", f"por exemplo: {setting.example}")
        values[setting.key] = text
    every = data.get("every", 0)
    if isinstance(every, bool) or every not in INTERVALS:
        raise _invalid(f"intervalo inválido: {every}.", f'"every" em minutos: {", ".join(map(str, INTERVALS))}')
    return Source(cloud, values, parse_folder(data.get("folder")), int(every), registered=True)


def load_source(root: Path) -> Optional[Source]:
    """O cadastro do projeto, ou ``None``. Arquivo quebrado é erro: o monitor não volta calado para os dados do computador."""
    path = Path(root) / SOURCE_FILE
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        raise _invalid(f"{SOURCE_FILE} não é um JSON válido.", "corrija o arquivo ou refaça o cadastro na página, em Fonte") from None
    return parse_source(data)


def save_source(root: Path, source: Source) -> Path:
    path = Path(root) / SOURCE_FILE
    write_atomic(path, (json.dumps(source.to_dict(), ensure_ascii=False, indent=2) + "\n").encode("utf-8"))
    return path


def catalog() -> Any:
    """As nuvens e os campos, para a tela do cadastro."""
    return [{"id": c.id, "label": c.label, "login": c.login, "read": c.read, "write": c.write,
             "fields": [{"key": s.key, "label": s.label, "example": s.example} for s in c.fields]} for c in CLOUDS]


__all__ = ["BY_ID", "CLOUDS", "SOURCE_FILE", "Cloud", "Setting", "Source", "catalog", "load_source", "parse_folder", "parse_source", "save_source"]
