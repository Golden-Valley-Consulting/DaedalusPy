"""
O contrato de cada entidade no padrão aberto ODCS (Open Data Contract Standard, da Bitol), versão 3.1.0.

O código continua sendo a fonte: o YAML é gerado dele, sem data nem commit, e por isso só muda quando o contrato muda.
Regra que o padrão conhece vira ``library``; a que não conhece (CPF, ``@check``) vira ``custom`` com o nome dela.
https://bitol-io.github.io/open-data-contract-standard/
"""
from __future__ import annotations

import json
import re
from pathlib import PurePosixPath
from typing import Any, Dict, List, Optional, Sequence

from daedaluspy.generators.entity import PROVIDERS
from daedaluspy.governance.artifacts import safe_text
from daedaluspy.governance.project import entity_laws
from daedaluspy.governance.quality import COMPLETENESS, CONSISTENCY, TIMELINESS, UNIQUENESS, VALIDITY, dimension_of
from daedaluspy.governance.roles import role_pair

API_VERSION = "v3.1.0"
_TYPES = {"str": "string", "int": "integer", "float": "number", "bool": "boolean", "date": "date", "datetime": "timestamp"}
_DIMENSIONS = {COMPLETENESS: "completeness", UNIQUENESS: "uniqueness", VALIDITY: "conformity", CONSISTENCY: "consistency",
               TIMELINESS: "timeliness"}
_CLOUDS = {name: cloud for cloud, name in PROVIDERS.items()}
_CHECK = "__daedalus_check__"


def _clean(value: Any) -> Any:
    """Sem chave vazia: o contrato só diz o que o código declara."""
    if isinstance(value, dict):
        cleaned = {k: _clean(v) for k, v in value.items()}
        return {k: v for k, v in cleaned.items() if v is not None and v != [] and v != {}}
    return [_clean(v) for v in value] if isinstance(value, list) else value


def _custom(**values: Any) -> List[Dict[str, Any]]:
    return [{"property": name, "value": value} for name, value in values.items() if value not in (None, [], "")]


def _doc(entity: Any) -> Optional[str]:
    lines = [line.strip() for line in (type(entity).__doc__ or "").strip().splitlines() if line.strip()]
    return safe_text(lines[0]) if lines else None


def contract_path(info: Any) -> str:
    """``<lib>/<camada>/<arquivo da entidade>.odcs.yaml``."""
    return f"{info.lib}/{info.instance.tier}/{info.module.rpartition('.')[2]}.odcs.yaml"


def _logical(dtype: Optional[str]) -> Optional[str]:
    if dtype is None:
        return None
    return "number" if dtype.lower().startswith("decimal") else _TYPES.get(dtype)


def _quality(rule: Any) -> Dict[str, Any]:
    base = {"name": rule.name, "dimension": _DIMENSIONS[dimension_of(rule.name)],
            "severity": "warning" if rule.severity == "warn" else "error"}
    kind, params = getattr(rule, "kind", None), tuple(getattr(rule, "params", ()) or ())
    library: Dict[str, Dict[str, Any]] = {
        "not_null": {"metric": "nullValues"}, "unique": {"metric": "duplicateValues"},
        "accepted": {"metric": "invalidValues", "arguments": {"validValues": [_plain(p) for p in params]}},
        "regex": {"metric": "invalidValues", "arguments": {"pattern": str(params[0]) if params else ""}},
    }
    if kind in library and (params or kind in ("not_null", "unique")):
        return {**base, "type": "library", **library[kind], "mustBe": 0}
    return {**base, "type": "custom", "engine": "daedaluspy", "implementation": rule.name}


def _plain(value: Any) -> Any:
    return value if isinstance(value, (str, int, float, bool)) or value is None else str(value)


def _reference(manifest: Any, info: Any, column: Any) -> Optional[Dict[str, Any]]:
    """O ``references`` da coluna, como referência ao contrato da outra entidade."""
    if column.references is None:
        return None
    owner = getattr(column.references, "owner", None)
    target = next((e for e in manifest.entities if e.cls is not None and getattr(e.cls, "Columns", None) is owner), None)
    if target is None or target.instance is None:
        return None
    up = "../" * (len(PurePosixPath(contract_path(info)).parts) - 1)
    return {"type": "foreignKey",
            "to": f"{up}{contract_path(target)}#schema/{target.class_name}/properties/{column.references}"}


def _property(manifest: Any, info: Any, column: Any, keys: Sequence[str]) -> Dict[str, Any]:
    described = column.describe()
    personal = getattr(column, "personal", None)
    name = str(column)
    reference = _reference(manifest, info, column)
    return {
        "id": name, "name": name, "businessName": described.get("term"), "logicalType": _logical(described.get("dtype")),
        "physicalType": described.get("dtype"),
        "description": safe_text(described.get("description") or described.get("definition")),
        "primaryKey": True if name in keys else None, "primaryKeyPosition": keys.index(name) + 1 if name in keys else None,
        "required": not column.nullable or name in keys, "unique": True if keys == [name] else None,
        "classification": "personal" if personal is not None else None,
        "relationships": [reference] if reference else None,
        "quality": [_quality(rule) for rule in column.rules],
        "customProperties": [] if personal is None else _custom(
            personalCategory=personal.category.value, sensitive=bool(personal.is_sensitive), mask=personal.effective_mask.value,
            purposes=sorted(p.label for p in personal.purposes), legalBases=sorted({b.label for b in personal.legal_bases})),
    }


def _entity_quality(entity: Any, keys: Sequence[str]) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []
    if keys:
        found.append({"name": "primary_key unique", "dimension": "uniqueness", "severity": "error", "type": "library",
                      "metric": "duplicateValues", "arguments": {"properties": list(keys)}, "mustBe": 0})
    if getattr(entity, "min_rows", None):
        found.append({"name": "min_rows", "dimension": "completeness", "severity": "error", "type": "library",
                      "metric": "rowCount", "mustBeGreaterOrEqualTo": int(entity.min_rows)})
    for name in sorted(dir(type(entity))):
        options = getattr(getattr(type(entity), name, None), _CHECK, None)
        if options is not None:
            doc = (getattr(type(entity), name).__doc__ or "").strip().splitlines()
            found.append({"name": name, "description": safe_text(doc[0]) if doc else None, "dimension": "consistency",
                          "severity": "warning" if options.severity == "warn" else "error", "type": "custom",
                          "engine": "daedaluspy", "implementation": name})
    return found


def _server(entity: Any) -> Dict[str, Any]:
    """Onde o dado fica. Conta e host não estão no código: só entram os tipos que não os exigem."""
    provider = entity.storage_provider
    cloud = _CLOUDS.get(type(provider).__name__, "custom")
    container, prefix = str(getattr(provider, "container", "") or ""), entity.partition_prefix()
    schema = getattr(provider, "schema", None)
    extension = entity.file_handler.extension
    base: Dict[str, Any] = {"server": cloud, "environment": "prod"}
    if cloud == "azure":
        return {**base, "type": "azure", "location": f"{container}/{prefix}", "format": extension}
    if cloud == "aws":
        return {**base, "type": "s3", "location": f"s3://{container}/{prefix}", "format": extension}
    if cloud == "unity" and schema:
        return {**base, "type": "databricks", "catalog": container, "schema": schema}
    if cloud == "bigquery" and schema:
        return {**base, "type": "bigquery", "project": container, "dataset": schema}
    if cloud == "redshift" and schema:
        return {**base, "type": "redshift", "database": container, "schema": schema}
    if schema:
        return {**base, "type": "custom", "database": container, "schema": schema}
    return {**base, "type": "custom", "location": f"{container}/{prefix}", "format": extension}


def _sla(entity: Any) -> List[Dict[str, Any]]:
    found = []
    if entity.freshness is not None:
        hours = entity.freshness.error_after_hours or entity.freshness.warn_after_hours
        found.append({"property": "latency", "value": hours, "unit": "h", "driver": "operational"})
    if entity.retention is not None:
        years, days = getattr(entity.retention, "years", 0), getattr(entity.retention, "days", 0)
        value, unit = (years, "y") if years and not days else (years * 365 + days, "d")
        found.append({"property": "retention", "value": value, "unit": unit, "driver": "regulatory",
                      "description": safe_text(entity.retention.describe())})
    return found


def build_contract(manifest: Any, info: Any) -> Dict[str, Any]:
    """O contrato ODCS de uma entidade, na ordem do padrão."""
    entity = info.instance
    domain = entity.domain
    keys = [str(k) for k in entity.primary_key or ()]
    members = []
    for role in ("owner", "steward"):
        name, contact = role_pair(getattr(domain, role, None))
        if name:
            members.append({"username": contact or name, "name": name, "role": role})
    certified, _ = role_pair(getattr(entity, "certified_by", None))
    contact = members[0]["username"] if members and "@" in members[0]["username"] else None
    personal = any(getattr(c, "personal", None) is not None for c in entity.columns())
    contract = {
        "apiVersion": API_VERSION, "kind": "DataContract", "id": f"{info.lib}.{entity.tier}.{info.class_name}",
        "name": info.class_name, "version": f"{int(getattr(entity, 'version', 1) or 1)}.0.0", "status": "active",
        "domain": getattr(domain, "name", None), "tags": [entity.tier],
        "description": {"purpose": _doc(entity),
                        "limitations": "Dado pessoal sai mascarado na leitura pela lib." if personal else None},
        "servers": [_server(entity)],
        "schema": [{
            "id": info.class_name, "name": info.class_name, "physicalName": entity.partition_prefix(), "logicalType": "object",
            "physicalType": "table" if getattr(entity, "is_table", False) else "file", "description": _doc(entity),
            "properties": [_property(manifest, info, column, keys) for column in entity.columns()],
            "quality": _entity_quality(entity, keys),
        }],
        "team": {"name": getattr(domain, "name", None), "members": members} if members else None,
        "support": [{"channel": contact, "url": f"mailto:{contact}", "tool": "email"}] if contact else None,
        "slaProperties": _sla(entity),
        "customProperties": _custom(
            classification=entity.classification.value, certifiedBy=certified,
            privacyLaws=[law.code() for law in entity_laws(manifest, info)] if personal else None),
    }
    return dict(_clean(contract))


# ---------------------------------------------------------------------------
# YAML: só o que o contrato usa, sem dependência nova
# ---------------------------------------------------------------------------
_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _scalar(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)  # texto sempre entre aspas: "no" e 1.10 não mudam de tipo


def to_yaml(value: Any, indent: int = 0) -> str:
    """YAML em bloco de dicionário, lista e valor simples."""
    pad = "  " * indent
    lines: List[str] = []
    if isinstance(value, dict):
        for key, item in value.items():
            name = key if _KEY.match(key) else _scalar(key)
            if isinstance(item, (dict, list)) and item:
                lines.append(f"{pad}{name}:\n{to_yaml(item, indent + 1)}")
            else:
                lines.append(f"{pad}{name}: {_scalar(item)}\n")
    else:
        for item in value:
            if isinstance(item, (dict, list)) and item:
                lines.append(f"{pad}- {to_yaml(item, indent + 1).lstrip(' ')}")
            else:
                lines.append(f"{pad}- {_scalar(item)}\n")
    return "".join(lines)


def render_contract(manifest: Any, info: Any) -> str:
    head = "# Gerado por 'daedaluspy governance contract' a partir do código. Não edite: mude a entidade e gere de novo.\n"
    return head + to_yaml(build_contract(manifest, info))


__all__ = ["API_VERSION", "build_contract", "contract_path", "render_contract", "to_yaml"]
