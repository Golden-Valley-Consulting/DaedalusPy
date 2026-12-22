"""
Glossário de negócio do projeto, lido das entidades: ``Column(..., term=..., definition=...)``.

Não há registro separado: o termo e a definição moram na coluna, no arquivo da
entidade. O dono do termo é o domínio da entidade. ``build_glossary(manifest)`` é a
função que o ``docs generate`` e o ``governance export`` (tabela ``gov_glossary``) usam.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from daedaluspy.governance.project import entities


def term_key(text: str) -> str:
    """Termo normalizado: sem diferença de maiúsculas nem espaços repetidos."""
    return " ".join(str(text).casefold().split())


def term_code(text: str) -> str:
    """Código estável do termo: minúsculo, sem acento, palavras unidas por ``_`` ("Chave da NF-e" → chave_da_nf_e)."""
    plain = unicodedata.normalize("NFKD", term_key(text)).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9]+", "_", plain).strip("_")


@dataclass
class GlossaryEntry:
    """Um termo, a definição e onde é usado (entidade e coluna)."""

    lib: str
    code: str
    name: str
    definition: str
    owner_role: Optional[str]
    owner_contact: Optional[str]
    usages: List[Tuple[str, Optional[str]]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "lib": self.lib, "code": self.code, "name": self.name, "definition": self.definition,
            "owner_role": self.owner_role, "owner_contact": self.owner_contact,
            "usages": [{"entity": entity, "column": column} for entity, column in self.usages],
        }


def usages(manifest: Any) -> List[Tuple[str, Any, str, Optional[str], Optional[str]]]:
    """``(lib, info da entidade, coluna, termo, definição)`` de toda coluna que declara termo ou definição."""
    found = []
    for info in entities(manifest):
        for column in info.instance.columns():
            term, definition = getattr(column, "term", None), getattr(column, "definition", None)
            if term is not None or definition is not None:
                found.append((info.lib, info, str(column), term, definition))
    return found


def build_glossary(manifest: Any) -> List[GlossaryEntry]:
    """Um registro por termo e lib, com a primeira definição achada e todos os usos. Ordem estável."""
    entries: Dict[Tuple[str, str], GlossaryEntry] = {}
    for lib, info, column, term, definition in usages(manifest):
        if term is None:
            continue
        key = (lib, term_key(term))
        entry = entries.get(key)
        if entry is None:
            owner = getattr(getattr(info.instance, "domain", None), "owner", None)
            entry = entries[key] = GlossaryEntry(
                lib=lib, code=term_code(term), name=term, definition=definition or "",
                owner_role=getattr(owner, "name", None), owner_contact=getattr(owner, "contact", None),
            )
        entry.usages.append((info.class_name, column))
    result = sorted(entries.values(), key=lambda e: (e.lib, e.code))
    for entry in result:
        entry.usages.sort(key=lambda u: (u[0], u[1] or ""))
    return result


def glossary_records(manifest: Any) -> List[Dict[str, Any]]:
    """O glossário em dicionários (JSON, site de docs)."""
    return [entry.to_dict() for entry in build_glossary(manifest)]


__all__ = ["GlossaryEntry", "build_glossary", "glossary_records", "term_code", "term_key", "usages"]
