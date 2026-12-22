"""
Papéis de um domínio (dono e steward) como o CLI lê e mostra: nome, contato e o *slug*
que o seletor ``owner:`` aceita (``Gerência de relacionamento`` vira
``gerencia-de-relacionamento``: sem acento, minúsculo, hífens). É o único lugar que lê o
``Role`` da lib ou o dicionário ``{"role", "contact"}`` do manifest.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Tuple

_NOT_SLUG = re.compile(r"[^a-z0-9]+")


def slug(text: Optional[str]) -> str:
    """``"Gerência de relacionamento"`` → ``"gerencia-de-relacionamento"``; ``"vendas_b2b"`` → ``"vendas-b2b"``."""
    plain = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode("ascii")
    return _NOT_SLUG.sub("-", plain.lower()).strip("-")


@dataclass(frozen=True)
class RoleRef:
    """Um papel (dono ou steward): nome e contato, lidos do ``Role`` da lib ou do manifest."""

    name: Optional[str]
    contact: Optional[str] = None

    @classmethod
    def of(cls, role: Any) -> Optional["RoleRef"]:
        """De um ``Role`` da lib, do dicionário do manifest ou ``None`` (sem papel)."""
        if role is None:
            return None
        if isinstance(role, Mapping):
            return cls(role.get("role") or role.get("name"), role.get("contact"))
        return cls(getattr(role, "name", None), getattr(role, "contact", None))

    @property
    def slug(self) -> str:
        return slug(self.name)

    def to_dict(self) -> Dict[str, Optional[str]]:
        """Formato do manifest: ``{"role": nome, "contact": contato}``."""
        return {"role": self.name, "contact": self.contact}


def role_dict(role: Any) -> Optional[Dict[str, Optional[str]]]:
    """O papel no formato do manifest, ou ``None``."""
    ref = RoleRef.of(role)
    return None if ref is None else ref.to_dict()


def role_pair(role: Any) -> Tuple[Optional[str], Optional[str]]:
    """``(nome, contato)`` do papel; ``(None, None)`` sem papel (colunas do ROPA e das tabelas gov_*)."""
    ref = RoleRef.of(role)
    return (None, None) if ref is None else (ref.name, ref.contact)


__all__ = ["RoleRef", "role_dict", "role_pair", "slug"]
