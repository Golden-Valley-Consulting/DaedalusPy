"""
Políticas do glossário de negócio (GLO-01 a GLO-03). O glossário mora na entidade:
a docstring da classe é o conceito, e cada coluna traz ``term`` e ``definition``.

| Código | Regra | Severidade |
|---|---|---|
| GLO-01 | Entidade de ``clear``/``model`` sem docstring ou coluna sem termo | aviso |
| GLO-02 | O mesmo termo com definições diferentes | erro |
| GLO-03 | Termo sem definição, ou definição sem termo | erro |
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

from daedaluspy.governance.glossary import term_key, usages
from daedaluspy.governance.project import entities
from daedaluspy.policies.base import ERROR, WARN, Finding
from daedaluspy.policies.gov import CURATED, EntityPolicy

COLUMN_FIX = 'Column("nome", tipo, term="Termo de negócio", definition="O que o termo significa.")'


class TermLinked(EntityPolicy):
    code = "GLO-01"
    severity = WARN
    description = "Entidade de clear e model tem docstring (o conceito) e cada coluna tem termo."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            if info.instance.tier not in CURATED:
                continue
            if not (type(info.instance).__doc__ or "").strip():
                findings.append(self.at(manifest, info, "entidade sem docstring (o conceito de negócio)",
                                        fix='"""O que esta tabela representa para o negócio."""'))
            missing = [str(c) for c in info.instance.columns() if getattr(c, "term", None) is None]
            if missing:
                findings.append(self.at(manifest, info, f"{len(missing)} coluna(s) sem termo: {', '.join(missing)}",
                                        fix=COLUMN_FIX))
        return findings


class TermUnique(EntityPolicy):
    code = "GLO-02"
    severity = ERROR
    description = "O mesmo termo tem uma definição só em todas as entidades da lib."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        first: Dict[Tuple[str, str], Tuple[str, str]] = {}
        for lib, info, column, term, definition in usages(manifest):
            if term is None or definition is None:
                continue
            key = (lib, term_key(term))
            where = f"{info.class_name}.{column}"
            seen = first.setdefault(key, (where, definition))
            if term_key(seen[1]) != term_key(definition):
                findings.append(self.at(
                    manifest, info, f"termo '{term}' com definição diferente da de {seen[0]}", column=column,
                    fix=f"use a mesma definição de {seen[0]} ou outro termo",
                ))
        return findings


class TermDefined(EntityPolicy):
    code = "GLO-03"
    severity = ERROR
    description = "Termo e definição andam juntos na coluna."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for _lib, info, column, term, definition in usages(manifest):
            if term is None or definition is None:
                missing = "definition" if definition is None else "term"
                findings.append(self.at(manifest, info, f"coluna com {'term' if term else 'definition'} e sem {missing}",
                                        column=column, fix=COLUMN_FIX))
        return findings


POLICIES = (TermLinked, TermUnique, TermDefined)

__all__ = ["POLICIES"]
