"""
Políticas nativas de governança (GOV-01 a GOV-06), rodadas pelo ``daedaluspy check``.

| Código | Regra | Severidade |
|---|---|---|
| GOV-01 | Toda entidade aponta um domínio do registro, com dono e steward | aviso no check; build e run saem com 3 |
| GOV-02 | Entidade ``model`` sem ``certified_by`` (o papel que certificou) | aviso no check; build e run saem com 3 |
| GOV-03 | Pipeline que não é ``clear`` lendo ``raw`` | erro |
| GOV-04 | Coluna sem ``description`` em ``clear`` ou ``model`` | aviso |
| GOV-05 | Entidade ``clear`` ou ``model`` sem ``freshness`` | aviso |
| GOV-06 | Entidade com nome ou colunas muito parecidas com outra | aviso |

GOV-01 e GOV-02 (entidade sem dono) são aviso no ``check`` em qualquer ambiente, para o
primeiro check de um pipeline novo sair verde (CRT-05). Quem grava cobra: o ``build``, o
``run`` e o ``backfill`` do CLI saem com 3 antes de executar, e o ``FlowBuilder.run`` da lib
gerada também, sobre as mesmas entidades (``owner_scope``: o alvo e as fontes de entidade) e
com a mesma regra (``ownership_gaps``), as duas da base: o mesmo código aqui e na lib. As
regras de privacidade (PRIV) continuam valendo à parte: dado pessoal sem categoria, finalidade ou guarda é erro.
"""
from __future__ import annotations

import difflib
from itertools import combinations
from typing import Any, List, Optional

from daedaluspy.governance.project import column_attr, entities, entity_location, relative
from daedaluspy.lib_template.governance.types import owner_scope, ownership_gaps
from daedaluspy.policies.base import ERROR, WARN, Finding, Policy

CURATED = ("clear", "model")
NAME_SIMILARITY = 0.88
COLUMN_SIMILARITY = 0.8
MIN_COLUMNS_TO_COMPARE = 4


class EntityPolicy(Policy):
    """Base das políticas por entidade: preenche lib, entidade, coluna, arquivo e linha do achado."""

    def at(self, manifest: Any, info: Any, message: str, column: Optional[str] = None, attr: Optional[str] = None,
           fix: Optional[str] = None, severity: Optional[str] = None) -> Finding:
        where = attr if attr is not None else (column_attr(info, column) if column else None)
        file, line = entity_location(manifest, info, where)
        return Finding(
            code=self.code, severity=severity or self.severity, message=message, lib=info.lib,
            entity=info.class_name, column=column, fix=fix, file=file, line=line,
        )


OWNERSHIP_NOTE = "build e run saem com 3 até declarar o dono"


class _Ownership(EntityPolicy):
    """GOV-01 e GOV-02: as faltas de dono de ``ownership_gaps`` (a mesma regra que o build, o run e a lib cobram)."""

    severity = WARN

    def run(self, manifest: Any) -> List[Finding]:
        return [finding for info in entities(manifest) for finding in self.for_entity(manifest, info)]

    def for_entity(self, manifest: Any, info: Any) -> List[Finding]:
        """Os achados deste código para uma entidade do manifest (``EntityInfo`` com instância)."""
        return [
            self.at(manifest, info, f"{gap.message}; {OWNERSHIP_NOTE}", attr=gap.attr, fix=gap.fix)
            for gap in ownership_gaps(info.instance)
            if gap.code == self.code
        ]


class DomainOwned(_Ownership):
    """GOV-01: aviso no check em qualquer ambiente; o build e o run cobram (saída 3)."""

    code = "GOV-01"
    description = "Toda entidade aponta um domínio do registro (governance/domains.py) com dono e steward."


class ModelCertified(_Ownership):
    """GOV-02: aviso no check em qualquer ambiente; o build e o run cobram (saída 3)."""

    code = "GOV-02"
    description = "Entidade model declara certified_by (o papel do steward que certificou)."


OWNERSHIP_CODES = (DomainOwned.code, ModelCertified.code)


def pipeline_owner_findings(manifest: Any, config: Any) -> List[Finding]:
    """
    GOV-01 e GOV-02 das entidades que o pipeline cobra (``owner_scope`` da lib: o alvo e as fontes
    de entidade; fonte de serviço não tem dono a cobrar), com arquivo e linha quando a entidade é
    do projeto. É a mesma lista e a mesma regra do ``FlowBuilder.run`` da lib gerada.
    """
    policies = (DomainOwned(), ModelCertified())
    findings: List[Finding] = []
    for _role, entity_cls in owner_scope(config):
        info = _entity_info(manifest, entity_cls)
        if info is not None:
            if info.instance is not None:  # a que não instancia já é erro do check (DPY002)
                findings.extend(f for policy in policies for f in policy.for_entity(manifest, info))
            continue
        lib = str(entity_cls.__module__).split(".")[0]  # entidade de outra lib, fora do projeto
        findings.extend(
            Finding(code=gap.code, severity=WARN, message=f"{gap.message}; {OWNERSHIP_NOTE}", lib=lib,
                    entity=entity_cls.__name__, fix=gap.fix)
            for gap in ownership_gaps(entity_cls.sample())
        )
    return findings


def _entity_info(manifest: Any, entity_cls: Any) -> Optional[Any]:
    """A ``EntityInfo`` da classe (a mesma, ou mesmo nome e módulo), ou None se não é do projeto."""
    for info in manifest.entities:
        if info.cls is entity_cls or (info.class_name == entity_cls.__name__ and info.module == entity_cls.__module__):
            return info
    return None


class CuratedReadsRaw(Policy):
    code = "GOV-03"
    severity = ERROR
    description = "Só pipeline clear lê raw: model e raw não leem raw."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for pipeline in manifest.pipelines:
            config = pipeline.config
            if config is None:
                continue
            target_tier = config.target.entity.sample().tier
            if target_tier == "clear":
                continue
            for name, source in sorted(config.sources.items()):
                entity = getattr(source, "entity", None)
                if entity is None:
                    continue
                if entity.sample().tier == "raw":
                    findings.append(self.finding(
                        f"pipeline {target_tier} lê a fonte '{name}' ({entity.__name__}) da camada raw",
                        pipeline=pipeline.name, file=relative(manifest, pipeline.path / "config.py"),
                        fix="leia a entidade clear correspondente; só pipeline clear lê raw",
                    ))
        return findings


class ColumnDescribed(EntityPolicy):
    code = "GOV-04"
    severity = WARN
    description = "Toda coluna de clear e model tem description."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            if info.instance.tier not in CURATED:
                continue
            missing = [str(c) for c in info.instance.columns() if not getattr(c, "description", None)]
            if missing:
                findings.append(self.at(
                    manifest, info, f"{len(missing)} coluna(s) sem description: {', '.join(missing)}",
                    fix='Column("nome", tipo, description="o que a coluna significa para o negócio")',
                ))
        return findings


class CuratedFreshness(EntityPolicy):
    code = "GOV-05"
    severity = WARN
    description = "Entidade clear e model declara freshness."

    def run(self, manifest: Any) -> List[Finding]:
        return [
            self.at(manifest, info, f"entidade {info.instance.tier} sem freshness", attr="freshness",
                    fix="self.freshness = Freshness(warn_after_hours=26, error_after_hours=48)")
            for info in entities(manifest)
            if info.instance.tier in CURATED and info.instance.freshness is None
        ]


class SimilarEntities(EntityPolicy):
    code = "GOV-06"
    severity = WARN
    description = "Entidades com nome ou colunas muito parecidas (possível duplicata)."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        items = sorted(entities(manifest), key=lambda i: (i.lib, i.class_name))
        names = {id(i): frozenset(i.instance.column_names()) for i in items}
        reported = set()  # um achado por entidade: a primeira parecida basta
        for left, right in combinations(items, 2):
            if id(right) in reported or left.class_name == right.class_name:  # a mesma entidade em outra camada
                continue
            matcher = difflib.SequenceMatcher(None, left.class_name.lower(), right.class_name.lower())
            quick = matcher.real_quick_ratio() >= NAME_SIMILARITY and matcher.quick_ratio() >= NAME_SIMILARITY
            name_ratio = matcher.ratio() if quick else 0.0
            a, b = names[id(left)], names[id(right)]
            column_ratio = len(a & b) / len(a | b) if len(a | b) >= MIN_COLUMNS_TO_COMPARE else 0.0
            reasons = []
            if name_ratio >= NAME_SIMILARITY:
                reasons.append(f"nome {name_ratio:.0%} parecido")
            if column_ratio >= COLUMN_SIMILARITY and left.instance.tier == right.instance.tier:
                reasons.append(f"{column_ratio:.0%} das colunas em comum")
            if reasons:
                reported.add(id(right))
                findings.append(self.at(
                    manifest, right, f"parecida com {left.class_name} ({'; '.join(reasons)})",
                    fix=f"reaproveite {left.class_name} ou deixe clara a diferença na docstring e no glossário",
                ))
        return findings


POLICIES = (DomainOwned, ModelCertified, CuratedReadsRaw, ColumnDescribed, CuratedFreshness, SimilarEntities)

__all__ = ["CURATED", "OWNERSHIP_CODES", "POLICIES", "EntityPolicy"]
