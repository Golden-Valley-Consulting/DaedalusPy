"""
Indicadores de governança do ``daedaluspy monitor``, agrupados pelas áreas de conhecimento do DAMA-DMBOK 2.

Cada indicador é uma razão que o projeto consegue provar: quantas entidades (ou pipelines) cumprem a regra, das que ela
alcança. O que ainda não foi medido fica fora da conta e aparece como "sem medição", nunca como bom. As áreas que o
projeto não tem como provar entram na lista com o motivo.

As metas são o ponto de partida do DaedalusPy: o DMBOK pede metas, mas não diz quais. Cada empresa troca as suas em
``monitor_targets.json``, na raiz do projeto: ``{"dono": [100, 90]}`` é a meta e a tolerância, em porcentagem.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from daedaluspy._validation import DaedalusError

TARGETS_FILE = "monitor_targets.json"
Item = Mapping[str, Any]

AREAS: Tuple[Tuple[str, str, Optional[str]], ...] = (  # (id, nome, por que não é medida)
    ("governanca", "Governança de dados", None),
    ("arquitetura", "Arquitetura de dados", None),
    ("modelagem", "Modelagem e desenho", None),
    ("operacoes", "Armazenamento e operações", None),
    ("seguranca", "Segurança de dados", None),
    ("integracao", "Integração e interoperabilidade", None),
    ("documentos", "Documentos e conteúdo", "o projeto só guarda dado estruturado"),
    ("referencia", "Dados mestres e de referência", "exige comparar os sistemas de origem entre si"),
    ("bi", "Data warehouse e BI", "o uso dos painéis não passa pelo projeto"),
    ("metadados", "Metadados", None),
    ("qualidade", "Qualidade de dados", None),
    ("privacidade", "Privacidade", None),  # no DMBOK, parte de segurança e ética; separada por causa da LGPD
)


@dataclass(frozen=True)
class Indicator:
    """Uma regra, quem ela alcança e a partir de que porcentagem ela está boa ou tolerável."""

    id: str
    area: str
    title: str
    how: str
    reaches: Callable[[Item], bool]
    passes: Callable[[Item], bool]
    target: float = 100
    tolerance: float = 90
    unit: str = "entity"


def _always(_: Item) -> bool:
    return True


def _personal(e: Item) -> bool:
    return bool(e["personal"])


def _fresh(e: Item) -> str:
    return str((e["freshness"] or {}).get("status") or "none")


def _tabular(e: Item) -> bool:
    """Arquivo sem coluna (JSON, XML, PDF, ZIP) não tem chave, regra nem coluna para descrever."""
    return bool(e.get("measurable", True))


def _measured(e: Item) -> bool:
    return bool(e["quality"]) and e["quality"]["score"] is not None


INDICATORS: Tuple[Indicator, ...] = (
    Indicator("dono", "governanca", "Dono definido", "entidades com um papel responsável", _always, lambda e: bool(e["owner"])),
    Indicator("steward", "governanca", "Steward definido", "entidades com quem cuida do dia a dia", _always, lambda e: bool(e["steward"]), 90, 70),
    Indicator("dominio", "arquitetura", "Domínio definido", "entidades ligadas a um domínio de negócio", _always, lambda e: bool(e["domain"])),
    Indicator("origem", "arquitetura", "Origem conhecida", "entidades tratadas e de modelo com o pipeline que as grava",
              lambda e: e["tier"] != "raw", lambda e: bool(e["produced_by"])),
    Indicator("chave", "modelagem", "Chave primária", "entidades de tabela com chave primária declarada", _tabular, lambda e: bool(e["primary_key"]), 95, 80),
    Indicator("regras", "modelagem", "Regra de contrato", "entidades de tabela com pelo menos uma regra em coluna", _tabular,
              lambda e: any(c["rules"] for c in e["columns"]), 90, 70),
    Indicator("carga", "operacoes", "Carga sem falha aberta", "pipelines que já rodaram e não têm data por refazer",
              lambda p: bool(p["runs"]) or bool(p["open_failures"]), lambda p: not p["open_failures"], 100, 95, "pipeline"),
    Indicator("prazo", "operacoes", "Dado no prazo", "entidades com prazo de atualização medidas dentro dele",
              lambda e: _fresh(e) != "none", lambda e: _fresh(e) == "ok", 95, 85),
    Indicator("classificacao", "seguranca", "Classificação definida", "entidades com o nível de sigilo declarado", _always,
              lambda e: bool(e["classification"])),
    Indicator("nuvem", "seguranca", "Nuvem conforme", "entidades auditadas em que a nuvem é igual ao código", lambda e: e["cloud"] is not None,
              lambda e: e["cloud"] == "conforme", 100, 95),
    Indicator("ligacoes", "integracao", "Entrada e saída declaradas", "pipelines com fontes e destino no código", lambda p: p["in_code"],
              lambda p: bool(p["sources"]) and bool(p["target"]), 100, 90, "pipeline"),
    Indicator("descricao", "metadados", "Entidade descrita", "entidades com descrição de negócio", _always, lambda e: bool(e["description"])),
    Indicator("colunas", "metadados", "Colunas descritas", "entidades de tabela com todas as colunas descritas", _tabular,
              lambda e: bool(e["columns"]) and all(c["description"] for c in e["columns"]), 90, 70),
    Indicator("termos", "metadados", "Ligada ao glossário", "entidades de tabela com alguma coluna ligada a um termo de negócio", _tabular,
              lambda e: any(c["term"] for c in e["columns"]), 80, 50),
    Indicator("medida", "qualidade", "Qualidade medida", "entidades de tabela com nota de qualidade", _tabular, _measured, 95, 80),
    Indicator("aprovada", "qualidade", "Aprovada no contrato", "entidades medidas sem regra obrigatória quebrada", _measured,
              lambda e: e["quality"]["status"] == "aprovada", 95, 85),
    Indicator("base_legal", "privacidade", "Base legal", "entidades com dado pessoal e base legal declarada", _personal,
              lambda e: bool((e["treatment"] or {}).get("bases"))),
    Indicator("finalidade", "privacidade", "Finalidade", "entidades com dado pessoal e finalidade declarada", _personal,
              lambda e: bool((e["treatment"] or {}).get("finalidades"))),
    Indicator("guarda", "privacidade", "Prazo de guarda", "entidades com dado pessoal e prazo de guarda", _personal, lambda e: bool(e["retention"])),
)
# A nota de cada dimensão de qualidade, de 0 a 100. Acima da meta, boa; abaixo da tolerância, ruim.
SCORE = Indicator("nota", "qualidade", "Nota de qualidade", "nota média das regras, por dimensão", _always, _always, 95, 85)


def load_targets(root: Path) -> Dict[str, Tuple[float, float]]:
    """``(meta, tolerância)`` de cada indicador, com as trocas de ``monitor_targets.json``."""
    found: Dict[str, Tuple[float, float]] = {i.id: (i.target, i.tolerance) for i in (*INDICATORS, SCORE)}
    path = Path(root) / TARGETS_FILE
    if not path.is_file():
        return found
    fix = f'em {TARGETS_FILE}, use {{"dono": [100, 90]}}: a meta e a tolerância, de 0 a 100, com a tolerância até a meta'
    try:
        given = json.loads(path.read_text(encoding="utf-8"))
        pairs = {str(name): (float(pair[0]), float(pair[1])) for name, pair in given.items() if len(pair) == 2}
        valid = len(pairs) == len(given) and all(0 <= tolerance <= target <= 100 for target, tolerance in pairs.values())
    except (ValueError, TypeError, AttributeError, KeyError, IndexError):
        valid = False
    if not valid:
        raise DaedalusError(f"{TARGETS_FILE} inválido.", exit_code=2, code="TARGETS_INVALID", where=TARGETS_FILE, fix=fix)
    unknown = sorted(set(pairs) - set(found))
    if unknown:
        raise DaedalusError(f"{TARGETS_FILE}: indicador desconhecido: {', '.join(unknown)}.", exit_code=2, code="TARGETS_INVALID",
                            where=TARGETS_FILE, fix=f"use um destes: {', '.join(sorted(found))}")
    return {**found, **pairs}


def level(value: Optional[float], target: float, tolerance: float) -> str:
    """``good`` na meta, ``warn`` na tolerância, ``bad`` abaixo dela e ``none`` sem medição."""
    return "none" if value is None else "good" if value >= target else "warn" if value >= tolerance else "bad"


def build_indicators(entities: List[Dict[str, Any]], pipelines: List[Dict[str, Any]],
                     targets: Mapping[str, Tuple[float, float]]) -> Dict[str, Any]:
    """As áreas e os indicadores, com quem passou e quem não passou: a página recalcula por domínio e por nuvem."""
    items = []
    for one in INDICATORS:
        reached = [x for x in (pipelines if one.unit == "pipeline" else entities) if one.reaches(x)]
        ok = [x["id"] for x in reached if one.passes(x)]
        value = round(100 * len(ok) / len(reached), 1) if reached else None
        target, tolerance = targets[one.id]
        items.append({"id": one.id, "area": one.area, "title": one.title, "how": one.how, "unit": one.unit, "target": target,
                      "tolerance": tolerance, "ok": ok, "bad": [x["id"] for x in reached if x["id"] not in set(ok)], "value": value,
                      "level": level(value, target, tolerance)})
    return {"areas": [{"id": key, "name": name, "why": why} for key, name, why in AREAS], "items": items, "score": list(targets[SCORE.id])}


__all__ = ["AREAS", "INDICATORS", "SCORE", "TARGETS_FILE", "Indicator", "build_indicators", "level", "load_targets"]
