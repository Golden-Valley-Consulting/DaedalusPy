"""
Seletor de nós, o mesmo em todos os comandos (``ls``, ``run``, ``build``, ``lineage``,
``freshness``, ``show``, ``backfill``, ``check``, ``docs``).

Gramática (a do dbt):

    VendaCliente                  a entidade (PascalCase)
    vendas_venda_cliente_clear    o pipeline (snake_case)
    MeuerpService.listar_regioes  o serviço
    tier:clear  tag:diario  owner:vendas  domain:vendas  type:pipeline  lib:corp_data
    layout:SaveByFile  pii:true
    +X  X+  +X+                   X e todas as origens / consumidores / ambos
    2+X  X+1                      até n arestas
    a b                           união (espaço)
    a,b                           interseção (vírgula)
    --exclude ...                 remove do conjunto

Nome errado gera sugestão ("Você quis dizer ...?"), método desconhecido lista os
válidos e seletor que não encontra nada é erro de uso (exit 2): um erro de
digitação num job agendado não pode passar como sucesso.
"""
import re
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Set

from daedaluspy._validation import DaedalusError, did_you_mean
from daedaluspy.governance.roles import slug
from daedaluspy.project.graph import NODE_TYPES, Node, ProjectGraph

EXIT_USAGE = 2
_ATOM = re.compile(r"^(?:(?P<up_n>\d+)?(?P<up>\+))?(?P<body>[^+]+?)(?:(?P<down>\+)(?P<down_n>\d+)?)?$")
_TRUE = {"true", "sim", "yes", "1"}
_FALSE = {"false", "nao", "não", "no", "0"}


def _bool(value: str) -> bool:
    lowered = value.lower()
    if lowered in _TRUE:
        return True
    if lowered in _FALSE:
        return False
    raise DaedalusError(f"pii:{value} inválido; use pii:true ou pii:false.", exit_code=EXIT_USAGE, code="SELECTOR_VALUE",
                        where="--select", fix="--select pii:true")


# método → (descrição, predicado sobre o nó)
METHODS: Dict[str, Callable[[Node, str], bool]] = {
    "tier": lambda node, value: (node.tier or "").lower() == value.lower(),
    "tag": lambda node, value: value.lower() in {t.lower() for t in node.tags},
    "owner": lambda node, value: slug(value) in node.owners,  # nome, com ou sem acento, ou o slug
    "domain": lambda node, value: (node.domain or "").lower() == value.lower(),
    "type": lambda node, value: node.type == value.lower(),
    "lib": lambda node, value: (node.lib or "") == value,
    "layout": lambda node, value: (node.layout or "").lower() in (value.lower(), f"saveby{value.lower()}"),
    "pii": lambda node, value: node.pii is _bool(value),
}
_VALUES: Dict[str, Callable[[Node], Iterable[str]]] = {
    "tier": lambda node: [node.tier] if node.tier else [],
    "tag": lambda node: node.tags,
    "owner": lambda node: sorted(node.owners),
    "domain": lambda node: [node.domain] if node.domain else [],
    "type": lambda node: [node.type],
    "lib": lambda node: [node.lib] if node.lib else [],
    "layout": lambda node: [node.layout] if node.layout else [],
    "pii": lambda node: ["true" if node.pii else "false"],
}
_LS_FIX = "daedaluspy ls (lista entidades e pipelines com tier, tags e dono)"
_LABELS = {"tier": "Camadas", "tag": "Tags", "owner": "Donos", "domain": "Domínios", "type": "Tipos",
           "lib": "Libs", "layout": "Layouts", "pii": "Valores"}


@dataclass(frozen=True)
class Selection:
    """Resultado de uma seleção: os ids em ordem estável e a expressão usada."""

    nodes: List[str]
    select: str
    exclude: str


class Selector:
    """Aplica expressões de seleção sobre um ``ProjectGraph``."""

    def __init__(self, graph: ProjectGraph):
        self.graph = graph

    # --- API ---------------------------------------------------------------------
    def select(
        self,
        select: Optional[Sequence[str]] = None,
        exclude: Optional[Sequence[str]] = None,
        default_all: bool = True,
        types: Optional[Iterable[str]] = None,
        empty_ok: bool = False,
    ) -> Selection:
        """
        Nós escolhidos. Sem ``select``: todos (``default_all``). Seleção vazia é erro de uso; com
        ``empty_ok``, sem ``select`` nem ``exclude``, projeto sem nó devolve a seleção vazia (o ``ls``
        de um projeto recém-criado sai com 0). Seleção explícita vazia continua erro de uso.
        """
        select_expr = _join(select)
        exclude_expr = _join(exclude)
        if select_expr:
            chosen = self.evaluate(select_expr)
        elif default_all:
            chosen = set(self.graph.nodes)
        else:
            chosen = set()
        if exclude_expr:
            chosen -= self.evaluate(exclude_expr)
        if types is not None:
            allowed = set(types)
            chosen = {n for n in chosen if self.graph.nodes[n].type in allowed}
        if not chosen and empty_ok and not select_expr and not exclude_expr:
            return Selection(nodes=[], select=select_expr, exclude=exclude_expr)
        if not chosen:
            shown = select_expr or "(todos)"
            raise DaedalusError(
                f"nenhum nó corresponde a '{shown}'{' menos ' + repr(exclude_expr) if exclude_expr else ''}.",
                exit_code=EXIT_USAGE, code="SELECTOR_EMPTY", where="--select", fix=_LS_FIX,
            )
        return Selection(nodes=sorted(chosen), select=select_expr, exclude=exclude_expr)

    def evaluate(self, expression: str) -> Set[str]:
        """União (espaço) de interseções (vírgula) de átomos."""
        result: Set[str] = set()
        for term in expression.split():
            atoms = [a for a in term.split(",") if a]
            if not atoms:
                continue
            current = self._atom(atoms[0])
            for atom in atoms[1:]:
                current &= self._atom(atom)
            result |= current
        return result

    # --- átomos ------------------------------------------------------------------
    def _atom(self, atom: str) -> Set[str]:
        match = _ATOM.match(atom)
        if not match:
            raise DaedalusError(f"seletor inválido: '{atom}'.", exit_code=EXIT_USAGE, code="SELECTOR_SYNTAX",
                                fix="use nome, método:valor e os operadores +X, X+, n+X, X+n")
        base = self._base(match["body"])
        result = set(base)
        if match["up"]:
            depth = int(match["up_n"]) if match["up_n"] else None
            result |= self.graph.ancestors(base, depth)
        if match["down"]:
            depth = int(match["down_n"]) if match["down_n"] else None
            result |= self.graph.descendants(base, depth)
        return result

    def _base(self, body: str) -> Set[str]:
        if ":" in body and not body.startswith(":"):
            method, _, value = body.partition(":")
            return self._by_method(method, value)
        return self._by_name(body)

    def _by_method(self, method: str, value: str) -> Set[str]:
        if method not in METHODS:
            raise DaedalusError(
                f"método de seleção '{method}' não existe.{did_you_mean(method, METHODS, 'Métodos')}",
                exit_code=EXIT_USAGE, code="SELECTOR_METHOD", where="--select", fix=_LS_FIX,
            )
        if method == "type" and value.lower() not in NODE_TYPES:
            raise DaedalusError(f"type:{value} inválido.{did_you_mean(value, NODE_TYPES, 'Tipos')}",
                                exit_code=EXIT_USAGE, code="SELECTOR_VALUE", where="--select", fix="--select type:entity")
        predicate = METHODS[method]
        found = {node.id for node in self.graph.nodes.values() if predicate(node, value)}
        if not found:
            known = {v for node in self.graph.nodes.values() for v in _VALUES[method](node)}
            raise DaedalusError(
                f"nenhum nó corresponde a '{method}:{value}'.{did_you_mean(value, known, _LABELS[method])}",
                exit_code=EXIT_USAGE, code="SELECTOR_EMPTY", where="--select", fix=_LS_FIX,
            )
        return found

    def _by_name(self, name: str) -> Set[str]:
        nodes = self.graph.nodes
        if name in nodes:
            return {name}
        lib, _, short = name.rpartition(".")
        if lib:
            qualified = {n.id for n in nodes.values() if n.id.rpartition(".")[2] == short and n.lib == lib}
            if qualified:
                return qualified
        raise DaedalusError(
            f"'{name}' não é entidade, pipeline nem serviço do projeto.{did_you_mean(name, nodes, 'Nós')}",
            exit_code=EXIT_USAGE, code="NODE_UNKNOWN", where="--select", fix=_LS_FIX,
        )


def _join(parts: Optional[Sequence[str]]) -> str:
    if not parts:
        return ""
    if isinstance(parts, str):
        return parts.strip()
    return " ".join(p.strip() for p in parts if p and p.strip())


__all__ = ["METHODS", "Selection", "Selector"]
