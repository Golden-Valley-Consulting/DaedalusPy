"""Comando lineage: origens e consumidores de um nó, em árvore, JSON ou Mermaid. Lê só o código."""
import argparse
from typing import Any, Dict, List, Optional, Set

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_USAGE, Command, CommandResult, arg, output_format
from daedaluspy.commands.common import add_project_argument, add_select_arguments, load_project, selection_args
from daedaluspy.project.graph import ENTITY, PIPELINE, SERVICE, Edge, Node, ProjectGraph
from daedaluspy.project.project import Project


def mermaid(nodes: List[Node], edges: List[Edge], highlight: Optional[Set[str]] = None) -> str:
    """``graph LR`` com entidade em retângulo, pipeline em pílula e serviço em cilindro."""
    ids = {node.id: f"n{i}" for i, node in enumerate(nodes)}
    lines = ["graph LR"]
    for node in nodes:
        label = _mermaid_label(node.id + (f"<br/>{node.tier}" if node.tier and node.type == ENTITY else ""))
        shape = {ENTITY: f'["{label}"]', PIPELINE: f'(["{label}"])', SERVICE: f'[("{label}")]'}[node.type]
        lines.append(f"  {ids[node.id]}{shape}:::{node.type}")
    for edge in edges:
        if edge.source in ids and edge.target in ids:
            arrow = f"-->|{_mermaid_label(edge.name)}|" if edge.name else "-->"
            lines.append(f"  {ids[edge.source]} {arrow} {ids[edge.target]}")
    lines.append("  classDef entity fill:#eef4ff,stroke:#3b5bdb")
    lines.append("  classDef pipeline fill:#fff4e6,stroke:#e8590c")
    lines.append("  classDef service fill:#ebfbee,stroke:#2b8a3e")
    for node_id in sorted(highlight or ()):
        if node_id in ids:
            lines.append(f"  style {ids[node_id]} stroke-width:3px")
    return "\n".join(lines)


def _mermaid_label(text: str) -> str:
    return str(text).replace('"', "#quot;").replace("|", "#124;").replace("<br/>", "\x00").replace(
        "<", "#lt;").replace(">", "#gt;").replace("\x00", "<br/>")


class _Tree:
    """Árvore de texto a partir de um nó, para cima (origens) ou para baixo (consumidores)."""

    def __init__(self, project: Project, pii: bool):
        self.graph: ProjectGraph = project.graph
        self.project = project
        self.pii = pii

    def label(self, node_id: str, note: str = "") -> str:
        node = self.graph.nodes[node_id]
        parts = [node.type if node.type != ENTITY else "entidade"]
        if node.tier and node.type == ENTITY:
            parts.append(node.tier)
        text = f"{node_id} ({', '.join(parts)}){note}"
        if self.pii and node.type == ENTITY:
            text += self._pii(node_id)
        return text

    def _pii(self, node_id: str) -> str:
        info = self.graph.entities.get(node_id)
        if info is None or info.instance is None:
            return ""
        columns = [c for c in info.instance.describe().get("columns", []) if c.get("personal")]
        if not columns:
            return ""
        items = []
        for column in columns:
            personal = column["personal"]
            purposes = "; ".join(personal.get("purposes") or []) or "sem finalidade"
            items.append(f"{column['name']} ({personal.get('category')}: {purposes})")
        return "  [pii: " + ", ".join(items) + "]"

    def walk(self, node_id: str, up: bool, depth: Optional[int], level: int = 1, seen: Optional[Set[str]] = None) -> List[str]:
        seen = set(seen or ()) | {node_id}
        if depth is not None and level > depth:
            return []
        lines = []
        neighbours = self.graph.parents(node_id) if up else self.graph.children(node_id)
        for other in neighbours:
            if other in seen:
                lines.append(f"{'    ' * level}{'←' if up else '→'} {other} (ciclo)")
                continue
            edge = next((e for e in self.graph.edges if (e.source, e.target) == ((other, node_id) if up else (node_id, other))), None)
            note = f"   [fonte {edge.name}]" if edge is not None and edge.name else ""
            lines.append(f"{'    ' * level}{'←' if up else '→'} {self.label(other, note)}")
            lines.extend(self.walk(other, up, depth, level + 1, seen))
        return lines


class LineageCommand(Command):
    name = "lineage"
    help = "Mostra origens e consumidores de uma entidade ou pipeline (texto, JSON ou Mermaid), só pelo código"
    formats = ("text", "json", "mermaid")
    examples = (
        "daedaluspy lineage VendaCliente",
        "daedaluspy lineage VendaCliente --format mermaid > linhagem.mmd",
        "daedaluspy lineage Cliente --downstream --depth 2 --pii",
        "daedaluspy lineage --select tag:vendas --json",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("node", nargs="?", help="Entidade, pipeline ou serviço (padrão: o grafo inteiro)")
        add_select_arguments(parser)
        direction = parser.add_mutually_exclusive_group()
        direction.add_argument("--upstream", action="store_true", help="Só as origens")
        direction.add_argument("--downstream", action="store_true", help="Só os consumidores")
        parser.add_argument("--depth", type=int, default=None, help="Até n arestas (padrão: todas)")
        parser.add_argument("--pii", action="store_true", help="Mostra colunas pessoais e finalidades ao longo do caminho")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        depth = arg(args, "depth")
        if depth is not None and depth < 1:
            raise DaedalusError("--depth deve ser 1 ou mais.", exit_code=EXIT_USAGE, code="USAGE")
        project = load_project(args)
        graph = project.graph
        up = not arg(args, "downstream", False)
        down = not arg(args, "upstream", False)
        parts = selection_args(args, "node")
        roots = project.select(parts, arg(args, "exclude")).nodes if parts else sorted(graph.nodes)
        keep: Set[str] = set(roots)
        if parts:
            if up:
                keep |= graph.ancestors(roots, depth)
            if down:
                keep |= graph.descendants(roots, depth)
        project.write_manifest()
        nodes, edges = graph.subgraph(keep)
        data: Dict[str, Any] = {
            "roots": roots, "nodes": [n.to_dict() for n in nodes], "edges": [e.to_dict() for e in edges],
        }
        fmt = output_format(args)
        if fmt == "mermaid":
            return CommandResult(message=mermaid(nodes, edges, highlight=set(roots) if parts else None), data=data)
        if not parts:
            lines = [f"{e.source} → {e.target}" + (f"   [fonte {e.name}]" if e.name else "") for e in edges]
            lines.append(f"{len(nodes)} nó(s), {len(edges)} aresta(s)")
            return CommandResult(message="\n".join(lines), data=data)
        tree = _Tree(project, pii=arg(args, "pii", False))
        lines = []
        for root in roots:
            lines.append(tree.label(root))
            if up:
                upstream = tree.walk(root, up=True, depth=depth)
                lines.append("  origens:" if upstream else "  origens: nenhuma")
                lines.extend(upstream)
            if down:
                downstream = tree.walk(root, up=False, depth=depth)
                lines.append("  consumidores:" if downstream else "  consumidores: nenhum")
                lines.extend(downstream)
        return CommandResult(message="\n".join(lines), data=data)


def register(subparsers: Any) -> None:
    LineageCommand.register(subparsers)
