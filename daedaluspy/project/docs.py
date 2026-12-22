"""
Site estático da documentação (``daedaluspy docs generate``).

Monta o site a partir do ``manifest.json`` (só código, nunca dado nem
credencial) e é determinístico: duas gerações sem mudança no código dão os
mesmos bytes. Todo texto vindo do código passa por ``esc()``. O site abre
direto do arquivo (``file://``): CSS e busca ficam em arquivos ao lado do
``index.html``, sem nada de fora.

Ponto de extensão: outros módulos acrescentam seções com
``register_docs_section(DocsSection(...))`` ou expondo ``docs_sections()`` num
dos módulos de ``SECTION_PROVIDERS``. O glossário de negócio vem de
``daedaluspy.governance.glossary.build_glossary(manifest)``: os termos e as
definições declarados nas colunas das entidades.
"""
import html
import importlib
import json
from dataclasses import asdict, dataclass, field, is_dataclass
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from daedaluspy import __version__
from daedaluspy.governance.roles import RoleRef

# Módulos que expõem ``docs_sections() -> Iterable[DocsSection]`` (seções a mais do site).
# Vazio por padrão: quem estende acrescenta o nome do módulo ou usa ``register_docs_section``.
SECTION_PROVIDERS: Tuple[str, ...] = ()

MASK_NOTICE = (
    "A máscara aplicada pela lib protege quem lê pelo read_data_by_*; ela não substitui o controle de acesso "
    "do storage: o raw guarda o dado aberto e só o RBAC do container impede quem tem credencial de lê-lo sem a lib."
)

_MAX_SVG_NODES = 200


def esc(value: Any) -> str:
    """Texto do código pronto para HTML (``<script>`` vira texto)."""
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        return ", ".join(esc(v) for v in value)
    if isinstance(value, dict):
        return html.escape(json.dumps(value, ensure_ascii=False, sort_keys=True), quote=True)
    return html.escape(str(value), quote=True)


def anchor(kind: str, name: str) -> str:
    """Id estável para âncora: só letras, números, ``-`` e ``_``."""
    safe = "".join(c if c.isalnum() or c in "-_" else "-" for c in str(name))
    return f"{kind}-{safe}"


@dataclass(frozen=True)
class DocsContext:
    """O que uma seção recebe: o conteúdo do ``manifest.json``, os achados do check e as execuções."""

    manifest: Dict[str, Any]
    findings: List[Dict[str, Any]] = field(default_factory=list)
    runs: Optional[Dict[str, Any]] = None
    project: Any = None  # daedaluspy.project.project.Project (objetos vivos), quando a seção precisa
    monitoring: Optional[Dict[str, Any]] = None  # daedaluspy.project.monitoring.load_monitoring()

    @staticmethod
    def esc(value: Any) -> str:
        return esc(value)


@dataclass(frozen=True)
class DocsSection:
    """
    Uma seção do site. ``render`` devolve HTML e é responsável por escapar
    (``ctx.esc``) todo texto vindo do código. Seções com o mesmo ``id`` se
    substituem; a ordem é por ``order`` e depois por ``id``.
    """

    id: str
    title: str
    render: Callable[[DocsContext], str]
    order: int = 100


_REGISTERED: Dict[str, DocsSection] = {}


def register_docs_section(section: DocsSection) -> None:
    """Acrescenta (ou substitui, pelo ``id``) uma seção do site."""
    _REGISTERED[section.id] = section


def unregister_docs_section(section_id: str) -> None:
    _REGISTERED.pop(section_id, None)


def _provider_sections() -> List[DocsSection]:
    sections: List[DocsSection] = []
    for name in SECTION_PROVIDERS:
        try:
            module = importlib.import_module(name)
        except ModuleNotFoundError as exc:
            if exc.name != name:  # o módulo existe e quebrou num import dele: falha alto
                raise
            continue
        provider = getattr(module, "docs_sections", None)
        if callable(provider):
            sections.extend(provider())
    return sections


def build_glossary_terms(project: Any) -> List[Dict[str, Any]]:
    """
    Glossário de negócio do projeto, em dicionários (um por termo, com os usos
    nas entidades), por ``daedaluspy.governance.glossary.build_glossary``.
    Importa a lib (as entidades): chame dentro de ``project.importable()``.
    """
    from daedaluspy.governance.glossary import build_glossary

    if project is None:
        return []
    return [_as_dict(term) for term in build_glossary(project.manifest)]


def _as_dict(item: Any) -> Dict[str, Any]:
    if isinstance(item, Mapping):
        return dict(item)
    to_dict = getattr(item, "to_dict", None)
    if callable(to_dict):
        return dict(to_dict())
    if is_dataclass(item) and not isinstance(item, type):
        return asdict(item)
    return {"termo": str(item)}


# ---------------------------------------------------------------------------
# Seções nativas
# ---------------------------------------------------------------------------
def _table(headers: Sequence[str], rows: Iterable[Sequence[str]], search: bool = False) -> str:
    """Tabela HTML; as células já vêm escapadas."""
    head = "".join(f"<th>{esc(h)}</th>" for h in headers)
    body = []
    for row in rows:
        attr = ' data-search=""' if search else ""
        body.append(f"<tr{attr}>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>")
    return f"<table><thead><tr>{head}</tr></thead><tbody>{''.join(body)}</tbody></table>"


def _link(kind: str, name: Optional[str]) -> str:
    if not name:
        return ""
    return f'<a href="#{anchor(kind, name)}">{esc(name)}</a>'


def _role_html(role: Optional[Mapping[str, Any]]) -> str:
    ref = RoleRef.of(role) if role else None
    if ref is None:
        return ""
    contact = f' · <span class="muted">{esc(ref.contact)}</span>' if ref.contact else ""
    return f"{esc(ref.name)}{contact}"


def _overview(ctx: DocsContext) -> str:
    m = ctx.manifest
    libs = m.get("project", {}).get("libs", [])
    errors = sum(1 for f in ctx.findings if f.get("severity") == "error")
    items = [
        ("Libs", esc(", ".join(f"{lib['name']} (base v{lib.get('template_version') or '?'})" for lib in libs))),
        ("Entidades", str(len(m.get("entities", {})))),
        ("Pipelines", str(len(m.get("pipelines", {})))),
        ("Serviços", str(len(m.get("services", {})))),
        ("Achados do check", f"{errors} erro(s), {len(ctx.findings) - errors} aviso(s)"),
    ]
    rows = "".join(f"<dt>{esc(k)}</dt><dd>{v}</dd>" for k, v in items)
    return f'<dl class="facts">{rows}</dl><p class="notice" role="note">{esc(MASK_NOTICE)}</p>'


def _column_rows(columns: List[Dict[str, Any]]) -> List[List[str]]:
    rows = []
    for c in columns:
        personal = c.get("personal") or {}
        reference = c.get("references") or {}
        rows.append([
            f"<code>{esc(c.get('name'))}</code>", esc(c.get("dtype")), "sim" if c.get("nullable") else "não",
            esc(c.get("description")), esc(c.get("rules")),
            esc(personal.get("category")), esc(personal.get("purposes")), esc(personal.get("legal_bases")),
            esc(personal.get("mask")),
            _link("entity", reference.get("entity")) + (f".{esc(reference.get('column'))}" if reference else ""),
        ])
    return rows


def _entities(ctx: DocsContext) -> str:
    parts = []
    for node_id, e in sorted(ctx.manifest.get("entities", {}).items()):
        if e.get("external"):
            parts.append(f'<article id="{anchor("entity", node_id)}" data-search=""><h3>{esc(node_id)}</h3>'
                         f'<p class="muted">fora das libs do projeto</p></article>')
            continue
        domain = e.get("domain_info") or {}
        freshness = e.get("freshness") or {}
        retention = e.get("retention")
        facts = [
            ("Tier", esc(e.get("tier"))), ("Lib", esc(e.get("lib"))), ("Versão", esc(e.get("version"))),
            ("Layout", f"{esc(e.get('save_by'))} · <code>{esc(e.get('layout'))}</code>"),
            ("Caminho de exemplo", f"<code>{esc(e.get('example_path'))}</code>"),
            ("Formato", esc(e.get("format"))), ("Container", esc((e.get("storage") or {}).get("container"))),
            ("Chave", esc(e.get("primary_key"))), ("Classificação", esc(e.get("classification"))),
            ("Domínio", f"{esc(domain.get('name'))} <span class=\"muted\">{esc(domain.get('description'))}</span>"),
            ("Dono", _role_html(domain.get("owner"))), ("Steward", _role_html(domain.get("steward"))),
            ("Freshness", esc(f"aviso após {freshness.get('warn_after_hours')}h, erro após "
                              f"{freshness.get('error_after_hours')}h") if freshness else "não declarado"),
            ("Retenção", esc(retention) if retention else "não declarada"),
            ("Regras da linha", esc(e.get("checks"))),
            ("Produzida por", ", ".join(_link("pipeline", p) for p in e.get("produced_by", []))),
            ("Lida por", ", ".join(_link("pipeline", p) for p in e.get("consumed_by", []))),
        ]
        pii = e.get("pii_columns") or []
        badge = f' <span class="badge pii">PII: {esc(pii)}</span>' if pii else ""
        error = f'<p class="error">não carregou: {esc(e.get("error"))}</p>' if e.get("error") else ""
        parts.append(
            f'<article id="{anchor("entity", node_id)}" data-search="">'
            f'<h3>{esc(node_id)} <span class="badge tier-{esc(e.get("tier"))}">{esc(e.get("tier"))}</span>{badge}</h3>'
            f'<p>{esc(e.get("description"))}</p>{error}'
            f'<dl class="facts">{"".join(f"<dt>{esc(k)}</dt><dd>{v}</dd>" for k, v in facts)}</dl>'
            + _table(("coluna", "tipo", "nula", "descrição", "regras", "PII", "finalidades", "base legal",
                      "máscara", "referência"), _column_rows(e.get("columns") or []))
            + "</article>"
        )
    return "".join(parts) or '<p class="muted">Nenhuma entidade.</p>'


def _pipelines(ctx: DocsContext) -> str:
    parts = []
    for name, p in sorted(ctx.manifest.get("pipelines", {}).items()):
        if p.get("error"):
            parts.append(f'<article id="{anchor("pipeline", name)}" data-search=""><h3>{esc(name)}</h3>'
                         f'<p class="error">não carregou: {esc(p.get("error"))}</p></article>')
            continue
        sources = [
            [f"<code>{esc(source)}</code>", _link("entity", s.get("node")) if s.get("kind") != "service"
             else esc(s.get("node")), esc(s.get("kind")), esc(s.get("window")), esc(s.get("connection")),
             "sim" if s.get("optional") else ""]
            for source, s in sorted((p.get("sources") or {}).items())
        ]
        steps = [[str(s.get("n")), f"<code>{esc(s.get('name'))}</code>", esc(s.get("reads")), esc(s.get("description"))]
                 for s in p.get("steps", [])]
        each_file = ""
        if p.get("each_file"):
            each_file = (f'<p>Arquivo a arquivo pela fonte <code>{esc(p["each_file"])}</code>; '
                         f'para no primeiro erro: {"sim" if p.get("stop_on_file_error") else "não"}; '
                         f'reprocessa arquivo alterado: {"sim" if p.get("reprocess_changed_files") else "não"}.</p>')
        parts.append(
            f'<article id="{anchor("pipeline", name)}" data-search="">'
            f'<h3>{esc(name)} <span class="muted">→</span> {_link("entity", p.get("target"))}</h3>'
            f'<p>{esc(p.get("description"))}</p>'
            f'<dl class="facts"><dt>Modo</dt><dd>{esc(p.get("target_mode"))}</dd><dt>Engine</dt>'
            f'<dd>{esc(p.get("engine"))}</dd><dt>Tags</dt><dd>{esc(p.get("tags"))}</dd><dt>Depende de</dt>'
            f'<dd>{", ".join(_link("pipeline", d) for d in p.get("depends_on", []))}</dd></dl>{each_file}'
            + "<h4>Fontes</h4>" + _table(("nome", "nó", "tipo", "janela", "conexão", "opcional"), sources)
            + "<h4>Steps</h4>" + _table(("n", "step", "lê", "o que faz"), steps)
            + "</article>"
        )
    return "".join(parts) or '<p class="muted">Nenhum pipeline.</p>'


def _levels(nodes: List[str], edges: List[Tuple[str, str]]) -> Dict[str, int]:
    """Coluna de cada nó no desenho: o caminho mais longo desde uma raiz (ciclo não trava)."""
    level = {n: 0 for n in nodes}
    for _ in range(len(nodes)):
        changed = False
        for source, target in edges:
            if source in level and target in level and level[target] < level[source] + 1 <= len(nodes):
                level[target] = level[source] + 1
                changed = True
        if not changed:
            break
    return level


def lineage_svg(nodes: List[Dict[str, Any]], edges: List[Dict[str, Any]]) -> str:
    """Grafo de linhagem em SVG inline (colunas pela profundidade, linhas por nome)."""
    ids = [n["id"] for n in nodes]
    if not ids:
        return '<p class="muted">Grafo vazio.</p>'
    if len(ids) > _MAX_SVG_NODES:
        return f'<p class="muted">Grafo com {len(ids)} nós: veja a tabela de arestas abaixo.</p>'
    pairs = [(e["source"], e["target"]) for e in edges]
    level = _levels(ids, pairs)
    columns: Dict[int, List[str]] = {}
    for node_id in sorted(ids):
        columns.setdefault(level[node_id], []).append(node_id)
    width, height, gap_x, gap_y = 190, 34, 70, 22
    pos = {}
    for col, members in columns.items():
        for row, node_id in enumerate(members):
            pos[node_id] = (20 + col * (width + gap_x), 20 + row * (height + gap_y))
    total_w = 40 + (max(columns) + 1) * (width + gap_x) - gap_x
    total_h = 40 + max(len(m) for m in columns.values()) * (height + gap_y) - gap_y
    by_id = {n["id"]: n for n in nodes}
    out = [f'<svg class="lineage" role="img" aria-label="Grafo de linhagem" viewBox="0 0 {total_w} {total_h}" '
           f'width="{total_w}" height="{total_h}" xmlns="http://www.w3.org/2000/svg">',
           '<defs><marker id="arrow" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="7" markerHeight="7" '
           'orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" class="arrow"/></marker></defs>']
    for source, target in pairs:
        if source in pos and target in pos:
            (x1, y1), (x2, y2) = pos[source], pos[target]
            out.append(f'<line class="edge" x1="{x1 + width}" y1="{y1 + height // 2}" x2="{x2}" '
                       f'y2="{y2 + height // 2}" marker-end="url(#arrow)"/>')
    for node_id in sorted(ids):
        x, y = pos[node_id]
        node = by_id[node_id]
        kind = node.get("type", "entity")
        label = node_id if len(node_id) <= 26 else node_id[:25] + "…"
        rx = 17 if kind == "pipeline" else 4
        href = f"#{anchor(kind, node_id)}" if kind in ("entity", "pipeline") else "#lineage"
        tier = f" tier-{esc(node.get('tier'))}" if node.get("tier") else ""
        out.append(
            f'<a href="{href}"><g class="node {esc(kind)}{tier}"><title>{esc(node_id)} ({esc(kind)})</title>'
            f'<rect x="{x}" y="{y}" width="{width}" height="{height}" rx="{rx}"/>'
            f'<text x="{x + width // 2}" y="{y + height // 2 + 4}" text-anchor="middle">{esc(label)}</text></g></a>'
        )
    out.append("</svg>")
    return "".join(out)


def _lineage(ctx: DocsContext) -> str:
    nodes, edges = ctx.manifest.get("nodes", []), ctx.manifest.get("edges", [])
    rows = [[esc(e["source"]), esc(e["kind"]) + (f" ({esc(e.get('name'))})" if e.get("name") else ""),
             esc(e["target"])] for e in edges]
    return (f'<div class="scroll">{lineage_svg(nodes, edges)}</div>'
            '<details><summary>Arestas</summary>' + _table(("de", "tipo", "para"), rows) + "</details>")


def _findings(ctx: DocsContext) -> str:
    if not ctx.findings:
        return '<p class="ok">Nenhum achado.</p>'
    order = sorted(ctx.findings, key=lambda f: (f.get("severity") != "error", f.get("code", ""),
                                                 f.get("entity") or "", f.get("pipeline") or ""))
    rows = [[f'<span class="sev-{esc(f.get("severity"))}">{esc(f.get("severity"))}</span>', esc(f.get("code")),
             esc(f.get("message")), esc(f.get("entity") or f.get("pipeline") or f.get("lib")), esc(f.get("column")),
             esc(f.get("fix"))] for f in order]
    return _table(("severidade", "código", "achado", "onde", "coluna", "como corrigir"), rows, search=True)


_STATUS_CLASS = {"success": "ok", "ok": "ok", "passed": "ok", "failed": "sev-error", "error": "sev-error",
                 "erro": "sev-error", "warn": "sev-warn", "aviso": "sev-warn", "skipped": "muted", "none": "muted"}


def _status(value: Any) -> str:
    return f'<span class="{_STATUS_CLASS.get(str(value), "")}">{esc(value)}</span>'


def _seconds(value: Any) -> str:
    return f"{float(value):.1f}s" if isinstance(value, (int, float)) else ""


def _written(run: Mapping[str, Any]) -> str:
    """Linhas gravadas e, no arquivo a arquivo, quantos arquivos deram certo e quantos falharam."""
    target = run.get("target") or {}
    rows = target.get("rows") if isinstance(target, Mapping) else None
    files = [f for f in run.get("files") or [] if isinstance(f, Mapping)]
    text = f"{rows} linha(s)" if isinstance(rows, int) else ""
    if files:
        failed = sum(1 for f in files if f.get("status") == "failed")
        text += f" · {len(files) - failed} arquivo(s) ok, {failed} com falha"
    return esc(text)


def _failure(run: Mapping[str, Any]) -> str:
    """O erro do run e, por arquivo que falhou, o comando para reprocessar (nome da saída, nunca o de origem)."""
    if run.get("status") == "success":
        return ""
    parts = [esc(run.get("error"))] if run.get("error") else []
    name, day = run.get("pipeline"), run.get("date_reference")
    for f in run.get("files") or []:
        if isinstance(f, Mapping) and f.get("status") == "failed" and f.get("file"):
            parts.append(f"<code>daedaluspy run {esc(name)} --date {esc(day)} --file {esc(f.get('file'))}</code>")
    if not any(isinstance(f, Mapping) and f.get("status") == "failed" for f in run.get("files") or []):
        parts.append(f"<code>daedaluspy run {esc(name)} --date {esc(day)}</code>")
    return "<br>".join(parts)


def _monitoring(ctx: DocsContext) -> str:
    mon = ctx.monitoring or {}
    last = mon.get("last_runs") or {}
    out = ['<p class="muted">Lido dos artefatos de <code>run</code>, <code>freshness</code> e <code>audit lake</code> '
           "deste ambiente quando o site foi gerado; rode <code>daedaluspy docs generate</code> de novo para atualizar.</p>"]
    out.append("<h3>Última execução de cada pipeline</h3>")
    rows = []
    for name in sorted(set(ctx.manifest.get("pipelines", {})) | set(last)):
        run = last.get(name)
        if run is None:
            rows.append([_link("pipeline", name), "", '<span class="muted">nunca rodou aqui</span>', "", "", "", ""])
            continue
        rows.append([_link("pipeline", name), esc(run.get("date_reference")), _status(run.get("status")),
                     esc(run.get("started_at")), _seconds(run.get("duration_s")), _written(run), _failure(run)])
    out.append(_table(("pipeline", "data", "status", "início (UTC)", "duração", "gravado", "erro e como reprocessar"),
                      rows, search=True))
    recent = mon.get("recent") or []
    out.append(f"<h3>Histórico recente</h3><p class=\"muted\">{len(recent)} de {esc(mon.get('history_count') or 0)} "
               "execução(ões) guardadas em <code>pipelines/&lt;nome&gt;/history/</code>.</p>")
    if recent:
        out.append(_table(("pipeline", "data", "status", "início (UTC)", "duração", "gravado"), (
            [_link("pipeline", r.get("pipeline")), esc(r.get("date_reference")), _status(r.get("status")),
             esc(r.get("started_at")), _seconds(r.get("duration_s")), _written(r)] for r in recent)))
    fresh = mon.get("freshness")
    out.append("<h3>Freshness</h3>")
    if not fresh:
        out.append('<p class="muted">Sem medição: rode <code>daedaluspy freshness</code>.</p>')
    else:
        out.append(f'<p class="muted">Medido em {esc(fresh.get("now"))}.</p>')
        out.append(_table(("entidade", "status", "partição", "gravado em (UTC)", "idade (h)", "limites", "detalhe"), (
            [_link("entity", e.get("entity")), _status(e.get("status")), esc(e.get("partition")), esc(e.get("written_at")),
             esc(e.get("age_hours")),
             esc(f"aviso>{e.get('warn_after_hours')}h erro>{e.get('error_after_hours')}h") if e.get("warn_after_hours") else "",
             esc(e.get("message"))]
            for e in fresh.get("entities") or [] if isinstance(e, Mapping)), search=True))
    audit = mon.get("audit")
    out.append("<h3>Audit lake</h3>")
    if not audit:
        out.append('<p class="muted">Sem auditoria: rode <code>daedaluspy audit lake</code>.</p>')
    else:
        summary = audit.get("summary") or {}
        out.append(f'<p>{_status("error" if summary.get("errors") else "ok")} {esc(summary.get("errors", 0))} erro(s), '
                   f'{esc(summary.get("warnings", 0))} aviso(s) · data de referência {esc(audit.get("date_reference"))} · '
                   f'gerado em {esc(audit.get("generated_at"))}</p>')
        findings = [f for f in audit.get("findings") or [] if isinstance(f, Mapping)]
        if findings:
            out.append(_table(("severidade", "código", "entidade", "mensagem", "corrigir"), (
                [_status(f.get("severity")), esc(f.get("code")), esc(f.get("entity")), esc(f.get("message")),
                 esc(f.get("fix"))] for f in findings), search=True))
    return "".join(out)


def _runs(ctx: DocsContext) -> str:
    runs = ctx.runs
    if not runs:
        return '<p class="muted">Nenhuma execução registrada (rode daedaluspy run ou build).</p>'
    meta = runs.get("metadata", {})
    rows = [[esc(r.get("node")), esc(r.get("phase")), esc(r.get("date_reference")), esc(r.get("status")),
             esc(r.get("exit_code"))] for r in runs.get("results", [])]
    head = (f'<p>Última chamada: <code>{esc(runs.get("command"))}</code> · {esc(runs.get("status"))} · exit '
            f'{esc(runs.get("exit_code"))} · {esc(meta.get("generated_at"))}</p>')
    return head + _table(("nó", "fase", "data", "status", "exit"), rows)


def _glossary(ctx: DocsContext) -> str:
    terms = ctx.manifest.get("glossary") or []
    if not terms:
        return ('<p class="muted">Nenhum termo declarado. Declare na coluna da entidade: '
                'Column(..., term="Termo", definition="O que significa").</p>')
    rows = []
    for term in terms:
        owner = term.get("owner_role")
        if owner and term.get("owner_contact"):
            owner = f"{owner} ({term.get('owner_contact')})"
        used = []
        for usage in term.get("usages") or []:
            if isinstance(usage, Mapping):
                entity, column = usage.get("entity"), usage.get("column")
                used.append(_link("entity", entity) + (f".{esc(column)}" if column else ""))
            else:
                used.append(esc(usage))
        rows.append([
            esc(term.get("name") or term.get("termo")), esc(term.get("definition")), esc(owner),
            ", ".join(used) or '<span class="muted">sem uso</span>',
        ])
    return _table(("termo", "definição", "dono (papel do domínio)", "usado em"), rows, search=True)


BUILTIN_SECTIONS = (
    DocsSection("overview", "Visão geral", _overview, order=0),
    DocsSection("monitoring", "Monitoramento", _monitoring, order=5),
    DocsSection("entities", "Catálogo de entidades", _entities, order=10),
    DocsSection("pipelines", "Pipelines", _pipelines, order=20),
    DocsSection("lineage", "Linhagem", _lineage, order=30),
    DocsSection("findings", "Achados do check", _findings, order=40),
    DocsSection("runs", "Última chamada do CLI", _runs, order=50),
)
GLOSSARY_SECTION = DocsSection("glossary", "Glossário de negócio", _glossary, order=15)


def docs_sections(with_glossary: bool = True) -> List[DocsSection]:
    """Seções na ordem do site: nativas, glossário, registradas e as dos provedores."""
    chosen: Dict[str, DocsSection] = {s.id: s for s in BUILTIN_SECTIONS}
    if with_glossary:
        chosen[GLOSSARY_SECTION.id] = GLOSSARY_SECTION
    for section in [*_provider_sections(), *_REGISTERED.values()]:
        chosen[section.id] = section
    return sorted(chosen.values(), key=lambda s: (s.order, s.id))


# ---------------------------------------------------------------------------
# Página
# ---------------------------------------------------------------------------
STYLE = """:root{color-scheme:light dark;--fg:#1f2328;--bg:#fff;--muted:#59636e;--line:#d1d9e0;--accent:#0969da;
--raw:#9a6700;--clear:#1a7f37;--model:#8250df;--err:#cf222e;--warn:#9a6700}
@media (prefers-color-scheme:dark){:root{--fg:#e6edf3;--bg:#0d1117;--muted:#9198a1;--line:#3d444d;--accent:#4493f8;
--raw:#d29922;--clear:#3fb950;--model:#ab7df8;--err:#f85149;--warn:#d29922}}
*{box-sizing:border-box}body{margin:0;font:15px/1.5 system-ui,sans-serif;color:var(--fg);background:var(--bg)}
header{padding:16px 24px;border-bottom:1px solid var(--line);position:sticky;top:0;background:var(--bg);z-index:1}
header h1{margin:0 0 8px;font-size:20px}nav a{margin-right:14px}main{padding:8px 24px 48px;max-width:1280px}
a{color:var(--accent)}section{margin-top:28px}article{border:1px solid var(--line);border-radius:8px;padding:12px 16px;
margin:12px 0}table{border-collapse:collapse;width:100%;margin:8px 0;font-size:13px}th,td{border:1px solid var(--line);
padding:4px 8px;text-align:left;vertical-align:top}th{background:color-mix(in srgb,var(--line) 35%,transparent)}
.facts{display:grid;grid-template-columns:max-content 1fr;gap:2px 16px;margin:8px 0}.facts dt{color:var(--muted)}
.facts dd{margin:0}.muted{color:var(--muted)}.badge{font-size:12px;border:1px solid var(--line);border-radius:10px;
padding:0 8px;margin-left:6px}.tier-raw{color:var(--raw)}.tier-clear{color:var(--clear)}.tier-model{color:var(--model)}
.pii{color:var(--err)}.error,.sev-error{color:var(--err)}.sev-warn{color:var(--warn)}.ok{color:var(--clear)}
.notice{border-left:4px solid var(--warn);padding:8px 12px;background:color-mix(in srgb,var(--warn) 10%,transparent)}
#search{width:min(480px,100%);padding:6px 10px;border:1px solid var(--line);border-radius:6px;background:var(--bg);
color:var(--fg)}.scroll{overflow:auto}.lineage .node rect{fill:var(--bg);stroke:var(--line);stroke-width:1.5}
.lineage .node.pipeline rect{stroke:var(--accent)}.lineage .node.service rect{stroke-dasharray:4 3}
.lineage .tier-raw rect{stroke:var(--raw)}.lineage .tier-clear.entity rect{stroke:var(--clear)}
.lineage .tier-model.entity rect{stroke:var(--model)}.lineage text{fill:var(--fg);font-size:12px}
.lineage .edge{stroke:var(--muted);stroke-width:1.2}.lineage .arrow{fill:var(--muted)}[hidden]{display:none}
"""

SEARCH_JS = """// Busca no navegador: esconde o que não bate com o texto digitado. Nada sai da página.
(function () {
  var input = document.getElementById("search");
  if (!input) { return; }
  input.addEventListener("input", function () {
    var query = input.value.trim().toLowerCase();
    document.querySelectorAll("[data-search]").forEach(function (item) {
      item.hidden = query !== "" && item.textContent.toLowerCase().indexOf(query) === -1;
    });
  });
})();
"""


def render_page(ctx: DocsContext, sections: Sequence[DocsSection]) -> str:
    """O ``index.html`` inteiro. Sem horário nem id de execução: mesmo código, mesmos bytes."""
    nav = "".join(f'<a href="#{esc(s.id)}">{esc(s.title)}</a>' for s in sections)
    body = "".join(
        f'<section id="{esc(s.id)}" aria-labelledby="h-{esc(s.id)}"><h2 id="h-{esc(s.id)}">{esc(s.title)}</h2>'
        f"{s.render(ctx)}</section>"
        for s in sections
    )
    return (
        "<!DOCTYPE html>\n"
        '<html lang="pt-BR"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'self'; script-src 'self'; "
        "style-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'\">"
        '<meta name="referrer" content="no-referrer">'
        f"<title>DaedalusPy · documentação</title>"
        '<link rel="stylesheet" href="style.css"></head><body>'
        f'<header><h1>Documentação do projeto <span class="muted">DaedalusPy {esc(__version__)}</span></h1>'
        f'<nav aria-label="Seções">{nav}</nav>'
        '<p><label for="search">Buscar</label> <input id="search" type="search" '
        'placeholder="entidade, coluna, pipeline, achado"></p></header>'
        f"<main>{body}</main>"
        '<script src="search.js"></script></body></html>\n'
    )


def site_files(ctx: DocsContext, sections: Sequence[DocsSection]) -> Dict[str, str]:
    """Arquivos do site: nome → conteúdo."""
    return {"index.html": render_page(ctx, sections), "style.css": STYLE, "search.js": SEARCH_JS}


__all__ = [
    "BUILTIN_SECTIONS", "DocsContext", "DocsSection", "MASK_NOTICE", "SECTION_PROVIDERS", "anchor",
    "build_glossary_terms", "docs_sections", "esc", "lineage_svg", "register_docs_section", "render_page",
    "site_files", "unregister_docs_section",
]
