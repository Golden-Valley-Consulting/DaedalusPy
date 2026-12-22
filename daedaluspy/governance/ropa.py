"""
Registro das operações de tratamento (LGPD, art. 37; GDPR, Art. 30), gerado só a partir do código.

Uma linha por (entidade, coluna pessoal, finalidade, lei), com os campos que as leis pedem: agente de tratamento e encarregado, atividade e
finalidade, categorias de titulares e de dados, base legal, compartilhamento e
transferência internacional, medidas de segurança e período de armazenamento.

É rascunho técnico gerado do código, para o encarregado validar: desenho técnico,
não parecer jurídico. Não contém valor pessoal nem nome de pessoa (só papel e caixa
de grupo), e a ordem das linhas é estável.
"""
from __future__ import annotations

import html
import io
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from daedaluspy.governance.artifacts import header, safe_text, write_atomic, write_json
from daedaluspy.governance.project import consumers, downstream_entities, entity_laws, organization, producers
from daedaluspy.governance.roles import role_pair

DRAFT_NOTICE = "Rascunho técnico gerado do código; validar com o encarregado."
LEGAL_NOTICE = "Isto é desenho técnico, não parecer jurídico."
SCHEMA_VERSION = "2"  # 2: uma linha por lei; cnpj virou identificador_fiscal

# Ordem e títulos das colunas do registro (HTML, Parquet e JSON usam os mesmos nomes).
FIELDS = (
    ("organizacao", "Agente de tratamento"),
    ("identificador_fiscal", "Identificador fiscal"),
    ("encarregado", "Encarregado (papel)"),
    ("encarregado_contato", "Contato do encarregado"),
    ("canal_titular", "Canal do titular"),
    ("lib", "Lib"),
    ("entidade", "Entidade"),
    ("camada", "Camada"),
    ("dominio", "Domínio"),
    ("papel_dono", "Papel dono"),
    ("contato_dono", "Contato do dono"),
    ("atividade", "Atividade"),
    ("finalidade", "Finalidade"),
    ("categorias_titulares", "Categorias de titulares"),
    ("coluna", "Coluna"),
    ("categoria_dado", "Categoria do dado"),
    ("dado_sensivel", "Sensível"),
    ("lei", "Lei"),
    ("base_legal", "Base legal"),
    ("artigo", "Artigo"),
    ("consentimento", "Onde está o consentimento"),
    ("teste_balanceamento", "Teste de balanceamento"),
    ("opt_out", "Onde o opt-out é atendido"),
    ("compartilhamento", "Compartilhamento"),
    ("transferencia_internacional", "Transferência internacional"),
    ("medidas_seguranca", "Medidas de segurança"),
    ("mascara", "Máscara na leitura"),
    ("classificacao", "Classificação"),
    ("retencao", "Período de armazenamento"),
    ("retencao_acao", "Ao vencer"),
    ("retencao_retido", "Retido"),
    ("produtores", "Pipelines que produzem"),
    ("consumidores", "Consumidores (linhagem)"),
)


@dataclass
class Ropa:
    """O registro: cabeçalho, linhas e o que falta para ficar completo."""

    meta: Dict[str, Any]
    rows: List[Dict[str, Any]]
    missing: List[str] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return not self.missing

    def to_dict(self) -> Dict[str, Any]:
        return {
            **self.meta,
            "status": "COMPLETO" if self.complete else "INCOMPLETO",
            "missing": list(self.missing),
            "fields": [name for name, _ in FIELDS],
            "rows": self.rows,
        }


def _subjects(instance: Any) -> List[str]:
    value = getattr(instance, "subjects", None)
    if value is None:
        return []
    items = value if isinstance(value, (tuple, list, set, frozenset)) else (value,)
    return sorted(str(getattr(item, "value", item)).replace("_", " ") for item in items)


def _security(personal: Any, instance: Any) -> str:
    mask = personal.effective_mask.value
    measures = {
        "hmac": "pseudonimização por HMAC-SHA256 com chave em cofre na leitura pela lib",
        "partial": "mascaramento parcial na leitura pela lib",
        "redact": "supressão do valor na leitura pela lib",
    }
    parts = [
        measures.get(mask, f"máscara {mask} na leitura pela lib"),
        f"classificação {instance.classification.value}",
        "acesso ao raw restrito pelo controle de acesso do storage",
        "check bloqueia leitura do lake fora da entidade (PRIV-07)",
    ]
    return "; ".join(parts)


def _title(laws: Sequence[Any]) -> str:
    cited = [law.code() + (f", {law.record_article}" if law.record_article else "") for law in laws]
    return "Registro das operações de tratamento de dados pessoais" + (f" ({'; '.join(cited)})" if cited else "")


def _recipient(recipient: Any) -> str:
    country = recipient.country or "país não declarado"
    return f"{recipient.name} ({country})" + (f": {recipient.reason}" if recipient.reason else "")


def _transfer(law: Any, recipients: Sequence[Any]) -> Optional[bool]:
    """Há transferência internacional nesta lei? ``None``: falta o país de alguém para responder."""
    if any(r.country is not None and law.is_transfer(r.country) for r in recipients):
        return True
    return None if law.territory and any(r.country is None for r in recipients) else False


def _legal(law: Any, purpose: Any, personal: Any, recipients: Sequence[Any]) -> Dict[str, Any]:
    """Os campos da linha que dependem da lei."""
    if law is None:
        return {"dado_sensivel": bool(personal.is_sensitive), "lei": None, "base_legal": None, "artigo": None,
                "transferencia_internacional": None if recipients else False}
    sensitive = law.is_sensitive(personal.category)
    bases = () if purpose is None else purpose.bases_for(law)
    articles = []
    for basis in bases:
        if law.sensitive_adds_to_basis or not sensitive:
            articles.append(basis.citation(False))
        if sensitive:
            articles.append(basis.citation(True))
    return {
        "dado_sensivel": sensitive,
        "lei": law.code(),
        "base_legal": "; ".join(basis.description for basis in bases) or None,
        "artigo": "; ".join(dict.fromkeys(article for article in articles if article)) or None,
        "transferencia_internacional": _transfer(law, recipients),
    }


def _missing_organization(lib: str, org: Any, laws: Sequence[Any]) -> List[str]:
    if org is None:
        return [f"{lib}: governance/organization.py sem Company.ORGANIZATION (agente de tratamento)"]
    required = [f"{law.code()}, {law.dpo_article}" for law in laws if law.dpo_article]
    if org.dpo is None and required:
        return [f"{lib}: ORGANIZATION sem dpo (encarregado: {'; '.join(required)})"]
    if org.dpo is None and org.contact is None:
        return [f"{lib}: ORGANIZATION sem dpo nem contact (quem responde pelos dados)"]
    return []


def build_ropa(manifest: Any, entity_infos: Sequence[Any], privacy_findings: Sequence[Any]) -> Ropa:
    """Monta o registro das entidades escolhidas. ``privacy_findings``: achados PRIV de erro do check."""
    meta = {
        "title": _title(()),
        "notice": DRAFT_NOTICE,
        "legal_notice": LEGAL_NOTICE,
        "schema_version": SCHEMA_VERSION,
        **header(manifest),
    }
    rows: List[Dict[str, Any]] = []
    missing: List[str] = []
    organizations: Dict[str, Any] = {}
    all_laws: List[Any] = []
    for info in sorted(entity_infos, key=lambda i: (i.lib, i.class_name)):
        instance = info.instance
        personal = {str(c): c.personal for c in instance.columns() if getattr(c, "personal", None) is not None}
        if not personal:
            continue
        laws = entity_laws(manifest, info)
        all_laws.extend(law for law in laws if law not in all_laws)
        if info.lib not in organizations:
            org = organizations[info.lib] = organization(manifest, info.lib)
            missing.extend(_missing_organization(info.lib, org, getattr(org, "laws", ())))
        org = organizations[info.lib]
        subjects = _subjects(instance)
        if not subjects:
            missing.append(f"{info.lib}.{info.class_name}: sem self.subjects (categorias de titulares)")
        domain = instance.domain
        if domain is None or getattr(domain, "owner", None) is None:  # alguém responde pelo tratamento
            missing.append(f"{info.lib}.{info.class_name}: sem domínio com dono (self.domain = Domains.<NOME>, "
                           "com owner em governance/domains.py)")
        owner_name, owner_contact = role_pair(getattr(domain, "owner", None))
        dpo_name, dpo_contact = role_pair(getattr(org, "dpo", None))
        _, channel = role_pair(getattr(org, "contact", None))
        retention = instance.retention
        hold = getattr(retention, "legal_hold", None)
        name = info.class_name
        downstream = downstream_entities(manifest, name)
        consumer_list = sorted(set(consumers(manifest, name)) | set(downstream))
        for column, item in sorted(personal.items()):
            purposes = list(item.purposes) or [None]
            for purpose in sorted(purposes, key=lambda p: "" if p is None else p.label):
                recipients = list(getattr(purpose, "shared_with", ()) or ())
                if any(r.country is None for r in recipients) and any(law.territory for law in laws):
                    missing.append(f"{info.lib}.{name}: finalidade '{purpose.label}' tem Recipient sem country "
                                   "(não dá para dizer se há transferência internacional)")
                common = {
                    "organizacao": getattr(org, "name", None),
                    "identificador_fiscal": getattr(org, "tax_id", None),
                    "encarregado": dpo_name,
                    "encarregado_contato": dpo_contact,
                    "canal_titular": channel,
                    "lib": info.lib,
                    "entidade": name,
                    "camada": instance.tier,
                    "dominio": getattr(domain, "name", None),
                    "papel_dono": owner_name,
                    "contato_dono": owner_contact,
                    "atividade": None if purpose is None else purpose.label,
                    "finalidade": None if purpose is None else purpose.description,
                    "categorias_titulares": ", ".join(subjects) or None,
                    "coluna": column,
                    "categoria_dado": item.category.label,
                    "consentimento": None if purpose is None or purpose.consent is None
                    else f"{purpose.consent.entity} ({purpose.consent.purpose_code})",
                    "teste_balanceamento": None if purpose is None else purpose.balancing_test,
                    "opt_out": None if purpose is None else purpose.opt_out,
                    "compartilhamento": "; ".join(_recipient(r) for r in recipients) or "não compartilhado",
                    "medidas_seguranca": _security(item, instance),
                    "mascara": item.effective_mask.value,
                    "classificacao": instance.classification.value,
                    "retencao": None if retention is None else retention.describe(),
                    "retencao_acao": None if retention is None else retention.then.value,
                    "retencao_retido": None if hold is None else (hold.describe() if hasattr(hold, "describe") else str(hold)),
                    "produtores": ", ".join(producers(manifest, name)) or None,
                    "consumidores": ", ".join(consumer_list) or None,
                }
                for law in laws or (None,):
                    row = {**common, **_legal(law, purpose, item, recipients)}
                    rows.append({field_name: row[field_name] for field_name, _ in FIELDS})
    meta["title"] = _title(all_laws)
    missing = list(dict.fromkeys(missing))
    for finding in sorted(privacy_findings, key=lambda f: (f.code, f.lib or "", f.entity or "", f.column or "", f.message)):
        where = ".".join(x for x in (finding.lib, finding.entity, finding.column) if x) or (finding.file or "projeto")
        missing.append(f"{finding.code} {where}: {safe_text(finding.message)}")
    return Ropa(meta=meta, rows=rows, missing=missing)


# ---------------------------------------------------------------------------
# saídas
# ---------------------------------------------------------------------------
def _cell(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "sim" if value else "não"
    return html.escape(str(value))


def to_html(ropa: Ropa) -> str:
    meta = ropa.meta
    status = "COMPLETO" if ropa.complete else "INCOMPLETO"
    libs = ", ".join(f"{name} {version or '?'}" for name, version in sorted(meta["libs"].items())) or "—"
    lines = [
        "<!DOCTYPE html>",
        '<html lang="pt-BR">',
        "<head>",
        '<meta charset="utf-8">',
        f"<title>{html.escape(meta['title'])}</title>",
        "<style>body{font-family:system-ui,sans-serif;margin:2rem}table{border-collapse:collapse;font-size:.85rem}"
        "th,td{border:1px solid #999;padding:.3rem;vertical-align:top}th{background:#eee}"
        ".aviso{border:2px solid #b00;padding:.5rem;margin:1rem 0}</style>",
        "</head>",
        "<body>",
        f"<h1>{html.escape(meta['title'])}</h1>",
        f'<p class="aviso"><strong>{html.escape(DRAFT_NOTICE)}</strong> {html.escape(LEGAL_NOTICE)}</p>',
        "<ul>",
        f"<li>Status: <strong>{status}</strong></li>",
        f"<li>Gerado em: {html.escape(meta['generated_at'])}</li>",
        f"<li>Libs: {html.escape(libs)}</li>",
        f"<li>Commit: {html.escape(meta['git_commit'] or 'fora de repositório git')}</li>",
        f"<li>DaedalusPy: {html.escape(meta['daedaluspy_version'])}</li>",
        "</ul>",
    ]
    if ropa.missing:
        lines.append("<h2>O que falta</h2>")
        lines.append("<ul>")
        lines.extend(f"<li>{html.escape(item)}</li>" for item in ropa.missing)
        lines.append("</ul>")
    lines.append(f"<h2>Operações ({len(ropa.rows)})</h2>")
    lines.append("<table>")
    lines.append("<tr>" + "".join(f"<th>{html.escape(title)}</th>" for _, title in FIELDS) + "</tr>")
    for row in ropa.rows:
        lines.append("<tr>" + "".join(f"<td>{_cell(row.get(name))}</td>" for name, _ in FIELDS) + "</tr>")
    lines.append("</table>")
    lines.append("</body>")
    lines.append("</html>")
    return "\n".join(lines) + "\n"


def to_parquet(ropa: Ropa) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    columns: Dict[str, Any] = {}
    for name, _ in FIELDS:
        values = [row.get(name) for row in ropa.rows]
        kind = pa.bool_() if name in ("dado_sensivel", "transferencia_internacional") else pa.string()
        columns[name] = pa.array(values, type=kind)
    columns["schema_version"] = pa.array([SCHEMA_VERSION] * len(ropa.rows), type=pa.string())
    columns["status"] = pa.array(["COMPLETO" if ropa.complete else "INCOMPLETO"] * len(ropa.rows), type=pa.string())
    table = pa.table(columns)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def write_ropa(ropa: Ropa, folder: Path) -> Dict[str, Path]:
    """Grava ``ropa.html``, ``ropa.parquet`` e ``ropa.json`` na pasta (cada um de forma atômica)."""
    folder = Path(folder)
    return {
        "html": write_atomic(folder / "ropa.html", to_html(ropa).encode("utf-8")),
        "parquet": write_atomic(folder / "ropa.parquet", to_parquet(ropa)),
        "json": write_json(folder / "ropa.json", ropa.to_dict()),
    }


__all__ = ["DRAFT_NOTICE", "FIELDS", "LEGAL_NOTICE", "Ropa", "build_ropa", "to_html", "to_parquet", "write_ropa"]
