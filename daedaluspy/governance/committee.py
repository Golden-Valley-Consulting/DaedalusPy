"""
O relatório do comitê de governança: uma página por reunião, com a situação de cada domínio e o que precisa de decisão.

Tudo sai do que os outros comandos já guardaram: o ``check``, a nota de qualidade, o ``audit lake``, os incidentes e o
RIPD. A evolução compara com o último snapshot do ``governance export`` anterior à data. Sem valor pessoal e sem nome de
pessoa: só papel, entidade e contagem.
"""
from __future__ import annotations

import html
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from daedaluspy.governance import records
from daedaluspy.governance.artifacts import artifacts_dir, read_json, safe_text
from daedaluspy.governance.quality import DIMENSIONS, FAILED, NOT_MEASURED, EntityScore, average
from daedaluspy.governance.roles import role_pair
from daedaluspy.lib_template.tools.text import plural

NO_DOMAIN = "sem domínio"
_TOP = 10


@dataclass
class DomainLine:
    """A situação de um domínio."""

    domain: str
    owner: Optional[str] = None
    entities: int = 0
    personal: int = 0
    score: Optional[float] = None
    score_before: Optional[float] = None
    failed: int = 0
    unmeasured: int = 0
    errors: int = 0
    errors_before: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class Decision:
    """Um assunto para o comitê: o que é, de quem e o próximo passo."""

    subject: str
    who: str
    action: str

    def to_dict(self) -> Dict[str, str]:
        return dict(self.__dict__)


@dataclass
class Committee:
    """O relatório montado."""

    day: date
    before: Optional[str]  # data do snapshot da comparação
    domains: List[DomainLine] = field(default_factory=list)
    decisions: List[Decision] = field(default_factory=list)
    scores: List[EntityScore] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)

    @property
    def score(self) -> Optional[float]:
        return average(self.scores)

    def to_dict(self) -> Dict[str, Any]:
        return {"date_reference": self.day.isoformat(), "compared_to": self.before, "score": self.score,
                "domains": [d.to_dict() for d in self.domains], "decisions": [d.to_dict() for d in self.decisions],
                "entities": [s.to_dict() for s in self.scores], "notes": self.notes}


def _snapshot(folder: Optional[Path], table: str, before: date) -> Tuple[Optional[str], List[Dict[str, Any]]]:
    """O último snapshot da tabela antes da data: ``(data, linhas)``."""
    if folder is None:
        return None, []
    import pyarrow.parquet as pq

    days = sorted(p.parent.name.split("=", 1)[1] for p in (folder / table).glob(f"snapshot_date=*/{table}.parquet"))
    older = [day for day in days if day < before.isoformat()]
    if not older:
        return None, []
    return older[-1], pq.ParquetFile(folder / table / f"snapshot_date={older[-1]}" / f"{table}.parquet").read().to_pylist()


def _privacy_decisions(root: Path, now: datetime, laws: Sequence[Any]) -> List[Decision]:
    """Incidentes abertos e relatórios de impacto pendentes, das pastas padrão."""
    found = []
    for path in sorted((root / "privacy" / "incidents").glob("*.json")):
        record = records.load_record(path)
        discovered = records.parse_moment((record or {}).get("ciencia_em"))
        if record is None or discovered is None:
            continue
        status = records.incident_status(record, records.incident_deadlines(laws, discovered), now)
        if status.overdue:
            found.append(Decision(f"Incidente {record['id']}: {'; '.join(status.overdue)}", "encarregado",
                                  "comunicar já e registrar o motivo da demora"))
        elif not status.complete:
            found.append(Decision(f"Incidente {record['id']} em aberto", "encarregado", f"faltam {len(status.missing)} resposta(s)"))
    for path in sorted((root / "privacy" / "ripd").glob("*.json")):
        record = records.load_record(path)
        if record is None:
            continue
        status = records.ripd_status(record)
        if not status.complete:
            what = "precisa de nova aprovação" if status.overdue else f"faltam {len(status.missing)} resposta(s)"
            found.append(Decision(f"Relatório de impacto {record['id']}", "encarregado", what))
    return found


def build_committee(manifest: Any, scores: Sequence[EntityScore], findings: Sequence[Any], day: date,
                    history: Optional[Path] = None, laws: Sequence[Any] = (), minimum: Optional[float] = None) -> Committee:
    """Monta o relatório. ``findings``: achados do check; ``history``: pasta do ``governance export``."""
    before, old_scores = _snapshot(history, "gov_quality_score", day)
    _, old_findings = _snapshot(history, "gov_policy_finding", day)
    report = Committee(day=day, before=before, scores=list(scores))
    infos = [i for i in manifest.entities if i.instance is not None]
    domain_of = {(i.lib, i.class_name): getattr(i.instance.domain, "name", None) or NO_DOMAIN for i in infos}
    wanted = {s.domain or NO_DOMAIN for s in scores}
    errors = [f for f in findings if f.severity == "error"]
    for name in sorted(wanted, key=lambda n: (n == NO_DOMAIN, n)):
        mine = [i for i in infos if domain_of[i.lib, i.class_name] == name]
        rated = [s for s in scores if (s.domain or NO_DOMAIN) == name]
        line = DomainLine(name, entities=len(rated), score=average(rated), failed=sum(s.status == FAILED for s in rated),
                          unmeasured=sum(s.status == NOT_MEASURED for s in rated))
        line.owner = next((role_pair(getattr(i.instance.domain, "owner", None))[0] for i in mine if i.instance.domain), None)
        line.personal = sum(any(getattr(c, "personal", None) is not None for c in i.instance.columns()) for i in mine)
        line.errors = sum(domain_of.get((f.lib, f.entity)) == name for f in errors)
        if before is not None:
            old = [r["score"] for r in old_scores if (r["domain"] or NO_DOMAIN) == name and r["dimension"] == "nota"
                   and r["score"] is not None]
            line.score_before = round(sum(old) / len(old), 1) if old else None
            line.errors_before = sum(r["severity"] == "error" and domain_of.get((r["lib"], r["entity"])) == name for r in old_findings)
        report.domains.append(line)
    owners = {line.domain: line.owner or "definir dono" for line in report.domains}
    report.decisions = _decisions(manifest, report, errors, owners, laws, minimum)
    if before is None:
        report.notes.append("Sem comparação: rode 'daedaluspy governance export --to <pasta>' a cada reunião e passe a pasta em --history.")
    if any(s.status == NOT_MEASURED for s in scores):
        report.notes.append("Entidade sem medição não entra na média. Meça com 'daedaluspy test <Entidade> --date <data>'.")
    return report


def _decisions(manifest: Any, report: Committee, errors: Sequence[Any], owners: Dict[str, str], laws: Sequence[Any],
               minimum: Optional[float]) -> List[Decision]:
    found = _privacy_decisions(Path(manifest.root), datetime.now().astimezone(), laws)
    for score in report.scores:
        who = owners.get(score.domain or NO_DOMAIN, "definir dono")
        if score.status == FAILED:
            more = f" e mais {len(score.failing) - 2}" if len(score.failing) > 2 else ""
            found.append(Decision(f"{score.entity} reprovada: {'; '.join(score.failing[:2])}{more}", who,
                                  "corrigir na origem ou rever a regra"))
        elif minimum is not None and score.score is not None and score.score < minimum:
            found.append(Decision(f"{score.entity} com nota {score.score:g}, abaixo de {minimum:g}", who, "definir plano de melhoria"))
    grouped: Dict[Tuple[str, str], List[Any]] = {}
    domains = {(i.lib, i.class_name): getattr(getattr(i.instance, "domain", None), "name", None) or NO_DOMAIN for i in manifest.entities}
    scope = {s.domain or NO_DOMAIN for s in report.scores}
    for finding in errors:
        name = domains.get((finding.lib, finding.entity), "projeto")
        if name in scope or name == "projeto":
            grouped.setdefault((finding.code, name), []).append(finding)
    for (code, name), items in sorted(grouped.items()):
        text = f"{code} em {len(items)} ponto(s) de {name}: {items[0].message}"
        found.append(Decision(str(safe_text(text)), owners.get(name, "engenharia de dados"), str(safe_text(items[0].fix) or "ver daedaluspy check")))
    orphans = [s.entity for s in report.scores if s.domain is None]
    if orphans:
        found.append(Decision(f"{len(orphans)} entidade(s) sem dono: {', '.join(orphans[:5])}{'...' if len(orphans) > 5 else ''}", "comitê",
                              "escolher o domínio que responde por elas"))
    drift = read_json(artifacts_dir(manifest.root) / "audit_lake.json") or {}
    wrong = [f for f in drift.get("findings", []) if f.get("severity") == "error"]
    if wrong:
        found.append(Decision(f"O lake diverge do código em {len(wrong)} ponto(s)", "engenharia de dados", "ver daedaluspy audit lake"))
    return found


# ---------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------
_STYLE = """
:root{--ink:#1b2430;--soft:#5b6675;--line:#d9dee5;--back:#fff;--mark:#f3f5f8;--bad:#a3261b;--good:#1c6b3c}
@media (prefers-color-scheme:dark){:root{--ink:#e8ecf1;--soft:#a5afbc;--line:#38414d;--back:#151a21;--mark:#1f262f;--bad:#ff9a8d;--good:#7fd6a0}}
body{font:16px/1.5 system-ui,sans-serif;color:var(--ink);background:var(--back);margin:0 auto;padding:2rem 1.25rem;max-width:68rem}
h1{font-size:1.6rem;margin:0}h2{font-size:1.15rem;margin:2.2rem 0 .6rem}p{margin:.4rem 0}.soft{color:var(--soft)}
.lead{font-size:1.1rem;margin:1.2rem 0}.wrap{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:.92rem}
th,td{text-align:left;padding:.5rem .7rem;border-bottom:1px solid var(--line);vertical-align:top}th{background:var(--mark)}
td.n,th.n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}.bad{color:var(--bad)}.good{color:var(--good)}
@media print{body{max-width:none;padding:0}}
"""


def _number(value: Optional[float]) -> str:
    return "sem medição" if value is None else f"{value:.1f}".replace(".", ",")


def _change(now: Optional[float], before: Optional[float], better_up: bool) -> str:
    """A variação com sinal e palavra: a cor nunca é a única pista."""
    if now is None or before is None:
        return ""
    delta = round(now - before, 1)
    if not delta:
        return ' <span class="soft">(igual)</span>'
    good = (delta > 0) == better_up
    return f' <span class="{"good" if good else "bad"}">({"melhorou" if good else "piorou"} {f"{abs(delta):g}".replace(".", ",")})</span>'


def _headline(report: Committee) -> str:
    failed = sum(s.status == FAILED for s in report.scores)
    measured = sum(s.status != NOT_MEASURED for s in report.scores)
    if not measured:
        first = "Nenhuma entidade foi medida ainda."
    else:
        first = (f"A nota média é {_number(report.score)} de 100. Há medição em {measured} de {plural(len(report.scores), 'entidade')}. "
                 + (f"{failed} {'está reprovada' if failed == 1 else 'estão reprovadas'}." if failed else "Nenhuma está reprovada."))
    count = len(report.decisions)
    return f"{first} " + ("Não há assunto para decidir." if not count else
                          f"{count} {'assunto precisa' if count == 1 else 'assuntos precisam'} de decisão.")


def to_html(report: Committee, organization: Optional[str] = None) -> str:
    def text(value: Any) -> str:
        return html.escape(str(value))

    title = "Relatório do comitê de governança de dados"
    out = ["<!DOCTYPE html>", '<html lang="pt-BR">', "<head>", '<meta charset="utf-8">',
           '<meta name="viewport" content="width=device-width, initial-scale=1">', f"<title>{title}</title>",
           f"<style>{_STYLE}</style>", "</head>", "<body>", f"<h1>{title}</h1>",
           f'<p class="soft">{text(organization + " · ") if organization else ""}{report.day:%d/%m/%Y}'
           + (f" · comparado com {date.fromisoformat(report.before):%d/%m/%Y}" if report.before else "") + "</p>",
           f'<p class="lead">{text(_headline(report))}</p>', "<h2>Para decidir</h2>"]
    if report.decisions:
        out.append('<div class="wrap"><table><tr><th scope="col">Assunto</th><th scope="col">Responsável</th><th scope="col">Próximo passo</th></tr>')
        out += [f"<tr><td>{text(d.subject)}</td><td>{text(d.who)}</td><td>{text(d.action)}</td></tr>" for d in report.decisions[:_TOP]]
        out.append("</table></div>")
        if len(report.decisions) > _TOP:
            out.append(f'<p class="soft">Mais {len(report.decisions) - _TOP} no JSON ao lado deste arquivo.</p>')
    else:
        out.append("<p>Nada pendente.</p>")
    out.append('<h2>Domínios</h2><div class="wrap"><table><tr><th scope="col">Domínio</th><th scope="col">Dono</th>'
               '<th scope="col" class="n">Entidades</th><th scope="col" class="n">Com dado pessoal</th><th scope="col" class="n">Nota</th>'
               '<th scope="col" class="n">Reprovadas</th><th scope="col" class="n">Sem medição</th><th scope="col" class="n">Erros do check</th></tr>')
    for d in report.domains:
        out.append(f'<tr><td>{text(d.domain)}</td><td>{text(d.owner or "definir")}</td><td class="n">{d.entities}</td>'
                   f'<td class="n">{d.personal}</td><td class="n">{_number(d.score)}{_change(d.score, d.score_before, True)}</td>'
                   f'<td class="n">{d.failed}</td><td class="n">{d.unmeasured}</td>'
                   f'<td class="n">{d.errors}{_change(d.errors, d.errors_before, False)}</td></tr>')
    out.append('</table></div><h2>Qualidade por entidade</h2><div class="wrap"><table><tr><th scope="col">Entidade</th><th scope="col">Situação</th>'
               '<th scope="col" class="n">Nota</th>' + "".join(f'<th scope="col" class="n">{d.capitalize()}</th>' for d in DIMENSIONS)
               + '<th scope="col">Dado de</th></tr>')
    for s in sorted(report.scores, key=lambda s: (s.status != FAILED, s.score is None, s.score or 0, s.entity)):
        kind = ' class="bad"' if s.status == FAILED else ""
        cells = "".join(f'<td class="n">{"—" if s.dimensions[d] is None else _number(s.dimensions[d])}</td>' for d in DIMENSIONS)
        out.append(f'<tr><td>{text(s.entity)}</td><td{kind}>{text(s.status)}</td><td class="n">{_number(s.score)}</td>{cells}'
                   f'<td>{text(s.date_reference or "—")}</td></tr>')
    out.append("</table></div>")
    out.append('<h2>Como ler</h2><p>Cada regra vale a parte das linhas que passaram. A nota da dimensão é a média das regras dela, e a da entidade, '
               "a média das dimensões com regra. Regra obrigatória que falha reprova a entidade, com qualquer nota. O traço (—) marca a dimensão que nenhuma regra mediu.</p>")
    out += [f'<p class="soft">{text(note)}</p>' for note in report.notes]
    return "\n".join([*out, "</body>", "</html>"]) + "\n"


__all__ = ["Committee", "Decision", "DomainLine", "build_committee", "to_html"]
