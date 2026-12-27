"""
Os dois registros de privacidade que dependem de gente: incidente de segurança e relatório de impacto (RIPD).

Cada um é um JSON que a equipe versiona no git, com duas partes: ``dados`` (ou ``tratamento``), que sai do código, e
``respostas``, que alguém preenche e o comando nunca apaga. O Markdown ao lado é gerado do JSON a cada execução.
O comando diz o que falta e o que venceu; quem decide é o encarregado.

- Incidente. LGPD, art. 48, e Regulamento de Comunicação de Incidente (Resolução CD/ANPD nº 15/2024): 3 dias úteis
  para a ANPD e para os titulares, e registro guardado por 5 anos. GDPR, Art. 33: 72 horas para a autoridade.
- RIPD. LGPD, art. 5º, XVII, e art. 38; GDPR, Art. 35.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from daedaluspy._validation import DaedalusError
from daedaluspy.governance.artifacts import write_atomic, write_json
from daedaluspy.governance.ropa import DRAFT_NOTICE, LEGAL_NOTICE
from daedaluspy.lib_template.tools.logger.redact import scrub_text

SCHEMA_VERSION = "1"
_LEVELS = ("baixa", "média", "alta")


# ---------------------------------------------------------------------------
# apoio
# ---------------------------------------------------------------------------
def _bad(path: Path, what: str, fix: str) -> DaedalusError:
    return DaedalusError(f"{path.name}: {what}.", exit_code=3, where=str(path), fix=fix,
                         not_done="Nada foi gravado.", code="PRIVACY_RECORD")


def load_record(path: Path) -> Optional[Dict[str, Any]]:
    """O registro já preenchido, ou ``None``. JSON quebrado ou com dado pessoal para com erro, sem mostrar o valor."""
    if not path.is_file():
        return None
    try:
        record = json.loads(path.read_text(encoding="utf-8-sig"))
    except ValueError as exc:
        raise _bad(path, f"não é um JSON válido (linha {getattr(exc, 'lineno', '?')})", "corrija a linha e rode de novo") from None
    if not isinstance(record, dict) or not isinstance(record.get("respostas"), dict):
        raise _bad(path, "sem a parte 'respostas'", "recupere o arquivo pelo git")
    for where, text in _texts(record["respostas"], "respostas"):
        if scrub_text(text) != text:
            raise _bad(path, f"{where} parece ter dado pessoal ou segredo", "descreva sem CPF, e-mail, telefone ou senha")
    return record


def _texts(value: Any, where: str) -> Iterable[Tuple[str, str]]:
    if isinstance(value, str):
        yield where, value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from _texts(item, f"{where}.{key}")
    elif isinstance(value, list):
        for position, item in enumerate(value, 1):
            yield from _texts(item, f"{where}[{position}]")


def _blank(value: Any) -> bool:
    return value is None or value == [] or (isinstance(value, str) and not value.strip())


def merge_answers(template: Mapping[str, Any], found: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """As respostas de antes, mais as perguntas que ainda não existiam."""
    return {**template, **(found or {})}


def parse_moment(text: Any) -> Optional[datetime]:
    """``AAAA-MM-DD`` ou ``AAAA-MM-DDTHH:MM``, com ou sem fuso (sem: o da máquina). ``None`` se não é data."""
    try:
        return datetime.fromisoformat(str(text).strip().replace("Z", "+00:00")).astimezone()
    except (ValueError, OSError, OverflowError):
        return None


def _cell(value: Any) -> str:
    if isinstance(value, bool):
        return "sim" if value else "não"
    if _blank(value):
        return "**a preencher**"
    return str(value).replace("|", "\\|").replace("\n", "<br>")


def _table(titles: Sequence[str], rows: Iterable[Sequence[Any]]) -> List[str]:
    lines = ["| " + " | ".join(titles) + " |", "|" + " --- |" * len(titles)]
    return [*lines, *("| " + " | ".join(_cell(v) for v in row) + " |" for row in rows), ""]


def treatment(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """As linhas do ROPA resumidas por entidade: o que é tratado, de quem, para quê e com quem é dividido."""
    grouped: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for row in rows:
        entry = grouped.setdefault((row["lib"], row["entidade"]), {
            "lib": row["lib"], "entidade": row["entidade"], "camada": row["camada"], "dominio": row["dominio"],
            "titulares": row["categorias_titulares"], "retencao": row["retencao"], "consumidores": row["consumidores"],
            **{name: set() for name in ("colunas", "categorias", "sensiveis", "finalidades", "bases", "compartilhamento",
                                        "transferencia", "protecao")},
        })
        entry["colunas"].add(row["coluna"])
        entry["categorias"].add(row["categoria_dado"])
        entry["protecao"].add(row["mascara"])
        entry["compartilhamento"].add(row["compartilhamento"])
        if row["dado_sensivel"]:
            entry["sensiveis"].add(row["coluna"])
        if row["finalidade"]:
            entry["finalidades"].add(row["finalidade"])
        if row["base_legal"]:
            entry["bases"].add(f"{row['lei']}: {row['base_legal']} ({row['artigo'] or 'sem artigo'})")
        if row["transferencia_internacional"]:
            entry["transferencia"].add(row["lei"])
    return [{k: sorted(str(v) for v in value) if isinstance(value, set) else value for k, value in entry.items()}
            for _, entry in sorted(grouped.items())]


def fingerprint(value: Any) -> str:
    """Doze letras que mudam quando o tratamento declarado no código muda."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:12]


def _join(items: Any) -> str:
    return ", ".join(items) if items else "nenhum"


def _treatment_lines(entries: Sequence[Mapping[str, Any]]) -> List[str]:
    return _table(
        ("Entidade", "Titulares", "Colunas pessoais", "Sensíveis", "Finalidade", "Base legal", "Compartilhamento", "Guarda"),
        ((f"{e['entidade']} ({e['camada']})", e["titulares"], _join(e["colunas"]), _join(e["sensiveis"]),
          "; ".join(e["finalidades"]), "; ".join(e["bases"]), "; ".join(e["compartilhamento"]), e["retencao"]) for e in entries))


# ---------------------------------------------------------------------------
# incidente
# ---------------------------------------------------------------------------
INCIDENT_ANSWERS: Dict[str, Any] = {
    "descricao": None, "ocorrido_em": None, "causa": None, "titulares_afetados": None, "medidas_de_seguranca_antes": None,
    "medidas_tomadas": None, "riscos_aos_titulares": None, "risco_relevante": None, "justificativa_do_risco": None,
    "comunicado_autoridade_em": None, "comunicado_titulares_em": None, "motivo_da_demora": None, "encerrado_em": None,
}
_INCIDENT_LABELS = {
    "descricao": "O que aconteceu", "ocorrido_em": "Quando aconteceu", "causa": "Causa",
    "titulares_afetados": "Titulares afetados (quantidade)", "medidas_de_seguranca_antes": "Proteção que já existia",
    "medidas_tomadas": "Medidas tomadas", "riscos_aos_titulares": "Riscos aos titulares",
    "risco_relevante": "Pode causar risco ou dano relevante?", "justificativa_do_risco": "Por quê",
    "comunicado_autoridade_em": "Comunicado à autoridade em", "comunicado_titulares_em": "Comunicado aos titulares em",
    "motivo_da_demora": "Motivo da demora", "encerrado_em": "Encerrado em",
}
_DATES = ("ocorrido_em", "comunicado_autoridade_em", "comunicado_titulares_em", "encerrado_em")


@dataclass(frozen=True)
class Deadline:
    """Um prazo de comunicação: a lei, para quem, até quando e o campo da resposta."""

    law: str
    to: str
    until: Optional[datetime]
    answer: str
    source: str

    def to_dict(self) -> Dict[str, Any]:
        return {"lei": self.law, "para": self.to, "ate": None if self.until is None else self.until.isoformat(timespec="minutes"),
                "fonte": self.source}


def business_days_after(moment: datetime, days: int) -> datetime:
    """O fim do enésimo dia útil depois do dia de ``moment``. Feriado não é descontado: o prazo sai mais curto, nunca mais longo."""
    day: date = moment.date()
    while days:
        day += timedelta(days=1)
        days -= day.weekday() < 5
    return datetime.combine(day, time(23, 59)).astimezone()


def incident_deadlines(laws: Sequence[Any], discovered: datetime) -> List[Deadline]:
    """Os prazos das leis da empresa. Lei que não está aqui sai sem data, para alguém conferir."""
    found: List[Deadline] = []
    for law in laws:
        names = {cls.__name__ for cls in law.__mro__}
        if "LGPD" in names:
            until, source = business_days_after(discovered, 3), "Resolução CD/ANPD nº 15/2024: 3 dias úteis"
            found.append(Deadline(law.code(), "ANPD", until, "comunicado_autoridade_em", source))
            found.append(Deadline(law.code(), "titulares", until, "comunicado_titulares_em", source))
        elif "GDPR" in names:
            found.append(Deadline(law.code(), "autoridade", discovered + timedelta(hours=72), "comunicado_autoridade_em",
                                  "Art. 33(1): 72 horas"))
            found.append(Deadline(law.code(), "titulares", None, "comunicado_titulares_em",
                                  "Art. 34: sem demora, quando o risco é alto"))
        else:
            found.append(Deadline(law.code(), "autoridade e titulares", None, "comunicado_autoridade_em",
                                  "prazo não cadastrado aqui: confira na lei"))
    return found


@dataclass
class RecordStatus:
    """O estado de um registro: o que falta e o que venceu."""

    missing: List[str] = field(default_factory=list)
    overdue: List[str] = field(default_factory=list)

    @property
    def complete(self) -> bool:
        return not self.missing and not self.overdue


def incident_status(record: Mapping[str, Any], deadlines: Sequence[Deadline], now: datetime) -> RecordStatus:
    answers = record["respostas"]
    status = RecordStatus()
    discovered = parse_moment(record.get("ciencia_em"))
    for name in _DATES:
        moment = None if _blank(answers.get(name)) else parse_moment(answers[name])
        if not _blank(answers.get(name)) and moment is None:
            status.missing.append(f"{name}: use AAAA-MM-DDTHH:MM")
        elif moment is not None and moment > now:
            status.missing.append(f"{name}: está no futuro")
        elif moment is not None and name.startswith("comunicado") and discovered is not None and moment.date() < discovered.date():
            status.missing.append(f"{name}: é antes da ciência do incidente")
    relevant = answers.get("risco_relevante")
    if relevant not in (None, True, False):
        status.missing.append("risco_relevante: use true ou false")
    affected = answers.get("titulares_afetados")
    if affected is not None and (isinstance(affected, bool) or not isinstance(affected, int) or affected < 0):
        status.missing.append("titulares_afetados: use um número")
    needed = ["descricao", "ocorrido_em", "causa", "titulares_afetados", "medidas_de_seguranca_antes", "medidas_tomadas",
              "riscos_aos_titulares", "risco_relevante", "justificativa_do_risco"]
    if relevant is not False:  # sem decisão o prazo corre: o silêncio não para o relógio
        for deadline in deadlines:
            sent = parse_moment(answers.get(deadline.answer))
            if deadline.answer not in needed:
                needed.append(deadline.answer)
            if deadline.until is None:
                continue
            if sent is None and now > deadline.until:
                status.overdue.append(f"{deadline.law}: comunicar {deadline.to} venceu em {deadline.until:%d/%m/%Y %H:%M}")
            elif sent is not None and sent > deadline.until and "motivo_da_demora" not in needed:
                needed.append("motivo_da_demora")
    status.missing.extend(f"{name}: {_INCIDENT_LABELS[name]}" for name in (*needed, "encerrado_em") if _blank(answers.get(name)))
    return status


def new_incident(number: str, discovered: datetime, entries: Sequence[Mapping[str, Any]],
                 found: Optional[Mapping[str, Any]], meta: Mapping[str, Any]) -> Dict[str, Any]:
    return {"tipo": "incidente", "versao_do_formato": SCHEMA_VERSION, "id": number,
            "ciencia_em": discovered.isoformat(timespec="minutes"), "gerado_do_commit": meta.get("git_commit"),
            "dados": list(entries), "respostas": merge_answers(INCIDENT_ANSWERS, None if found is None else found["respostas"])}


def incident_markdown(record: Mapping[str, Any], deadlines: Sequence[Deadline], status: RecordStatus) -> str:
    answers = record["respostas"]
    state = "PRAZO VENCIDO" if status.overdue else "COMPLETO" if status.complete else "EM ABERTO"
    lines = [f"# Incidente {record['id']}", "", f"> {DRAFT_NOTICE} {LEGAL_NOTICE}", "", f"- Situação: **{state}**",
             f"- Ciência do incidente: {record['ciencia_em']}", "- Guarde este registro por pelo menos 5 anos (LGPD).", "",
             "## Prazos", ""]
    lines += _table(("Lei", "Comunicar", "Até", "Fonte", "Feito em"),
                    ((d.law, d.to, f"{d.until:%d/%m/%Y %H:%M}" if d.until else "confira", d.source, answers.get(d.answer) or "não")
                     for d in deadlines))
    if not deadlines:
        lines += ["Nenhuma lei declarada em `governance/organization.py`.", ""]
    lines += ["Dia útil sem descontar feriado: o prazo pode ser um pouco maior, nunca menor.", "", "## Dados envolvidos", ""]
    lines += _treatment_lines(record["dados"])
    lines += _table(("Entidade", "Também chega em"), ((e["entidade"], e["consumidores"] or "nenhum") for e in record["dados"]))
    lines += ["## Respostas", "", *_table(("Pergunta", "Resposta"), ((_INCIDENT_LABELS.get(k, k), v) for k, v in answers.items()
                                                                     if k != "motivo_da_demora" or v))]
    return "\n".join([*lines, *_pending(status)]) + "\n"


def _pending(status: RecordStatus) -> List[str]:
    if status.complete:
        return []
    return ["## O que falta", "", *(f"- **{item}**" for item in status.overdue), *(f"- {item}" for item in status.missing)]


# ---------------------------------------------------------------------------
# RIPD
# ---------------------------------------------------------------------------
RIPD_ANSWERS: Dict[str, Any] = {
    "descricao_do_tratamento": None, "metodologia_de_coleta": None, "necessidade_e_proporcionalidade": None,
    "partes_consultadas": None,
    "riscos": [{"risco": None, "probabilidade": None, "impacto": None, "medidas": None, "risco_residual": None}],
    "parecer_do_encarregado": None, "aprovado_por_papel": None, "aprovado_em": None, "versao_aprovada": None,
}
_RIPD_LABELS = {
    "descricao_do_tratamento": "Descrição do tratamento", "metodologia_de_coleta": "Como o dado é coletado",
    "necessidade_e_proporcionalidade": "Necessidade e proporcionalidade", "partes_consultadas": "Partes consultadas",
    "parecer_do_encarregado": "Parecer do encarregado", "aprovado_por_papel": "Aprovado por (papel, sem nome)",
    "aprovado_em": "Aprovado em", "versao_aprovada": "Versão do tratamento aprovada",
}


def attention_points(entries: Sequence[Mapping[str, Any]], minors: Iterable[str] = ()) -> List[str]:
    """O que no código costuma pedir mais cuidado. Não é a lista de riscos: essa é de quem preenche."""
    children = set(minors)
    points = []
    for entry in entries:
        name = entry["entidade"]
        if entry["sensiveis"]:
            points.append(f"{name}: dado sensível em {_join(entry['sensiveis'])}")
        if name in children:
            points.append(f"{name}: dado de crianças ou adolescentes")
        if entry["transferencia"]:
            points.append(f"{name}: transferência internacional ({_join(entry['transferencia'])})")
        if entry["compartilhamento"] != ["não compartilhado"]:
            points.append(f"{name}: compartilhado com {'; '.join(c for c in entry['compartilhamento'] if c != 'não compartilhado')}")
        if not entry["retencao"]:
            points.append(f"{name}: sem prazo de guarda")
        if not entry["bases"]:
            points.append(f"{name}: sem base legal declarada")
    return points


def new_ripd(name: str, entries: Sequence[Mapping[str, Any]], points: Sequence[str], found: Optional[Mapping[str, Any]],
             meta: Mapping[str, Any]) -> Dict[str, Any]:
    return {"tipo": "ripd", "versao_do_formato": SCHEMA_VERSION, "id": name, "gerado_do_commit": meta.get("git_commit"),
            "versao_do_tratamento": fingerprint([entries, list(points)]), "tratamento": list(entries), "pontos_de_atencao": list(points),
            "respostas": merge_answers(RIPD_ANSWERS, None if found is None else found["respostas"])}


def ripd_status(record: Mapping[str, Any]) -> RecordStatus:
    answers = record["respostas"]
    status = RecordStatus()
    status.missing.extend(f"{name}: {label}" for name, label in _RIPD_LABELS.items() if _blank(answers.get(name)))
    risks = answers.get("riscos")
    if not isinstance(risks, list) or not risks:
        status.missing.append("riscos: liste ao menos um")
        risks = []
    for number, risk in enumerate(risks, 1):
        if not isinstance(risk, dict):
            status.missing.append(f"riscos[{number}]: use os campos risco, probabilidade, impacto, medidas e risco_residual")
            continue
        for name in ("risco", "medidas"):
            if _blank(risk.get(name)):
                status.missing.append(f"riscos[{number}].{name}")
        for name in ("probabilidade", "impacto", "risco_residual"):
            if risk.get(name) not in _LEVELS:
                status.missing.append(f"riscos[{number}].{name}: use {', '.join(_LEVELS)}")
    if not _blank(answers.get("aprovado_em")) and parse_moment(answers["aprovado_em"]) is None:
        status.missing.append("aprovado_em: use AAAA-MM-DD")
    approved = answers.get("versao_aprovada")
    if not _blank(approved) and approved != record["versao_do_tratamento"]:
        status.overdue.append(f"o tratamento mudou no código desde a aprovação ({approved} → {record['versao_do_tratamento']}): "
                              "revise e aprove de novo")
    return status


def ripd_markdown(record: Mapping[str, Any], status: RecordStatus) -> str:
    answers = record["respostas"]
    state = "REVISAR" if status.overdue else "COMPLETO" if status.complete else "INCOMPLETO"
    lines = [f"# Relatório de impacto à proteção de dados: {record['id']}", "", f"> {DRAFT_NOTICE} {LEGAL_NOTICE}", "",
             f"- Situação: **{state}**", f"- Versão do tratamento: `{record['versao_do_tratamento']}`",
             "- LGPD, art. 5º, XVII, e art. 38; GDPR, Art. 35", "", "## O que é tratado", "", *_treatment_lines(record["tratamento"]),
             "## Pontos de atenção achados no código", "", *(f"- {p}" for p in record["pontos_de_atencao"] or ["nenhum"]), "",
             "## Análise", "", *_table(("Pergunta", "Resposta"), ((label, answers.get(name)) for name, label in _RIPD_LABELS.items())),
             "## Riscos e medidas", ""]
    risks = answers.get("riscos")
    lines += _table(("Risco", "Probabilidade", "Impacto", "Medidas", "Risco residual"),
                    ([r.get(k) for k in ("risco", "probabilidade", "impacto", "medidas", "risco_residual")]
                     for r in (risks if isinstance(risks, list) else []) if isinstance(r, dict)))
    return "\n".join([*lines, *_pending(status)]) + "\n"


def write_record(folder: Path, record: Mapping[str, Any], markdown: str) -> Dict[str, Path]:
    return {"json": write_json(folder / f"{record['id']}.json", dict(record)),
            "md": write_atomic(folder / f"{record['id']}.md", markdown.encode("utf-8"))}


__all__ = [
    "Deadline", "RecordStatus", "attention_points", "business_days_after", "fingerprint", "incident_deadlines", "incident_markdown",
    "incident_status", "load_record", "new_incident", "new_ripd", "parse_moment", "ripd_markdown", "ripd_status", "treatment",
    "write_record",
]
