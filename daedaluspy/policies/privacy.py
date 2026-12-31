"""
Políticas nativas de privacidade (PRIV-01 a PRIV-10), rodadas pelo ``daedaluspy check``.
Valem para qualquer lei: artigos, categorias sensíveis e bases vêm das leis que a empresa declarou
em ``Organization(laws=...)``. Todas são erro: barram o merge. Isto é desenho técnico, não parecer jurídico.

| Código | Regra |
|---|---|
| PRIV-01 | Coluna pessoal sem finalidade, ou com ``Category.TODO`` (decisão pendente) |
| PRIV-02 | Finalidade sem o registro que a base exige (``Evidence``): consentimento, teste de balanceamento, opt-out |
| PRIV-03 | Dado sensível sem base que a lei aceite para ele (ou base só de dado sensível em dado comum) |
| PRIV-04 | Dado de crianças e adolescentes sem ``best_interest``, quando a lei trata deles |
| PRIV-05 | Entidade com dado pessoal sem ``subject_key`` que permita achar o titular, ou id pessoal aberto em outra entidade |
| PRIV-06 | Entidade com dado pessoal sem ``retention`` aplicável |
| PRIV-07 | Código versionado que lê o lake sem passar pela entidade (contorna a máscara) |
| PRIV-08 | Finalidade ou marca de dado pessoal que não viaja na linhagem |
| PRIV-09 | CPF, e-mail, telefone ou identificador declarado (``rules.identifier``) real em arquivo versionado |
| PRIV-10 | Dado pessoal sem lei declarada, ou finalidade sem base numa lei que se aplica |

Na PRIV-07 e na PRIV-09, pasta ou arquivo que a varredura não conseguiu ler (sem
permissão, acima de 5 MB, notebook inválido) vira aviso "não conferido" com o
caminho: o portão nunca fica cego em silêncio.
"""
from __future__ import annotations

from typing import Any, Dict, List, Set, Tuple

from daedaluspy.governance import scan
from daedaluspy.governance.project import entities, entity_laws, lib_module, organization, relative
from daedaluspy.policies.base import ERROR, WARN, Finding, Policy
from daedaluspy.policies.gov import EntityPolicy


def _personal(info: Any) -> Dict[str, Any]:
    return {str(c): c.personal for c in info.instance.columns() if getattr(c, "personal", None) is not None}


def _purpose_label(purpose: Any) -> str:
    return str(getattr(purpose, "code", None) or purpose.description)


def _all_purposes(manifest: Any) -> List[Tuple[Any, Any, str]]:
    """``(purpose, entidade, coluna)`` de cada finalidade usada, sem repetir a mesma finalidade."""
    seen: Dict[int, Tuple[Any, Any, str]] = {}
    for info in entities(manifest):
        for column, personal in _personal(info).items():
            for purpose in personal.purposes:
                seen.setdefault(id(purpose), (purpose, info, column))
    return list(seen.values())


class PurposeDeclared(EntityPolicy):
    code = "PRIV-01"
    severity = ERROR
    description = "Toda coluna pessoal tem categoria decidida e pelo menos uma finalidade."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            for column, personal in _personal(info).items():
                if personal.category.value == "todo":
                    findings.append(self.at(
                        manifest, info, "coluna pessoal com Category.TODO: decida a categoria e a finalidade", column,
                        fix="Personal(Category.<CATEGORIA>, purposes=[Purposes.<FINALIDADE>]); valide com o encarregado",
                    ))
                elif not personal.purposes:
                    findings.append(self.at(
                        manifest, info, "coluna pessoal sem finalidade", column,
                        fix="Personal(..., purposes=[Purposes.<FINALIDADE>]), declarada em governance/purposes.py",
                    ))
                for purpose in personal.purposes:
                    if getattr(purpose, "registry", None) != "Purposes":
                        findings.append(self.at(
                            manifest, info, f"finalidade '{purpose.description}' declarada fora de governance/purposes.py",
                            column, fix="declare a finalidade em Purposes e use Purposes.<NOME>",
                        ))
        return findings


# O que falta em cada Evidence (pelo valor, que é o campo do Purpose): (mensagem, exemplo de correção)
_EVIDENCE = {
    "consent": ("sem dizer onde o aceite está guardado", 'consent=ConsentRef("EntidadeDoAceite", purpose_code="...")'),
    "balancing_test": ("sem referência ao teste de balanceamento", 'balancing_test="LIA-2026-01: documento do teste"'),
    "opt_out": ("sem dizer onde o pedido de saída (opt-out) é atendido", 'opt_out="onde o titular pede para sair"'),
}


class BasisEvidence(Policy):
    code = "PRIV-02"
    severity = ERROR
    description = "Finalidade com o registro que a base legal exige (aceite, teste de balanceamento, opt-out)."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for purpose, info, column in _all_purposes(manifest):
            missing: Dict[str, List[str]] = {}
            for basis in purpose.legal_bases:
                for evidence in basis.requires:
                    if not getattr(purpose, evidence.value, None):
                        missing.setdefault(evidence.value, []).append(basis.label)
            for name, bases in missing.items():
                problem, example = _EVIDENCE[name]
                findings.append(self.finding(
                    f"finalidade '{_purpose_label(purpose)}' em {', '.join(bases)} {problem}",
                    lib=info.lib, entity=info.class_name, column=column,
                    fix=f"Purpose(..., {example}) em governance/purposes.py",
                ))
        return findings


class SensitiveBasis(EntityPolicy):
    code = "PRIV-03"
    severity = ERROR
    description = "Dado sensível só com base que a lei prevê para ele; dado comum não usa base exclusiva de dado sensível."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            for column, personal in _personal(info).items():
                for purpose in personal.purposes:
                    for law in entity_laws(manifest, info):
                        bases = purpose.bases_for(law)
                        if bases:  # sem base nesta lei: PRIV-10
                            findings.extend(self._check(manifest, info, column, personal, purpose, law, bases))
        return findings

    def _check(self, manifest: Any, info: Any, column: str, personal: Any, purpose: Any, law: Any,
               bases: Tuple[Any, ...]) -> List[Finding]:
        used = ", ".join(basis.label for basis in bases)
        label = _purpose_label(purpose)
        sensitive = law.is_sensitive(personal.category)
        found = []
        if sensitive and not any(basis.sensitive_article for basis in bases):
            accepted = ", ".join(basis.label for basis in law.bases() if basis.sensitive_article)
            found.append(self.at(
                manifest, info, f"dado sensível ({law.code()}) com base que a lei não aceita para ele: {used} "
                f"(finalidade '{label}')", column, fix=f"use uma destas bases: {accepted}",
            ))
        if (not sensitive or law.sensitive_adds_to_basis) and not any(basis.article for basis in bases):
            common = ", ".join(basis.label for basis in law.bases() if basis.article)
            what = "e falta a base comum" if sensitive else "e a coluna não é sensível"
            found.append(self.at(
                manifest, info, f"base só para dado sensível: {used}, {what} (finalidade '{label}')", column,
                fix=f"use também uma destas bases: {common}" if sensitive else f"use uma destas bases: {common}; ou corrija a categoria",
            ))
        return found


class MinorsBestInterest(EntityPolicy):
    code = "PRIV-04"
    severity = ERROR
    description = "Dado de crianças e adolescentes declara como protege o menor, quando a lei trata deles."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            subjects = info.instance.subjects
            items = (subjects,) if not isinstance(subjects, (tuple, list, set, frozenset)) else tuple(subjects)
            if not any(getattr(s, "name", None) == "MINORS" for s in items if s is not None):
                continue
            articles = [f"{law.code()}, {law.minors_article}" for law in entity_laws(manifest, info) if law.minors_article]
            if articles and not (getattr(info.instance, "best_interest", None) or "").strip():
                findings.append(self.at(
                    manifest, info, f"dado de crianças e adolescentes sem best_interest ({'; '.join(articles)})",
                    attr="best_interest",
                    fix='self.best_interest = "como o tratamento protege o menor; revisado pelo encarregado"',
                ))
        return findings


class SubjectKey(EntityPolicy):
    code = "PRIV-05"
    severity = ERROR
    description = "Entidade com dado pessoal declara subject_key que permite achar o titular."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            personal = _personal(info)
            for column in info.instance.columns():
                owner = getattr(column, "references", None)
                if owner is not None and str(column) not in personal and getattr(owner, "personal", None) is not None:
                    findings.append(self.at(
                        manifest, info, f"'{column}' aponta para {owner.entity_name}.{owner}, que é pessoal, mas não é pessoal "
                        "aqui: a busca do titular não acha estas linhas", str(column),
                        fix="marque a coluna com personal=Personal(...), com a mesma categoria e as mesmas finalidades",
                    ))
            if not personal:
                continue
            key = info.instance.subject_key
            if key is None:
                findings.append(self.at(
                    manifest, info, "entidade com dado pessoal sem subject_key", attr="subject_key",
                    fix="self.subject_key = self.Columns.<COLUNA QUE IDENTIFICA O TITULAR> (ex.: CPF, ou o id com references)",
                ))
                continue
            info_key = personal.get(str(key))
            if info_key is not None and info_key.effective_mask.value != "hmac":
                findings.append(self.at(
                    manifest, info, f"subject_key '{key}' com máscara {info_key.effective_mask.value}: o titular não é achado",
                    str(key), fix="use HMAC (padrão) na coluna do subject_key",
                ))
            if info_key is None:
                column = next((c for c in info.instance.columns() if str(c) == str(key)), None)
                if column is None or getattr(column, "references", None) is None:
                    findings.append(self.at(
                        manifest, info, f"subject_key '{key}' não é pessoal e não aponta references para quem é",
                        str(key), fix=(
                            "se a entidade é a dona do id, marque-o com personal=Personal(Category.IDENTIFIER, "
                            "purposes=[...]); se o id é de outra entidade, use references=<Entidade>.Columns.<ID>"
                        ),
                    ))
        return findings


class RetentionDeclared(EntityPolicy):
    code = "PRIV-06"
    severity = ERROR
    description = "Entidade com dado pessoal declara retention aplicável."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            if not _personal(info):
                continue
            retention = info.instance.retention
            if retention is None:
                findings.append(self.at(
                    manifest, info, "entidade com dado pessoal sem retention", attr="retention",
                    fix="self.retention = Retention(years=5, after=self.Columns.<DATA>, then=Erasure.ANONYMIZE)",
                ))
                continue
            save_by = getattr(info.instance, "save_by", None)
            if retention.after is None and type(save_by).__name__ in ("SaveBySufix", "SaveByTable"):
                findings.append(self.at(
                    manifest, info, "retention sem after num layout sem data: o prazo nunca vence", attr="retention",
                    fix="Retention(..., after=self.Columns.<COLUNA DE DATA>)",
                ))
        return findings


class LakeBypass(Policy):
    code = "PRIV-07"
    severity = ERROR
    description = "Pipeline, notebook ou lib não lê o lake por fora da entidade (contornaria a máscara)."

    def run(self, manifest: Any) -> List[Finding]:
        lib_dirs = [lib.path for lib in manifest.libs]
        code_dirs = [p.path for p in manifest.pipelines] + lib_dirs
        findings = []
        for hit in scan.lake_bypass(manifest.root, code_dirs, lib_dirs):
            if hit.kind == scan.SKIPPED:
                findings.append(_skipped(self, hit, "a leitura direta do lake não foi procurada aqui"))
                continue
            findings.append(self.finding(
                f"leitura direta do lake sem a entidade ({hit.detail}): o dado pessoal sairia sem máscara",
                file=hit.file, line=hit.line,
                fix="leia pela entidade (Source(Entidade) no config ou Entidade(data).read_data_by_*(client))",
            ))
        return findings


def _skipped(policy: Policy, hit: Any, what: str) -> Finding:
    """Arquivo ou pasta que a varredura não conseguiu ler: aviso com o caminho, nunca silêncio."""
    return policy.finding(
        f"não conferido ({hit.detail}): {what}", severity=WARN,
        file=hit.file, line=hit.line or None,
        fix="dê permissão de leitura, corrija o arquivo ou tire-o do versionamento; depois rode o check de novo",
    )


def _source_personal(source: Any) -> Dict[str, Any]:
    """Colunas pessoais de uma fonte: entidade (Columns) ou dataclass do serviço (metadata['personal'])."""
    from dataclasses import fields, is_dataclass

    if getattr(source, "entity", None) is not None:
        return {str(c): c.personal for c in source.entity.columns() if getattr(c, "personal", None) is not None}
    model = getattr(source, "model", None)
    found = {}
    if model is not None and is_dataclass(model):
        for item in fields(model):
            personal = item.metadata.get("personal")
            if personal is not None:
                found[item.name] = personal
    return found


class PurposeLineage(Policy):
    code = "PRIV-08"
    severity = ERROR
    description = "A finalidade viaja na linhagem: o alvo não declara finalidade que a coluna de origem não tem."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for pipeline in manifest.pipelines:
            config = pipeline.config
            if config is None:
                continue
            target = config.target.entity
            target_personal = {str(c): c.personal for c in target.columns() if getattr(c, "personal", None) is not None}
            sources = []
            for name, source in sorted(config.sources.items()):
                for column, personal in _source_personal(source).items():
                    sources.append((name, column, personal))
            file = relative(manifest, pipeline.path / "config.py")
            for column in target.columns():
                name = str(column)
                if name not in target_personal and any(src_col == name for _, src_col, _ in sources):
                    origin = next(f"{s}.{c}" for s, c, _ in sources if c == name)
                    findings.append(self.finding(
                        f"{target.__name__}.{name} vem de coluna pessoal ({origin}) e perdeu a marca personal",
                        pipeline=pipeline.name, entity=target.__name__, column=name, file=file,
                        fix="declare personal=Personal(...) na coluna do alvo, com as finalidades da origem",
                    ))
            for name, personal in sorted(target_personal.items()):
                findings.extend(self._check_column(pipeline, target, name, personal, sources, file))
        return findings

    def _check_column(self, pipeline: Any, target: Any, name: str, personal: Any,
                      sources: List[Tuple[str, str, Any]], file: str) -> List[Finding]:
        candidates = [(s, c, p) for s, c, p in sources if c == name]
        if not candidates:
            candidates = [(s, c, p) for s, c, p in sources if p.category == personal.category]
        where = {"pipeline": pipeline.name, "entity": target.__name__, "column": name, "file": file}
        if not candidates:
            return [self.finding(
                f"{target.__name__}.{name} é pessoal ({personal.category.value}) e nenhuma fonte tem coluna pessoal "
                "dessa categoria: não dá para conferir a finalidade na linhagem",
                severity=WARN, fix="confira a origem da coluna e as finalidades declaradas", **where,
            )]
        missing = []
        for purpose in personal.purposes:
            if not any(purpose in p.purposes for _, _, p in candidates):
                missing.append(_purpose_label(purpose))
        if not missing:
            return []
        origins = ", ".join(f"{s}.{c}" for s, c, _ in candidates)
        return [self.finding(
            f"{target.__name__}.{name} declara finalidade(s) {', '.join(missing)} que a origem ({origins}) não tem",
            fix="tire a finalidade do alvo ou declare-a na origem (com base legal validada pelo encarregado)", **where,
        )]


def _declared_identifiers(manifest: Any) -> List[scan.Identifier]:
    """Os formatos de ``rules.identifier`` das colunas pessoais do projeto."""
    found: Dict[Tuple[str, str], scan.Identifier] = {}
    for info in entities(manifest):
        for column in info.instance.columns():
            for rule in getattr(column, "rules", ()) or ():
                if rule.kind == "identifier" and getattr(column, "personal", None) is not None:
                    name, pattern, valid = rule.params
                    found.setdefault((name, pattern), scan.Identifier(name, pattern, valid))
    return list(found.values())


def _declared_contacts(manifest: Any) -> Set[str]:
    """As caixas de grupo que as libs declaram: dono e steward de cada domínio, encarregado e canal do titular."""
    found: Set[str] = set()
    for lib in manifest.libs:
        module = lib_module(manifest, lib.name, "governance.domains")
        declared = vars(getattr(module, "Domains", None) or object).values()
        roles: List[Any] = [getattr(domain, name, None) for domain in declared for name in ("owner", "steward")]
        company = organization(manifest, lib.name)
        roles += [getattr(company, name, None) for name in ("dpo", "contact")]
        found.update(role.contact.lower() for role in roles if isinstance(getattr(role, "contact", None), str))
    return found


class PersonalDataVersioned(Policy):
    code = "PRIV-09"
    severity = ERROR
    description = "Sem CPF, e-mail, telefone ou identificador declarado real em fixtures, notebooks ou exemplos versionados."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        libs = [lib.path for lib in manifest.libs]
        pipelines = [pipeline.path for pipeline in manifest.pipelines]
        for hit in scan.personal_data(manifest.root, libs, _declared_identifiers(manifest), _declared_contacts(manifest),
                                      pipelines):
            if hit.kind == scan.SKIPPED:
                findings.append(_skipped(self, hit, "CPF, e-mail, telefone e identificadores declarados não foram procurados aqui"))
                continue
            findings.append(self.finding(
                f"{hit.kind} que parece real em arquivo versionado", severity=WARN if hit.unverified else ERROR,
                file=hit.file, line=hit.line,
                fix="use dado falso (Entidade.fake(), CPF gerado no teste, e-mail @example.com) e reescreva o histórico se já foi publicado",
            ))
        return findings


class LawDeclared(EntityPolicy):
    code = "PRIV-10"
    severity = ERROR
    description = "A empresa declara as leis de privacidade, e cada finalidade tem base em toda lei que se aplica."

    def run(self, manifest: Any) -> List[Finding]:
        findings = []
        for info in entities(manifest):
            company = tuple(getattr(organization(manifest, info.lib), "laws", ()) or ())
            personal = _personal(info)
            hold = getattr(info.instance.retention, "legal_hold", None)
            used = {basis.law for item in personal.values() for basis in item.legal_bases}
            if personal and not company:
                suggested = ", ".join(sorted(law.code() for law in used)) or "<LEI>"
                findings.append(self.at(
                    manifest, info, "entidade com dado pessoal e nenhuma lei de privacidade declarada",
                    fix=f"Company.ORGANIZATION = Organization(..., laws=({suggested},)) em governance/organization.py",
                ))
                continue
            laws = entity_laws(manifest, info)
            hold_law = getattr(getattr(hold, "exception", None), "law", None)
            for law, where in [*((law, "laws") for law in laws), *([(hold_law, "legal_hold")] if hold_law else [])]:
                if law not in company:
                    findings.append(self.at(
                        manifest, info, f"{where} usa {_law_name(law)}, que a empresa não declara",
                        attr="laws" if where == "laws" else "retention",
                        fix=f"inclua {_law_name(law)} em Organization(laws=...) ou tire da entidade",
                    ))
            for column, item in personal.items():
                for purpose in item.purposes:
                    findings.extend(self._purpose(manifest, info, column, purpose, laws, company))
        return findings

    def _purpose(self, manifest: Any, info: Any, column: str, purpose: Any, laws: Tuple[Any, ...],
                 company: Tuple[Any, ...]) -> List[Finding]:
        label = _purpose_label(purpose)
        found = [
            self.at(manifest, info, f"finalidade '{label}' sem base na {law.code()}", column,
                    fix=f"some uma base ao legal_basis em governance/purposes.py, ex.: {law.bases()[0].label}")
            for law in laws if law in company and not purpose.bases_for(law)
        ]
        found.extend(
            self.at(manifest, info, f"finalidade '{label}' com base de lei que a empresa não declara: {basis.label}", column,
                    fix=f"inclua {basis.law.code()} em Organization(laws=...) ou tire a base da finalidade")
            for basis in purpose.legal_bases if basis.law not in company
        )
        return found


def _law_name(law: Any) -> str:
    return str(getattr(law, "__name__", law))


POLICIES = (
    PurposeDeclared,
    BasisEvidence,
    SensitiveBasis,
    MinorsBestInterest,
    SubjectKey,
    RetentionDeclared,
    LakeBypass,
    PurposeLineage,
    PersonalDataVersioned,
    LawDeclared,
)

__all__ = ["POLICIES"]
