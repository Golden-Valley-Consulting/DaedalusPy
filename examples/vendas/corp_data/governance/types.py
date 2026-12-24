# daedaluspy-template: governance/types.py v2.2.0 sha256:132680ddb357c19f
"""
Vocabulário de governança e privacidade da biblioteca.

Tudo aqui é código Python declarado na própria lib: domínio, lei de privacidade,
finalidade, base legal, categoria de dado pessoal, máscara, retenção, frescor, classificação,
categoria de titular, compartilhamento e organização. O glossário de negócio mora
na própria entidade: ``Column(..., term=..., definition=...)``.
Nenhuma lei vale por padrão: a empresa escolhe as dela em ``Organization(laws=...)``
(``LGPD``, ``GDPR``, ``CCPA`` ou outra, declarada como subclasse de ``PrivacyLaw``).
A entidade aponta esses objetos e o ``daedaluspy check`` confere as regras.

Os tipos falham alto quando recebem o tipo errado (``TypeError``/``ValueError``
na importação). O que depende de decisão de negócio (finalidade faltando, base
legal incompatível, termo sem definição) é cobrado pelo ``daedaluspy check`` com um
código de política (GOV-*, PRIV-*, GLO-*), para que o relatório aponte tudo de
uma vez.

Isto é desenho técnico, não parecer jurídico: bases legais, prazos e
finalidades são validados pelo encarregado (DPO) da empresa.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Any, Callable, ClassVar, FrozenSet, Iterable, Optional, Tuple, Type, Union

_EMAIL = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")
_CODE = re.compile(r"^[a-z][a-z0-9_]*$")
_COUNTRY = re.compile(r"^[A-Z]{2}$")


def _code_from_attr(attr: str) -> str:
    return attr.lower()


def _require_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} precisa de um texto não vazio.")
    return value.strip()


def _require_country(value: Any, label: str) -> None:
    if not isinstance(value, str) or not _COUNTRY.match(value):
        raise ValueError(f"{label} deve ser o código ISO de 2 letras maiúsculas (ex.: 'BR', 'DE', 'US').")


class _Registered:
    """Mixin: objeto declarado num registro (``Domains``, ``Purposes``) ganha o ``code`` do atributo."""

    code: Optional[str]

    def __set_name__(self, owner: type, attr: str) -> None:
        if getattr(self, "code", None) is None:
            object.__setattr__(self, "code", _code_from_attr(attr))
        if getattr(self, "registry", None) is None:
            object.__setattr__(self, "registry", owner.__name__)


# ---------------------------------------------------------------------------
# Papéis, domínios e organização (sempre papéis com caixa de grupo, nunca pessoas)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Role:
    """Papel responsável (nunca o nome de uma pessoa) com a caixa de e-mail do grupo."""

    name: str
    contact: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", _require_text(self.name, "Role.name (nome do papel)"))
        if not isinstance(self.contact, str) or not _EMAIL.match(self.contact.strip()):
            raise ValueError(f"Role '{self.name}': contact deve ser um e-mail de grupo, recebido {self.contact!r}.")
        object.__setattr__(self, "contact", self.contact.strip())


@dataclass(frozen=True)
class Domain(_Registered):
    """Domínio de dados com dono (negócio) e steward (técnico)."""

    name: str
    description: str = ""
    owner: Optional[Role] = None
    steward: Optional[Role] = None
    code: Optional[str] = field(default=None, compare=False)
    registry: Optional[str] = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        name = _require_text(self.name, "Domain.name")
        if not _CODE.match(name):
            raise ValueError(f"Domain '{name}': use snake_case no nome (ex.: 'vendas', 'recursos_humanos').")
        for label, role in (("owner", self.owner), ("steward", self.steward)):
            if role is not None and not isinstance(role, Role):
                raise TypeError(f"Domain '{name}': {label} deve ser Role(papel, contact=caixa de grupo).")
        if self.code is None:
            object.__setattr__(self, "code", name)


@dataclass(frozen=True)
class Organization:
    """A empresa que trata os dados (controlador), as leis de privacidade que ela segue e o encarregado (DPO)."""

    name: str
    tax_id: Optional[str] = None  # CNPJ, VAT, EIN (dado da pessoa jurídica, não de pessoa natural)
    dpo: Optional[Role] = None    # encarregado: papel e caixa de grupo
    contact: Optional[Role] = None  # canal de atendimento ao titular
    country: Optional[str] = None
    laws: Tuple[Type[PrivacyLaw], ...] = ()  # leis que se aplicam: (LGPD,), (LGPD, GDPR)...

    def __post_init__(self) -> None:
        _require_text(self.name, "Organization.name")
        for label, role in (("dpo", self.dpo), ("contact", self.contact)):
            if role is not None and not isinstance(role, Role):
                raise TypeError(f"Organization: {label} deve ser Role(papel, contact=caixa de grupo).")
        if self.country is not None:
            _require_country(self.country, "Organization.country")
        object.__setattr__(self, "laws", laws_of(self.laws))


# ---------------------------------------------------------------------------
# Dono da entidade (GOV-01 e GOV-02): o check avisa; build, run e FlowBuilder.run param
# ---------------------------------------------------------------------------
DOMAIN_FIX = (
    'declare o domínio em governance/domains.py, NOME = Domain("nome", owner=Role("papel do negócio", '
    'contact="caixa-do-grupo@empresa.com.br"), steward=Role("papel técnico", contact=...)), '
    "e aponte self.domain = Domains.NOME na entidade (daedaluspy create-domain escreve a declaração)"
)
CERTIFIED_FIX = "self.certified_by = Domains.NOME.steward (o papel que certificou a model, nunca uma pessoa)"


@dataclass(frozen=True)
class OwnershipGap:
    """Uma falta de dono na entidade: o código da política, o atributo a corrigir, o que falta e como corrigir."""

    code: str
    attr: str
    message: str
    fix: str


def ownership_gaps(entity: Any) -> Tuple[OwnershipGap, ...]:
    """O que falta para a entidade ter dono."""
    gaps = []
    domain = getattr(entity, "domain", None)
    if domain is None:
        gaps.append(OwnershipGap("GOV-01", "domain", "sem domínio (dono e steward)", DOMAIN_FIX))
    else:
        name = getattr(domain, "name", str(domain))
        missing = [label for label in ("owner", "steward") if getattr(domain, label, None) is None]
        if missing:
            gaps.append(OwnershipGap(
                "GOV-01", "domain", f"domínio '{name}' sem {' e '.join(missing)}",
                "declare owner=Role(papel, contact=caixa de grupo) e steward=Role(...) no domínio, "
                "em governance/domains.py",
            ))
        if getattr(domain, "registry", None) != "Domains":
            gaps.append(OwnershipGap(
                "GOV-01", "domain", f"domínio '{name}' declarado fora de governance/domains.py",
                "mova o Domain para a classe Domains e use self.domain = Domains.NOME",
            ))
    if getattr(entity, "tier", None) == "model" and getattr(entity, "certified_by", None) is None:
        gaps.append(OwnershipGap("GOV-02", "certified_by", "entidade model sem certified_by", CERTIFIED_FIX))
    return tuple(gaps)


@dataclass(frozen=True)
class EntityOwnership:
    """As faltas de dono de uma entidade do pipeline: o papel dela (alvo ou fonte), a classe e as faltas."""

    role: str
    entity: Any
    gaps: Tuple[OwnershipGap, ...]


def owner_scope(config: Any) -> Tuple[Tuple[str, Any], ...]:
    """As entidades cujo dono o pipeline cobra antes de gravar, como ``(papel, classe)``."""
    scope = [("alvo", config.target.entity)]
    for name, source in config.sources.items():
        entity = getattr(source, "entity", None)
        if entity is not None:
            scope.append((f"fonte '{name}'", entity))
    seen: set = set()
    unique = []
    for role, entity in scope:
        if entity not in seen:
            seen.add(entity)
            unique.append((role, entity))
    return tuple(unique)


def pipeline_ownership_gaps(config: Any) -> Tuple[EntityOwnership, ...]:
    """As entidades de ``owner_scope`` que têm falta de dono (``ownership_gaps``); vazio quando todas têm."""
    found = []
    for role, entity in owner_scope(config):
        gaps = ownership_gaps(entity.sample())
        if gaps:
            found.append(EntityOwnership(role, entity, gaps))
    return tuple(found)


# ---------------------------------------------------------------------------
# Dado pessoal: categoria e máscara
# ---------------------------------------------------------------------------
class Category(Enum):
    """Categoria do dado pessoal. ``TODO`` marca coluna que ainda espera decisão (o check reprova)."""

    IDENTIFIER = "identifier"          # CPF, RG, matrícula, código de cliente
    GOVERNMENT_ID = "government_id"    # SSN, passaporte, habilitação (sensível em algumas leis)
    ACCOUNT_ACCESS = "account_access"  # conta ou cartão com senha, código ou credencial
    IDENTIFICATION = "identification"  # nome
    CONTACT = "contact"                # e-mail, telefone, endereço
    FINANCIAL = "financial"
    LOCATION = "location"
    PRECISE_LOCATION = "precise_location"
    COMMUNICATIONS = "communications"  # conteúdo de carta, e-mail ou mensagem
    CITIZENSHIP = "citizenship"        # cidadania ou situação migratória
    NEURAL = "neural"                  # medida da atividade do sistema nervoso
    BEHAVIORAL = "behavioral"
    SENSITIVE_HEALTH = "sensitive_health"
    SENSITIVE_BIOMETRIC = "sensitive_biometric"
    SENSITIVE_GENETIC = "sensitive_genetic"
    SENSITIVE_RACIAL = "sensitive_racial"
    SENSITIVE_RELIGIOUS = "sensitive_religious"
    SENSITIVE_POLITICAL = "sensitive_political"
    SENSITIVE_UNION = "sensitive_union"
    SENSITIVE_SEXUAL = "sensitive_sexual"
    TODO = "todo"

    @property
    def is_sensitive(self) -> bool:
        """Sensível em qualquer lei. O que só uma lei trata como sensível está em ``PrivacyLaw.sensitive``."""
        return self.value.startswith("sensitive_")

    @property
    def is_todo(self) -> bool:
        return self is Category.TODO

    @property
    def label(self) -> str:
        """Nome da categoria em português (ROPA, docs)."""
        return _CATEGORY_LABELS[self]


_CATEGORY_LABELS = {
    Category.IDENTIFIER: "Identificador (CPF, RG, matrícula)",
    Category.GOVERNMENT_ID: "Documento oficial (SSN, passaporte, habilitação)",
    Category.ACCOUNT_ACCESS: "Acesso a conta (conta ou cartão com credencial)",
    Category.IDENTIFICATION: "Identificação (nome)",
    Category.CONTACT: "Contato (e-mail, telefone, endereço)",
    Category.FINANCIAL: "Financeiro",
    Category.LOCATION: "Localização",
    Category.PRECISE_LOCATION: "Localização precisa",
    Category.COMMUNICATIONS: "Conteúdo de comunicações",
    Category.CITIZENSHIP: "Cidadania ou situação migratória",
    Category.NEURAL: "Dado neural",
    Category.BEHAVIORAL: "Comportamental",
    Category.SENSITIVE_HEALTH: "Sensível: saúde",
    Category.SENSITIVE_BIOMETRIC: "Sensível: biométrico",
    Category.SENSITIVE_GENETIC: "Sensível: genético",
    Category.SENSITIVE_RACIAL: "Sensível: origem racial ou étnica",
    Category.SENSITIVE_RELIGIOUS: "Sensível: convicção religiosa",
    Category.SENSITIVE_POLITICAL: "Sensível: opinião política",
    Category.SENSITIVE_UNION: "Sensível: filiação a sindicato",
    Category.SENSITIVE_SEXUAL: "Sensível: vida sexual",
    Category.TODO: "A decidir (TODO)",
}


class Mask(Enum):
    """Como a coluna pessoal sai em toda leitura pela lib. Não existe opção de ler aberto."""

    HMAC = "hmac"        # padrão: mesmo valor vira sempre o mesmo token (join e contagem funcionam)
    PARTIAL = "partial"  # só o formato: ***.456.789-**, d***@empresa.com.br
    REDACT = "redact"    # o valor some; padrão de dado sensível


# ---------------------------------------------------------------------------
# Leis de privacidade: a empresa escolhe quais valem e pode declarar outras
# ---------------------------------------------------------------------------
class Evidence(Enum):
    """O que a base legal exige registrado na finalidade. O valor é o campo do ``Purpose``."""

    CONSENT = "consent"                # onde o aceite do titular está guardado
    BALANCING_TEST = "balancing_test"  # teste de balanceamento do legítimo interesse
    OPT_OUT = "opt_out"                # onde o pedido de saída do titular é atendido


@dataclass(frozen=True)
class LegalBasis:
    """Uma base legal, declarada como atributo da lei; ``article`` vale para dado comum e ``sensitive_article`` para sensível."""

    description: str
    article: Optional[str] = None
    sensitive_article: Optional[str] = None
    requires: Tuple[Evidence, ...] = ()
    code: str = field(default="", repr=False)
    law: Optional[Type[PrivacyLaw]] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _require_text(self.description, "LegalBasis.description")
        if not self.article and not self.sensitive_article:
            raise ValueError(f"LegalBasis '{self.description}': declare article (dado comum), sensitive_article ou os dois.")
        requires = tuple(self.requires)
        if not all(isinstance(item, Evidence) for item in requires):
            raise TypeError(f"LegalBasis '{self.description}': requires aceita só Evidence.")
        object.__setattr__(self, "requires", requires)

    def __set_name__(self, owner: Type[PrivacyLaw], attr: str) -> None:
        object.__setattr__(self, "code", attr)
        object.__setattr__(self, "law", owner)

    @property
    def label(self) -> str:
        """Como o código a chama: ``LGPD.CONTRATO``."""
        return f"{self.law.code()}.{self.code}" if self.law is not None else self.description

    def citation(self, sensitive: bool) -> Optional[str]:
        """Onde a base está na lei para dado sensível ou comum."""
        return self.sensitive_article if sensitive else self.article


@dataclass(frozen=True)
class HoldReason:
    """Exceção da lei que autoriza guardar o dado além do prazo, declarada como atributo da lei."""

    description: str
    article: str
    code: str = field(default="", repr=False)
    law: Optional[Type[PrivacyLaw]] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _require_text(self.description, "HoldReason.description")
        _require_text(self.article, "HoldReason.article")

    def __set_name__(self, owner: Type[PrivacyLaw], attr: str) -> None:
        object.__setattr__(self, "code", attr)
        object.__setattr__(self, "law", owner)

    def describe(self) -> str:
        law = f"{self.law.code()}, " if self.law is not None else ""
        return f"{law}{self.article}: {self.description}"


SENSITIVE_DATA: FrozenSet[Category] = frozenset(c for c in Category if c.is_sensitive)


class PrivacyLaw:
    """
    Uma lei de privacidade. Para outra lei, declare a subclasse em governance/organization.py e
    use-a em ``Organization(laws=...)``. Quem herda de uma lei pronta leva as bases dela.
    """

    title: ClassVar[str] = ""
    territory: ClassVar[Tuple[str, ...]] = ()  # países sem transferência internacional entre si; vazio: a lei não trata disso
    sensitive: ClassVar[FrozenSet[Category]] = SENSITIVE_DATA  # categorias que a lei trata como sensíveis
    sensitive_adds_to_basis: ClassVar[bool] = False  # dado sensível pede a base comum e mais a do dado sensível
    record_article: ClassVar[Optional[str]] = None   # onde a lei pede o registro das operações
    minors_article: ClassVar[Optional[str]] = None   # onde a lei trata de crianças e adolescentes
    dpo_article: ClassVar[Optional[str]] = None      # onde a lei exige encarregado de toda empresa

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        name = cls.__name__
        _require_text(cls.title, f"{name}.title")
        if not isinstance(cls.territory, tuple):
            raise TypeError(f"{name}.territory é uma tupla de países, ex.: ('BR',).")
        for country in cls.territory:
            _require_country(country, f"{name}.territory")
        if not all(isinstance(category, Category) for category in cls.sensitive):
            raise TypeError(f"{name}.sensitive aceita só Category.")
        object_types = (LegalBasis, HoldReason)
        for attr in dir(cls):
            value = getattr(cls, attr)
            if isinstance(value, object_types) and value.law is not cls:  # herdada: a cópia aponta para esta lei
                setattr(cls, attr, replace(value, law=cls))
        if not cls.bases():
            raise TypeError(f"{name}: declare pelo menos uma base, ex.: CONTRATO = LegalBasis('Contrato', article='art. 7').")

    @classmethod
    def code(cls) -> str:
        return cls.__name__

    @classmethod
    def bases(cls) -> Tuple[LegalBasis, ...]:
        return tuple(value for value in (getattr(cls, attr) for attr in dir(cls)) if isinstance(value, LegalBasis))

    @classmethod
    def is_sensitive(cls, category: Category) -> bool:
        return category in cls.sensitive

    @classmethod
    def is_transfer(cls, country: str) -> bool:
        """Mandar o dado para este país é transferência internacional nesta lei?"""
        return bool(cls.territory) and country not in cls.territory


def laws_of(value: Any) -> Tuple[Type[PrivacyLaw], ...]:
    """Normaliza as leis declaradas (uma lei, uma tupla delas ou ``None``)."""
    if value is None:
        return ()
    items = (value,) if isinstance(value, type) else tuple(value)
    for item in items:
        if not (isinstance(item, type) and issubclass(item, PrivacyLaw) and item is not PrivacyLaw):
            raise TypeError(f"laws aceita só leis (LGPD, GDPR, CCPA ou subclasse de PrivacyLaw), recebido {item!r}.")
    return tuple(dict.fromkeys(items))


class LGPD(PrivacyLaw):
    """Brasil."""

    title = "Lei Geral de Proteção de Dados (Lei 13.709/2018)"
    territory = ("BR",)
    record_article = "art. 37"
    minors_article = "art. 14"
    dpo_article = "art. 41"

    CONSENTIMENTO = LegalBasis("Consentimento", "art. 7º, I", "art. 11, I", requires=(Evidence.CONSENT,))
    OBRIGACAO_LEGAL = LegalBasis("Obrigação legal ou regulatória", "art. 7º, II", "art. 11, II, a")
    POLITICAS_PUBLICAS = LegalBasis("Políticas públicas", "art. 7º, III", "art. 11, II, b")
    PESQUISA = LegalBasis("Estudo por órgão de pesquisa", "art. 7º, IV", "art. 11, II, c")
    CONTRATO = LegalBasis("Execução de contrato", "art. 7º, V")
    EXERCICIO_DIREITOS = LegalBasis("Exercício regular de direitos", "art. 7º, VI", "art. 11, II, d")
    PROTECAO_VIDA = LegalBasis("Proteção da vida", "art. 7º, VII", "art. 11, II, e")
    TUTELA_SAUDE = LegalBasis("Tutela da saúde", "art. 7º, VIII", "art. 11, II, f")
    LEGITIMO_INTERESSE = LegalBasis("Legítimo interesse", "art. 7º, IX", requires=(Evidence.BALANCING_TEST,))
    PROTECAO_CREDITO = LegalBasis("Proteção do crédito", "art. 7º, X")
    PREVENCAO_FRAUDE = LegalBasis("Prevenção à fraude e segurança do titular", sensitive_article="art. 11, II, g")

    GUARDA_OBRIGACAO_LEGAL = HoldReason("cumprimento de obrigação legal ou regulatória", "art. 16, I")
    GUARDA_PESQUISA = HoldReason("estudo por órgão de pesquisa", "art. 16, II")
    GUARDA_TRANSFERENCIA = HoldReason("transferência a terceiro", "art. 16, III")
    GUARDA_USO_EXCLUSIVO = HoldReason("uso exclusivo do controlador, anonimizado", "art. 16, IV")


class GDPR(PrivacyLaw):
    """União Europeia e Espaço Econômico Europeu. Dado sensível pede uma base do Art. 6 e uma condição do Art. 9."""

    title = "General Data Protection Regulation (EU 2016/679)"
    territory = (
        "AT", "BE", "BG", "CY", "CZ", "DE", "DK", "EE", "ES", "FI", "FR", "GR", "HR", "HU", "IE",
        "IS", "IT", "LI", "LT", "LU", "LV", "MT", "NL", "NO", "PL", "PT", "RO", "SE", "SI", "SK",
    )
    sensitive_adds_to_basis = True
    record_article = "Art. 30"
    minors_article = "Art. 8"

    CONSENT = LegalBasis("Consent", "Art. 6(1)(a)", "Art. 9(2)(a)", requires=(Evidence.CONSENT,))
    CONTRACT = LegalBasis("Contract", "Art. 6(1)(b)")
    LEGAL_OBLIGATION = LegalBasis("Legal obligation", "Art. 6(1)(c)")
    VITAL_INTERESTS = LegalBasis("Vital interests", "Art. 6(1)(d)", "Art. 9(2)(c)")
    PUBLIC_TASK = LegalBasis("Public interest or official authority", "Art. 6(1)(e)")
    LEGITIMATE_INTERESTS = LegalBasis("Legitimate interests", "Art. 6(1)(f)", requires=(Evidence.BALANCING_TEST,))
    EMPLOYMENT = LegalBasis("Employment and social security law", sensitive_article="Art. 9(2)(b)")
    NON_PROFIT = LegalBasis("Not-for-profit body and its members", sensitive_article="Art. 9(2)(d)")
    MADE_PUBLIC = LegalBasis("Data manifestly made public by the data subject", sensitive_article="Art. 9(2)(e)")
    LEGAL_CLAIMS = LegalBasis("Legal claims", sensitive_article="Art. 9(2)(f)")
    SUBSTANTIAL_PUBLIC_INTEREST = LegalBasis("Substantial public interest", sensitive_article="Art. 9(2)(g)")
    HEALTH_CARE = LegalBasis("Health or social care", sensitive_article="Art. 9(2)(h)")
    PUBLIC_HEALTH = LegalBasis("Public health", sensitive_article="Art. 9(2)(i)")
    RESEARCH = LegalBasis("Archiving, research or statistics", sensitive_article="Art. 9(2)(j)")

    HOLD_FREE_EXPRESSION = HoldReason("freedom of expression and information", "Art. 17(3)(a)")
    HOLD_LEGAL_OBLIGATION = HoldReason("legal obligation or public task", "Art. 17(3)(b)")
    HOLD_PUBLIC_HEALTH = HoldReason("public health", "Art. 17(3)(c)")
    HOLD_RESEARCH = HoldReason("archiving, research or statistics", "Art. 17(3)(d)")
    HOLD_LEGAL_CLAIMS = HoldReason("legal claims", "Art. 17(3)(e)")


class CCPA(PrivacyLaw):
    """
    Califórnia, com as mudanças da CPRA. A lei não tem base legal: aqui a finalidade aponta o "business
    purpose" ou a venda/compartilhamento, que exigem dizer onde o opt-out é atendido.
    """

    title = "California Consumer Privacy Act (Cal. Civ. Code § 1798.100 et seq.)"
    sensitive = frozenset({
        Category.GOVERNMENT_ID, Category.ACCOUNT_ACCESS, Category.PRECISE_LOCATION, Category.COMMUNICATIONS,
        Category.CITIZENSHIP, Category.NEURAL, Category.SENSITIVE_HEALTH, Category.SENSITIVE_BIOMETRIC,
        Category.SENSITIVE_GENETIC, Category.SENSITIVE_RACIAL, Category.SENSITIVE_RELIGIOUS,
        Category.SENSITIVE_UNION, Category.SENSITIVE_SEXUAL,
    })
    sensitive_adds_to_basis = True
    minors_article = "§ 1798.120(c)"

    AUDITING = LegalBasis("Auditing ad impressions", "§ 1798.140(e)(1)")
    SECURITY = LegalBasis("Security and integrity", "§ 1798.140(e)(2)", "§ 1798.121(a)")
    DEBUGGING = LegalBasis("Debugging", "§ 1798.140(e)(3)")
    TRANSIENT_USE = LegalBasis("Short-term, transient use", "§ 1798.140(e)(4)", "§ 1798.121(a)")
    SERVICES = LegalBasis("Performing services", "§ 1798.140(e)(5)", "§ 1798.121(a)")
    ADVERTISING = LegalBasis("Advertising, except cross-context behavioral", "§ 1798.140(e)(6)")
    INTERNAL_RESEARCH = LegalBasis("Internal research", "§ 1798.140(e)(7)")
    QUALITY = LegalBasis("Quality and safety of a service or device", "§ 1798.140(e)(8)", "§ 1798.121(a)")
    SALE_OR_SHARING = LegalBasis("Sale or sharing with third parties", "§ 1798.120", requires=(Evidence.OPT_OUT,))
    SENSITIVE_WITH_RIGHT_TO_LIMIT = LegalBasis(
        "Other uses of sensitive data, with the right to limit", sensitive_article="§ 1798.121", requires=(Evidence.OPT_OUT,),
    )

    HOLD_TRANSACTION = HoldReason("complete the transaction or perform the contract", "§ 1798.105(d)(1)")
    HOLD_SECURITY = HoldReason("security and integrity", "§ 1798.105(d)(2)")
    HOLD_DEBUGGING = HoldReason("debugging", "§ 1798.105(d)(3)")
    HOLD_FREE_SPEECH = HoldReason("free speech or another right provided by law", "§ 1798.105(d)(4)")
    HOLD_CALECPA = HoldReason("California Electronic Communications Privacy Act", "§ 1798.105(d)(5)")
    HOLD_RESEARCH = HoldReason("public or peer-reviewed research with informed consent", "§ 1798.105(d)(6)")
    HOLD_INTERNAL_USE = HoldReason("internal uses aligned with consumer expectations", "§ 1798.105(d)(7)")
    HOLD_LEGAL_OBLIGATION = HoldReason("legal obligation", "§ 1798.105(d)(8)")


# ---------------------------------------------------------------------------
# Finalidades, compartilhamento e a marca na coluna
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ConsentRef:
    """Onde o aceite do titular está guardado: a entidade e o código da finalidade."""

    entity: str
    purpose_code: str

    def __post_init__(self) -> None:
        _require_text(self.entity, "ConsentRef.entity")
        _require_text(self.purpose_code, "ConsentRef.purpose_code")


@dataclass(frozen=True)
class Recipient:
    """Com quem o dado é compartilhado (organização ou categoria, nunca pessoa)."""

    name: str
    reason: str = ""
    country: Optional[str] = None  # cada lei diz se mandar para lá é transferência internacional

    def __post_init__(self) -> None:
        _require_text(self.name, "Recipient.name")
        if self.country is not None:
            _require_country(self.country, f"Recipient '{self.name}': country")


@dataclass(frozen=True)
class Purpose(_Registered):
    """Finalidade de tratamento de dado pessoal, com a base de cada lei que se aplica: uma base ou uma tupla delas."""

    description: str
    legal_basis: Union[LegalBasis, Tuple[LegalBasis, ...]]
    consent: Optional[ConsentRef] = None
    balancing_test: Optional[str] = None  # referência ao teste de balanceamento (legítimo interesse)
    opt_out: Optional[str] = None  # onde o pedido de saída do titular é atendido (link, canal ou processo)
    shared_with: Tuple[Recipient, ...] = ()
    code: Optional[str] = field(default=None, compare=False)
    registry: Optional[str] = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        _require_text(self.description, "Purpose.description")
        if isinstance(self.legal_basis, list):
            object.__setattr__(self, "legal_basis", tuple(self.legal_basis))
        bases = self.legal_bases
        if not bases or not all(isinstance(basis, LegalBasis) and basis.law is not None for basis in bases):
            raise TypeError(f"Purpose '{self.description}': legal_basis deve ser a base de uma lei (ex.: LGPD.CONTRATO) "
                            "ou uma tupla delas (ex.: (LGPD.CONTRATO, GDPR.CONTRACT)).")
        if self.consent is not None and not isinstance(self.consent, ConsentRef):
            raise TypeError(f"Purpose '{self.description}': consent deve ser ConsentRef(entidade, purpose_code).")
        shared = tuple(self.shared_with)
        for recipient in shared:
            if not isinstance(recipient, Recipient):
                raise TypeError(f"Purpose '{self.description}': shared_with aceita só Recipient(...).")
        object.__setattr__(self, "shared_with", shared)

    @property
    def legal_bases(self) -> Tuple[LegalBasis, ...]:
        value = self.legal_basis
        return value if isinstance(value, tuple) else (value,)

    def bases_for(self, law: Type[PrivacyLaw]) -> Tuple[LegalBasis, ...]:
        """As bases desta finalidade numa lei."""
        return tuple(basis for basis in self.legal_bases if basis.law is law)

    @property
    def label(self) -> str:
        return self.code or self.description


@dataclass(frozen=True)
class Personal:
    """Marca uma coluna como dado pessoal, com categoria, finalidades e máscara."""

    category: Category
    purposes: Tuple[Purpose, ...] = ()
    mask: Optional[Mask] = None

    def __post_init__(self) -> None:
        if not isinstance(self.category, Category):
            raise TypeError("Personal: category deve ser um Category.")
        purposes = tuple(self.purposes)
        for purpose in purposes:
            if not isinstance(purpose, Purpose):
                raise TypeError("Personal: purposes aceita só Purpose (declarados em governance/purposes.py).")
        object.__setattr__(self, "purposes", purposes)
        if self.mask is not None and not isinstance(self.mask, Mask):
            raise TypeError("Personal: mask deve ser um Mask.")
        if self.mask is Mask.PARTIAL and self.is_sensitive:
            raise ValueError(
                "Personal: dado sensível não aceita Mask.PARTIAL (parte do valor continuaria visível); "
                "use o padrão (REDACT) ou Mask.HMAC."
            )

    @property
    def is_sensitive(self) -> bool:
        """Sensível pela categoria ou por alguma lei das finalidades."""
        return self.category.is_sensitive or any(
            basis.law is not None and basis.law.is_sensitive(self.category) for basis in self.legal_bases
        )

    @property
    def effective_mask(self) -> Mask:
        """Máscara aplicada na leitura: a declarada, ou REDACT para sensível e HMAC para o resto."""
        if self.mask is not None:
            return self.mask
        return Mask.REDACT if self.is_sensitive else Mask.HMAC

    @property
    def legal_bases(self) -> Tuple[LegalBasis, ...]:
        return tuple(dict.fromkeys(basis for p in self.purposes for basis in p.legal_bases))


# ---------------------------------------------------------------------------
# Retenção e eliminação
# ---------------------------------------------------------------------------
class Erasure(Enum):
    """O que acontece com o dado quando a retenção vence."""

    DELETE = "delete"        # apaga as linhas (ou o arquivo da partição)
    ANONYMIZE = "anonymize"  # irreversível: tira o valor das colunas pessoais (nunca HMAC)


@dataclass(frozen=True)
class LegalHold:
    """Guarda além do prazo por uma exceção da lei: o job de retenção não toca na entidade."""

    exception: HoldReason
    reference: str  # processo, norma ou documento que justifica (sem dado pessoal)

    def __post_init__(self) -> None:
        if not isinstance(self.exception, HoldReason) or self.exception.law is None:
            raise TypeError("LegalHold: exception deve ser a exceção de uma lei, ex.: LGPD.GUARDA_OBRIGACAO_LEGAL.")
        _require_text(self.reference, "LegalHold.reference")

    def describe(self) -> str:
        return f"{self.exception.describe()} ({self.reference})"


@dataclass(frozen=True)
class Retention:
    """Prazo de guarda. ``after`` é a coluna de data que inicia a contagem; sem ela, conta a data da partição."""

    years: int = 0
    days: int = 0
    after: Optional[str] = None
    then: Erasure = Erasure.DELETE
    legal_hold: Optional[Union[LegalHold, str]] = None  # exceção da lei, quando houver

    def __post_init__(self) -> None:
        if not isinstance(self.years, int) or not isinstance(self.days, int):
            raise TypeError("Retention: years e days são inteiros.")
        if self.years < 0 or self.days < 0 or (self.years == 0 and self.days == 0):
            raise ValueError("Retention precisa de um prazo positivo em years ou days.")
        if not isinstance(self.then, Erasure):
            raise TypeError("Retention: then deve ser um Erasure.")
        if self.legal_hold is not None and not isinstance(self.legal_hold, (LegalHold, str)):
            raise TypeError("Retention: legal_hold deve ser LegalHold(LGPD.GUARDA_..., referência).")
        if isinstance(self.legal_hold, str):
            _require_text(self.legal_hold, "Retention.legal_hold")

    @property
    def total_days(self) -> int:
        return self.years * 365 + self.days

    @property
    def held(self) -> bool:
        return self.legal_hold is not None

    def cutoff(self, reference: Union[date, datetime]) -> date:
        """Data de corte: o que é anterior a ela venceu na data de referência (anos de calendário + dias)."""
        day = reference.date() if isinstance(reference, datetime) else reference
        if not isinstance(day, date):
            raise TypeError("Retention.cutoff precisa de uma data.")
        year = day.year - self.years
        try:
            shifted = day.replace(year=year)
        except ValueError:  # 29 de fevereiro
            shifted = day.replace(year=year, day=28)
        return shifted - timedelta(days=self.days)

    def describe(self) -> str:
        parts = []
        if self.years:
            parts.append(f"{self.years} ano(s)")
        if self.days:
            parts.append(f"{self.days} dia(s)")
        start = f"após {self.after}" if self.after else "pela data da partição"
        hold = ""
        if self.legal_hold is not None:
            hold = "; retido: " + (self.legal_hold.describe() if isinstance(self.legal_hold, LegalHold) else self.legal_hold)
        action = "anonimizar" if self.then is Erasure.ANONYMIZE else "apagar"
        return f"{' e '.join(parts)} {start}, depois {action}{hold}"


@dataclass(frozen=True)
class Freshness:
    """Idade máxima da última partição antes de avisar e de falhar."""

    warn_after_hours: Optional[float] = None
    error_after_hours: Optional[float] = None

    def __post_init__(self) -> None:
        if self.warn_after_hours is None and self.error_after_hours is None:
            raise ValueError("Freshness precisa de warn_after_hours ou error_after_hours.")
        if (
            self.warn_after_hours is not None
            and self.error_after_hours is not None
            and self.warn_after_hours > self.error_after_hours
        ):
            raise ValueError("Freshness: warn_after_hours não pode ser maior que error_after_hours.")


# ---------------------------------------------------------------------------
# Classificação (calculada, nunca digitada para baixo)
# ---------------------------------------------------------------------------
class Classification(Enum):
    """Quem pode ler. Calculada pela entidade a partir das colunas pessoais e dos titulares."""

    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    RESTRICTED = "restricted"

    @property
    def rank(self) -> int:
        return list(Classification).index(self)


class Subjects(Enum):
    """Categorias de titulares. ``MINORS`` aciona a regra de crianças e adolescentes de cada lei."""

    CUSTOMERS = "clientes"
    PROSPECTS = "potenciais_clientes"
    EMPLOYEES = "colaboradores"
    CANDIDATES = "candidatos"
    SUPPLIERS = "representantes_de_fornecedores"
    USERS = "usuarios"
    PATIENTS = "pacientes"
    STUDENTS = "estudantes"
    MINORS = "criancas_e_adolescentes"
    GENERAL_PUBLIC = "publico_em_geral"


def subjects_of(value: Any) -> Tuple[Subjects, ...]:
    """Normaliza ``entity.subjects`` (um ``Subjects`` ou uma tupla deles)."""
    if value is None:
        return ()
    items = (value,) if isinstance(value, Subjects) else tuple(value)
    for item in items:
        if not isinstance(item, Subjects):
            raise TypeError(f"subjects aceita só Subjects (recebido {item!r}).")
    return items


def classify(personal: Iterable[Personal], subjects: Any = None, floor: Optional[Classification] = None) -> Classification:
    """Classificação calculada."""
    items = list(personal)
    if any(p.is_sensitive for p in items) or (items and Subjects.MINORS in subjects_of(subjects)):
        computed = Classification.RESTRICTED
    elif items:
        computed = Classification.CONFIDENTIAL
    else:
        computed = Classification.INTERNAL
    if floor is not None:
        if not isinstance(floor, Classification):
            raise TypeError("classification_floor deve ser um Classification.")
        if floor.rank > computed.rank:
            return floor
    return computed


# ---------------------------------------------------------------------------
# Glossário de negócio como código
# ---------------------------------------------------------------------------
def normalize_term(text: str) -> str:
    return " ".join(str(text).casefold().split())


# ---------------------------------------------------------------------------
# Políticas da empresa
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class PolicyRule:
    """Política própria da empresa declarada com ``@policy`` em governance/policies.py."""

    code: str
    severity: str
    description: str
    func: Callable[[Any], Optional[str]] = field(compare=False, repr=False)

    def __call__(self, entity: Any) -> Optional[str]:
        return self.func(entity)


def policy(code: str, severity: str = "error") -> Callable[[Callable[[Any], Optional[str]]], PolicyRule]:
    """Declara uma política da empresa. A função recebe a entidade e devolve a mensagem da violação ou None."""
    if severity not in ("error", "warn"):
        raise ValueError(f"@policy('{code}'): severity deve ser 'error' ou 'warn'.")
    _require_text(code, "@policy: code")

    def decorator(func: Callable[[Any], Optional[str]]) -> PolicyRule:
        return PolicyRule(code=code, severity=severity, description=(func.__doc__ or "").strip(), func=func)

    return decorator
