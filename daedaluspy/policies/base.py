"""
Interface das políticas do ``daedaluspy check``.

Uma política é uma classe Python (nunca YAML/JSON) com ``code``, ``severity``
e ``run(manifest) -> findings``. As nativas ficam em ``daedaluspy/policies/``;
as da empresa ficam na lib, em ``governance/policies.py``, declaradas com
``@policy`` e adaptadas por ``LibPolicy``.
"""
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from typing import Any, Dict, Iterable, List, Optional

ERROR = "error"
WARN = "warn"
SEVERITIES = (ERROR, WARN)


@dataclass(frozen=True)
class Finding:
    """Uma violação encontrada: onde está e como corrigir."""

    code: str
    severity: str
    message: str
    entity: Optional[str] = None
    column: Optional[str] = None
    pipeline: Optional[str] = None
    step: Optional[str] = None
    fix: Optional[str] = None
    lib: Optional[str] = None
    file: Optional[str] = None  # arquivo relativo à raiz do projeto
    line: Optional[int] = None

    def __post_init__(self) -> None:
        if self.severity not in SEVERITIES:
            raise ValueError(f"Finding {self.code}: severity deve ser 'error' ou 'warn'.")

    @property
    def object(self) -> Optional[str]:
        """O objeto do achado (CHK-09): ``lib.Entidade``, ``pipeline.step``, ``lib``... sem a coluna; ``None`` se é só um arquivo."""
        return ".".join(p for p in (self.lib, self.pipeline, self.entity, self.step) if p) or None

    @property
    def where(self) -> str:
        where = self.object or ""
        if self.column:
            where += f".{self.column}"
        return where

    def format(self) -> str:
        label = "ERRO " if self.severity == ERROR else "AVISO"
        text = f"{label} {self.code}  {self.where + ': ' if self.where else ''}{self.message}"
        if self.file:
            text += f"\n           em: {self.file}" + (f":{self.line}" if self.line else "")
        if self.fix:
            text += f"\n           corrija: {self.fix}"
        return text

    def to_dict(self) -> Dict[str, Any]:
        """Campos do CHK-09 primeiro (``code, severity, object, column, message, fix, file, line``), depois o detalhe."""
        data = asdict(self)
        head = {key: data.pop(key) for key in ("code", "severity")}
        head["object"] = self.object
        head.update({key: data.pop(key) for key in ("column", "message", "fix", "file", "line")})
        return {**head, **data}


class Policy(ABC):
    """Uma política. ``run`` devolve os findings (lista vazia quando está tudo certo)."""

    code: str = ""
    severity: str = ERROR
    description: str = ""

    @abstractmethod
    def run(self, manifest: Any) -> Iterable[Finding]:
        """Inspeciona o manifest e devolve as violações."""

    def finding(self, message: str, severity: Optional[str] = None, **where: Any) -> Finding:
        """Atalho para criar um Finding com o código e a severidade da política."""
        return Finding(code=self.code, severity=severity or self.severity, message=message, **where)


class LibPolicy(Policy):
    """Adapta uma política ``@policy`` da lib: roda a função para cada entidade da lib."""

    def __init__(self, lib: str, rule: Any):
        self.lib = lib
        self.rule = rule
        self.code = rule.code
        self.severity = rule.severity
        self.description = rule.description

    def run(self, manifest: Any) -> List[Finding]:
        findings: List[Finding] = []
        lib = manifest.lib(self.lib)
        for entity in lib.entities if lib else []:
            if entity.instance is None:
                continue
            message = self.rule(entity.instance)
            if message:
                findings.append(self.finding(str(message), lib=self.lib, entity=entity.class_name))
        return findings
