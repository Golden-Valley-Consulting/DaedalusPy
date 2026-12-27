# daedaluspy-template: tools/text.py v2.2.0 sha256:470866b620dc1015
"""
Regras de texto que a lib gerada e o CLI do daedaluspy dividem, para nunca divergirem:

- ``plural``: o número com a palavra concordada ("1 linha", "2 linhas", nunca "1 linhas");
- ``ServiceNames``: os nomes que o ``daedaluspy create-service`` dá às classes e aos módulos
  de um serviço, que as mensagens da lib citam.

O CLI importa este mesmo arquivo (``daedaluspy.lib_template.tools.text``); a lib usa a cópia
carimbada em ``<lib>/tools/text.py``.
"""
import re
from dataclasses import dataclass
from typing import Optional


def plural(count: int, singular: str, plural_form: Optional[str] = None, number: Optional[str] = None) -> str:
    """O número e a palavra no singular ou no plural."""
    word = singular if abs(count) == 1 else (plural_form if plural_form is not None else f"{singular}s")
    return f"{count if number is None else number} {word}"


_SERVICE_SUFFIX = re.compile(r"service$", re.IGNORECASE)


@dataclass(frozen=True)
class ServiceNames:
    """Os nomes de um serviço a partir do nome base (``Erp``)."""

    base: str

    @classmethod
    def of_service_class(cls, service_class: type) -> "ServiceNames":
        """Os nomes a partir da classe do serviço: ``ErpService`` → base ``Erp`` (sem o sufixo ``Service``)."""
        name = service_class.__name__
        return cls(_SERVICE_SUFFIX.sub("", name) or name)

    @property
    def lower(self) -> str:
        return self.base.lower()

    @property
    def service_class(self) -> str:
        return f"{self.base}Service"

    @property
    def auth_class(self) -> str:
        return f"{self.base}Auth"

    @property
    def model_class(self) -> str:
        return f"{self.base}Model"

    @property
    def service_module(self) -> str:
        return f"{self.lower}_service"

    @property
    def auth_module(self) -> str:
        return f"{self.lower}_auth"

    @property
    def models_module(self) -> str:
        return f"{self.lower}_models"


__all__ = ["ServiceNames", "plural"]
