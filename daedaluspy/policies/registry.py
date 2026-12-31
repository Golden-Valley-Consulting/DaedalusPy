"""
Registro das políticas do ``daedaluspy check``.

``default_registry()`` traz as nativas (DPY*). Outros módulos registram as
suas com ``registry.register(MinhaPolitica())``. As políticas da empresa
(``@policy`` na lib) entram por ``with_lib_policies(manifest)``.
"""
from typing import Any, Dict, Iterable, List, Optional

from daedaluspy._validation import DaedalusError
from daedaluspy.policies.base import ERROR, Finding, LibPolicy, Policy

# Módulos com políticas nativas; cada um expõe POLICIES (classes de Policy). Um por linha.
POLICY_MODULES = (
    "daedaluspy.policies.dpy",
    "daedaluspy.policies.gov",
    "daedaluspy.policies.privacy",
    "daedaluspy.policies.glossary",
)


class PolicyRegistry:
    """Coleção ordenada de políticas, sem código repetido."""

    def __init__(self, policies: Iterable[Policy] = ()):
        self._policies: Dict[str, Policy] = {}
        for policy in policies:
            self.register(policy)

    def register(self, policy: Policy) -> Policy:
        if not isinstance(policy, Policy):
            raise TypeError(f"{policy!r} não é uma Policy.")
        if not policy.code:
            raise ValueError(f"{type(policy).__name__} sem code.")
        if policy.code in self._policies:
            raise ValueError(f"Política {policy.code} registrada duas vezes.")
        self._policies[policy.code] = policy
        return policy

    def __iter__(self):
        return iter(self._policies.values())

    def __len__(self) -> int:
        return len(self._policies)

    def get(self, code: str) -> Optional[Policy]:
        return self._policies.get(code)

    def with_lib_policies(self, manifest: Any) -> "PolicyRegistry":
        """Cópia do registro com as políticas ``@policy`` de cada lib do manifest."""
        registry = PolicyRegistry(self)
        for lib in manifest.libs:
            for rule in lib.policies:
                if rule.code in registry._policies:
                    raise DaedalusError(
                        f"a política {rule.code} da lib {lib.name} repete o código de outra política.", exit_code=1,
                        code="POLICY_DUPLICATE", where=f"{lib.name}/governance/policies.py",
                        fix="troque o código da @policy por um que ninguém usa (ex.: ACME-02)")
                registry.register(LibPolicy(lib.name, rule))
        return registry

    def run(self, manifest: Any) -> List[Finding]:
        """Roda todas as políticas. Política que quebra vira finding de erro (nunca some em silêncio)."""
        findings: List[Finding] = []
        for policy in self:
            try:
                findings.extend(policy.run(manifest))
            except Exception as exc:  # a quebra é reportada como finding com o código da política (falha fechado)
                findings.append(Finding(policy.code, ERROR, f"política {policy.code} falhou ao rodar: {type(exc).__name__}"))
        return findings


def default_registry() -> PolicyRegistry:
    import importlib

    registry = PolicyRegistry()
    for module_name in POLICY_MODULES:
        for policy_cls in importlib.import_module(module_name).POLICIES:
            registry.register(policy_cls())
    return registry
