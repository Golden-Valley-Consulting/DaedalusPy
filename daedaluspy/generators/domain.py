"""
Gerador de domínio (``daedaluspy create-domain <nome>``).

Acrescenta um ``Domain`` à classe ``Domains`` de ``<lib>/governance/domains.py``, com o dono
(negócio) e o steward (técnico) recebidos por parâmetro: nada é inventado. O arquivo é da
empresa, então o gerador só acrescenta: o que já está lá fica como está, e um domínio que já
existe é recusado. ``DomainRegistry`` lê o mesmo arquivo com ``ast``, para o ``create-data
--domain`` achar o domínio sem importar a lib.
"""
import ast
from pathlib import Path
from typing import Dict, List, Optional

from daedaluspy._validation import NOTHING_CREATED, DaedalusError, did_you_mean, find_library, usage
from daedaluspy.generators.render import render
from daedaluspy.lib_template.governance.types import Domain, Role

DOMAINS_FILE = "governance/domains.py"
REGISTRY_CLASS = "Domains"
_TYPES = ("Domain", "Role")


class DomainRegistry:
    """Os domínios declarados em ``<lib>/governance/domains.py``, lidos sem importar nada."""

    def __init__(self, lib_dir: Path):
        self.path = Path(lib_dir) / DOMAINS_FILE
        if not self.path.is_file():
            raise DaedalusError(f"a lib não tem {DOMAINS_FILE}.", where=str(self.path), code="DOMAINS_MISSING",
                                fix=f"daedaluspy upgrade --lib {Path(lib_dir).name}", not_done=NOTHING_CREATED)
        self.lib = Path(lib_dir).name
        self.newline = "\r\n" if b"\r\n" in self.path.read_bytes() else "\n"
        self.code = self.path.read_text(encoding="utf-8-sig")
        try:
            self.tree = ast.parse(self.code, filename=str(self.path))
        except SyntaxError as exc:
            raise DaedalusError(f"domains.py tem erro de sintaxe: {exc.msg}.", where=f"{self.path}:{exc.lineno}",
                                code="SYNTAX_ERROR", fix="corrija a linha e rode daedaluspy check",
                                not_done=NOTHING_CREATED) from exc
        registry = next((n for n in self.tree.body if isinstance(n, ast.ClassDef) and n.name == REGISTRY_CLASS), None)
        if registry is None:
            raise DaedalusError(f"domains.py não tem a classe {REGISTRY_CLASS}.", where=str(self.path),
                                code="DOMAINS_INVALID", fix=f"declare class {REGISTRY_CLASS}: no arquivo",
                                not_done=NOTHING_CREATED)
        self.registry = registry

    def attributes(self) -> Dict[str, str]:
        """Nome do domínio → atributo em ``Domains`` (``{"vendas": "VENDAS"}``)."""
        found = {}
        for node in self.registry.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1:
                target: ast.expr = node.targets[0]
                value: Optional[ast.expr] = node.value
            elif isinstance(node, ast.AnnAssign):
                target, value = node.target, node.value
            else:
                continue
            if not isinstance(target, ast.Name) or not isinstance(value, ast.Call):
                continue
            name = value.args[0] if value.args else next((k.value for k in value.keywords if k.arg == "name"), None)
            if isinstance(name, ast.Constant) and isinstance(name.value, str):
                found[name.value] = target.id
        return found

    def attribute(self, name: str) -> str:
        """O atributo do domínio ``name``; se ele não existe, erro de uso com o comando que cria."""
        known = self.attributes()
        if name not in known:
            listed = did_you_mean(name, known, "Domínios") if known else " A lib ainda não tem domínio."
            raise usage(f"--domain: o domínio '{name}' não existe.{listed}", f"--domain {name} · {self.path}",
                        f"daedaluspy create-domain {name} --owner \"<papel do negócio>\" --owner-contact <e-mail de "
                        "grupo> --steward \"<papel técnico>\" --steward-contact <e-mail de grupo> "
                        f"--lib {self.lib}", "DOMAIN_UNKNOWN")
        return known[name]

    def names(self) -> List[str]:
        return list(self.attributes())


def _text(value: str, flag: str) -> str:
    """Texto de uma linha que cabe entre aspas no código gerado."""
    if any(ch in value for ch in '"\\') or not value.isprintable():
        raise usage(f"{flag}: use uma linha, sem aspas nem barra invertida.", flag, f'{flag} "Gerência comercial"',
                    "TEXT_INVALID")
    return value.strip()


def _role(name: str, contact: str, flag: str) -> Role:
    """O papel conferido pela própria base da lib (e-mail de grupo, nome preenchido)."""
    name, contact = _text(name, f"--{flag}"), _text(contact, f"--{flag}-contact")
    try:
        return Role(name, contact=contact)
    except ValueError as exc:
        raise usage(str(exc), f"--{flag}/--{flag}-contact",
                    f'--{flag} "Gerência comercial" --{flag}-contact dados-vendas@empresa.com.br',
                    "ROLE_INVALID") from None


class DomainGenerator:
    """Acrescenta um domínio, com dono e steward, ao registro da lib."""

    def __init__(self, name: str, owner: str, owner_contact: str, steward: str, steward_contact: str,
                 description: str, lib: Optional[str] = None):
        try:
            self.domain = Domain(name, description=_text(description, "--description"),
                                 owner=_role(owner, owner_contact, "owner"),
                                 steward=_role(steward, steward_contact, "steward"))
        except ValueError as exc:
            raise usage(str(exc), name, "daedaluspy create-domain vendas ...", "DOMAIN_INVALID") from None
        self.attribute = name.upper()
        self.lib_dir = find_library(lib)

    def _domain_code(self) -> str:
        return render(
            "domain.py.tmpl", attribute=self.attribute, name=self.domain.name, description=self.domain.description,
            owner=self.domain.owner.name, owner_contact=self.domain.owner.contact,  # type: ignore[union-attr]
            steward=self.domain.steward.name, steward_contact=self.domain.steward.contact,  # type: ignore[union-attr]
        ).rstrip()

    def files(self) -> Dict[Path, str]:
        """O ``domains.py`` com o domínio novo, sem escrever nada."""
        registry = DomainRegistry(self.lib_dir)
        declared = {n.id for node in registry.registry.body for n in ast.walk(node)
                    if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
        if self.domain.name in registry.names() or self.attribute in declared:
            raise DaedalusError(
                f"o domínio '{self.domain.name}' já existe.", where=str(registry.path), code="DOMAIN_EXISTS",
                fix=f"use --domain {self.domain.name} no create-data; para mudar o dono, edite o arquivo",
                not_done=NOTHING_CREATED,
            )
        lines = registry.code.rstrip("\n").split("\n")  # como o ast conta: só o \n separa linha
        end = registry.registry.end_lineno or len(lines)
        lines[end:end] = ["", *self._indented(lines, registry)]
        missing = [name for name in _TYPES if not self._imported(registry.tree, name)]
        if missing:  # o import fica antes da classe: a linha dele não muda com o domínio já acrescentado
            lines.insert(self._import_line(registry), f"from .types import {', '.join(missing)}")
        code = "\n".join(lines) + "\n"
        self._check(registry.path, code)
        return {registry.path: code}

    def _indented(self, lines: List[str], registry: DomainRegistry) -> List[str]:
        """O domínio com o recuo que o arquivo já usa (espaços ou tab)."""
        first = registry.registry.body[0]
        line = lines[first.lineno - 1]
        body = line[:len(line) - len(line.lstrip())]
        unit = "    "
        code = self._domain_code().split("\n")
        return [(body + item[len(unit):]) if item.startswith(unit) else item for item in code]

    def _check(self, path: Path, code: str) -> None:
        """O arquivo é da empresa: só é gravado se continua Python válido, com o domínio dentro da classe."""
        try:
            tree = ast.parse(code)
        except SyntaxError:
            tree = ast.Module(body=[], type_ignores=[])
        for node in tree.body:
            if isinstance(node, ast.ClassDef) and node.name == REGISTRY_CLASS and any(
                isinstance(n, ast.Name) and n.id == self.attribute and isinstance(n.ctx, ast.Store) for n in ast.walk(node)
            ):
                return
        raise DaedalusError(
            f"não consegui acrescentar o domínio: o formato da classe {REGISTRY_CLASS} não é o esperado.",
            where=str(path), code="DOMAINS_INVALID", not_done=NOTHING_CREATED,
            fix=f"escreva cada domínio numa linha própria dentro de class {REGISTRY_CLASS}: e rode de novo",
        )

    @staticmethod
    def _imported(tree: ast.Module, name: str) -> bool:
        return any(isinstance(node, ast.ImportFrom) and any((a.asname or a.name) == name for a in node.names)
                   for node in tree.body)

    @staticmethod
    def _import_line(registry: DomainRegistry) -> int:
        """Depois do último import antes da classe; sem import, depois da docstring do módulo."""
        tree = registry.tree
        imports = [n for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom))
                   and n.lineno < registry.registry.lineno]
        if imports:
            return imports[-1].end_lineno or 0
        first = tree.body[0]
        return (first.end_lineno or 0) if ast.get_docstring(tree) is not None else 0

    def generate(self) -> Path:
        (path, code), = self.files().items()
        path.write_text(code, encoding="utf-8", newline=DomainRegistry(self.lib_dir).newline)
        return path


__all__ = ["DOMAINS_FILE", "DomainGenerator", "DomainRegistry"]
