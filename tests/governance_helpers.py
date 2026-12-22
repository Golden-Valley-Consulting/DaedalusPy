"""
Ajudantes de teste: aplicam a governança mínima (domínio, finalidade, categoria,
``subject_key`` e ``retention``) numa lib gerada pelo CLI, como uma pessoa faria
depois do ``create-data``. Usados pelos testes que esperam ``check`` sem erro.
"""
import re
from pathlib import Path
from typing import Dict, Iterable, Optional

from daedaluspy.governance.project import LibGovernance
from daedaluspy.lib_template.governance import masks, types

# máscaras e tipos da base: o que o CLI recebe da lib quando as entidades do teste usam a base direto
TEMPLATE_LIB = LibGovernance(masks=masks, types=types)

DOMAIN = '''

    VENDAS = Domain(
        "vendas",
        description="Pedidos, faturamento e clientes.",
        owner=Role("Gerência comercial", contact="dados-vendas@example.com"),
        steward=Role("Engenharia de dados de vendas", contact="eng-dados@example.com"),
    )
'''

PURPOSE = '''

    FATURAMENTO = Purpose("Emitir nota fiscal e cobrar o cliente", legal_basis=LGPD.CONTRATO)
'''

PERSONAL = "personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO])"


def _replace(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text, f"{old!r} não está em {path}"
    path.write_text(text.replace(old, new), encoding="utf-8")


def govern_registries(lib_dir: Path) -> None:
    """Declara o domínio VENDAS e a finalidade FATURAMENTO nos registros da lib."""
    for name, registry, marker, block in (
        ("domains.py", "class Domains:", "VENDAS = Domain(", DOMAIN),
        ("purposes.py", "class Purposes:", "FATURAMENTO = Purpose(", PURPOSE),
    ):
        path = lib_dir / "governance" / name
        text = path.read_text(encoding="utf-8")
        if marker not in text.split(registry, 1)[1]:  # o docstring do seed tem o mesmo exemplo
            path.write_text(text.rstrip("\n") + block, encoding="utf-8")
    declare_laws(lib_dir)


def declare_laws(lib_dir: Path, laws: str = "(LGPD,)") -> None:
    """A empresa escolhe as leis de privacidade (PRIV-10)."""
    path = lib_dir / "governance" / "organization.py"
    text = path.read_text(encoding="utf-8")
    old = "ORGANIZATION: Optional[Organization] = None"
    if old in text:
        path.write_text(text.replace(old, f'{old[:-4]}Organization("Loja Exemplo Ltda.", laws={laws})'), encoding="utf-8")


def govern_entity(lib_dir: Path, tier: str, module: str, subject_key: Optional[str] = None) -> None:
    """Aponta o domínio e, se a entidade tem dado pessoal, decide categoria, finalidade, titular e guarda."""
    path = lib_dir / "data" / tier / f"{module}.py"
    lib = lib_dir.name
    text = path.read_text(encoding="utf-8")
    # o create-data gera self.domain = None: a pessoa aponta o domínio do registro (GOV-01)
    text, count = re.subn(r"^([ \t]*)self\.domain = .*$", r"\1self.domain = Domains.VENDAS", text, count=1, flags=re.M)
    assert count == 1, f"self.domain não está em {path}"
    imports_domains = re.search(rf"^from {lib}\.governance import .*\bDomains\b", text, flags=re.M) is not None
    if "Category.TODO" not in text:
        if not imports_domains:
            start = text.index(f"from {lib}.data.base import (")
            end = text.index("\n)\n", start) + 3
            text = text[:end] + f"from {lib}.governance import Domains\n" + text[end:]
        path.write_text(text, encoding="utf-8")
        return
    text = text.replace("        # Privacidade: troque Category.TODO pela categoria certa e declare purposes=[...]\n", "")
    text = text.replace("personal=Personal(Category.TODO)", PERSONAL)
    text = re.sub(
        rf"^from {lib}\.governance import Category, (Domains, )?Personal$",
        f"from {lib}.governance import Category, Domains, Personal, Purposes, Retention", text, count=1, flags=re.M,
    )
    if subject_key:
        text = text.replace(
            "self.subject_key = None  # coluna que identifica o titular, ex.: self.Columns.CPF",
            f"self.subject_key = self.Columns.{subject_key}",
        )
    text = text.replace(
        "self.retention = None  # prazo de guarda, ex.: Retention(years=5, after=self.Columns.<DATA>)",
        "self.retention = Retention(years=5)",
    )
    path.write_text(text, encoding="utf-8")


def govern_lib(lib_dir: Path, entities: Dict[str, Iterable[str]]) -> None:
    """``entities``: ``{"raw/cliente": ("NOME",), "raw/pedido": ()}`` (o subject_key, se houver)."""
    govern_registries(lib_dir)
    for where, keys in entities.items():
        tier, module = where.split("/")
        keys = tuple(keys)
        govern_entity(lib_dir, tier, module, keys[0] if keys else None)


def govern_shop(root: Path) -> Path:
    """Governa a lib ``shop`` do fixture de ``test_cli_v2``: depois disso o ``check`` não tem erro."""
    govern_lib(root / "shop", {"raw/pedido": (), "raw/cliente": ("NOME",), "clear/vendas": ("NOME_CLIENTE",)})
    return root


def govern_model(lib_dir: Path, module: str) -> None:
    """Entidade ``model`` sem dado pessoal: aponta o domínio VENDAS e o papel que certificou (GOV-01 e GOV-02)."""
    govern_registries(lib_dir)
    govern_entity(lib_dir, "model", module)
    _replace(lib_dir / "data" / "model" / f"{module}.py", "        self.domain = Domains.VENDAS\n",
             "        self.domain = Domains.VENDAS\n        self.certified_by = Domains.VENDAS.steward\n")


def cpf(base: str, formatted: bool = False) -> str:
    """CPF válido gerado a partir de 9 dígitos (dado falso: nada de CPF literal versionado)."""
    digits = [int(d) for d in base[:9]]
    for size in (9, 10):
        total = sum(d * w for d, w in zip(digits[:size], range(size + 1, 1, -1), strict=True))
        digits.append((total * 10 % 11) % 10)
    text = "".join(str(d) for d in digits)
    return f"{text[:3]}.{text[3:6]}.{text[6:9]}-{text[9:]}" if formatted else text


def copy_example(tmp_path: Path, monkeypatch, mask_key: str) -> Path:
    """Cópia do examples/vendas com lake local, chave de máscara e run_results em pastas temporárias."""
    import shutil

    example = Path(__file__).resolve().parent.parent / "examples" / "vendas"
    root = tmp_path / "vendas"
    shutil.copytree(example, root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DATA_MASK_KEY", mask_key)
    monkeypatch.setenv("DAEDALUSPY_RUN_RESULTS_DIR", str(tmp_path / "run_results"))
    return root
