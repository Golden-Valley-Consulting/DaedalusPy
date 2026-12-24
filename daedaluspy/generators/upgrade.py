"""
Atualização da base de uma lib (``daedaluspy upgrade``).

Só os arquivos de ``MANAGED_FILES`` (com carimbo) são regenerados. O carimbo
guarda o hash do conteúdo gerado: se o arquivo atual diverge dele, foi editado
à mão e só é substituído com ``force``. Arquivo sem carimbo (base 1.x) também
só com ``force``. Os arquivos da empresa (``SEED_FILES``), entidades, serviços
e steps nunca são tocados; os de ``SEED_FILES`` só são criados quando faltam.
"""
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Optional

from daedaluspy._validation import write_file
from daedaluspy.generators.plan import count_changes as _count
from daedaluspy.generators.plan import unified_diff
from daedaluspy.generators.released import RELEASED_DIGESTS
from daedaluspy.generators.render import (
    Stamp,
    body_of,
    lib_template_source,
    parse_stamp,
    pipeline_base,
    render,
    stamped,
)
from daedaluspy.lib_template import (
    MANAGED_FILES,
    OBSOLETE_FILES,
    PIPELINE_BASE_FILES,
    PIPELINE_OBSOLETE_FILES,
    SEED_FILES,
    TEMPLATE_VERSION,
    content_digest,
)

CREATE = "criar"
UPDATE = "atualizar"
REPLACE = "substituir"
REMOVE = "apagar"
MIGRATE = "ajustar"
NOTE = "aviso"
REFUSE = "recusado"
CURRENT = "ok"

# Compatibilidade com quem importava SKIP (2.0.0): arquivo pulado agora é recusado.
SKIP = REFUSE

WRITES = (CREATE, UPDATE, REPLACE, REMOVE, MIGRATE)

# Imports dos arquivos da empresa que mudaram de módulo (só a linha do import é ajustada).
SEED_IMPORTS = (("from .base import ", "from .types import "),)

# Bases legais: o enum LegalBasis (só LGPD) virou a lei LGPD, uma das que a empresa escolhe.
_OLD_BASIS = re.compile(r"\bLegalBasis\.(?=[A-Z_]+\b)")

# Até a 2.1 o DataFrame da lib e dos steps era pandas; desde esta versão o padrão é Polars. O upgrade deixa explícito
# o pandas de quem já tinha código escrito nele.
REQUIREMENTS = "requirements.txt"
POLARS_SINCE = (2, 2, 0)
_CHECK_CALL = re.compile(r"^(\s*@check\()(?!.*\bengine=)(?P<rest>.*)$", re.M)
_TEST_CALL = re.compile(r"\bPipelineData\.for_test\((?!\s*engine=)(?P<end>\s*\))?")
_FAKE_CALL = re.compile(r"\.fake\((?!\s*engine=)(?P<end>\s*\))?")
_ENTITY_FOLDERS = ("data/raw", "data/clear", "data/model")

# Pacotes que a base v2 espera; criados vazios quando faltam.
_PACKAGES = ("config", "data", "governance", "data/raw", "data/clear", "data/model")


@dataclass
class UpgradeAction:
    """O que o upgrade faz com um arquivo (e o diff unificado, quando há mudança)."""

    file: str
    action: str
    reason: str
    added: int = 0
    removed: int = 0
    diff: str = ""
    from_version: Optional[str] = None

    @property
    def writes(self) -> bool:
        return self.action in WRITES

    def format(self) -> str:
        diff = f" (+{self.added} -{self.removed})" if self.added or self.removed else ""
        return f"  {self.action:<10} {self.file}{diff}  {self.reason}"

    @property
    def change(self) -> str:
        """A ação no vocabulário comum dos dry-runs: criar, sobrescrever, inalterado ou recusado."""
        return {CREATE: "criar", UPDATE: "sobrescrever", REPLACE: "sobrescrever", REMOVE: "apagar",
                MIGRATE: "sobrescrever", CURRENT: "inalterado"}.get(self.action, self.action)

    def to_dict(self) -> Dict[str, object]:
        return {
            "file": self.file, "action": self.action, "change": self.change, "reason": self.reason,
            "added": self.added, "removed": self.removed, "from_version": self.from_version, "diff": self.diff,
        }


def is_pristine(relative: str, text: str, stamp: Stamp) -> bool:
    """O conteúdo bate com o que o DaedalusPy gerou? Sem hash no carimbo (2.0.0), usa a tabela publicada."""
    digest = content_digest(body_of(text))
    expected = stamp.digest or RELEASED_DIGESTS.get(stamp.version, {}).get(relative)
    return expected is not None and digest == expected


def _drop_empty_package(folder: Path) -> None:
    """Apaga a pasta que ficou só com ``__pycache__`` depois do upgrade (ex.: ``pipeline/``, que saiu da lib)."""
    entries = [e for e in folder.iterdir() if e.name != "__pycache__"]
    if entries:
        return
    cache = folder / "__pycache__"
    if cache.is_dir():
        for compiled in cache.iterdir():
            compiled.unlink()
        cache.rmdir()
    folder.rmdir()


def plan_stamped(folder: Path, relative: str, new: str, force: bool) -> UpgradeAction:
    """O que fazer com um arquivo base com carimbo: criar, manter, atualizar, ou recusar se editado à mão."""
    path = folder / relative
    if not path.is_file():
        return UpgradeAction(relative, CREATE, f"novo na v{TEMPLATE_VERSION}", diff=unified_diff("", new, relative))
    old = path.read_text(encoding="utf-8")
    if old == new:
        return UpgradeAction(relative, CURRENT, f"já na v{TEMPLATE_VERSION}")
    diff = unified_diff(old, new, relative)
    added, removed = _count(diff)
    stamp = parse_stamp(old.split("\n", 1)[0])
    if stamp is None:
        action = REPLACE if force else REFUSE
        reason = "sem carimbo (base 1.x ou carimbo apagado)" + ("; --force" if force else "; revise e use --force")
        return UpgradeAction(relative, action, reason, added, removed, diff)
    versions = f"v{stamp.version} → v{TEMPLATE_VERSION}"
    if not is_pristine(relative, old, stamp):
        action = REPLACE if force else REFUSE
        reason = f"{versions}; editado à mão (hash não bate com o gerado)" + (
            "; --force" if force else "; revise o diff e use --force")
        return UpgradeAction(relative, action, reason, added, removed, diff, stamp.version)
    reason = versions if stamp.version != TEMPLATE_VERSION else "mesma versão, base mudou"
    return UpgradeAction(relative, UPDATE, reason, added, removed, diff, stamp.version)


class LibraryUpgrader:
    """Planeja e aplica a atualização da base de uma lib."""

    def __init__(self, lib_dir: Path, force: bool = False):
        self.lib_dir = Path(lib_dir).resolve()
        self.force = force

    def _managed(self, relative: str) -> UpgradeAction:
        return plan_stamped(self.lib_dir, relative, stamped(relative), self.force)

    def _obsolete(self, relative: str) -> UpgradeAction:
        return plan_obsolete(self.lib_dir, relative, self.force)

    def _seed(self, relative: str) -> Optional[UpgradeAction]:
        path = self.lib_dir / relative
        if not path.is_file():
            return UpgradeAction(relative, CREATE, "arquivo da empresa (gerado uma vez)")
        old = path.read_text(encoding="utf-8")
        new = migrate_seed(old)
        if new == old:
            return None
        diff = unified_diff(old, new, relative)
        added, removed = _count(diff)
        return UpgradeAction(relative, MIGRATE, "só o import e o nome das bases legais mudam (LegalBasis.X vira LGPD.X)", added, removed, diff)

    def _entity_checks(self) -> List[UpgradeAction]:
        """As entidades com ``@check`` escrito em pandas, de uma lib de antes do Polars."""
        if not _before_polars(self.lib_dir / "data" / "base" / "__init__.py"):
            return []
        actions = []
        for folder in _ENTITY_FOLDERS:
            for path in sorted((self.lib_dir / folder).glob("*.py")):
                old = path.read_text(encoding="utf-8")
                new = keep_pandas_checks(old)
                if new != old:
                    relative = f"{folder}/{path.name}"
                    diff = unified_diff(old, new, relative)
                    actions.append(UpgradeAction(
                        relative, MIGRATE, "o @check recebe Polars por padrão; este segue em pandas", *_count(diff), diff))
        return actions

    def plan(self) -> List[UpgradeAction]:
        actions = [self._managed(relative) for relative in MANAGED_FILES]
        actions.extend([*plan_requirements(self.lib_dir), *self._entity_checks()])
        actions.extend(self._obsolete(r) for r in OBSOLETE_FILES if (self.lib_dir / r).is_file())
        for relative in SEED_FILES:
            seed = self._seed(relative)
            if seed is not None:
                actions.append(seed)
        if (self.lib_dir / "governance" / "terms.py").is_file():
            actions.append(UpgradeAction(
                "governance/terms.py", NOTE,
                "não é mais lido: o glossário mora na coluna, Column(..., term=..., definition=...)"))
        for package in _PACKAGES:
            init = f"{package}/__init__.py"
            if init not in MANAGED_FILES and not (self.lib_dir / init).is_file():
                actions.append(UpgradeAction(init, CREATE, "pacote esperado pela base v2"))
        return actions

    def apply(self, actions: List[UpgradeAction]) -> List[Path]:
        """Grava as ações que escrevem. Quem chama garante que nenhuma foi recusada."""
        written: List[Path] = []
        for action in actions:
            if not action.writes:
                continue
            path = self.lib_dir / action.file
            if action.action == REMOVE:
                path.unlink()
                written.append(path)
                _drop_empty_package(path.parent)
                continue
            if action.action == MIGRATE:
                migrate = (keep_pandas_checks if action.file.startswith(_ENTITY_FOLDERS)
                           else add_polars if action.file == REQUIREMENTS else migrate_seed)
                content = migrate(path.read_text(encoding="utf-8"))
            elif action.file in MANAGED_FILES:
                content = stamped(action.file)
            elif action.file in SEED_FILES:
                content = lib_template_source(action.file)
            else:
                content = ""
            written.append(write_file(path, content, force=True))
        return written


def plan_obsolete(folder: Path, relative: str, force: bool) -> UpgradeAction:
    """Arquivo que a base não gera mais: apaga se está como foi gerado; editado à mão, só com ``force``."""
    old = (folder / relative).read_text(encoding="utf-8")
    diff = unified_diff(old, "", relative)
    added, removed = _count(diff)
    stamp = parse_stamp(old.split("\n", 1)[0])
    if stamp is not None and is_pristine(relative, old, stamp):
        return UpgradeAction(relative, REMOVE, f"saiu da base v{TEMPLATE_VERSION}", added, removed, diff, stamp.version)
    action = REMOVE if force else REFUSE
    reason = f"saiu da base v{TEMPLATE_VERSION}; editado à mão" + ("; --force" if force else "; use --force")
    return UpgradeAction(relative, action, reason, added, removed, diff)


class PipelineUpgrader:
    """Atualiza a pasta ``base/`` de um pipeline, apaga o ``base.py`` antigo e troca o import ``from <lib>.pipeline``."""

    def __init__(self, pipeline_dir: Path, lib: str, force: bool = False):
        self.pipeline_dir = Path(pipeline_dir).resolve()
        self.lib = lib
        self.force = force

    def _code_files(self) -> List[str]:
        names = [n for n in ("config.py", "steps.py", "flowbuilder.py", "main.py") if (self.pipeline_dir / n).is_file()]
        tests = self.pipeline_dir / "tests"
        if tests.is_dir():
            names += sorted(f"tests/{p.name}" for p in tests.glob("*.py"))
        return names

    def _migrated(self, relative: str, text: str) -> str:
        """O arquivo do pipeline com o import de hoje e, no de antes do Polars, com o pandas explícito."""
        tests = relative.startswith("tests/")
        text = migrate_pipeline_imports(text, self.lib, tests=tests)
        if not _before_polars(self.pipeline_dir / "base" / "__init__.py"):
            return text
        if relative == "config.py":
            return keep_pandas_engine(text)
        return keep_pandas_tests(text) if tests and self._uses_pandas() else text

    def _uses_pandas(self) -> bool:
        """O motor do pipeline é o pandas (declarado, ou o padrão de antes)?"""
        config = self.pipeline_dir / "config.py"
        if not config.is_file():
            return False
        text = config.read_text(encoding="utf-8")
        return not any(engine in text for engine in ("Engine.SPARK", "Engine.POLARS"))

    def plan(self) -> List[UpgradeAction]:
        actions = [plan_stamped(self.pipeline_dir, relative, pipeline_base(self.lib, relative), self.force)
                   for relative in PIPELINE_BASE_FILES]
        actions.extend(plan_obsolete(self.pipeline_dir, relative, self.force)
                       for relative in PIPELINE_OBSOLETE_FILES if (self.pipeline_dir / relative).is_file())
        actions.extend(plan_requirements(self.pipeline_dir))
        for relative in self._code_files():
            old = (self.pipeline_dir / relative).read_text(encoding="utf-8")
            new = self._migrated(relative, old)
            if new != old:
                diff = unified_diff(old, new, relative)
                added, removed = _count(diff)
                moved = migrate_pipeline_imports(old, self.lib, tests=relative.startswith("tests/")) != old
                reason = "a base do pipeline saiu da lib: só o import muda" if moved else (
                    "o motor padrão passou a ser o Polars; este pipeline segue em pandas")
                actions.append(UpgradeAction(relative, MIGRATE, reason, added, removed, diff))
        return actions

    def apply(self, actions: List[UpgradeAction]) -> List[Path]:
        written: List[Path] = []
        migrated = {a.file: add_polars((self.pipeline_dir / a.file).read_text(encoding="utf-8")) if a.file == REQUIREMENTS
                    else self._migrated(a.file, (self.pipeline_dir / a.file).read_text(encoding="utf-8"))
                    for a in actions if a.action == MIGRATE}  # antes de a base nova dizer que já é Polars
        for action in actions:
            if not action.writes:
                continue
            path = self.pipeline_dir / action.file
            if action.action == REMOVE:
                path.unlink()
                written.append(path)
                continue
            if action.action == MIGRATE:
                content = migrated[action.file]
            else:
                content = pipeline_base(self.lib, action.file)
            written.append(write_file(path, content, force=True))
        return written


def _before_polars(base_file: Path) -> bool:
    """A base é de antes da 2.2 (ou de antes do carimbo)? É quando o código em volta dela está em pandas."""
    if not base_file.is_file():
        return True
    stamp = parse_stamp(base_file.read_text(encoding="utf-8").split("\n", 1)[0])
    return stamp is None or tuple(int(n) for n in re.findall(r"\d+", stamp.version)[:3]) < POLARS_SINCE


def add_polars(text: str) -> str:
    """O ``requirements.txt`` com o Polars, antes do pandas."""
    if re.search(r"^polars\b", text, re.M):
        return text
    line = next(x for x in render("lib/requirements.txt.tmpl", lib="").splitlines() if x.startswith("polars"))
    if re.search(r"^pandas\b", text, re.M):
        return re.sub(r"^(?=pandas\b)", f"{line}\n", text, count=1, flags=re.M)
    return f"{text.rstrip()}\n{line}\n".lstrip()


def plan_requirements(folder: Path) -> List[UpgradeAction]:
    """O ``requirements.txt`` da lib ou do pipeline que ainda não pede o Polars."""
    path = folder / REQUIREMENTS
    if not path.is_file():
        return []
    old = path.read_text(encoding="utf-8")
    new = add_polars(old)
    if new == old:
        return []
    diff = unified_diff(old, new, REQUIREMENTS)
    return [UpgradeAction(REQUIREMENTS, MIGRATE, "a lib usa Polars por dentro", *_count(diff), diff)]


def keep_pandas_checks(text: str) -> str:
    """``@check(...)`` vira ``@check(engine="pandas", ...)``."""
    def explicit(match: "re.Match[str]") -> str:
        rest = match["rest"]
        return f'{match[1]}engine="pandas"{"" if rest.startswith(")") else ", "}{rest}'

    return _CHECK_CALL.sub(explicit, text)


def keep_pandas_engine(text: str) -> str:
    """Põe ``engine=Engine.PANDAS`` no config que não declara o motor."""
    call = re.search(r"^(?P<indent> *)super\(\).__init__\(\n(?P<args> +)", text, re.M)
    if call is None or re.search(r"\bengine=", text):
        return text
    text = f"{text[:call.start('args')]}{call['args']}engine=Engine.PANDAS,\n{text[call.start('args'):]}"
    return _import_engine(text)


def keep_pandas_tests(text: str) -> str:
    """``PipelineData.for_test()`` e ``Entidade.fake()`` dizem que o step do teste é em pandas."""
    if "PipelineData.for_test(" not in text:
        return text

    def with_argument(argument: str) -> Callable[["re.Match[str]"], str]:
        return lambda match: f"{match[0].split('(')[0]}({argument}{')' if match['end'] else ', '}"

    changed = _TEST_CALL.sub(with_argument("engine=Engine.PANDAS"), text)
    changed = _FAKE_CALL.sub(with_argument('engine="pandas"'), changed)
    return _import_engine(changed) if changed != text else text


def _import_engine(text: str) -> str:
    """Acrescenta ``Engine`` ao ``from .base import ...`` (ou ``..base``, no teste)."""
    found = re.search(r"^from (?P<dots>\.{1,2})base import (?P<names>[^(\n]+)$", text, re.M)
    if found is None:
        return text
    names = {name.strip() for name in found["names"].split(",")}
    line = f"from {found['dots']}base import {', '.join(sorted(names | {'Engine'}))}"
    return text[:found.start()] + line + text[found.end():]


def migrate_pipeline_imports(text: str, lib: str, tests: bool = False) -> str:
    """``from <lib>.pipeline import X`` vira ``from .base import X`` (``..base`` nos testes)."""
    old = f"from {lib}.pipeline import "
    lines = text.split("\n")
    found = next((i for i, line in enumerate(lines) if line.startswith(old)), None)
    if found is None:
        return text
    moved = ("from ..base import " if tests else "from .base import ") + lines.pop(found)[len(old):]
    if found < len(lines) and not lines[found].strip() and (found == 0 or not lines[found - 1].strip()):
        lines.pop(found)  # a linha era o único import do bloco: não deixa duas linhas em branco
    local = next((i for i, line in enumerate(lines) if line.startswith("from .")), None)
    if local is not None:  # os imports locais vêm depois dos da lib; "base" é o primeiro em ordem alfabética
        lines.insert(local, moved)
    else:
        last = max(i for i, line in enumerate(lines) if line.startswith(("import ", "from ")))
        lines[last + 1:last + 1] = ["", moved]
    return "\n".join(lines)


def migrate_seed(text: str) -> str:
    """Ajusta os imports que mudaram de módulo e troca ``LegalBasis.CONTRATO`` por ``LGPD.CONTRATO``."""
    lines = text.split("\n")
    for index, line in enumerate(lines):
        for old, new in SEED_IMPORTS:
            if line.startswith(old):
                lines[index] = new + line[len(old):]
    text = "\n".join(lines)
    if not _OLD_BASIS.search(text):
        return text
    text = _OLD_BASIS.sub("LGPD.", text)
    return re.sub(r"^(from \.types import .*)\bLegalBasis\b", r"\1LGPD", text, count=1, flags=re.M)
