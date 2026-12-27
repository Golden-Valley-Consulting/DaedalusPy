"""
Atualização da base de uma lib (``daedaluspy upgrade``).

Só os arquivos de ``MANAGED_FILES`` (com carimbo) são regenerados. O carimbo
guarda o hash do conteúdo gerado: se o arquivo atual diverge dele, foi editado
à mão e só é substituído com ``force``. Arquivo sem carimbo (base 1.x) também
só com ``force``. Os arquivos da empresa (``SEED_FILES``), entidades, serviços
e steps nunca são tocados; os de ``SEED_FILES`` só são criados quando faltam.
"""
import ast
import re
from dataclasses import dataclass
from functools import partial
from importlib import resources
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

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
SETUP = "setup.py"
POLARS_SINCE = (2, 2, 0)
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
                planned = plan_edit(f"{folder}/{path.name}", path.read_text(encoding="utf-8"), keep_pandas_checks,
                                    "@check e Rule recebem Polars por padrão; estes seguem em pandas")
                actions.extend([] if planned is None else [planned])
        managed = {*MANAGED_FILES, *OBSOLETE_FILES}
        files = sorted(p for p in self.lib_dir.rglob("*.py") if "build" not in p.relative_to(self.lib_dir).parts[:1])
        names = [(p.relative_to(self.lib_dir).as_posix(), p) for p in files]
        actions.extend(_engine_notes([(name, path) for name, path in names if name not in managed]))
        return actions

    def plan(self) -> List[UpgradeAction]:
        actions = [self._managed(relative) for relative in MANAGED_FILES]
        actions.extend([*plan_requirements(self.lib_dir), *plan_extras(self.lib_dir), *self._entity_checks()])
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
                           else add_polars if action.file == REQUIREMENTS
                           else add_extras if action.file == SETUP else migrate_seed)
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
        if not tests:
            return text
        return keep_pandas_tests(text) if self._uses_pandas() else keep_pandas_in_spark_tests(text)

    def _uses_pandas(self) -> bool:
        """O motor do pipeline é o pandas (declarado, ou o padrão de antes)?"""
        config = self.pipeline_dir / "config.py"
        if not config.is_file():
            return False
        text = config.read_text(encoding="utf-8")
        return not any(engine in text for engine in ("Engine.SPARK", "Engine.POLARS"))

    def _uses_spark(self) -> bool:
        config = self.pipeline_dir / "config.py"
        return config.is_file() and "Engine.SPARK" in config.read_text(encoding="utf-8")

    def plan(self) -> List[UpgradeAction]:
        actions = [plan_stamped(self.pipeline_dir, relative, pipeline_base(self.lib, relative), self.force)
                   for relative in PIPELINE_BASE_FILES]
        actions.extend(plan_obsolete(self.pipeline_dir, relative, self.force)
                       for relative in PIPELINE_OBSOLETE_FILES if (self.pipeline_dir / relative).is_file())
        actions.extend(plan_requirements(self.pipeline_dir))
        for relative in self._code_files():
            old = (self.pipeline_dir / relative).read_text(encoding="utf-8")
            moved = migrate_pipeline_imports(old, self.lib, tests=relative.startswith("tests/")) != old
            reason = "a base do pipeline saiu da lib: só o import muda" if moved else (
                "o motor padrão passou a ser o Polars; este pipeline segue em pandas")
            planned = plan_edit(relative, old, partial(self._migrated, relative), reason)
            actions.extend([] if planned is None else [planned])
        if _before_polars(self.pipeline_dir / "base" / "__init__.py") and self._uses_spark():
            actions.append(UpgradeAction(
                "config.py", NOTE, "pipeline Spark: o alvo Parquet passa a ser uma pasta de partes, <arquivo>/, no lugar de "
                "um <arquivo>.parquet; confira quem lê o alvo por fora da lib"))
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


def _line_starts(raw: bytes) -> List[int]:
    return [0, *(match.end() for match in re.finditer(rb"\n", raw))]


def _with_argument(text: str, wanted: Callable[[ast.Call], bool], argument: str) -> str:
    """O código com ``argument`` no fim de cada chamada escolhida que ainda não tem ``engine=``."""
    raw = text.encode("utf-8")  # o ast conta colunas em bytes
    starts = _line_starts(raw)
    edits = []
    for call in (node for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Call)):
        if any(k.arg in ("engine", None) for k in call.keywords) or not wanted(call):
            continue
        close = starts[(call.end_lineno or 1) - 1] + (call.end_col_offset or 1) - 1
        values = [*call.args, *(k.value for k in call.keywords)]
        if not values:
            edits.append((close, argument))
            continue
        last = max(starts[(v.end_lineno or 1) - 1] + (v.end_col_offset or 0) for v in values)
        blank = re.sub(rb"#[^\n]*", lambda m: b" " * len(m[0]), raw[last:close])  # vírgula em comentário não conta
        comma = blank.rfind(b",")
        if comma < 0:
            edits.append((last + len(blank.rstrip()), f", {argument}"))
        elif b"\n" in blank[:comma + 1] or b"\n" not in blank:
            edits.append((last + comma + 1, f" {argument},"))
        else:  # um argumento por linha: o novo ganha a dele
            indent = re.match(rb"[ \t]*", raw[max(s for s in starts if s <= last):])
            edits.append((last + blank.index(b"\n"), "\n" + (indent[0].decode() if indent else "") + f"{argument},"))
    for position, piece in sorted(edits, reverse=True):
        raw = raw[:position] + piece.encode("utf-8") + raw[position:]
    return raw.decode("utf-8")


def _imported_as(tree: ast.AST, name: str) -> Set[str]:
    """Os nomes com que ``name`` foi importado (``from ... import check as regra``)."""
    return {alias.asname or alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
            for alias in node.names if alias.name == name}


def _called(call: ast.Call) -> str:
    """O último nome da chamada: ``Pedido.fake(...)`` → ``fake``."""
    return call.func.attr if isinstance(call.func, ast.Attribute) else getattr(call.func, "id", "")


def keep_pandas_checks(text: str) -> str:
    """``@check(...)`` e ``Rule(...)`` dizem ``engine="pandas"``."""
    names = {found for name in ("check", "Rule") for found in _imported_as(ast.parse(text), name)}
    return _with_argument(text, lambda call: _called(call) in names, 'engine="pandas"')


def keep_pandas_engine(text: str) -> str:
    """Põe ``engine=Engine.PANDAS`` no config que não declara o motor."""
    if not _imported_as(ast.parse(text), "PipelineConfig"):
        return text
    changed = _with_argument(text, _is_super_init, "engine=Engine.PANDAS")
    return _import_engine(changed) if changed != text else text


def _is_super_init(call: ast.Call) -> bool:
    func = call.func
    return (isinstance(func, ast.Attribute) and func.attr == "__init__" and isinstance(func.value, ast.Call)
            and getattr(func.value.func, "id", "") == "super" and any(k.arg == "name" for k in call.keywords))


def keep_pandas_tests(text: str) -> str:
    """``PipelineData.for_test()`` e ``Entidade.fake()`` dizem que o step do teste é em pandas."""
    changed = _with_argument(text, lambda call: _called(call) == "for_test", "engine=Engine.PANDAS")
    if changed != text:
        changed = _import_engine(changed)
    return _with_argument(changed, lambda call: _called(call) == "fake", 'engine="pandas"')


def keep_pandas_in_spark_tests(text: str) -> str:
    """``spark.createDataFrame(Entidade.fake())`` segue recebendo um DataFrame do pandas."""
    inside = {(node.lineno, node.col_offset) for call in ast.walk(ast.parse(text))
              if isinstance(call, ast.Call) and _called(call) == "createDataFrame"
              for node in ast.walk(call) if isinstance(node, ast.Call) and _called(node) == "fake"}
    return _with_argument(text, lambda call: (call.lineno, call.col_offset) in inside, 'engine="pandas"')


def _import_engine(text: str) -> str:
    """Acrescenta ``Engine`` ao import da base do pipeline (``.base``, ``..base`` ou ``<pipeline>.base``)."""
    tree = ast.parse(text)
    if _imported_as(tree, "Engine"):
        return text
    found = next((node for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
                  and (node.module or "").split(".")[-1] == "base"
                  and {a.name for a in node.names} & {"PipelineConfig", "PipelineData"}), None)
    if found is None:
        return text
    lines = text.split("\n")
    first, last = found.lineno - 1, (found.end_lineno or found.lineno) - 1
    if first == last and "(" not in lines[first] and "#" not in lines[first]:
        head = lines[first].split(" import ", 1)[0]
        names = [f"{a.name} as {a.asname}" if a.asname else a.name for a in found.names]
        lines[first] = f"{head} import {', '.join(sorted({*names, 'Engine'}))}"
    else:
        lines.insert(last + 1, f"{lines[first].split(' import ', 1)[0]} import Engine")
    return "\n".join(lines)


def pandas_left(text: str) -> List[int]:
    """As linhas que leem ou geram dado pela lib sem dizer o motor: o que chega agora é Polars."""
    return sorted({
        call.lineno for call in ast.walk(ast.parse(text)) if isinstance(call, ast.Call)
        and (_called(call).startswith("read_data_by_") or _called(call) in ("fake", "apply_masks"))
        and isinstance(call.func, (ast.Attribute, ast.Name)) and not any(k.arg == "engine" for k in call.keywords)
    })


def _engine_notes(files: Iterable[Tuple[str, Path]]) -> List[UpgradeAction]:
    """Aviso com arquivo e linha do que lê ou gera dado pela lib sem dizer o motor."""
    notes = []
    for relative, path in files:
        try:
            lines = pandas_left(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError):
            continue
        if lines:
            where = ", ".join(str(n) for n in lines)
            notes.append(UpgradeAction(relative, NOTE, f"linha {where}: a lib devolve Polars aqui; código escrito em pandas "
                                       'pede .to_pandas() (ou engine="pandas" no fake)'))
    return notes


def plan_edit(relative: str, old: str, edit: Callable[[str], str], reason: str) -> Optional[UpgradeAction]:
    """O ajuste de um arquivo da empresa, conferido antes de gravar; o que não é Python válido fica como está."""
    try:
        new = edit(old)
    except SyntaxError as exc:
        return UpgradeAction(relative, NOTE, f"não é Python válido (linha {exc.lineno}): não foi ajustado, confira à mão")
    if new == old:
        return None
    diff = unified_diff(old, new, relative)
    try:
        ast.parse(new)
    except SyntaxError as exc:
        return UpgradeAction(relative, REFUSE, f"o ajuste não daria Python válido (linha {exc.lineno}): ponha o engine à mão",
                             *_count(diff), diff)
    return UpgradeAction(relative, MIGRATE, reason, *_count(diff), diff)


def plan_extras(lib_dir: Path) -> List[UpgradeAction]:
    """O ``setup.py`` da lib com os extras das nuvens novas."""
    path = lib_dir / SETUP
    if not path.is_file():
        return []
    planned = plan_edit(SETUP, path.read_text(encoding="utf-8"), add_extras, "extras novos (pip install <lib>[unity]...)")
    return [] if planned is None else [planned]


def add_extras(text: str) -> str:
    """Acrescenta ao ``EXTRAS`` os que a lib ainda não tem; os que ela tem ficam como estão."""
    def extras(source: str) -> Optional[ast.Dict]:
        return next((node.value for node in ast.parse(source).body if isinstance(node, ast.Assign)
                     and getattr(node.targets[0], "id", "") == "EXTRAS" and isinstance(node.value, ast.Dict)), None)

    whole = resources.files("daedaluspy").joinpath("templates", "lib", "setup.py.tmpl").read_text(encoding="utf-8")
    template = whole[whole.index("EXTRAS = {"):whole.index("\nsetup(")]
    mine, all_of_them = extras(text), extras(template)
    if mine is None or all_of_them is None:
        return text
    have = {getattr(key, "value", None) for key in mine.keys}
    missing = [f"    {ast.get_source_segment(template, key)}: {ast.get_source_segment(template, value)},"
               for key, value in zip(all_of_them.keys, all_of_them.values, strict=True)
               if key is not None and getattr(key, "value", None) not in have]
    lines = text.split("\n")
    end = (mine.end_lineno or 1) - 1
    if not missing or lines[end].strip() != "}":
        return text
    if mine.values and not re.sub(r"#.*", "", lines[end - 1]).rstrip().endswith(","):
        return text  # sem a vírgula final: a empresa mudou o formato
    return "\n".join([*lines[:end], *missing, *lines[end:]])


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
