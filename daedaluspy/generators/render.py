"""
Renderização dos templates de código (``daedaluspy/templates/*.tmpl``).

Os templates pequenos usam ``string.Template`` (``${nome}``): chaves ``{}`` do
código Python ficam como estão, sem escape. Variável faltando é erro, nunca
texto em branco.
"""
from importlib import resources
from pathlib import Path
from string import Template
from typing import Iterable, Mapping, NamedTuple, Optional

from daedaluspy._validation import NOTHING_CREATED, DaedalusError, write_file
from daedaluspy.lib_template import STAMP_PREFIX, TEMPLATE_VERSION, content_digest, stamp_line

_TEMPLATES = resources.files("daedaluspy") / "templates"
_LIB_TEMPLATE = resources.files("daedaluspy") / "lib_template"


def render(template_name: str, **values: object) -> str:
    """Lê ``templates/<template_name>`` e substitui todas as variáveis."""
    source = _TEMPLATES.joinpath(template_name)
    if not source.is_file():
        raise DaedalusError(f"Template '{template_name}' não existe no pacote daedaluspy.")
    text = source.read_text(encoding="utf-8")
    try:
        return Template(text).substitute({key: str(value) for key, value in values.items()})
    except KeyError as exc:
        raise DaedalusError(f"Template '{template_name}': falta a variável {exc.args[0]!r}.") from exc
    except ValueError as exc:
        raise DaedalusError(f"Template '{template_name}' inválido: {exc}.") from exc


def lib_template_source(relative_path: str) -> str:
    """Conteúdo de um arquivo base de ``daedaluspy/lib_template`` (sem carimbo)."""
    source = _LIB_TEMPLATE.joinpath(*relative_path.split("/"))
    if not source.is_file():
        raise DaedalusError(f"Arquivo base '{relative_path}' não existe em daedaluspy/lib_template.")
    return source.read_text(encoding="utf-8")


def stamped(relative_path: str, version: str = TEMPLATE_VERSION) -> str:
    """Arquivo base com o carimbo ``# daedaluspy-template: <arquivo> v<versão> sha256:<hash>`` na linha 1."""
    body = lib_template_source(relative_path)
    return f"{stamp_line(relative_path, version, content_digest(body))}\n{body}"


def pipeline_base(lib: str, relative: str, version: str = TEMPLATE_VERSION) -> str:
    """Um arquivo da pasta ``base/`` do pipeline (``base/flow.py``), com o carimbo e os imports da lib ``lib``."""
    source = resources.files("daedaluspy").joinpath("pipeline_template", *relative.split("/"))
    if not source.is_file():
        raise DaedalusError(f"Arquivo base '{relative}' não existe em daedaluspy/pipeline_template.")
    body = source.read_text(encoding="utf-8").replace("daedaluspy.lib_template.", f"{lib}.")
    return f"{stamp_line(relative, version, content_digest(body))}\n{body}"


def base_version(lib_dir: Path) -> Optional[str]:
    """A versão da base de uma lib, pelo carimbo; ``None`` sem base ou sem carimbo."""
    path = lib_dir / "data" / "base" / "__init__.py"
    if not path.is_file():
        path = lib_dir / "data" / "base.py"  # até a 2.1 em desenvolvimento
    if not path.is_file():
        return None
    stamp = parse_stamp(path.read_text(encoding="utf-8").split("\n", 1)[0])
    return None if stamp is None else stamp.version


def require_current_base(lib_dir: Path, command: str) -> None:
    """Base de outra versão: o código gerado agora não carregaria nela."""
    version = base_version(lib_dir)
    if version is not None and version != TEMPLATE_VERSION:
        raise DaedalusError(
            f"A base da lib {lib_dir.name} está na v{version} e o DaedalusPy instalado gera código para a v{TEMPLATE_VERSION}.",
            where=str(lib_dir), fix=f"daedaluspy upgrade --dry-run, depois daedaluspy upgrade, e rode o {command} de novo",
            code="LIB_OUTDATED", not_done="Nada foi criado nem alterado.")


class Stamp(NamedTuple):
    """Carimbo de um arquivo base: arquivo, versão e hash do conteúdo gerado (``None`` na 2.0.0)."""

    file: str
    version: str
    digest: Optional[str] = None


def parse_stamp(first_line: str) -> Optional[Stamp]:
    """Interpreta a linha 1 de um arquivo base; ``None`` se não é um carimbo."""
    first = first_line.strip()
    if not first.startswith(STAMP_PREFIX):
        return None
    parts = first[len(STAMP_PREFIX):].split()
    if len(parts) not in (2, 3) or not parts[1].startswith("v"):
        return None
    digest = None
    if len(parts) == 3:
        if not parts[2].startswith("sha256:"):
            return None
        digest = parts[2][len("sha256:"):]
    return Stamp(parts[0], parts[1][1:], digest)


def stamp_of(path: Path) -> Optional[Stamp]:
    """Carimbo completo de um arquivo, ou ``None`` se não existe ou não tem carimbo."""
    if not path.is_file():
        return None
    with path.open(encoding="utf-8") as handle:
        return parse_stamp(handle.readline())


def read_stamp(path: Path) -> "tuple[str, str] | None":
    """Lê o carimbo da linha 1: ``(arquivo, versão)``, ou ``None`` se o arquivo não tem carimbo."""
    stamp = stamp_of(path)
    return None if stamp is None else (stamp.file, stamp.version)


def body_of(text: str) -> str:
    """Conteúdo de um arquivo base sem a linha do carimbo."""
    return text.split("\n", 1)[1] if "\n" in text else ""


def indent(lines: Iterable[str], spaces: int) -> str:
    """Junta linhas com a mesma indentação (linhas vazias ficam vazias)."""
    pad = " " * spaces
    return "\n".join(f"{pad}{line}" if line else "" for line in lines)


def write_all(files: Mapping[Path, str], force: bool) -> None:
    """Confere todos os destinos antes de escrever o primeiro: nada fica pela metade."""
    if not force:
        existing = sorted(str(path) for path in files if path.exists())
        if existing:
            raise DaedalusError(
                f"Já existe: {', '.join(existing)}.", where=existing[0], code="FILE_EXISTS",
                fix="rode de novo com --dry-run para ver o diff, ou com --force para sobrescrever",
                not_done=NOTHING_CREATED,
            )
    for path, content in files.items():
        write_file(path, content, force=True)
