"""
Varredura do código versionado para as políticas PRIV-07 e PRIV-09.

- PRIV-07: código de pipeline, notebook ou da lib que lê o lake direto
  (``pd.read_*``, ``spark.read``, ``pq.read_table``, ``download_blob``...), sem
  passar pela entidade e, portanto, sem a máscara.
- PRIV-09: CPF (com dígito verificador válido), e-mail fora dos domínios de teste
  (RFC 2606/6761) ou telefone em fixtures, notebooks e exemplos versionados.

O achado mostra o arquivo e a linha, nunca o valor encontrado. Nada é pulado em
silêncio: arquivo em outra codificação é lido assim mesmo (UTF-16/32 pelo BOM; o
resto com troca dos bytes inválidos, o que preserva dígitos e e-mail), e o que não
dá para ler (pasta ou arquivo sem permissão, notebook inválido, código que não
compila, arquivo acima de ``MAX_BYTES``) volta como achado ``SKIPPED`` com o
caminho e o motivo, para a política mostrar como aviso.
"""
from __future__ import annotations

import ast
import json
import os
import re
import stat
import subprocess  # noqa: S404  (git ls-files, sem shell)
from dataclasses import dataclass
from pathlib import Path
from typing import AbstractSet, Any, Callable, Iterator, List, Optional, Sequence, Set, Tuple

from daedaluspy.lib_template import MANAGED_FILES
from daedaluspy.project.discovery import _SKIP

TEXT_SUFFIXES = {".py", ".ipynb", ".csv", ".tsv", ".json", ".jsonl", ".txt", ".sql", ".xml", ".yaml", ".yml", ".md"}
DATA_SUFFIXES = {".csv", ".tsv", ".json", ".jsonl", ".txt", ".sql", ".xml", ".yaml", ".yml", ".ipynb"}
MAX_BYTES = 5 * 1024 * 1024  # acima disso o arquivo não é varrido e vira aviso (SKIPPED), nunca silêncio
SKIPPED = "não varrido"
LAKE_DIRS = {"lake", "datalake", "gov", "governance_export"}

READ_FUNCS = {
    "read_csv", "read_parquet", "read_json", "read_excel", "read_table", "read_fwf", "read_orc", "read_feather",
    "read_sql", "read_sql_table", "read_sql_query", "read_xml", "read_pickle", "read_avro", "read_delta",
    "read_ndjson", "scan_parquet", "scan_csv", "scan_ndjson", "scan_delta",
}
READ_MODULES = {"pd", "pandas", "pl", "polars", "dd", "duckdb", "koalas", "ps"}
ARROW_FUNCS = {"read_table", "ParquetFile", "ParquetDataset", "read_pandas", "dataset", "read_csv", "read_json"}
ARROW_MODULES = {"pq", "pa", "ds", "pacsv", "pajson", "parquet", "pyarrow"}
STORAGE_METHODS = {
    "download_blob", "download_file", "get_object", "download_fileobj", "download_as_bytes", "download_as_text",
    "download_to_filename", "readall",
}

_CPF_FORMATTED = re.compile(r"(?<![\d.])(\d{3})\.(\d{3})\.(\d{3})-(\d{2})(?![\d])")
_CPF_DIGITS = re.compile(r"(?<![\d])(\d{11})(?![\d])")
# container@conta depois de abfss:// (abfs, wasb, wasbs) é endereço do Azure, não e-mail
_LAKE_URL = re.compile(r"\b(?:abfss?|wasbs?)://[A-Za-z0-9\-$]+@")
_EMAIL = re.compile(r"[A-Za-z0-9._%+\-]+@((?:[A-Za-z0-9\-]+\.)+[A-Za-z]{2,})")
_PHONE = re.compile(r"(?<![\d])(?:\+55\s?)?\(?\d{2}\)?\s?9\d{4}-\d{4}(?![\d])")
_RESERVED_DOMAINS = ("example.com", "example.org", "example.net", "exemplo.com", "exemplo.com.br")
_RESERVED_TLDS = (".example", ".test", ".invalid", ".localhost", ".local")


@dataclass(frozen=True)
class Hit:
    """Um achado da varredura: arquivo (relativo à raiz), linha e o tipo (nunca o valor)."""

    file: str
    line: int
    kind: str
    detail: str = ""
    unverified: bool = False  # casou só com o formato, sem dígito verificador para conferir


def cpf_valid(digits: str) -> bool:
    if len(digits) != 11 or digits == digits[0] * 11:
        return False
    numbers = [int(d) for d in digits]
    for size in (9, 10):
        total = sum(n * w for n, w in zip(numbers[:size], range(size + 1, 1, -1), strict=True))
        if (total * 10) % 11 % 10 != numbers[size]:
            return False
    return True


def reserved_email_domain(domain: str) -> bool:
    domain = domain.lower()
    return domain in _RESERVED_DOMAINS or domain.endswith(_RESERVED_TLDS) or domain == "localhost" or any(
        domain.endswith("." + d) for d in _RESERVED_DOMAINS
    )


_GIT_UNREADABLE = re.compile(r"could not open directory '([^']+)'")


def _git_files(root: Path, skipped: Optional[List[Hit]] = None) -> Optional[List[Path]]:
    """
    Arquivos versionados sob ``root`` (``None`` se não é um repositório git). Pasta que o git
    não conseguiu abrir (ele só avisa no stderr e sai com 0) entra em ``skipped``.
    """
    try:
        command = ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "."]  # noqa: S607
        env = {**os.environ, "LC_ALL": "C", "LANGUAGE": ""}  # aviso do git em inglês, para reconhecer a pasta
        result = subprocess.run(command, cwd=root, capture_output=True, check=False, timeout=30, env=env)  # noqa: S603
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    if skipped is not None:
        for folder in _GIT_UNREADABLE.findall(result.stderr.decode("utf-8", "replace")):
            skipped.append(Hit(folder.rstrip("/"), 0, SKIPPED, "pasta sem permissão de leitura (git não abriu)"))
    return [root / name for name in result.stdout.decode("utf-8", "replace").split("\0") if name]


def _excluded_dirs(root: Path) -> Set[Path]:
    """O lake local. Se ele é a própria raiz ou uma pasta acima dela, não exclui nada: o projeto inteiro sumiria."""
    excluded: Set[Path] = set()
    lake = os.environ.get("LAKE_LOCAL_ROOT")
    if lake:
        path = Path(lake)
        folder = (path if path.is_absolute() else Path.cwd() / path).resolve()
        if folder != root and folder not in root.parents:
            excluded.add(folder)
    return excluded


def _relative(root: Path, path: Any) -> str:
    try:
        return Path(path).resolve().relative_to(root).as_posix()
    except (ValueError, OSError, TypeError):
        return str(path)


def _tree_files(root: Path, folder: Path, excluded: Set[Path], found: List[Hit]) -> List[Path]:
    """Os arquivos de ``folder`` pela árvore, sem lake, venv e caches."""

    def unreadable(error: OSError) -> None:
        found.append(Hit(_relative(root, error.filename), 0, SKIPPED,
                         f"pasta sem permissão de leitura ({type(error).__name__})"))

    listed: List[Path] = []
    for name, dirs, files in os.walk(folder, onerror=unreadable):
        current = Path(name)
        dirs[:] = sorted(
            d for d in dirs
            if d not in _SKIP and d not in LAKE_DIRS and not d.startswith(".") and not d.endswith(".egg-info")
            and (current / d).resolve() not in excluded
        )
        listed.extend(current / file for file in sorted(files))
    return listed


def _listed_files(root: Path, code_dirs: Sequence[Path], excluded: Set[Path], found: List[Hit]) -> Set[Path]:
    """
    Os arquivos do git, ou a árvore. O git não entra num submódulo nem num repositório dentro do projeto (lista só a
    pasta), e um repositório acima pode ignorar o projeto ou uma lib: o que ele não lista é varrido pela árvore.
    """
    # dentro de um submódulo que não foi baixado, o git devolve a própria pasta
    listed = [path for path in _git_files(root, found) or [] if path.resolve() != root.resolve()]
    if not listed:
        return set(_tree_files(root, root, excluded, found))
    files: Set[Path] = set()
    for path in listed:
        if path.is_dir() and not path.is_symlink():
            inside = _listed_files(path, (), excluded, found)
            if not inside and not any(path.iterdir()):
                found.append(Hit(_relative(root, path), 0, SKIPPED, "submódulo não baixado (git submodule update --init)"))
            files.update(inside)
        else:
            files.add(path)
    for folder in {Path(code).resolve() for code in code_dirs}:
        if root in folder.parents and not any(folder in path.parents for path in files):
            files.update(_tree_files(root, folder, excluded, found))
    return files


def project_files(
    root: Path, skipped: Optional[List[Hit]] = None, code_dirs: Sequence[Path] = ()
) -> Iterator[Path]:
    """
    Arquivos de texto do projeto: os do git quando há repositório; senão a árvore, sem lake,
    venv e caches. Lib ou pipeline (``code_dirs``) que o git não lista é varrido pela árvore.
    Pasta ou arquivo que não dá para ler entra em ``skipped`` (nunca some).
    """
    root = Path(root).resolve()
    excluded = _excluded_dirs(root)
    found: List[Hit] = [] if skipped is None else skipped
    listed = _listed_files(root, code_dirs, excluded, found)
    for path in sorted(listed):
        if path.suffix.lower() not in TEXT_SUFFIXES:
            continue
        if any(parent in excluded for parent in path.resolve().parents):
            continue
        try:
            info = path.stat()
        except FileNotFoundError:
            continue  # listado pelo git, mas apagado da árvore: não há o que varrer
        except OSError as exc:
            found.append(Hit(_relative(root, path), 0, SKIPPED, f"sem acesso ao arquivo ({type(exc).__name__})"))
            continue
        if not stat.S_ISREG(info.st_mode):
            continue
        if info.st_size > MAX_BYTES:
            found.append(Hit(_relative(root, path), 0, SKIPPED,
                             f"{info.st_size / 1024 / 1024:.1f} MB, acima do limite de {MAX_BYTES // 1024 // 1024} MB "
                             "da varredura (dado em massa não deveria estar versionado)"))
            continue
        yield path


def _encoding(path: Path) -> str:
    """UTF-16/32 pelo BOM (exportação "texto Unicode" do Excel); o resto como UTF-8."""
    with open(path, "rb") as handle:
        head = handle.read(4)
    if head.startswith((b"\xff\xfe\x00\x00", b"\x00\x00\xfe\xff")):
        return "utf-32"
    if head.startswith((b"\xff\xfe", b"\xfe\xff")):
        return "utf-16"
    return "utf-8-sig"


def text_lines(path: Path) -> Iterator[str]:
    """
    Linhas do arquivo, sem ler tudo de uma vez. Byte que não é da codificação vira U+FFFD
    (cp1252 e latin-1 continuam varridos: dígitos e e-mail são ASCII).
    """
    with open(path, encoding=_encoding(path), errors="replace") as handle:
        for line in handle:
            yield line.rstrip("\r\n")


def _is_managed(path: Path, lib_dirs: Sequence[Path]) -> bool:
    for lib in lib_dirs:
        try:
            relative = path.resolve().relative_to(lib.resolve()).as_posix()
        except ValueError:
            continue
        return relative in MANAGED_FILES
    return False


def _is_pipeline_base(path: Path) -> bool:
    """Arquivo da base do pipeline como o DaedalusPy gerou (carimbo com hash que bate). Editado à mão, é conferido."""
    from daedaluspy.generators.render import body_of, parse_stamp
    from daedaluspy.lib_template import PIPELINE_BASE_FILES, PIPELINE_OBSOLETE_FILES, content_digest

    if path.name not in {relative.rsplit("/", 1)[-1] for relative in (*PIPELINE_BASE_FILES, *PIPELINE_OBSOLETE_FILES)}:
        return False
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return False
    stamp = parse_stamp(text.split("\n", 1)[0])
    if stamp is None or stamp.file not in (*PIPELINE_BASE_FILES, *PIPELINE_OBSOLETE_FILES):
        return False
    return path.as_posix().endswith("/" + stamp.file) and stamp.digest == content_digest(body_of(text))


def _is_test(path: Path, root: Path) -> bool:
    """Pela pasta dentro do projeto: uma pasta ``tests`` acima dele não desliga a varredura."""
    return "tests" in path.relative_to(root).parts or path.name.startswith("test_") or path.name == "conftest.py"


# ---------------------------------------------------------------------------
# PRIV-07: leitura do lake por fora da entidade
# ---------------------------------------------------------------------------
def _dotted(node: ast.AST) -> str:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    elif isinstance(node, ast.Call):
        parts.append(_dotted(node.func) + "()")
    return ".".join(reversed(parts))


def _parses_source(call: ast.Call) -> bool:
    """``pd.read_xml(data.read(self.notas))`` num step: o conteúdo já veio pela entidade, não do lake."""
    first = call.args[0] if call.args else None
    return (
        isinstance(first, ast.Call) and isinstance(first.func, ast.Attribute) and first.func.attr == "read"
        and isinstance(first.func.value, ast.Name) and first.func.value.id == "data"
    )


def _in_memory(call: ast.Call) -> bool:
    """``pl.read_csv(io.BytesIO(resposta.content))``: abre o que já está em memória, não um caminho do lake."""
    first = call.args[0] if call.args else None
    return isinstance(first, ast.Call) and _dotted(first.func).split(".")[-1] in ("BytesIO", "StringIO")


def direct_reads(source: str) -> List[Tuple[int, str]]:
    """``(linha, chamada)`` de cada leitura direta do lake no código (código que não compila: lista vazia)."""
    try:
        return parse_reads(source)
    except SyntaxError:
        return []


def parse_reads(source: str, service: bool = False) -> List[Tuple[int, str]]:
    """
    Como ``direct_reads``, mas código que não compila levanta ``SyntaxError`` (quem chama avisa).
    ``service``: código de ``<lib>/service/``, que abre a resposta da origem em memória; quem mascara é o
    ``Source.service`` do pipeline.
    """
    tree = ast.parse(source)
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in ("read", "readStream"):
            base = _dotted(node.value).split(".")
            if base and base[-1].lower().replace("()", "") in ("spark", "sparksession", "session", "getorcreate"):
                found.append((node.lineno, f"{_dotted(node.value)}.{node.attr}"))
            continue
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        name = node.func.attr
        owner = _dotted(node.func.value)
        head = owner.split(".")[0] if owner else ""
        last = owner.split(".")[-1] if owner else ""
        if name in READ_FUNCS and (head in READ_MODULES or last in READ_MODULES):
            if _parses_source(node) or (service and _in_memory(node)):
                continue
            found.append((node.lineno, f"{owner}.{name}"))
        elif name in ARROW_FUNCS and (head in ARROW_MODULES or last in ARROW_MODULES):
            found.append((node.lineno, f"{owner}.{name}"))
        elif name in STORAGE_METHODS:
            found.append((node.lineno, f"{owner}.{name}"))
        elif name == "table" and last.lower() in ("spark", "sparksession"):
            found.append((node.lineno, f"{owner}.{name}"))
    return sorted(set(found))


def notebook_code(path: Path) -> List[Tuple[int, str]]:
    """
    Células de código de um .ipynb como ``(célula, fonte)``, sem as linhas mágicas (%, !).
    Notebook que não é JSON levanta ``ValueError`` (quem chama transforma em aviso).
    """
    notebook = json.loads(path.read_text(encoding=_encoding(path), errors="replace"))
    if not isinstance(notebook, dict):
        raise ValueError("notebook sem o objeto de células")
    cells = []
    for index, cell in enumerate(notebook.get("cells", []), start=1):
        if cell.get("cell_type") != "code":
            continue
        source = cell.get("source", "")
        text = "".join(source) if isinstance(source, list) else str(source)
        lines = ["" if line.lstrip().startswith(("%", "!")) else line for line in text.splitlines()]
        cells.append((index, "\n".join(lines)))
    return cells


def lake_bypass(root: Path, code_dirs: Sequence[Path], lib_dirs: Sequence[Path]) -> List[Hit]:
    """
    PRIV-07: leituras diretas do lake em pipelines, libs e notebooks (testes ficam de fora).
    Código ou notebook que não dá para analisar volta como ``SKIPPED``, com o motivo.
    """
    root = Path(root).resolve()
    roots = [Path(d).resolve() for d in code_dirs]
    hits: List[Hit] = []
    skipped: List[Hit] = []
    for path in project_files(root, skipped, code_dirs):
        rel = path.resolve().relative_to(root).as_posix()
        if path.suffix == ".ipynb":
            try:
                cells = notebook_code(path)
            except (OSError, ValueError) as exc:
                hits.append(Hit(rel, 0, SKIPPED, f"notebook ilegível ({type(exc).__name__})"))
                continue
            for cell, source in cells:
                try:
                    reads = parse_reads(source)
                except SyntaxError as exc:
                    hits.append(Hit(rel, 0, SKIPPED, f"célula {cell} não analisada (SyntaxError na linha {exc.lineno})"))
                    continue
                for line, call in reads:
                    hits.append(Hit(rel, line, "leitura direta", f"célula {cell}: {call}"))
            continue
        if not _is_code(path, root, roots, lib_dirs):
            continue
        try:
            reads = parse_reads(path.read_text(encoding=_encoding(path), errors="replace"), service=_is_service(path, lib_dirs))
        except OSError as exc:
            hits.append(Hit(rel, 0, SKIPPED, f"sem acesso ao arquivo ({type(exc).__name__})"))
            continue
        except SyntaxError as exc:
            hits.append(Hit(rel, exc.lineno or 0, SKIPPED, "código não analisado (SyntaxError)"))
            continue
        for line, call in reads:
            hits.append(Hit(rel, line, "leitura direta", call))
    # do que a listagem não leu, interessa ao PRIV-07 a pasta (pode ter código) e o código ou notebook
    code_skips = [
        h for h in skipped
        if h.file.endswith(".ipynb") or (root / h.file).suffix == "" or _is_code(root / h.file, root, roots, lib_dirs)
    ]
    return hits + code_skips


def _is_service(path: Path, lib_dirs: Sequence[Path]) -> bool:
    """Arquivo de ``<lib>/service/``."""
    resolved = path.resolve()
    return any(lib.resolve() / "service" in resolved.parents for lib in lib_dirs)


def _is_code(path: Path, root: Path, roots: Sequence[Path], lib_dirs: Sequence[Path]) -> bool:
    """Arquivo ``.py`` de pipeline ou lib que o PRIV-07 confere (sem testes e sem a base gerada, intacta)."""
    if path.suffix != ".py" or _is_test(path, root) or _is_managed(path, lib_dirs) or _is_pipeline_base(path):
        return False
    resolved = path.resolve()
    return any(folder == resolved or folder in resolved.parents for folder in roots)


# ---------------------------------------------------------------------------
# PRIV-09: dado pessoal real versionado
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Identifier:
    """Formato de identificador declarado com ``rules.identifier`` (SSN, NIF, DNI...)."""

    name: str
    pattern: str
    valid: Optional[Callable[[str], bool]] = None  # sem conferência de dígito, o achado é só aviso


_INLINE_FLAGS = re.compile(r"^\(\?[aiLmsux]+\)")


def _identifiers_in_line(text: str, suffix: str, identifiers: Sequence[Identifier]) -> List[Identifier]:
    if suffix not in DATA_SUFFIXES and suffix != ".py":
        return []
    found = []
    for item in identifiers:
        body = _INLINE_FLAGS.sub("", item.pattern)  # "(?i)" só pode abrir a expressão
        for match in re.finditer(rf"(?<!\w)(?:{body})(?!\w)", text, re.compile(item.pattern).flags):
            start, end = match.span()
            quoted = suffix != ".py" or (text[start - 1:start] in "'\"" and text[end:end + 1] in "'\"")
            if match.group(0) and quoted and (item.valid is None or item.valid(match.group(0))):
                found.append(item)
                break
    return found


def _personal_in_line(text: str, suffix: str, in_governance: bool, contacts: AbstractSet[str] = frozenset()) -> List[str]:
    kinds = []
    for match in _CPF_FORMATTED.finditer(text):
        if cpf_valid("".join(match.groups())):
            kinds.append("CPF")
            break
    else:
        if suffix in DATA_SUFFIXES or suffix == ".py":
            for match in _CPF_DIGITS.finditer(text):
                start, end = match.span()
                quoted = suffix != ".py" or (text[start - 1:start] in "'\"" and text[end:end + 1] in "'\"")
                if quoted and cpf_valid(match.group(1)):
                    kinds.append("CPF")
                    break
    if not in_governance and suffix != ".md":
        for match in _EMAIL.finditer(_LAKE_URL.sub("", text)):
            if not reserved_email_domain(match.group(1)) and match.group(0).lower() not in contacts:
                kinds.append("e-mail")
                break
    if suffix in DATA_SUFFIXES or suffix == ".py":
        if _PHONE.search(text):
            kinds.append("telefone")
    return kinds


def personal_data(root: Path, lib_dirs: Sequence[Path], identifiers: Sequence[Identifier] = (),
                  contacts: AbstractSet[str] = frozenset(), code_dirs: Sequence[Path] = ()) -> List[Hit]:
    """
    PRIV-09: CPF válido, e-mail real, telefone ou identificador declarado em arquivos versionados.
    ``contacts``: caixas de grupo que a governança declara, em minúsculas; aparecem no contrato ODCS e não são achado.
    O que não pôde ser varrido (sem permissão, acima de ``MAX_BYTES``) volta como ``SKIPPED``.
    """
    root = Path(root).resolve()
    hits: List[Hit] = []
    skipped: List[Hit] = []
    for path in project_files(root, skipped, [*lib_dirs, *code_dirs]):
        if _is_managed(path, lib_dirs):
            continue
        rel = path.resolve().relative_to(root).as_posix()
        in_governance = "governance" in path.relative_to(root).parts or path.name in ("setup.py", "pyproject.toml", "setup.cfg")
        suffix = path.suffix.lower()
        try:
            for number, line in enumerate(text_lines(path), start=1):
                for kind in _personal_in_line(line, suffix, in_governance, contacts):
                    hits.append(Hit(rel, number, kind))
                for item in _identifiers_in_line(line, suffix, identifiers):
                    hits.append(Hit(rel, number, item.name, unverified=item.valid is None))
        except OSError as exc:
            hits.append(Hit(rel, 0, SKIPPED, f"sem acesso ao arquivo ({type(exc).__name__})"))
    return hits + skipped


__all__ = [
    "MAX_BYTES", "SKIPPED", "Hit", "Identifier", "cpf_valid", "direct_reads", "lake_bypass", "parse_reads", "personal_data",
    "project_files", "reserved_email_domain", "text_lines",
]
