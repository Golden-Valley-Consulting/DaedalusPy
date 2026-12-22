"""
Validação de entradas e escrita segura de arquivos.

Todo nome que vira caminho de arquivo ou código Python gerado passa por aqui.
A regra é falhar alto: entrada inválida ou arquivo existente geram erro, nunca
um fallback silencioso.
"""
import difflib
import keyword
import re
from pathlib import Path
from typing import Iterable, List, Optional, Tuple, Union

PathLike = Union[str, Path]

# Códigos de saída do CLI. Único lugar com os valores e a precedência:
# commands.base e project.runner importam daqui.
EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2  # erro de uso (nome, flag ou alvo inválido): nada é executado
EXIT_CONTRACT = 3
EXIT_FRESHNESS = 4
EXIT_INTERRUPTED = 130

# UX-06: com mais de um problema, vale o mais forte, 130 > 2 > 1 > 3 > 4 > 0. Falha de
# infraestrutura vem antes de contrato porque o alerta vai para quem opera.
EXIT_PRECEDENCE = (EXIT_INTERRUPTED, EXIT_USAGE, EXIT_FAILURE, EXIT_CONTRACT, EXIT_FRESHNESS, EXIT_OK)


def combine_exit_codes(codes: Iterable[int]) -> int:
    """Código final quando vários nós ou problemas terminam com códigos diferentes (UX-06, RUN-07, BLD-04)."""
    found = set(codes)
    for code in EXIT_PRECEDENCE:
        if code in found:
            return code
    return max(found) if found else EXIT_OK


NOTHING_CREATED = "Nada foi criado nem alterado."

# Tipos aceitos em anotações geradas: nomes simples ou pontuados, com genéricos
# simples (ex.: "str", "datetime.date", "List[int]", "Optional[str]").
_TYPE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*(\[[A-Za-z0-9_.,\[\] ]+\])?$")


class DaedalusError(Exception):
    """
    Erro do CLI: a mensagem é mostrada ao usuário e o processo sai com ``exit_code`` (padrão 1).

    O formato de erro tem quatro partes: o que falhou (a mensagem), ``where`` (pipeline,
    step, entidade, caminho), ``fix`` (de preferência um comando pronto) e ``not_done``
    (o que não aconteceu, ex.: "Nada foi gravado."). ``code`` é um código estável
    (``SELECTOR_EMPTY``, ``PIPELINE_UNKNOWN``...) que vai para o JSON.
    """

    def __init__(
        self,
        message: str,
        exit_code: int = 1,
        *,
        where: Optional[str] = None,
        fix: Optional[str] = None,
        not_done: Optional[str] = None,
        code: Optional[str] = None,
    ):
        super().__init__(message)
        self.message = message
        self.exit_code = exit_code
        self.where = where
        self.fix = fix
        self.not_done = not_done
        self.code = code


def usage(message: str, where: Optional[str], fix: Optional[str], code: str = "USAGE",
          not_done: str = NOTHING_CREATED) -> "DaedalusError":
    """Erro de uso de um gerador (exit 2) em quatro partes: o que, onde, como corrigir e "Nada foi criado"."""
    return DaedalusError(message, EXIT_USAGE, where=where, fix=fix, code=code, not_done=not_done)


def closest(value: str, options: Iterable[str]) -> Optional[str]:
    """O nome mais parecido com ``value`` (sem diferenciar maiúsculas), ou ``None``."""
    by_lower = {str(option).lower(): str(option) for option in sorted({str(o) for o in options})}
    typed = str(value).lower()
    close = difflib.get_close_matches(typed, list(by_lower), n=1, cutoff=0.6)
    if not close and len(typed) >= 3:  # 'nome' → 'nome_cliente': prefixo único também vale como sugestão
        prefixed = [lower for lower in by_lower if lower.startswith(typed)]
        close = prefixed if len(prefixed) == 1 else []
    return by_lower[close[0]] if close else None


def did_you_mean(value: str, options: Iterable[str], label: str = "Opções", limit: int = 12) -> str:
    """
    Sugestão para nome digitado errado (nunca corrige sozinho):
    ``" Você quis dizer 'pedidos'? Fontes: clientes, pedidos, regioes."``
    """
    known = sorted({str(option) for option in options})
    close = closest(value, known)
    hint = f" Você quis dizer '{close}'?" if close else ""
    shown = ", ".join(known[:limit]) + (f" (+{len(known) - limit})" if len(known) > limit else "")
    return f"{hint} {label}: {shown or 'nenhum'}."


def _identifier_suggestion(value: str) -> Optional[str]:
    """``'Corp Data'`` → ``'corp_data'``, ``'../fora'`` → ``'fora'``; ``None`` quando não há palpite seguro."""
    candidate = re.sub(r"[^0-9A-Za-z_]+", "_", value.strip()).strip("_")
    if " " in value.strip() or "-" in value:
        candidate = candidate.lower()
    if not candidate or candidate == value or not candidate.isidentifier() or keyword.iskeyword(candidate):
        return None
    return candidate


def validate_identifier(value: Optional[str], label: str) -> str:
    """
    Garante que ``value`` é um identificador Python válido e não é palavra reservada.
    Inválido é erro de uso (exit 2), com onde, como corrigir e "Nada foi criado".
    """
    if value is None or not isinstance(value, str) or not value:
        raise DaedalusError(f"{label} é obrigatório.", EXIT_USAGE, where=label, code="NAME_REQUIRED",
                            fix=f"informe {label.lower()}, ex.: corp_data", not_done=NOTHING_CREATED)
    if not value.isascii() or not value.isidentifier() or keyword.iskeyword(value):
        reason = "é palavra reservada do Python" if keyword.iskeyword(value) else (
            "use só letras sem acento, números e '_', começando por letra ou '_'")
        suggestion = _identifier_suggestion(value)
        hint = f" Você quis dizer '{suggestion}'?" if suggestion else ""
        raise DaedalusError(
            f"{label} inválido: {value!r} ({reason}).{hint}", EXIT_USAGE, where=label, code="NAME_INVALID",
            fix=f"use {suggestion!r}" if suggestion else "use um nome como corp_data (pacote) ou PedidoVenda (classe)",
            not_done=NOTHING_CREATED,
        )
    return value


_PASCAL = re.compile(r"^[A-Z][A-Za-z0-9]*$")


def validate_class_name(value: Optional[str], label: str) -> str:
    """
    Nome de classe em PascalCase (``PedidoVenda``, ``UserAPI``). Nunca corrige sozinho:
    ``pessoa_ruim`` é erro de uso (exit 2) com "Você quis dizer 'PessoaRuim'?".
    """
    validate_identifier(value, label)
    assert value is not None  # noqa: S101 - validate_identifier já recusou None
    if not _PASCAL.match(value):
        suggestion = "".join(part[:1].upper() + part[1:] for part in value.split("_") if part)
        hint = f" Você quis dizer '{suggestion}'?" if _PASCAL.match(suggestion) else ""
        raise DaedalusError(
            f"{label} {value!r} não está em PascalCase.{hint}", EXIT_USAGE, where=label, code="NAME_NOT_PASCAL",
            fix=(f"use {suggestion!r} (classe em PascalCase; o arquivo fica em snake_case: {to_snake_case(suggestion)})"
                 if hint else "use PascalCase, ex.: PedidoVenda"),
            not_done=NOTHING_CREATED,
        )
    return value


_SNAKE_BOUNDARY = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")


def to_snake_case(name: str) -> str:
    """Nome de módulo/arquivo: ``PedidoVenda`` -> ``pedido_venda``, ``UserAPI`` -> ``user_api``."""
    snake = _SNAKE_BOUNDARY.sub("_", name).lower()
    snake = re.sub(r"_+", "_", snake).strip("_")
    return validate_identifier(snake, "Nome do módulo")


def to_pascal_case(name: str) -> str:
    """Nome de classe: ``pedido_venda`` -> ``PedidoVenda``; ``PedidoVenda`` fica igual."""
    pascal = "".join(part[:1].upper() + part[1:] for part in name.split("_") if part)
    return validate_identifier(pascal, "Nome da classe")


def validate_type_annotation(value: str, label: str) -> str:
    """Valida uma anotação de tipo simples usada em código gerado."""
    if not value or not _TYPE_RE.match(value) or value.count("[") != value.count("]"):
        raise DaedalusError(f"{label} inválido: '{value}'.", EXIT_USAGE, where=label, code="TYPE_INVALID",
                            fix="use um tipo simples, ex.: str, int, decimal", not_done=NOTHING_CREATED)
    return value


def parse_columns(raw: Optional[Iterable[str]]) -> List[Tuple[str, Optional[str]]]:
    """
    Converte ``["nome:str,idade:int", "ativo:bool"]`` em
    ``[("nome", "str"), ("idade", "int"), ("ativo", "bool")]``.

    Aceita colunas separadas por espaço (vários argumentos) ou por vírgula.
    O tipo é opcional.
    """
    columns: List[Tuple[str, Optional[str]]] = []
    seen = set()
    for chunk in raw or []:
        for item in chunk.split(","):
            item = item.strip()
            if not item:
                continue
            raw_name, _, raw_type = item.partition(":")
            name = validate_identifier(raw_name.strip(), "Nome de coluna")
            col_type: Optional[str] = raw_type.strip() or None
            if col_type is not None:
                validate_type_annotation(col_type, f"Tipo da coluna '{name}'")
            if name.lower() in seen:
                raise DaedalusError(f"Coluna duplicada: '{name}'.", EXIT_USAGE, where="--columns",
                                    code="COLUMN_DUPLICATE", fix="declare cada coluna uma vez",
                                    not_done=NOTHING_CREATED)
            seen.add(name.lower())
            columns.append((name, col_type))
    return columns


def ensure_within(base: PathLike, target: PathLike) -> Path:
    """Garante que ``target`` resolvido fica dentro de ``base``."""
    base_resolved = Path(base).resolve()
    target_resolved = Path(target).resolve()
    if target_resolved != base_resolved and base_resolved not in target_resolved.parents:
        raise DaedalusError(f"Caminho '{target}' sai do diretório permitido '{base}'.", EXIT_USAGE,
                            where=str(target), code="PATH_OUTSIDE", not_done=NOTHING_CREATED,
                            fix=f"use um caminho dentro de {base}")
    return target_resolved


def write_file(path: PathLike, content: str, force: bool = False) -> Path:
    """Escreve ``content`` em ``path`` sem sobrescrever arquivo existente, a menos que ``force``."""
    path = Path(path)
    if path.exists() and not force:
        raise DaedalusError(
            f"O arquivo '{path}' já existe.", where=str(path), code="FILE_EXISTS", not_done=NOTHING_CREATED,
            fix="rode com --dry-run para ver o diff; --force sobrescreve",
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def is_library_dir(path: Path) -> bool:
    """Uma biblioteca DaedalusPy é um pacote com ``data/`` ou ``service/``."""
    return (
        (path / "__init__.py").is_file()
        and ((path / "data").is_dir() or (path / "service").is_dir())
    )


def find_library(lib: Optional[str] = None, cwd: Optional[PathLike] = None) -> Path:
    """
    Localiza o diretório da biblioteca.

    Com ``lib``: procura ``./<lib>`` ou o próprio diretório atual se ele se chama ``lib``.
    Sem ``lib``: usa o diretório atual (ou um pai) se for uma biblioteca; senão,
    a única biblioteca entre os subdiretórios do diretório atual.
    """
    cwd = Path(cwd or Path.cwd()).resolve()
    if lib:
        validate_identifier(lib, "Nome da biblioteca (--lib)")
        for candidate in (cwd / lib, cwd):
            if candidate.name == lib and is_library_dir(candidate):
                return candidate
        for parent in cwd.parents:
            if parent.name == lib and is_library_dir(parent):
                return parent
        raise DaedalusError(f"Biblioteca '{lib}' não encontrada a partir de '{cwd}'.", EXIT_USAGE, where="--lib",
                            code="LIB_UNKNOWN", fix="rode na pasta do projeto ou informe --lib <nome>",
                            not_done=NOTHING_CREATED)

    for candidate in [cwd, *cwd.parents]:
        if is_library_dir(candidate):
            return candidate

    children = sorted(
        child for child in cwd.iterdir() if child.is_dir() and is_library_dir(child)
    )
    if len(children) == 1:
        return children[0]
    if not children:
        raise DaedalusError(
            f"Nenhuma biblioteca encontrada a partir de '{cwd}'.", EXIT_USAGE, where=str(cwd), code="LIB_MISSING",
            fix="daedaluspy create-lib <nome> (ou informe --lib <nome>)", not_done=NOTHING_CREATED,
        )
    names = ", ".join(child.name for child in children)
    raise DaedalusError(f"Mais de uma biblioteca encontrada ({names}).", EXIT_USAGE, where=str(cwd),
                        code="LIB_AMBIGUOUS", fix=f"informe --lib <nome> ({names})", not_done=NOTHING_CREATED)


def describe_exception(exc: BaseException) -> str:
    """``Tipo: mensagem`` sem segredo nem dado pessoal: mensagem de driver e de step costuma trazer os dois."""
    from daedaluspy.lib_template.tools.logger.redact import scrub_text

    return scrub_text(f"{type(exc).__name__}: {exc}")


DOCTOR_CONNECTION = "confira com daedaluspy doctor --connection"


def storage_error(exc: BaseException, *, action: str = "acessar", where: Optional[str] = None,
                  not_done: Optional[str] = None, context: str = "erro de storage") -> Optional[DaedalusError]:
    """
    ``StorageError`` da lib (comparado pelo nome da classe: cada lib tem a sua cópia) como erro
    de domínio em quatro partes, com a correção pelo tipo. Outro erro: ``None``.
    """
    names = {cls.__name__ for cls in type(exc).__mro__}
    if "StorageError" not in names:
        return None
    if "StorageContainerMissing" in names:
        fix = (f"crie o container (ou corrija o destino) e dê à identidade em uso permissão para {action} nele; "
               + DOCTOR_CONNECTION)
    elif "StoragePermissionError" in names:
        fix = f"dê à identidade em uso permissão para {action} no container; " + DOCTOR_CONNECTION
    elif "StorageNotFound" in names:
        fix = "confira o caminho e a data; " + DOCTOR_CONNECTION
    else:
        fix = "confira a conexão e a credencial do lake; " + DOCTOR_CONNECTION
    return DaedalusError(f"{context}: {describe_exception(exc)}", EXIT_FAILURE, where=where, fix=fix,
                         not_done=not_done, code="STORAGE")


def scrub(text: Optional[str]) -> Optional[str]:
    """Texto livre (mensagem, traceback) com segredo, CPF, e-mail e telefone trocados por ``***``."""
    from daedaluspy.lib_template.tools.logger.redact import scrub_text

    return None if text is None else scrub_text(text)
