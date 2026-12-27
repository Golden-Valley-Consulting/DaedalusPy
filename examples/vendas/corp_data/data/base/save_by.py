# daedaluspy-template: data/base/save_by.py v2.2.0 sha256:e16dc3b8cde16c92
"""Layout de gravação da entidade (``save_by``): a pasta e o nome do arquivo, ou a parte da tabela."""
from __future__ import annotations

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from typing import Any, ClassVar, Dict, Optional, Tuple, Type

from .columns import EntityDeclarationError

__all__ = [
    "OUTPUT_STAMP_FORMAT",
    "SaveBy",
    "SaveByDate",
    "SaveByDatetime",
    "SaveByDatetimeLegacy",
    "SaveByFile",
    "SaveBySufix",
    "SaveByTable",
]


_SNAKE = re.compile(r"[a-z0-9]+(?:_[a-z0-9]+)*\Z")


def _snake_name(class_name: str) -> str:
    """``ItemNotaFiscal`` → ``item_nota_fiscal`` (o exemplo da mensagem de ``filename`` ausente)."""
    return re.sub(r"(?<!^)(?=[A-Z])", "_", class_name).lower().strip("_").replace("__", "_")


def _require_snake_case(value: Any, label: str, allow_slash: bool = False) -> str:
    if not isinstance(value, str) or not value:
        raise EntityDeclarationError(f"{label} é obrigatório e deve ser texto.")
    parts = value.split("/") if allow_slash else [value]
    if any(not _SNAKE.match(part) for part in parts):
        hint = " (segmentos separados por '/')" if allow_slash else ""
        raise EntityDeclarationError(
            f"{label} inválido: '{value}'. Use snake_case{hint}, sem barra no começo ou no fim, "
            "sem espaço, acento ou extensão."
        )
    return value


def _require_datetime(value: Any, label: str) -> datetime:
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.combine(value, time())
    raise EntityDeclarationError(f"{label} é obrigatório: passe uma data (datetime ou date), recebido {value!r}.")


class SaveBy(ABC):
    """Layout de gravação: a pasta depois do path_prefix e o nome do arquivo."""

    method_suffix: ClassVar[str] = ""
    label: ClassVar[str] = ""
    doc_folder: ClassVar[str] = ""
    cli_folder: ClassVar[str] = ""

    @abstractmethod
    def folder(self) -> str: ...

    @abstractmethod
    def file_name(self, filename: str, extension: str) -> str: ...

    def doc_file(self, filename: str, extension: str) -> str:
        return f"{filename}.{extension}"

    def cli_file(self, filename: str, extension: str) -> str:
        return f"{filename}.{extension}"

    @property
    def value_name(self) -> str:
        return "date_reference"

    # Em tabela (delta, iceberg, sql) não há pasta: a coluna da lib e o valor que separam o que se lê e grava.
    partition_column: ClassVar[Optional[str]] = None
    partition_doc: ClassVar[str] = ""
    partition_cli: ClassVar[str] = ""

    def partition_value(self) -> Any:
        """O valor de ``partition_column``: data, data e hora ou sufixo (``None``: a tabela inteira)."""
        return None

    @classmethod
    def parse_partition(cls, text: str) -> Any:
        """O inverso de ``partition_text``."""
        return text

    @staticmethod
    def partition_text(value: Any) -> str:
        if isinstance(value, datetime):
            return value.isoformat(timespec="minutes")
        return value.isoformat() if isinstance(value, date) else str(value)


@dataclass(frozen=True)
class SaveByDate(SaveBy):
    """AAAA/MM/AAAA.MM.DD/<filename>.<extensão>"""

    date_reference: datetime
    method_suffix: ClassVar[str] = "date"
    label: ClassVar[str] = "por data"
    doc_folder: ClassVar[str] = "AAAA/MM/AAAA.MM.DD"
    cli_folder: ClassVar[str] = "{yyyy}/{mm}/{yyyy}.{mm}.{dd}"
    partition_column: ClassVar[Optional[str]] = "_date_reference"
    partition_doc: ClassVar[str] = "AAAA-MM-DD"
    partition_cli: ClassVar[str] = "{yyyy}-{mm}-{dd}"

    def __post_init__(self) -> None:
        object.__setattr__(self, "date_reference", _require_datetime(self.date_reference, "date_reference"))

    def folder(self) -> str:
        return self.date_reference.strftime("%Y/%m/%Y.%m.%d")

    def file_name(self, filename: str, extension: str) -> str:
        return f"{filename}.{extension}"

    def partition_value(self) -> date:
        return self.date_reference.date()

    @classmethod
    def parse_partition(cls, text: str) -> date:
        return date.fromisoformat(text)


@dataclass(frozen=True)
class SaveByDatetime(SaveBy):
    """AAAA/MM/AAAA.MM.DD/HH.MM_<filename>.<extensão>"""

    date_reference: datetime
    method_suffix: ClassVar[str] = "datetime"
    label: ClassVar[str] = "por data e hora"
    doc_folder: ClassVar[str] = "AAAA/MM/AAAA.MM.DD"
    cli_folder: ClassVar[str] = "{yyyy}/{mm}/{yyyy}.{mm}.{dd}"

    def __post_init__(self) -> None:
        object.__setattr__(self, "date_reference", _require_datetime(self.date_reference, "date_reference"))

    partition_column: ClassVar[Optional[str]] = "_date_reference"
    partition_doc: ClassVar[str] = "AAAA-MM-DDTHH:MM"
    partition_cli: ClassVar[str] = "{yyyy}-{mm}-{dd}T{HH}:{MI}"

    def folder(self) -> str:
        return self.date_reference.strftime("%Y/%m/%Y.%m.%d")

    def partition_value(self) -> datetime:
        return self.date_reference.replace(second=0, microsecond=0, tzinfo=None)

    @classmethod
    def parse_partition(cls, text: str) -> datetime:
        return datetime.fromisoformat(text)

    def file_name(self, filename: str, extension: str) -> str:
        return f"{self.date_reference:%H.%M}_{filename}.{extension}"

    def doc_file(self, filename: str, extension: str) -> str:
        return f"HH.MM_{filename}.{extension}"

    def cli_file(self, filename: str, extension: str) -> str:
        return f"{{HH}}.{{MI}}_{filename}.{extension}"


@dataclass(frozen=True)
class SaveByDatetimeLegacy(SaveByDatetime):
    """Nome antigo por hora (``9.5<filename>``), para quem já tem arquivos gravados assim."""

    label: ClassVar[str] = "por data e hora, nome antigo"

    def file_name(self, filename: str, extension: str) -> str:
        return f"{self.date_reference.hour}.{self.date_reference.minute}{filename}.{extension}"

    def doc_file(self, filename: str, extension: str) -> str:
        return f"H.M{filename}.{extension}"

    def cli_file(self, filename: str, extension: str) -> str:
        return f"{{H}}.{{M}}{filename}.{extension}"


@dataclass(frozen=True)
class SaveBySufix(SaveBy):
    """<path_sufix>/<filename>.<extensão>"""

    path_sufix: str
    method_suffix: ClassVar[str] = "sufix"
    label: ClassVar[str] = "por sufixo"
    doc_folder: ClassVar[str] = "<path_sufix>"
    cli_folder: ClassVar[str] = "{path_sufix}"
    partition_column: ClassVar[Optional[str]] = "_path_sufix"
    partition_doc: ClassVar[str] = "<path_sufix>"
    partition_cli: ClassVar[str] = "{path_sufix}"

    def __post_init__(self) -> None:
        _require_snake_case(self.path_sufix, "path_sufix", allow_slash=True)

    def folder(self) -> str:
        return self.path_sufix

    def file_name(self, filename: str, extension: str) -> str:
        return f"{filename}.{extension}"

    def partition_value(self) -> str:
        return self.path_sufix

    @property
    def value_name(self) -> str:
        return "path_sufix"


@dataclass(frozen=True)
class SaveByTable(SaveBy):
    """A tabela inteira (delta, iceberg ou sql), sem coluna de data: cadastro, dimensão, tabela que já existe."""

    method_suffix: ClassVar[str] = "table"
    label: ClassVar[str] = "a tabela inteira"

    def folder(self) -> str:
        raise EntityDeclarationError("SaveByTable vale só para tabela (delta, iceberg ou sql), não para arquivo.")

    def file_name(self, filename: str, extension: str) -> str:
        raise EntityDeclarationError("SaveByTable vale só para tabela (delta, iceberg ou sql), não para arquivo.")

    @property
    def value_name(self) -> str:
        return ""


OUTPUT_STAMP_FORMAT = "%Y%m%dT%H%M%S%fZ"  # 20261221T144710123456Z: UTC, compacto, com microssegundos


_OUTPUT_NAME = re.compile(r"^(?P<filename>.+)_(?P<stamp>\d{8}T\d{12}Z)\.(?P<extension>[A-Za-z0-9]{1,8})$")


@dataclass(frozen=True)
class SaveByFile(SaveBy):
    """AAAA/MM/AAAA.MM.DD/<arquivo>: no raw o nome de origem; fora dele ``<filename>_<timestamp>.<ext>``."""

    date_reference: datetime
    method_suffix: ClassVar[str] = "file"
    label: ClassVar[str] = "por arquivo"
    doc_folder: ClassVar[str] = "AAAA/MM/AAAA.MM.DD"
    cli_folder: ClassVar[str] = "{yyyy}/{mm}/{yyyy}.{mm}.{dd}"

    def __post_init__(self) -> None:
        object.__setattr__(self, "date_reference", _require_datetime(self.date_reference, "date_reference"))

    def folder(self) -> str:
        return self.date_reference.strftime("%Y/%m/%Y.%m.%d")

    def file_name(self, filename: str, extension: str) -> str:
        if not filename or "/" in filename or ".." in filename:
            raise EntityDeclarationError(f"Nome de arquivo inválido: {filename!r}.")
        return filename

    @staticmethod
    def output_name(filename: str, extension: str, written_at: datetime) -> str:
        """O nome de um arquivo fora do raw no arquivo a arquivo."""
        if not isinstance(written_at, datetime) or written_at.tzinfo is None:
            raise EntityDeclarationError(
                f"SaveByFile.output_name: written_at deve ser datetime com fuso (UTC); recebeu {written_at!r}.")
        if not filename or "/" in filename or ".." in filename:
            raise EntityDeclarationError(f"SaveByFile.output_name: filename inválido {filename!r}.")
        stamp = written_at.astimezone(timezone.utc).strftime(OUTPUT_STAMP_FORMAT)
        return f"{filename}_{stamp}.{extension.lstrip('.')}"

    @staticmethod
    def parse_output_name(name: str) -> Optional[Tuple[str, datetime, str]]:
        """``(filename, instante, extensão)`` de um nome ``<filename>_<timestamp>.<ext>``; ``None`` se não é um."""
        match = _OUTPUT_NAME.match(str(name))
        if match is None:
            return None
        try:
            moment = datetime.strptime(match.group("stamp"), OUTPUT_STAMP_FORMAT).replace(tzinfo=timezone.utc)
        except ValueError:
            return None
        return match.group("filename"), moment, match.group("extension")

    @classmethod
    def is_output_name(cls, name: str, filename: str, extension: str) -> bool:
        """``name`` é ``<filename>_<timestamp>.<extension>`` desta entidade (o padrão de todo arquivo fora do raw)?"""
        parsed = cls.parse_output_name(name)
        return parsed is not None and parsed[0] == filename and parsed[2] == extension.lstrip(".")

    def doc_file(self, filename: str, extension: str) -> str:
        return "<arquivo>"

    def cli_file(self, filename: str, extension: str) -> str:
        return "{arquivo}"


_LAYOUTS: Dict[str, Tuple[Type[SaveBy], ...]] = {
    "date": (SaveByDate,),
    "datetime": (SaveByDatetime,),
    "sufix": (SaveBySufix,),
    "file": (SaveByFile,),
    "table": (SaveByTable,),
}
