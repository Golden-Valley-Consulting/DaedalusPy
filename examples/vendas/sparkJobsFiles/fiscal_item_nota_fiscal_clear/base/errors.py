# daedaluspy-template: base/errors.py v2.2.0 sha256:145d1777abf68f12
"""Os erros do pipeline: configuração, fonte, step, dono ausente, log não entregue."""

from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
    List,
    Optional,
    Sequence,
)

from corp_data.governance.types import EntityOwnership
from corp_data.tools.logger.redact import (
    scrub_text,
)

if TYPE_CHECKING:
    from .step import StepResult


class PipelineConfigError(ValueError):
    """Pipeline declarado fora do padrão: o erro sai no import, antes de qualquer dado."""


class PipelineError(RuntimeError):
    """Falha ao rodar o pipeline."""


class UnknownSource(PipelineError, KeyError):
    """Nome de fonte que não existe no config ou que o step não declarou em ``reads``."""

    def __str__(self) -> str:
        return str(self.args[0]) if self.args else ""


class SourceNotFound(PipelineError):
    """Dado da fonte não existe para a data; a mensagem traz o caminho procurado e ``entity``, a classe da fonte."""

    def __init__(self, message: str, entity: Optional[type] = None):
        super().__init__(message)
        self.entity = entity


class StepReturnError(PipelineError):
    """``execute()`` não devolveu um DataFrame; ``file`` e ``line`` apontam o ``execute`` do step."""

    def __init__(self, message: str, file: Optional[str] = None, line: Optional[int] = None):
        super().__init__(message)
        self.file = file
        self.line = line


class SourceReadError(PipelineError):
    """Um arquivo de origem não se deixou ler (sumiu, sem permissão, Parquet truncado, CSV quebrado)."""

    def __init__(self, message: str, cause: Optional[BaseException] = None):
        super().__init__(message)
        self.cause = cause


class UnknownFile(PipelineError):
    """``--file``/``run_file`` com um nome que não está na janela; a mensagem sugere o mais parecido."""


class MissingDateReference(PipelineError):
    """O pipeline foi chamado sem data de referência (nada de ``date.today()`` escondido)."""


class DataCheckFailed(Exception):
    """Levantada por um step de checagem: regra de negócio quebrou, o pipeline para antes de gravar."""

    def __init__(self, message: str, sample: Any = None):
        super().__init__(message)
        self.message = message
        self.sample = sample


class StepFailed(PipelineError):
    """Um step falhou. Traz o número, o nome do step e o resultado FAILED."""

    def __init__(
        self, step: str, number: Optional[int], total: Optional[int], cause: BaseException, result: "StepResult"
    ):
        self.step = step
        self.number = number
        self.total = total
        self.cause = cause
        self.result = result
        position = f"{number}/{total} " if number is not None and total is not None else ""
        super().__init__(f"FALHOU no step {position}{step}: {result.error or scrub_text(str(cause))}")


class OwnershipMissing(PipelineError):
    """O alvo ou uma entidade que o pipeline lê não tem dono (GOV-01, GOV-02)."""

    exit_code = 3

    def __init__(self, missing: Sequence[EntityOwnership]):
        self.missing = tuple(missing)
        if not self.missing:
            raise ValueError("OwnershipMissing precisa de ao menos uma entidade sem dono.")
        self.entity = self.missing[0].entity
        self.gaps = self.missing[0].gaps
        what = "; ".join(
            f"{item.entity.__name__} ({item.role}) sem dono: "
            + ", ".join(f"{gap.code} {gap.message}" for gap in item.gaps)
            for item in self.missing
        )
        where = "; ".join(
            f"{item.entity.__module__}.{item.entity.__name__} ("
            + ", ".join(dict.fromkeys(f"self.{gap.attr}" for gap in item.gaps))
            + ")"
            for item in self.missing
        )
        fixes = " | ".join(dict.fromkeys(gap.fix for item in self.missing for gap in item.gaps))
        super().__init__(f"{what}. Onde: {where}. Como corrigir: {fixes}. Nada foi lido nem gravado.")


class FilesFailed(PipelineError):
    """Arquivo a arquivo: um ou mais arquivos falharam. Os outros seguiram (ou não, com stop_on_file_error)."""

    def __init__(self, files: List[str], pipeline: str, stop: bool, exit_code: int = 1):
        self.files = list(files)
        self.exit_code = exit_code
        how = "parou no primeiro (stop_on_file_error = True)" if stop else "os outros seguiram"
        super().__init__(f"{len(self.files)} arquivo(s) falharam: {', '.join(self.files)}; {how}.")


class EngineError(PipelineError):
    """O motor não consegue fazer o que o pipeline declarou (pacote ausente, formato sem suporte)."""
