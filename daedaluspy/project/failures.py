"""
O "como corrigir" de um pipeline que falhou, pelo tipo do erro.

As classes de erro vêm da lib do usuário (cada lib tem a sua cópia da base): a comparação é
pelo nome das classes no MRO, nunca por ``isinstance`` com uma base do daedaluspy.

==========================  ===================================================================
Erro de origem              Como corrigir
==========================  ===================================================================
arquivos que falharam       ``run --file`` de cada arquivo
``OwnershipMissing``        declarar domínio, dono e steward (o mesmo texto do check)
``MaskKeyMissing``          configurar a chave de máscara e conferir com ``doctor --connection``
``SecretError``             conferir o cofre com ``doctor --connection``
``SourceNotFound``          rodar o pipeline que grava a fonte; sem produtor, carregar o bruto
``StorageError``            pelo tipo: criar o container, dar permissão, ``doctor --connection``
``UnknownFile``             ``run --file`` com um dos arquivos listados
step com regra ou contrato  ``run --until <Step>`` para ver a amostra
step com exceção            corrigir o step no arquivo:linha e conferir com ``run --until <Step>``
contrato no save            ``run --until <último step>`` para ver o alvo antes de gravar
outro erro                  ``--verbose`` para o traceback e ``lineage --upstream``
==========================  ===================================================================
"""
import traceback
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, List, Optional, Set

from daedaluspy._validation import storage_error

UNTIL_NOTE = "amostra mascarada, sem gravar"


@dataclass(frozen=True)
class Advice:
    """O que o erro em quatro partes mostra em "Como corrigir" e "Onde"."""

    fix: str
    where: Optional[str] = None


def class_names(exc: BaseException) -> Set[str]:
    return {cls.__name__ for cls in type(exc).__mro__}


class FailureAdvisor:
    """Monta a correção de um pipeline que falhou no ``run``, ``build``, ``backfill`` ou ``run --until``."""

    def __init__(self, project: Any, name: str, day: date, file: Optional[str] = None, until: Optional[str] = None):
        self.project = project
        self.name = name
        self.day = day
        self.file = file
        self.until = until

    # --- comandos sugeridos ---------------------------------------------------------
    def _run(self, extra: str = "") -> str:
        return f"daedaluspy run {self.name} --date {self.day.isoformat()}{extra}"

    def _until_cmd(self, step: str) -> str:
        return self._run(f" --until {step}") + f" ({UNTIL_NOTE})"

    # --- desembrulho ---------------------------------------------------------------
    @staticmethod
    def _unwrap(exc: BaseException) -> BaseException:
        """
        ``PipelineFailed`` guarda o erro de origem em ``cause`` (fora da cadeia de exceções desde o AUD-52;
        lib anterior: em ``__cause__``).
        """
        if "PipelineFailed" in class_names(exc):
            cause = getattr(exc, "cause", None) or exc.__cause__
            if cause is not None:
                return cause
        return exc

    def advise(self, exc: BaseException, run_result: Any = None) -> Advice:
        failed_files = list(getattr(run_result, "failed_files", []) or [])
        if failed_files:
            return Advice("; ".join(self._run(f" --file {f}") for f in failed_files))
        error = self._unwrap(exc)
        step: Optional[BaseException] = error if "StepFailed" in class_names(error) else None
        cause = getattr(step, "cause", None) or error
        names = class_names(cause)
        if "OwnershipMissing" in names:
            gaps = getattr(cause, "gaps", ())
            return Advice(gaps[0].fix if gaps else "declare domínio, dono e steward em governance/domains.py")
        if "MaskKeyMissing" in names:
            return Advice(
                "configure a chave de máscara (DATA_MASK_KEY no cofre, ou na variável de ambiente só em dev) "
                "e confira com daedaluspy doctor --connection; depois " + self._run()
            )
        if "SecretError" in names:
            return Advice("confira o cofre e as variáveis da conexão com daedaluspy doctor --connection; depois "
                          + self._run())
        if "SourceNotFound" in names:
            return self._missing_source(cause)
        storage = storage_error(cause, action="ler e gravar")
        if storage is not None:
            return Advice(f"{storage.fix}; depois {self._run()}")
        if "UnknownFile" in names and self.file is not None:
            return Advice(self._run(" --file <um dos arquivos listados>"))
        if step is not None:
            return self._step_failed(str(getattr(step, "step", "")), cause)
        if "ContractError" in names:
            return self._contract_on_save(cause)
        return Advice(
            f"rode de novo com --verbose para ver o traceback ({self._run(' --verbose')}) e confira as fontes "
            f"com daedaluspy lineage {self.name} --upstream"
        )

    # --- por tipo ------------------------------------------------------------------
    def _missing_source(self, cause: BaseException) -> Advice:
        entity = getattr(cause, "entity", None)
        label = getattr(entity, "__name__", None) or "a fonte"
        graph = self.project.graph
        entity_id = graph.entity_id_of(entity) if entity is not None else None
        producers = [p for p in graph.producers(entity_id) if p != self.name] if entity_id else []
        if producers:
            runs = " e ".join(f"daedaluspy run {p} --date {self.day.isoformat()}" for p in producers)
            return Advice(f"rode antes o pipeline que grava {label}: {runs}; depois " + self._run()
                          + " (ou declare optional=True na fonte, se a falta é esperada)")
        where = f"daedaluspy path {entity_id} --date {self.day.isoformat()}" if entity_id else "o caminho acima"
        seed = (f"; para testar no lake local, daedaluspy seed {entity_id} --date {self.day.isoformat()} grava dado falso"
                if entity_id else "")
        return Advice(f"nenhum pipeline grava {label}: carregue o dado bruto no caminho ({where}) e rode de novo{seed}. "
                      "Ou declare optional=True na fonte, se a falta é esperada")

    def _step_failed(self, step: str, cause: BaseException) -> Advice:
        names = class_names(cause)
        if names & {"DataCheckFailed", "ContractError"}:
            if self.until is not None:
                return Advice(f"ajuste o step {step} ou o dado de origem e rode de novo o mesmo comando")
            return Advice(f"veja o dado que chegou ao step: {self._until_cmd(step)}")
        where = self._step_location(cause)
        place = f" em {where}" if where else ""
        if self.until is not None:
            return Advice(f"corrija o step {step}{place} e rode de novo o mesmo comando", where=where)
        return Advice(f"corrija o step {step}{place} e confira com {self._until_cmd(step)}", where=where)

    def _contract_on_save(self, cause: BaseException) -> Advice:
        info = self.project.pipeline(self.name)
        steps: List[Any] = list(getattr(info.flow, "steps", ()) or ()) if info.flow is not None else []
        where = getattr(cause, "path", None)  # o caminho do alvo que não foi gravado
        if steps:
            return Advice("ajuste o step que monta o alvo ou o contrato da entidade; veja o alvo antes de gravar: "
                          + self._until_cmd(steps[-1].name), where=where)
        return Advice(f"ajuste o contrato do alvo e confira com daedaluspy check {self.name}", where=where)

    def _step_location(self, cause: BaseException) -> Optional[str]:
        """
        O arquivo:linha mais fundo do traceback que está no pacote do pipeline. No ``StepReturnError``
        (``execute`` sem ``return``) nenhuma linha do step falhou: a posição é a do ``execute``, no erro.
        """
        file, line = getattr(cause, "file", None), getattr(cause, "line", None)
        if "StepReturnError" in class_names(cause) and file and line:
            return self._shown_position(Path(file).resolve(), int(line))
        folder = Path(self.project.pipeline(self.name).path).resolve()
        found: Optional[str] = None
        for frame in traceback.extract_tb(cause.__traceback__):
            try:
                path = Path(frame.filename).resolve()
            except (OSError, ValueError):  # frame sem arquivo (<string>, zipimport)
                continue
            if path == folder or folder in path.parents:
                found = self._shown_position(path, frame.lineno)
        return found

    def _shown_position(self, path: Path, line: Optional[int]) -> str:
        """``pasta/arquivo.py:21``, a partir da raiz do projeto quando dá."""
        root = Path(self.project.root).resolve()
        shown = path.relative_to(root) if root in path.parents else path
        return f"{shown.as_posix()}:{line}"
