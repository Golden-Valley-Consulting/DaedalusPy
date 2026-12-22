"""
Comando test: testa o **dado gravado** de uma ou várias entidades numa data.

``test <Entidade> --date D`` lê a partição pelo ``read_data_by_*`` da lib (a regra de
coluna pessoal roda no valor aberto, dentro da leitura) e roda as regras da entidade no
DataFrame devolvido, que já vem mascarado. É o mesmo teste que o ``build`` faz no alvo
(``Runner.test_entity``). Não grava nada no lake; registra o resultado em
``.daedaluspy/run_results.json``.

Teste de código (step, pipeline) é pytest: ``daedaluspy test --unit [pipeline]``. Por
compatibilidade, ``daedaluspy test`` sem argumentos e ``daedaluspy test <pipeline>`` sem
``--date`` também rodam o pytest.
"""
import argparse
import importlib.util
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.commands.base import EXIT_FAILURE, EXIT_USAGE, Command, CommandResult, arg
from daedaluspy.commands.common import (
    DATE_EXAMPLE,
    add_project_argument,
    add_select_arguments,
    load_project,
    parse_moment,
    selection_args,
)
from daedaluspy.commands.run import node_errors
from daedaluspy.project.discovery import find_libs, find_pipeline_dir, find_pipelines
from daedaluspy.project.project import Project
from daedaluspy.project.reader import layout_of
from daedaluspy.project.runner import (
    EXIT_OK,
    FAILED,
    SKIPPED,
    NodeResult,
    Runner,
    RunSession,
    exit_code_for,
)

_NO_TESTS = 5  # código do pytest quando não coleta nenhum teste


class TestCommand(Command):
    __test__ = False  # não é classe de teste do pytest

    name = "test"
    help = "Testa o dado gravado de uma entidade numa data (regras do contrato); --unit roda o pytest"
    description = (
        "Testa o DADO GRAVADO: lê a partição pelo read_data_by_* da lib e roda as regras da entidade\n"
        "(primary_key, nulidade, rules e @check). Regra de coluna pessoal roda no valor aberto, dentro\n"
        "da leitura; a amostra das linhas que falharam sai mascarada (até 5). Não grava nada no lake e\n"
        "registra o resultado em .daedaluspy/run_results.json.\n"
        "Exit 0 sem regra 'error' falhando; 3 com alguma (aviso só com --warn-error); 1 com partição\n"
        "ausente; 2 com entidade inexistente ou sem --date.\n"
        "\n"
        "Teste de código (steps, pipeline) é pytest: daedaluspy test --unit [pipeline]. Sem argumentos,\n"
        "ou só com o nome de um pipeline e sem --date, o test também roda o pytest."
    )
    examples = (
        "daedaluspy test VendaCliente --date 2026-12-18",
        "daedaluspy test --select tier:raw --date 2026-12-18",
        "daedaluspy test --select owner:vendas --date 2026-12-18 --warn-error --json",
        "daedaluspy test vendas_venda_cliente_clear --date 2026-12-18",
        "daedaluspy test --unit vendas_venda_cliente_clear",
        "daedaluspy test",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("target", nargs="?", metavar="ENTIDADE",
                            help="Entidade (ou pipeline: testa o alvo dele); sem --date, nome de pipeline roda o pytest")
        add_select_arguments(parser)
        parser.add_argument("--date", help=f"Data do dado gravado, AAAA-MM-DD ou AAAA-MM-DDTHH:MM (ex. {DATE_EXAMPLE})")
        parser.add_argument("--sufix", help="Sufixo, para entidades SaveBySufix")
        parser.add_argument("--warn-error", dest="warn_error", action="store_true", help="Regra de aviso que falha vira erro (exit 3)")
        parser.add_argument("--unit", action="store_true", help="Roda os testes de código (pytest) em vez de testar o dado gravado")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        data_flags = [flag for flag, key in (("--date", "date"), ("--select", "select"), ("--exclude", "exclude"),
                                              ("--sufix", "sufix"), ("--warn-error", "warn_error")) if arg(args, key)]
        if arg(args, "unit"):
            if data_flags:
                raise DaedalusError(
                    f"--unit roda o pytest e não combina com {', '.join(data_flags)}.", EXIT_USAGE,
                    where="daedaluspy test", code="USAGE", not_done="Nada foi testado.",
                    fix="daedaluspy test --unit [pipeline]  ou  daedaluspy test <Entidade> --date AAAA-MM-DD",
                )
            return self._pytest(args)
        if data_flags:
            return self._data(args)
        target = arg(args, "target")
        if target is None or target in self._pipeline_names(args):
            return self._pytest(args)
        raise DaedalusError(
            f"test {target} testa o dado gravado e precisa de --date (nada de data escondida).", EXIT_USAGE,
            where="daedaluspy test", code="DATE_REQUIRED", not_done="Nada foi lido nem testado.",
            fix=f"daedaluspy test {target} --date {DATE_EXAMPLE}  (entidade SaveBySufix: --sufix <sufixo>; "
                "testes de código: daedaluspy test --unit)",
        )

    # --- dado gravado ------------------------------------------------------------------
    def _data(self, args: Any) -> CommandResult:
        sufix = arg(args, "sufix")
        when = parse_moment(arg(args, "date")) if (arg(args, "date") or not sufix) else None
        parts = selection_args(args, "target")
        if not parts:
            raise DaedalusError(
                "informe a entidade ou --select.", EXIT_USAGE, where="daedaluspy test", code="USAGE",
                fix=f"daedaluspy test <Entidade> --date {DATE_EXAMPLE}  ou  daedaluspy test --select tier:raw "
                    f"--date {DATE_EXAMPLE}",
                not_done="Nada foi lido nem testado.",
            )
        project = load_project(args)
        selection = project.select(parts, arg(args, "exclude"), default_all=False)
        entity_ids = self._entities(project, selection.nodes)
        if not entity_ids:
            raise DaedalusError(
                f"a seleção '{selection.select}' não tem entidade para testar.", EXIT_USAGE, code="SELECTOR_NO_ENTITY",
                where="daedaluspy test", fix="daedaluspy ls --select type:entity", not_done="Nada foi lido nem testado.",
            )
        self._check_usage(project, entity_ids, when, sufix)
        label = self._label(when, sufix)
        session = RunSession(project, "test", {
            "select": " ".join(parts), "exclude": " ".join(arg(args, "exclude") or []),
            "date": label, "sufix": sufix, "warn_error": bool(arg(args, "warn_error")),
        })
        runner = Runner(project, session, warn_error=bool(arg(args, "warn_error")))
        with project.importable():
            try:
                for node_id in entity_ids:
                    self._test_one(project, runner, node_id, when, sufix, label)
            finally:
                session.write()
        header = (f"test do dado gravado · {label} · {len(entity_ids)} entidade(s) · "
                  "só leitura (nada é gravado no lake)")
        return CommandResult(
            message="\n".join([header, *self._lines(session), f"{session.summary_line()} · {session.path}"]),
            data={
                "run_results_path": str(session.path), "status": session.status(), "summary": session.summary(),
                "date": label, "entities": entity_ids, "results": [r.to_dict() for r in session.results],
            },
            exit_code=session.exit_code, errors=node_errors(session),
        )

    @staticmethod
    def _entities(project: Project, nodes: List[str]) -> List[str]:
        """Entidades da seleção; pipeline vale pelo alvo dele. Sem repetir, na ordem da seleção."""
        chosen: Dict[str, None] = {}
        for node_id in nodes:
            node = project.graph.nodes.get(node_id)
            if node is None:
                continue
            if node.type == "entity":
                chosen[node_id] = None
            elif node.type == "pipeline":
                target = project.graph.target_of(node_id)
                if target is not None:
                    chosen[target] = None
        return list(chosen)

    @staticmethod
    def _label(when: Optional[datetime], sufix: Optional[str]) -> str:
        if when is None:
            return f"sufixo {sufix}"
        if when.hour or when.minute or when.second:
            return when.isoformat(timespec="minutes")
        return when.date().isoformat()

    @staticmethod
    def _check_usage(project: Project, entity_ids: List[str], when: Optional[datetime], sufix: Optional[str]) -> None:
        """Erro de uso antes de ler qualquer coisa: data ou sufixo que faltam (exit 2)."""
        for node_id in entity_ids:
            info = project.graph.entities.get(node_id)
            if info is None or info.instance is None:
                continue
            kind = layout_of(info.instance)
            if kind != "sufix" and when is None:
                raise DaedalusError(
                    f"{info.class_name} grava por data: informe --date.", EXIT_USAGE, code="DATE_REQUIRED",
                    where=node_id, fix=f"daedaluspy test {info.class_name} --date {DATE_EXAMPLE}",
                    not_done="Nada foi lido nem testado.",
                )
            if kind == "sufix" and not sufix and len(entity_ids) == 1:
                raise DaedalusError(
                    f"{info.class_name} grava por sufixo: informe --sufix.", EXIT_USAGE, code="SUFIX_REQUIRED",
                    where=node_id, fix=f"daedaluspy test {info.class_name} --sufix <sufixo>",
                    not_done="Nada foi lido nem testado.",
                )

    def _test_one(self, project: Project, runner: Runner, node_id: str, when: Optional[datetime],
                  sufix: Optional[str], label: str) -> NodeResult:
        info = project.graph.entities.get(node_id)
        if info is None:
            return runner.record(NodeResult(
                node_id, "entity", "test", label, SKIPPED, EXIT_OK, message="pulado",
                reason="entidade de fora do projeto: o test só lê entidades das libs daqui",
            ))
        if info.cls is None or info.instance is None:
            return runner.record(NodeResult(
                node_id, "entity", "test", label, FAILED, EXIT_FAILURE, message=f"não carregou: {info.error}",
                fix=f"daedaluspy check {info.class_name}", where=node_id,
            ))
        kind = layout_of(info.instance)
        if kind == "sufix" and not sufix:
            return runner.record(NodeResult(
                node_id, "entity", "test", label, SKIPPED, EXIT_OK, message="pulado",
                reason=f"grava por sufixo: daedaluspy test {info.class_name} --sufix <sufixo>",
            ))
        show_args = f"--sufix {sufix}" if kind == "sufix" else f"--date {label}"
        try:
            entity = info.cls.sample(date_reference=when, path_sufix=sufix)
            client, _ = project.client_for(node_id)
        except Exception as exc:  # cliente do storage não abriu (credencial, config): falha de execução
            return runner.record(NodeResult(
                node_id, "entity", "test", label, FAILED, exit_code_for(exc), message=describe_exception(exc),
                fix="daedaluspy doctor", where=node_id,
            ))
        return runner.test_entity(node_id, entity, client, label, all_rules=True, show_args=show_args)

    @staticmethod
    def _lines(session: RunSession) -> List[str]:
        lines: List[str] = []
        for result in session.results:
            if result.text:
                lines.append(result.text)
            elif result.status == SKIPPED:
                lines.append(f"  test      {result.node:<28}PULADO: {result.reason}")
            elif result.status == FAILED:
                lines.append(f"  test      {result.node:<28}FALHOU: {result.message}")
        return lines

    # --- pytest ------------------------------------------------------------------------
    @staticmethod
    def _pipeline_names(args: Any) -> List[str]:
        root = Path(arg(args, "root", ".") or ".").resolve()
        return [p.name for p in find_pipelines(root)] if root.is_dir() else []

    def _pytest(self, args: Any) -> CommandResult:
        if importlib.util.find_spec("pytest") is None:
            raise DaedalusError("pytest não está instalado.", EXIT_FAILURE, where=sys.executable,
                                fix="pip install pytest", code="PYTEST_MISSING", not_done="Nenhum teste rodou.")
        root = Path(arg(args, "root", ".") or ".").resolve()
        name = arg(args, "target")
        libs = find_libs(root)
        if name:
            pipelines = [find_pipeline_dir(name, root=root)]
            targets = [pipelines[0] / "tests"]
        else:
            pipelines = find_pipelines(root)
            targets = [p / "tests" for p in pipelines] + [lib / "tests" for lib in libs]
        targets = [t for t in targets if t.is_dir()]
        if not targets:
            raise DaedalusError(f"nenhuma pasta tests/ encontrada a partir de {root}.", EXIT_FAILURE, where=str(root),
                                code="TESTS_MISSING", fix="daedaluspy create-pipeline gera tests/; ou informe --root",
                                not_done="Nenhum teste rodou.")
        folders = sorted({str(p.parent) for p in libs + pipelines})
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join([*folders, env.get("PYTHONPATH", "")]).rstrip(os.pathsep)
        cmd: List[str] = [
            sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-o", "addopts=",
            f"--rootdir={root}", *[str(t) for t in targets],
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, cwd=root, env=env)
        output = (result.stdout + result.stderr).strip()
        if result.returncode == _NO_TESTS:
            raise DaedalusError(f"nenhum teste coletado em {', '.join(str(t) for t in targets)}.", EXIT_FAILURE,
                                where=str(root), code="TESTS_MISSING", not_done="Nenhum teste rodou.",
                                fix="escreva testes em tests/test_*.py")
        return CommandResult(
            message=output,
            data={"mode": "unit", "targets": [str(t) for t in targets], "pytest_exit_code": result.returncode,
                  "output": output},
            exit_code=0 if result.returncode == 0 else EXIT_FAILURE,
        )


PytestCommand = TestCommand  # nome antigo


def register(subparsers: Any) -> None:
    TestCommand.register(subparsers)


__all__ = ["PytestCommand", "TestCommand", "register"]
