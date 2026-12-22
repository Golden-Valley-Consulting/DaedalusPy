"""
Comando build: ``check`` como portão, depois ``run`` e ``test`` do alvo nó a nó, na ordem do grafo.

O check da seleção roda antes de qualquer gravação e não tem opção de pular: com achado
de erro nada roda e o comando sai com 3. Entidade sem dono (GOV-01, GOV-02), que no
``check`` é aviso, aqui é erro: o build grava. Se um nó falha no run ou no teste do dado
gravado, os dependentes ficam PULADO. ``run_results.json`` traz todos os nós.
"""
import argparse
from typing import Any

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_USAGE, Command, CommandResult, ErrorInfo, arg
from daedaluspy.commands.common import (
    add_project_argument,
    add_select_arguments,
    load_project,
    parse_date,
    selection_args,
)
from daedaluspy.commands.gates import NOTHING_RAN, check_gate, owner_error
from daedaluspy.commands.run import format_session, node_errors, ordered_pipelines
from daedaluspy.policies import ERROR
from daedaluspy.policies.gov import OWNERSHIP_CODES
from daedaluspy.project.artifacts import current_invocation
from daedaluspy.project.runner import FAILED, NodeResult, Runner, RunSession


class BuildCommand(Command):
    name = "build"
    help = "check como portão, depois run e test do dado gravado, nó a nó na ordem do grafo"
    examples = (
        "daedaluspy build --select VendaCliente+ --date 2026-12-18",
        "daedaluspy build vendas_venda_cliente_clear --date 2026-12-18 --json",
        "daedaluspy build --select tag:diario --date 2026-12-18 --fail-fast --warn-error",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("pipeline", nargs="?", help="Pipeline (ou entidade: o pipeline que a produz)")
        add_select_arguments(parser)
        parser.add_argument("--date", required=True, help="Data de referência, AAAA-MM-DD (obrigatória)")
        parser.add_argument("--fail-fast", dest="fail_fast", action="store_true", help="Para no primeiro nó que falhar")
        parser.add_argument("--warn-error", dest="warn_error", action="store_true",
                            help="Aviso do check ou do teste vira erro")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        day = parse_date(arg(args, "date"))
        parts = selection_args(args, "pipeline")
        if not parts:
            raise DaedalusError("informe o pipeline ou --select.", exit_code=EXIT_USAGE, code="USAGE",
                                fix="daedaluspy build --select VendaCliente+ --date AAAA-MM-DD")
        project = load_project(args)
        pipelines, warnings = ordered_pipelines(project, parts, arg(args, "exclude"))
        warn_error = arg(args, "warn_error", False)
        session = RunSession(project, "build", {
            "select": " ".join(parts), "exclude": " ".join(arg(args, "exclude") or []), "date": day.isoformat(),
        })
        findings = check_gate(project, pipelines, warn_error)
        project.write_manifest(findings)
        errors = [f for f in findings if f.severity == ERROR]
        check_text = "\n".join(f.format() for f in findings)
        if errors:
            session.add(NodeResult("check", "project", "check", day.isoformat(), FAILED, EXIT_CONTRACT,
                                   message=f"{len(errors)} achado(s) de erro no check", text=check_text))
            session.write()
            owners = [f for f in errors if f.code in OWNERSHIP_CODES]
            others = [f for f in errors if f.code not in OWNERSHIP_CODES]
            failures = [owner_error(owners, "build")] if owners else []
            if others:
                failures.append(ErrorInfo(
                    message=f"check reprovou a seleção com {len(others)} erro(s); o build não roda sem passar no check.",
                    exit_code=EXIT_CONTRACT, fix="daedaluspy check " + " ".join(f"--select {p}" for p in parts),
                    not_done=NOTHING_RAN, code="BUILD_CHECK_FAILED",
                ))
            return CommandResult(
                message=check_text, exit_code=EXIT_CONTRACT, warnings=warnings,
                data={"run_results_path": str(session.path), "findings": [f.to_dict() for f in findings],
                      "pipelines": pipelines, "results": [r.to_dict() for r in session.results]},
                errors=failures,
            )
        runner = Runner(project, session, fail_fast=arg(args, "fail_fast", False), warn_error=warn_error,
                        invocation_id=current_invocation().invocation_id)
        with project.importable():
            try:
                runner.run_many(pipelines, day, with_test=True)
            finally:
                session.write()
        header = f"check: {len(findings)} aviso(s), 0 erro(s)" + (f"\n{check_text}" if check_text else "")
        return CommandResult(
            message=header + "\n" + format_session(session, single=False),
            data={"run_results_path": str(session.path), "status": session.status(), "summary": session.summary(),
                  "findings": [f.to_dict() for f in findings], "pipelines": pipelines,
                  "results": [r.to_dict() for r in session.results]},
            exit_code=session.exit_code, warnings=warnings, errors=node_errors(session),
        )


def register(subparsers: Any) -> None:
    BuildCommand.register(subparsers)
