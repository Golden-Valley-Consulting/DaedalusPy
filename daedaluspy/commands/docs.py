"""
Comandos docs generate e docs serve.

``generate`` grava ``.daedaluspy/manifest.json`` e o site estático em
``.daedaluspy/docs/``, lendo só o código (sem dado nem credencial).
``serve`` serve o site em ``127.0.0.1`` por padrão; outro host só com
``--host`` explícito.
"""
import argparse
import functools
import http.server
import ipaddress
import json
import sys
from pathlib import Path
from typing import Any, Dict, List
from urllib.parse import urlsplit

from daedaluspy._validation import DaedalusError
from daedaluspy.commands.base import EXIT_INTERRUPTED, EXIT_USAGE, Command, CommandGroup, CommandResult, ErrorInfo, arg
from daedaluspy.commands.common import add_project_argument, load_project
from daedaluspy.generators.plan import (
    CREATE,
    OVERWRITE,
    UNCHANGED,
    FileChange,
    format_plan,
    plan_files,
    plan_payload,
    relative_to,
    unified_diff,
)
from daedaluspy.policies import default_registry
from daedaluspy.project.artifacts import artifacts_dir, read_artifact, run_results_dir, write_artifact
from daedaluspy.project.docs import DocsContext, build_glossary_terms, docs_sections, site_files
from daedaluspy.project.monitoring import load_monitoring
from daedaluspy.project.project import MANIFEST_FILE

DOCS_FOLDER = "docs"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8080
SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",  # outro site não carrega o data.js com <script>
}


def docs_dir(root: Path) -> Path:
    return artifacts_dir(root) / DOCS_FOLDER


class DocsGenerateCommand(Command):
    name = "generate"
    help = "Gera .daedaluspy/manifest.json e o site estático em .daedaluspy/docs (só lê código)"
    description = (
        "Catálogo de entidades e colunas (PII, finalidades, máscara), domínio com papel e caixa de grupo,\n"
        "layout e caminho de exemplo, freshness e retenção, pipelines com steps numerados, linhagem e\n"
        "achados do check. Não lê dado nem usa credencial; mesma entrada, mesmos bytes."
    )
    examples = ("daedaluspy docs generate", "daedaluspy docs generate --dry-run --json")

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--dry-run", dest="dry_run", action="store_true",
                            help="Mostra cada arquivo (criar, sobrescrever, inalterado) e o diff, sem gravar nada")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args)
        registry = default_registry().with_lib_policies(project.manifest)
        findings = registry.run(project.manifest)
        with project.importable():
            glossary = build_glossary_terms(project)
        manifest = project.artifact(findings)
        manifest["glossary"] = glossary
        runs = read_artifact(run_results_dir(project.root), "run_results.json")
        ctx = DocsContext(manifest=manifest, findings=manifest.get("findings", []), runs=runs, project=project,
                          monitoring=load_monitoring(project.root))
        sections = docs_sections()
        files = site_files(ctx, sections)
        target = docs_dir(project.root)
        planned = [artifacts_dir(project.root) / MANIFEST_FILE, *(target / name for name in sorted(files))]
        data: Dict[str, Any] = {
            "dry_run": bool(arg(args, "dry_run", False)), "manifest_path": str(planned[0]),
            "docs_path": str(target), "files": [str(p) for p in planned],
            "sections": [s.id for s in sections], "entities": len(manifest["entities"]),
            "pipelines": len(manifest["pipelines"]), "findings": len(ctx.findings),
            "glossary_terms": len(glossary),
        }
        if data["dry_run"]:
            plan = [_manifest_change(planned[0], manifest, project.root),
                    *plan_files({target / name: content for name, content in files.items()}, project.root)]
            data.update(plan_payload(plan, project.root))
            return CommandResult(message=format_plan(plan, "docs generate (dry-run: nada será gravado)", project.root),
                                 data=data)
        write_artifact(artifacts_dir(project.root), MANIFEST_FILE, manifest)
        target.mkdir(parents=True, exist_ok=True)
        for name, content in files.items():
            _write_atomic(target / name, content)
        lines = [
            f"manifest: {planned[0]}",
            f"site:     {target / 'index.html'}",
            f"{data['entities']} entidade(s), {data['pipelines']} pipeline(s), {data['findings']} achado(s)",
            "abra o index.html direto no navegador ou rode: daedaluspy docs serve",
        ]
        return CommandResult(message="\n".join(lines), data=data)


def _manifest_change(path: Path, manifest: Dict[str, Any], root: Path) -> FileChange:
    """
    O manifest muda a cada geração só no bloco ``metadata`` (``generated_at``, ``invocation_id``).
    Sem outra mudança ele é ``inalterado``; com mudança, o diff mostra só o conteúdo.
    """
    new = json.dumps(manifest, ensure_ascii=False, indent=2, default=str)
    if not path.is_file():
        return FileChange(path, CREATE)
    try:
        current = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, UnicodeDecodeError):
        return FileChange(path, OVERWRITE, "o atual não é JSON válido")
    current.pop("metadata", None)
    old = json.dumps(current, ensure_ascii=False, indent=2, default=str)
    if old == new:
        return FileChange(path, UNCHANGED, "só metadata (generated_at, invocation_id) muda")
    return FileChange(path, OVERWRITE, "fora o metadata", unified_diff(old, new, relative_to(path, root)))


def _write_atomic(path: Path, content: str) -> None:
    temp = path.with_name(f".{path.name}.tmp")
    temp.write_text(content, encoding="utf-8")
    temp.replace(path)


class DocsRequestHandler(http.server.SimpleHTTPRequestHandler):
    """Serve só os arquivos do site, sem listar pastas, com cabeçalhos de segurança."""

    server_version = "daedaluspy-docs"
    sys_version = ""

    def end_headers(self) -> None:
        for header, value in SECURITY_HEADERS.items():
            self.send_header(header, value)
        super().end_headers()

    def parse_request(self) -> bool:
        """Em loopback, só atende Host de loopback: site externo não lê a documentação por DNS rebinding."""
        if not super().parse_request():
            return False
        bound = str(self.server.server_address[0])  # type: ignore[index]
        try:
            host = urlsplit(f"//{self.headers.get('Host', '')}").hostname or ""
        except ValueError:  # Host malformado
            host = ""
        if is_loopback(bound) and not is_loopback(host):
            self.send_error(421, "Host não atendido")
            return False
        return True

    def list_directory(self, path: Any) -> None:  # type: ignore[override]
        self.send_error(404, "Não encontrado")
        return None

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - assinatura do http.server
        sys.stderr.write(f"docs serve: {self.command} {self.path} {args[1] if len(args) > 1 else ''}\n")


def make_server(directory: Path, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> http.server.ThreadingHTTPServer:
    """Servidor HTTP do site (porta 0 escolhe uma livre). Não chama ``serve_forever``."""
    handler = functools.partial(DocsRequestHandler, directory=str(directory))
    return http.server.ThreadingHTTPServer((host, port), handler)


def is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class DocsServeCommand(Command):
    name = "serve"
    help = "Serve o site da documentação em 127.0.0.1 (Ctrl-C encerra)"
    description = (
        "Escuta só em 127.0.0.1 por padrão. Para expor na rede, passe --host explicitamente.\n"
        "Sem docs generate antes, sai com 2 e mostra o comando."
    )
    examples = ("daedaluspy docs serve", "daedaluspy docs serve --port 8081")

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Porta (padrão: {DEFAULT_PORT})")
        parser.add_argument("--host", default=DEFAULT_HOST,
                            help="Endereço de escuta (padrão: 127.0.0.1; outro valor expõe a documentação na rede)")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        root = Path(arg(args, "root", ".") or ".").resolve()
        directory = docs_dir(root)
        if not (directory / "index.html").is_file():
            raise DaedalusError(
                f"documentação não gerada em {directory}.", exit_code=EXIT_USAGE, code="DOCS_MISSING",
                where=str(directory), fix="daedaluspy docs generate", not_done="Nenhum servidor foi iniciado.",
            )
        host, port = arg(args, "host", DEFAULT_HOST), int(arg(args, "port", DEFAULT_PORT))
        warnings: List[str] = []
        if not is_loopback(host):
            warnings.append(f"--host {host}: a documentação fica visível para a rede (catálogo, donos, linhagem).")
        try:
            server = make_server(directory, host, port)
        except OSError as exc:
            raise DaedalusError(f"não consegui escutar em {host}:{port}: {exc.strerror or exc}", code="PORT_IN_USE",
                                fix=f"daedaluspy docs serve --port {port + 1}",
                                not_done="Nenhum servidor foi iniciado.") from exc
        bound_host, bound_port = str(server.server_address[0]), int(server.server_address[1])
        for warning in warnings:
            sys.stderr.write(f"AVISO: {warning}\n")
        sys.stderr.write(f"docs serve: http://{bound_host}:{bound_port}/ (Ctrl-C encerra)\n")
        sys.stderr.flush()
        data = {"host": bound_host, "port": bound_port, "directory": str(directory)}
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            # Ctrl-C é o jeito normal de parar, mas sai com 130 como todo comando interrompido
            # (precedência de saída do CLI); o servidor fecha limpo, sem traceback.
            return CommandResult(
                message="docs serve encerrado (Ctrl-C).", exit_code=EXIT_INTERRUPTED, data=data,
                errors=[ErrorInfo("docs serve interrompido (Ctrl-C).", EXIT_INTERRUPTED, code="INTERRUPTED",
                                  not_done="O servidor parou; nada foi gravado.")],
            )
        finally:
            server.server_close()
        return CommandResult(message="docs serve encerrado.", warnings=[], data=data)


class DocsCommand(CommandGroup):
    """Grupo ``docs``: ``generate`` e ``serve``."""

    name = "docs"
    help = "Documentação do projeto: generate (site estático) e serve (127.0.0.1)"
    description = "Documentação do projeto: generate grava o site estático; serve abre em 127.0.0.1."
    examples = ("daedaluspy docs generate", "daedaluspy docs generate --dry-run", "daedaluspy docs serve --port 8081")
    subcommands = (DocsGenerateCommand, DocsServeCommand)


def register(subparsers: Any) -> None:
    DocsCommand.register(subparsers)
