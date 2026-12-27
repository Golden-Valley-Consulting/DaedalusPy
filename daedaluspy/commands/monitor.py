"""
Comando ``monitor``: a página de governança do projeto, ao vivo em ``127.0.0.1``, em pasta (``--output``) ou só o
veredito para uma rotina (``--check``). Lê o código e os artefatos dos outros comandos; não lê dado nem usa credencial.
"""
import argparse
import http.server
import json
import sys
from importlib import resources
from pathlib import Path
from typing import Any, Dict, List, Tuple
from urllib.parse import urlsplit

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.commands.base import EXIT_CONTRACT, EXIT_INTERRUPTED, EXIT_OK, Command, CommandResult, ErrorInfo, arg
from daedaluspy.commands.common import add_project_argument, load_project
from daedaluspy.commands.docs import DEFAULT_HOST, DocsRequestHandler, is_loopback
from daedaluspy.governance.artifacts import safe_text, write_atomic
from daedaluspy.governance.monitor import CRITICAL, Monitor
from daedaluspy.lib_template.tools.text import plural

DEFAULT_PORT = 8090
ASSETS = {"index.html": "text/html", "app.css": "text/css", "app.js": "text/javascript",
          "montanhas.svg": "image/svg+xml"}


def asset(name: str) -> bytes:
    return (resources.files("daedaluspy") / "monitor_site" / name).read_bytes()


def data_script(version: str, snapshot: Dict[str, Any]) -> bytes:
    """Os dados como script: a página abre direto do arquivo, onde o navegador não deixa buscar um JSON."""
    return (f"window.DAEDALUSPY_MONITOR_VERSION = {json.dumps(version)};\n"
            f"window.DAEDALUSPY_MONITOR = {json.dumps(snapshot, default=str)};\n").encode("ascii")


class MonitorRequestHandler(DocsRequestHandler):
    """Atende só a página e os dados dela; nenhum caminho pedido chega ao disco."""

    server_version = "daedaluspy-monitor"

    def _answer(self) -> Tuple[bytes, str]:
        path = urlsplit(self.path).path.lstrip("/") or "index.html"
        if path in ASSETS:
            return asset(path), ASSETS[path]
        monitor: Monitor = self.server.monitor  # type: ignore[attr-defined]
        if path == "data.js":
            return data_script(*monitor.snapshot()), "text/javascript"
        if path == "data.json":
            version, snapshot = monitor.snapshot()
            return json.dumps({"version": version, "data": snapshot}, default=str).encode("ascii"), "application/json"
        raise FileNotFoundError(path)

    def do_GET(self) -> None:  # noqa: N802 - nome do http.server
        try:
            body, kind = self._answer()
        except FileNotFoundError:
            self.send_error(404, "Nao encontrado")
            return
        except Exception as exc:  # noqa: BLE001  (artefato quebrado: a página diz que perdeu a conexão, o terminal diz por quê)
            sys.stderr.write(f"monitor: não consegui montar os dados: {safe_text(describe_exception(exc))}\n")
            self.send_error(500, "Dados indisponiveis")
            return
        self.send_response(200)
        self.send_header("Content-Type", f"{kind}; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    do_HEAD = do_GET

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - assinatura do http.server
        """A página pergunta a cada 15 segundos: o terminal não registra cada pedido."""


def make_server(monitor: Monitor, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> http.server.ThreadingHTTPServer:
    """Servidor do monitor (porta 0 escolhe uma livre). Não chama ``serve_forever``."""
    server = http.server.ThreadingHTTPServer((host, port), MonitorRequestHandler)
    server.daemon_threads = True
    server.monitor = monitor  # type: ignore[attr-defined]
    return server


def verdict(snapshot: Dict[str, Any]) -> List[str]:
    """O que pede ação, em texto, para o terminal e o log de uma rotina."""
    summary = snapshot["summary"]
    words = {CRITICAL: "CRÍTICO", "warning": "ATENÇÃO", "info": "AVISO"}
    lines = [f"monitor · {plural(summary['critical'], 'problema crítico', 'problemas críticos')}, "
             f"{plural(summary['warning'], 'ponto')} de atenção"]
    for item in snapshot["attention"]:
        lines.append(f"  {words[item['severity']]:<8} {item['title']} → {item['owner'] or 'definir dono'}")
        if item["action"] and item["severity"] == CRITICAL:
            lines.append(f"           {item['action']}")
    return lines


class MonitorCommand(Command):
    name = "monitor"
    help = "Página de governança ao vivo: o que pede ação, execuções, qualidade, catálogo, linhagem, privacidade e conformidade"
    description = (
        "Junta o código e o que run, test, freshness, audit, retention e privacy já mediram. Não lê dado nem usa credencial.\n"
        "Escuta só em 127.0.0.1 por padrão e se atualiza sozinho. --output grava a página numa pasta; --check só dá o veredito."
    )
    examples = (
        "daedaluspy monitor                          # http://127.0.0.1:8090, ao vivo",
        "daedaluspy monitor --output ./monitor       # página pronta para abrir ou publicar",
        "daedaluspy monitor --check                  # para uma rotina: sai com 3 se há problema crítico",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--output", help="Grava a página nesta pasta e sai, sem servidor")
        mode.add_argument("--check", action="store_true", help="Só mostra o que pede ação e sai com 3 se há problema crítico")
        parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Porta (padrão: {DEFAULT_PORT})")
        parser.add_argument("--host", default=DEFAULT_HOST, help="Endereço de escuta (padrão: 127.0.0.1; outro valor expõe a página na rede)")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        root = load_project(args, libs_required=True).root  # confere o projeto e diz o erro antes de subir qualquer coisa
        output = arg(args, "output")
        if arg(args, "check", False) or output:
            version, snapshot = Monitor(root).snapshot()
            if output:
                return self._write(Path(output).resolve(), version, snapshot)
            return CommandResult(message="\n".join(verdict(snapshot)), data=snapshot,
                                 exit_code=EXIT_CONTRACT if snapshot["summary"]["critical"] else EXIT_OK)
        return self._serve(Monitor(root, live=True), arg(args, "host", DEFAULT_HOST), int(arg(args, "port", DEFAULT_PORT)))

    @staticmethod
    def _write(folder: Path, version: str, snapshot: Dict[str, Any]) -> CommandResult:
        if folder.exists() and not folder.is_dir():
            raise DaedalusError(f"--output {folder} existe e não é pasta.", exit_code=2, fix="escolha outra pasta", not_done="Nada foi gravado.")
        for name in ASSETS:
            write_atomic(folder / name, asset(name))
        write_atomic(folder / "data.js", data_script(version, snapshot))
        summary = snapshot["summary"]
        return CommandResult(message=f"{verdict(snapshot)[0]}\npágina: {folder / 'index.html'} (abre direto no navegador)",
                             data={"path": str(folder), "files": [*ASSETS, "data.js"], "summary": summary})

    @staticmethod
    def _serve(monitor: Monitor, host: str, port: int) -> CommandResult:
        try:
            server = make_server(monitor, host, port)
        except OSError as exc:
            raise DaedalusError(f"não consegui escutar em {host}:{port}: {exc.strerror or exc}", code="PORT_IN_USE",
                                fix=f"daedaluspy monitor --port {port + 1}", not_done="Nenhum servidor foi iniciado.") from exc
        bound = f"{server.server_address[0]!s}:{server.server_address[1]}"
        if not is_loopback(host):
            sys.stderr.write(f"AVISO: --host {host}: a página fica visível para a rede, sem senha (donos, linhagem, falhas e incidentes).\n")
        sys.stderr.write(f"monitor: http://{bound}/ (Ctrl-C encerra)\n")
        sys.stderr.flush()
        data = {"address": bound}
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            return CommandResult(
                message="monitor encerrado (Ctrl-C).", exit_code=EXIT_INTERRUPTED, data=data,
                errors=[ErrorInfo("monitor interrompido (Ctrl-C).", EXIT_INTERRUPTED, code="INTERRUPTED",
                                  not_done="O servidor parou; nada foi gravado.")],
            )
        finally:
            server.server_close()
        return CommandResult(message="monitor encerrado.", data=data)


def register(subparsers: Any) -> None:
    MonitorCommand.register(subparsers)
