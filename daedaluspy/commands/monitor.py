"""
Comando ``monitor``: a página de governança do projeto, ao vivo em ``127.0.0.1``, em pasta (``--output``) ou só o
veredito para uma rotina (``--check``). Mostrar só lê o código e os artefatos dos outros comandos.

Os resultados chegam de dois jeitos: medidos aqui (``--collect``, ou o botão da página) ou publicados por cada ambiente
(``--publish``) e buscados com ``--from``. Quem mede é a identidade do ambiente; quem só olha precisa ler o lugar.
"""
import argparse
import hashlib
import http.server
import json
import os
import secrets
import sys
from importlib import resources
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

from daedaluspy._validation import DaedalusError, describe_exception
from daedaluspy.commands.base import (
    EXIT_CONTRACT,
    EXIT_FAILURE,
    EXIT_INTERRUPTED,
    EXIT_OK,
    Command,
    CommandResult,
    ErrorInfo,
    arg,
)
from daedaluspy.commands.common import add_project_argument, load_project
from daedaluspy.commands.docs import DEFAULT_HOST, DocsRequestHandler, is_loopback
from daedaluspy.governance.artifacts import safe_text, write_atomic
from daedaluspy.governance.collect import INTERVALS, Collector, Progress, measure
from daedaluspy.governance.environments import Place, environment_name, fetch, open_place, publish
from daedaluspy.governance.monitor import CRITICAL, Monitor
from daedaluspy.lib_template.tools.text import plural

DEFAULT_PORT = 8090
TOKEN_HEADER = "X-Daedaluspy-Token"  # noqa: S105 - o nome do cabeçalho, não o valor
ASSETS = {"index.html": "text/html", "app.css": "text/css", "app.js": "text/javascript",
          "montanhas.svg": "image/svg+xml"}


def asset(name: str) -> bytes:
    return (resources.files("daedaluspy") / "monitor_site" / name).read_bytes()


def data_script(version: str, page: Dict[str, Dict[str, Any]]) -> bytes:
    """Os dados de cada ambiente como script: a página abre direto do arquivo, onde o navegador não deixa buscar um JSON."""
    return (f"window.DAEDALUSPY_MONITOR_VERSION = {json.dumps(version)};\n"
            f"window.DAEDALUSPY_MONITOR = {json.dumps(page, default=str)};\n").encode("ascii")


class MonitorRequestHandler(DocsRequestHandler):
    """Atende só a página e os dados dela; nenhum caminho pedido chega ao disco."""

    server_version = "daedaluspy-monitor"

    def _answer(self) -> Tuple[bytes, str]:
        asked = urlsplit(self.path)
        path = asked.path.lstrip("/") or "index.html"
        if path in ASSETS:
            return asset(path), ASSETS[path]
        monitor: Monitor = self.server.monitor  # type: ignore[attr-defined]
        if path == "data.js":
            return data_script(*monitor.page()), "text/javascript"
        if path == "data.json":
            version, page = monitor.page()
            body: Dict[str, Any] = {"version": version, "at": next(iter(page.values()))["meta"]["generated_at"]}
            if parse_qs(asked.query).get("version") != [version]:  # sem mudança, não manda tudo de novo
                body["data"] = page
            collector: Optional[Collector] = self.server.collector  # type: ignore[attr-defined]
            if collector is not None:
                body["collector"] = {**collector.state(), "token": self.server.token}  # type: ignore[attr-defined]
            return json.dumps(body, default=str).encode("ascii"), "application/json"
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

    def do_POST(self) -> None:  # noqa: N802 - nome do http.server
        """``/collect`` mede ou busca agora; ``/every`` troca o intervalo do automático. O token só sai no data.json, que outro site não lê."""
        collector: Optional[Collector] = self.server.collector  # type: ignore[attr-defined]
        token = self.headers.get(TOKEN_HEADER, "")
        if collector is None or not secrets.compare_digest(token.encode(), self.server.token.encode()):  # type: ignore[attr-defined]
            self.send_error(403, "Nao permitido")
            return
        try:
            asked = json.loads(self.rfile.read(min(int(self.headers.get("Content-Length") or 0), 200)) or b"{}")
            if self.path == "/collect":
                collector.now()
            elif self.path == "/every":
                collector.every(asked["minutes"])
            else:
                self.send_error(404, "Nao encontrado")
                return
        except (ValueError, KeyError, TypeError):
            self.send_error(400, "Pedido invalido")
            return
        self.send_response(204)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - assinatura do http.server
        """A página pergunta a cada 15 segundos: o terminal não registra cada pedido."""


def make_server(monitor: Monitor, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT,
                collector: Optional[Collector] = None) -> http.server.ThreadingHTTPServer:
    """Servidor do monitor (porta 0 escolhe uma livre). Fora do próprio computador, a página não dispara coleta. Não chama ``serve_forever``."""
    server = http.server.ThreadingHTTPServer((host, port), MonitorRequestHandler)
    server.daemon_threads = True
    server.monitor = monitor  # type: ignore[attr-defined]
    server.collector = collector if is_loopback(host) else None  # type: ignore[attr-defined]
    server.token = secrets.token_urlsafe(24)  # type: ignore[attr-defined]
    return server


def _cache(root: Path, spec: str) -> Path:
    """A cópia dos ambientes, na pasta do usuário: dentro do projeto, o caminho passaria do limite do Windows."""
    mark = hashlib.sha256(f"{root.as_posix()}|{spec}".encode("utf-8")).hexdigest()[:12]
    return Path.home() / ".daedaluspy" / "environments" / mark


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
        "Junta o código e o que run, test, freshness, audit, retention e privacy já mediram, por ambiente e por nuvem.\n"
        "O botão Atualizar da página mede de novo aqui ou, com --from, busca o que cada ambiente publicou com --publish.\n"
        "Escuta só em 127.0.0.1 por padrão. --output grava a página numa pasta; --check só dá o veredito."
    )
    examples = (
        "daedaluspy monitor                          # http://127.0.0.1:8090, ao vivo",
        "daedaluspy monitor --output ./monitor       # página pronta para abrir ou publicar",
        "daedaluspy monitor --check                  # para uma rotina: sai com 3 se há problema crítico",
        "daedaluspy monitor --collect --publish azure:governanca/monitor --env prod   # no job de cada ambiente",
        "daedaluspy monitor --from azure:governanca/monitor --every 15                # todos os ambientes, a cada 15 minutos",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--output", help="Grava a página nesta pasta e sai, sem servidor")
        mode.add_argument("--check", action="store_true", help="Só mostra o que pede ação e sai com 3 se há problema crítico")
        mode.add_argument("--collect", action="store_true", help="Mede agora (freshness, test, audit cloud e retention sem --apply) e sai")
        parser.add_argument("--publish", metavar="LUGAR", help="Envia os resultados daqui para uma pasta ou <nuvem>:<container>/<prefixo> e sai")
        parser.add_argument("--from", dest="source", metavar="LUGAR", help="Mostra os ambientes publicados neste lugar, em vez dos resultados daqui")
        parser.add_argument("--env", help="Nome deste ambiente (padrão: DAEDALUS_ENV, ou local)")
        parser.add_argument("--every", type=int, default=0, choices=INTERVALS, help="Atualiza sozinho a cada tantos minutos (padrão: 0, desligado)")
        parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"Porta (padrão: {DEFAULT_PORT})")
        parser.add_argument("--host", default=DEFAULT_HOST, help="Endereço de escuta (padrão: 127.0.0.1; outro valor expõe a página na rede)")
        add_project_argument(parser)

    def execute(self, args: Any) -> CommandResult:
        project = load_project(args, libs_required=True)  # confere o projeto e diz o erro antes de subir qualquer coisa
        root, output, source, target = project.root, arg(args, "output"), arg(args, "source"), arg(args, "publish")
        name = environment_name(arg(args, "env") or os.environ.get("DAEDALUS_ENV") or "local")
        if source and (target or arg(args, "collect", False)):
            raise DaedalusError("--from só mostra; --collect e --publish são do ambiente que mede.", exit_code=2, code="MODE_INVALID",
                                fix="rode --collect --publish no job e --from em quem acompanha", not_done="Nada foi medido nem publicado.")
        with project.importable():
            place = open_place(project.manifest, source or target) if source or target else None
        live = not (output or target or arg(args, "check", False) or arg(args, "collect", False))
        monitor = Monitor(root, live=live, environment=name)
        if target or arg(args, "collect", False):
            return self._collect(monitor, name, place, bool(arg(args, "collect", False)))
        if source and place is not None:
            cache = _cache(root, source)
            if live:
                monitor.show({p.name: p for p in cache.iterdir() if p.is_dir()} if cache.is_dir() else {name: cache / name})
            else:
                self._fetch(monitor, place, cache)
        if live:
            collector = self._collector(monitor, place, None if place is None else _cache(root, str(source)), int(arg(args, "every", 0)))
            return self._serve(monitor, arg(args, "host", DEFAULT_HOST), int(arg(args, "port", DEFAULT_PORT)), collector)
        version, page = monitor.page()
        if output:
            return self._write(Path(output).resolve(), version, page)
        lines, critical = [], 0
        for environment, snapshot in page.items():
            critical += snapshot["summary"]["critical"]
            lines += ([f"[{environment}]"] if len(page) > 1 else []) + verdict(snapshot)
        return CommandResult(message="\n".join(lines), data=next(iter(page.values())) if len(page) == 1 else page,
                             exit_code=EXIT_CONTRACT if critical else EXIT_OK)

    @staticmethod
    def _fetch(monitor: Monitor, place: Place, cache: Path) -> None:
        names = fetch(place, cache)
        if not names:
            raise DaedalusError(f"nenhum ambiente publicado em {place.name}.", code="PLACE_EMPTY",
                                fix="no job de cada ambiente: daedaluspy monitor --collect --publish <lugar> --env <nome>",
                                not_done="Nada foi mudado.")
        monitor.show({name: cache / name for name in names})

    def _collector(self, monitor: Monitor, place: Optional[Place], cache: Optional[Path], minutes: int) -> Collector:
        """O que o botão faz: buscar o que os ambientes publicaram, ou medir aqui."""
        def bring(everything: bool, progress: Progress) -> List[str]:
            assert place is not None and cache is not None
            progress("Buscando os ambientes", 1, 1)
            self._fetch(monitor, place, cache)
            return []

        def gauge(everything: bool, progress: Progress) -> List[str]:
            return measure(monitor.root, monitor.snapshot()[1]["entities"], progress, everything)

        collector = Collector(gauge if place is None else bring, "medir" if place is None else "buscar", minutes)
        if place is not None:
            collector.now()
        return collector

    @staticmethod
    def _collect(monitor: Monitor, name: str, place: Optional[Place], gauge: bool) -> CommandResult:
        failures: List[str] = []
        if gauge:
            def tell(title: str, number: int, total: int) -> None:
                sys.stderr.write(f"monitor: {title} ({number} de {total})\n")

            failures = measure(monitor.root, monitor.snapshot()[1]["entities"], tell)
        sent = publish(monitor.root, place, name) if place is not None else {}
        lines = [f"não mediu: {text}" for text in failures]
        if gauge and not failures:
            lines.append("medições feitas.")
        if place is not None:
            lines.append(f"publicado em {place.name}/{name}: " + ", ".join(plural(sent[many], one, many) for one, many in (("medição", "medições"), ("nota", "notas"), ("execução", "execuções"))))
        return CommandResult(message="\n".join(lines), data={"environment": name, "failures": failures, "published": sent},
                             exit_code=EXIT_FAILURE if failures else EXIT_OK)

    @staticmethod
    def _write(folder: Path, version: str, page: Dict[str, Dict[str, Any]]) -> CommandResult:
        if folder.exists() and not folder.is_dir():
            raise DaedalusError(f"--output {folder} existe e não é pasta.", exit_code=2, fix="escolha outra pasta", not_done="Nada foi gravado.")
        for name in ASSETS:
            write_atomic(folder / name, asset(name))
        write_atomic(folder / "data.js", data_script(version, page))
        snapshot = next(iter(page.values()))
        summary = snapshot["summary"]
        return CommandResult(message=f"{verdict(snapshot)[0]}\npágina: {folder / 'index.html'} (abre direto no navegador)",
                             data={"path": str(folder), "files": [*ASSETS, "data.js"], "summary": summary})

    @staticmethod
    def _serve(monitor: Monitor, host: str, port: int, collector: Optional[Collector] = None) -> CommandResult:
        try:
            server = make_server(monitor, host, port, collector)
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
