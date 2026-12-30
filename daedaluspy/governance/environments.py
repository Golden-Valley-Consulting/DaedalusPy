"""
Os resultados de cada ambiente, num lugar que o monitor alcança.

Cada ambiente (dev, homologação, produção) mede com a própria identidade e publica só os resultados:

    <lugar>/<ambiente>/environment.json                        quem publicou, quando e de que commit
    <lugar>/<ambiente>/{freshness,audit_cloud,...}.json        a última medição de cada tipo
    <lugar>/<ambiente>/quality/<entidade>.json                 a última nota de cada entidade
    <lugar>/<ambiente>/pipelines/<pipeline>/history/*.json     um arquivo por execução, que nunca muda

Como cada execução é um arquivo, dois jobs que publicam ao mesmo tempo não apagam o trabalho um do outro. O lugar é uma
pasta ou um container de qualquer nuvem que o projeto usa, aberto pela própria lib. Sai contagem, papel e nome de coluna:
a amostra de linhas fica de fora, e o texto de erro passa pela limpeza de dado pessoal.
"""
from __future__ import annotations

import importlib
import json
import os
import re
import shutil
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from importlib import metadata
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from daedaluspy import __version__
from daedaluspy._validation import DaedalusError
from daedaluspy.governance.artifacts import (
    artifacts_dir,
    git_commit,
    now_utc,
    read_json,
    run_results_dir,
    safe_text,
    write_json,
)
from daedaluspy.governance.monitor import RUNS_PER_PIPELINE, _measured_at, _portable
from daedaluspy.governance.source import BY_ID, Source, parse_folder
from daedaluspy.project.connections import LOCAL_ROOT_ENV, config_for, open_client
from daedaluspy.project.monitoring import RUN_FILE, _history_name

ENVIRONMENT_FILE = "environment.json"
DOCUMENTS = ("freshness.json", "audit_cloud.json", "audit_lake.json", "retention.json")
_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,39}")
_LAKE = re.compile(r"([a-z_]{2,}):(.+)")  # duas letras ou mais: C:\pasta continua sendo pasta
_PART = r"[A-Za-z0-9_][A-Za-z0-9_.()-]*"
_KNOWN = re.compile(rf"(?:environment|freshness|audit_cloud|audit_lake|retention)\.json|(?:quality|erase)/{_PART}\.json|pipelines/{_PART}/history/{_PART}\.json")
_TEXT = ("error", "message", "legal_hold")


def environment_name(value: str) -> str:
    """O nome do ambiente vira pasta: só minúsculas, números, ``-`` e ``_``."""
    name = value.strip().lower()
    if not _NAME.fullmatch(name):
        raise DaedalusError(f"nome de ambiente inválido: '{value}'.", exit_code=2, code="ENVIRONMENT_INVALID", where="--env",
                            fix="--env prod (minúsculas, números, - e _)", not_done="Nada foi medido nem publicado.")
    return name


# ---------------------------------------------------------------------------
# o lugar
# ---------------------------------------------------------------------------
class Place:
    """Uma pasta ou um prefixo de container. ``read`` de arquivo que não existe devolve ``None``."""

    name = ""

    def read(self, path: str) -> Optional[bytes]:
        raise NotImplementedError

    def write(self, path: str, data: bytes) -> None:
        raise NotImplementedError

    def list(self, prefix: str = "") -> List[str]:
        raise NotImplementedError

    def document(self, path: str) -> Optional[Dict[str, Any]]:
        """O JSON do lugar. Quebrado conta como ausente: a próxima publicação o refaz."""
        data = self.read(path)
        try:
            found = None if data is None else json.loads(data.decode("utf-8"))
        except ValueError:
            return None
        return found if isinstance(found, dict) else None


class FolderPlace(Place):
    def __init__(self, folder: Path) -> None:
        self.folder = Path(folder).resolve()
        self.name = self.folder.as_posix()

    def read(self, path: str) -> Optional[bytes]:
        target = self.folder / path
        return target.read_bytes() if target.is_file() else None

    def write(self, path: str, data: bytes) -> None:
        from daedaluspy.governance.artifacts import write_atomic

        write_atomic(self.folder / path, data)

    def list(self, prefix: str = "") -> List[str]:
        return sorted(p.relative_to(self.folder).as_posix() for p in (self.folder / prefix).rglob("*.json") if p.is_file())


class LakePlace(Place):
    """
    Um prefixo num container, lido e gravado pelo provedor da lib, que conhece o SDK de cada nuvem. Cada thread abre o seu
    cliente: o do boto3 não pode ser dividido entre elas.
    """

    def __init__(self, provider: Any, connect: Callable[[], Any], prefix: str, name: str) -> None:
        self.provider, self.prefix, self.name = provider, prefix.strip("/"), name
        self._connect, self._own = connect, threading.local()
        self.client  # conta ou pacote ausente aparece já aqui, e não no meio da leitura  # noqa: B018

    @property
    def client(self) -> Any:
        if not hasattr(self._own, "client"):
            self._own.client = self._connect()
        return self._own.client

    def _full(self, path: str) -> str:
        return "/".join(part for part in (self.prefix, path) if part)

    def read(self, path: str) -> Optional[bytes]:
        try:
            return bytes(self.provider.get_data_buffer(self._full(path), self.client).getvalue())
        except FileNotFoundError:  # StorageNotFound da lib é um FileNotFoundError
            return None

    def write(self, path: str, data: bytes) -> None:
        self.provider.save_data_buffer(data, self._full(path), self.client)

    def list(self, prefix: str = "") -> List[str]:
        cut = len(self.prefix) + 1 if self.prefix else 0
        return sorted(path[cut:] for path in self.provider.list_paths(self._full(prefix), self.client))


def _lib_with(manifest: Any, cloud: str) -> Tuple[str, Path, Any]:
    """A lib que abre a nuvem, a pasta dela e a classe do provedor. Toda lib gerada traz as seis nuvens."""
    for lib in manifest.libs:
        try:
            module = importlib.import_module(f"{lib.name}.data.base.clouds")
        except ImportError:
            continue
        for found in vars(module).values():
            if isinstance(found, type) and getattr(found, "provider_name", None) == cloud:
                return lib.name, lib.path.parent, found
    raise DaedalusError(f"nenhuma lib deste projeto abre {BY_ID[cloud].label}.", code="PLACE_INVALID", fix="daedaluspy upgrade --lib <lib>",
                        not_done="Nada foi lido nem gravado.")


def open_source(manifest: Any, source: Source) -> Place:
    """O lugar do cadastro, aberto com a identidade de quem roda."""
    cloud = source.cloud
    lib, folder, kind = _lib_with(manifest, cloud.id)
    provider = kind(source.container, source.values["lakehouse"]) if cloud.id == "onelake" else kind(source.container)
    environ = source.environ(os.environ)
    if not (environ.get(LOCAL_ROOT_ENV) or "").strip():
        factory = config_for(lib, cloud.id, folder)
        missing = [name for name in getattr(factory, "packages", ()) if not _installed(name)]
        if missing:
            raise DaedalusError(f"falta instalar {', '.join(missing)} para abrir {cloud.label}.", code="PACKAGE_MISSING",
                                fix=f"pip install {' '.join(missing)}", not_done="Nada foi lido nem gravado.")
    connect: Callable[[], Any] = partial(open_client, lib, provider, folder, environ)
    if cloud.id == "databricks" and source.values.get("host") and not any(environ.get(v) for v in ("DATABRICKS_CLIENT_ID", "DATABRICKS_RUNTIME_VERSION")):
        connect = partial(_databricks_volume, kind, source)
    return LakePlace(provider, connect, source.folder, source.name)


def _databricks_volume(kind: Any, source: Source) -> Any:
    """O login da pessoa (``databricks auth login``): sem service principal, o SDK só olha o host do processo, e o do cadastro iria perdido."""
    workspace = importlib.import_module("databricks.sdk").WorkspaceClient(host=source.values["host"])
    return importlib.import_module(kind.__module__).DatabricksVolume(source.container, workspace=workspace)


def _installed(package: str) -> bool:
    try:
        metadata.version(package)
    except metadata.PackageNotFoundError:
        return False
    return True


def open_place(manifest: Any, spec: str) -> Place:
    """
    ``./pasta``, ``lake:<container>/<pasta>`` (a nuvem da primeira entidade em lake) ou ``<nuvem>:<container>/<pasta>``, na
    conta do ambiente que roda. No OneLake: ``onelake:<workspace>/<lakehouse>/<pasta>``.
    """
    found = _LAKE.fullmatch(spec.strip())
    if found is None:
        return FolderPlace(Path(spec))
    wanted, rest = found.groups()
    if wanted == "lake":
        kinds = [str(getattr(getattr(i.instance, "storage_provider", None), "provider_name", "")) for i in manifest.entities]
        wanted = next((kind for kind in kinds if kind in BY_ID), "")
    cloud = BY_ID.get(wanted)
    parts = [part for part in rest.strip("/").split("/") if part]
    keys = [] if cloud is None else ["workspace", "lakehouse"] if cloud.id == "onelake" else [cloud.place.key]
    if cloud is None or len(parts) < len(keys):
        raise DaedalusError(f"não sei abrir '{spec}'.", exit_code=2, code="PLACE_INVALID",
                            fix=f"use uma pasta ou <nuvem>:<container>/<pasta>; nuvens: {', '.join(BY_ID)}",
                            not_done="Nada foi lido nem gravado.")
    return open_source(manifest, Source(cloud, dict(zip(keys, parts, strict=False)), parse_folder("/".join(parts[len(keys):]))))


# ---------------------------------------------------------------------------
# publicar
# ---------------------------------------------------------------------------
def _clean(value: Any) -> Any:
    """Sem amostra de linhas e com o texto livre limpo."""
    if isinstance(value, Mapping):
        return {k: safe_text(v) if k in _TEXT and isinstance(v, str) else _clean(v) for k, v in value.items() if k != "sample"}
    return [_clean(v) for v in value] if isinstance(value, list) else value


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.()-]", "_", name).lstrip(".") or "_"


def _erasure(document: Mapping[str, Any]) -> Dict[str, Any]:
    """De uma eliminação sai o protocolo e a contagem; nada sobre o titular."""
    libs = {name: {"ok": bool(r.get("ok")), "items": [{"entity": i.get("entity"), "rows": i.get("rows")} for i in r.get("items") or []]}
            for name, r in (document.get("libs_result") or {}).items() if isinstance(r, Mapping)}
    return {"generated_at": _measured_at(document), "request": document.get("request"), "status": document.get("status"), "libs_result": libs}


def _newer(document: Mapping[str, Any], at: Any, place: Place, path: str, key: str = "") -> bool:
    """O que está no lugar só é trocado por medição mais nova: um computador parado não desfaz a de hoje."""
    current = place.document(path)
    known = None if current is None else current.get(key) if key else _measured_at(current)
    return known is None or str(at or "") > str(known)


def publish(root: Path, place: Place, environment: str, storages: Optional[Mapping[str, Any]] = None) -> Dict[str, int]:
    """
    Envia o que os comandos gravaram aqui. Devolve quantos arquivos foram, por tipo. ``storages`` diz onde cada entidade mora
    neste ambiente: a mesma lib pode estar em nuvens diferentes, e quem abre o monitor só vê o código.
    """
    root = Path(root)
    sent = {"medições": 0, "notas": 0, "execuções": 0}

    def send(path: str, document: Any, kind: Optional[str] = None) -> None:
        text = json.dumps(_portable(_clean(document), root), ensure_ascii=False, default=str)
        place.write(f"{environment}/{path}", text.encode("utf-8"))
        if kind:
            sent[kind] += 1

    for name in DOCUMENTS:
        document = read_json(artifacts_dir(root) / name)
        if isinstance(document, dict) and _newer(document, _measured_at(document), place, f"{environment}/{name}"):
            send(name, document, "medições")
    for path in sorted((artifacts_dir(root) / "erase").glob("*.json")):
        send(f"erase/{_slug(path.stem)}.json", _erasure(read_json(path) or {}), "medições")
    quality = read_json(run_results_dir(root) / "quality.json") or {}
    for node, item in (quality.get("entities") or {}).items():
        target = f"quality/{_slug(node)}.json"
        if _newer(item, item.get("measured_at"), place, f"{environment}/{target}", "measured_at"):
            send(target, {"entity": node, **item}, "notas")
    base = run_results_dir(root) / "pipelines"
    known = set(place.list(f"{environment}/pipelines"))
    runs = {f"pipelines/{_slug(p.parent.parent.name)}/history/{p.name}": p for p in base.glob("*/history/*.json")}
    for path in base.glob(f"*/{RUN_FILE}"):  # o main() do notebook grava só o último
        runs.setdefault(f"pipelines/{_slug(path.parent.name)}/history/{_history_name(read_json(path) or {})}", path)
    for target, path in sorted(runs.items()):
        if f"{environment}/{target}" not in known:
            send(target, read_json(path), "execuções")
    before = place.document(f"{environment}/{ENVIRONMENT_FILE}") or {}
    until = (read_json(artifacts_dir(root) / "runs.json") or {}).get("read_until") or before.get("runs_read_until")
    send(ENVIRONMENT_FILE, {"name": environment, "published_at": now_utc(), "git_commit": git_commit(root), "daedaluspy_version": __version__,
                            "runs_read_until": until, "storages": dict(storages or before.get("storages") or {})})
    return sent


# ---------------------------------------------------------------------------
# buscar
# ---------------------------------------------------------------------------
def fetch(place: Place, cache: Path) -> List[str]:
    """
    Traz os ambientes do lugar para ``cache/<ambiente>/``, no formato de ``.daedaluspy/``. Execução que já veio não é
    baixada de novo. Só entra arquivo de nome conhecido: o que mais houver no lugar é ignorado.
    """
    wanted: Dict[str, List[str]] = {}
    for path in place.list():
        name, _, rest = path.partition("/")
        if _NAME.fullmatch(name) and _KNOWN.fullmatch(rest) and ".." not in rest:
            wanted.setdefault(name, []).append(rest)
    wanted = {name: paths for name, paths in wanted.items() if ENVIRONMENT_FILE in paths}
    jobs = []
    for name, paths in wanted.items():
        by_pipeline: Dict[str, List[str]] = {}
        for path in paths:
            if path.startswith("pipelines/"):
                by_pipeline.setdefault(path.split("/")[1], []).append(path)
            else:
                jobs.append((name, path))
        for runs in by_pipeline.values():  # o nome começa pelo horário: os últimos são os mais novos
            jobs += [(name, path) for path in sorted(runs)[-RUNS_PER_PIPELINE:] if not (cache / name / path).is_file()]
    with ThreadPoolExecutor(max_workers=8) as pool:
        documents = list(pool.map(lambda job: place.document("/".join(job)), jobs))
    notes: Dict[str, Dict[str, Any]] = {name: {} for name in wanted}
    for (name, path), document in zip(jobs, documents, strict=True):
        if document is None:
            continue
        if path.startswith("quality/"):
            notes[name][str(document.get("entity"))] = document
        else:
            write_json(cache / name / path, document)
    for name, entities in notes.items():
        newest = max((str(item.get("measured_at") or "") for item in entities.values()), default="")
        if entities:
            write_json(cache / name / "quality.json", {"generated_at": newest, "entities": dict(sorted(entities.items()))})
    if cache.is_dir():
        for old in cache.iterdir():  # ambiente que saiu do lugar sai da tela; esta pasta só tem cópia
            if old.is_dir() and old.name not in wanted:
                shutil.rmtree(old)
    return sorted(wanted)


__all__ = ["ENVIRONMENT_FILE", "FolderPlace", "LakePlace", "Place", "environment_name", "fetch", "open_place", "open_source", "publish"]
