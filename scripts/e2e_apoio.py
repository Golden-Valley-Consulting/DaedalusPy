"""
Apoio do scripts/e2e.sh: o que o bash não faz bem. Rode com ``python -I``.

    varrer DIR...              procura os canários (JSON no stdin) em todos os arquivos das pastas:
                               Parquet decodificado (todas as colunas como texto, metadata do arquivo
                               e do schema, estatísticas min/max), ZIP membro a membro e o resto em
                               bytes. Sai com 1 se achar algum, sem nunca imprimir o valor.
    plantar-parquet ARQ        grava um Parquet com o valor do stdin numa coluna, comprimido com gzip
                               (prova de que a varredura decodifica: os bytes não mostram o valor).
    parquet-sem-lib ARQ        grava um Parquet de ClienteAtivo sem a lib (sem o marcador de máscara).
    parquet-colunas ARQ COL... grava um Parquet com as colunas (texto) e uma linha de exemplo.
    tabelas-iguais A B         o conteúdo decodificado de dois Parquet é igual (sai com 1 se não).
    json ARQ [EXIT]            stdout com um único documento JSON; com EXIT, confere exit_code do envelope.
    jget ARQ CAMINHO           imprime um campo (a.b.0.c); lista/objeto saem em JSON.
    schema ARQ SCHEMA          valida um JSON contra o JSON Schema.
    manifest-igual A B         dois manifest.json iguais, fora generated_at e invocation_id.
    gov-contagens DIR DATA MANIFEST   linhas por tabela gov_*; confere colunas e arestas com o manifest.
    docs-serve DAEDALUSPY ROOT        sobe o docs serve, confere o bind em /proc/net/tcp e manda SIGINT.
    achados ARQ COD:TRECHO...  o envelope do audit lake tem cada achado (código e trecho do caminho/mensagem);
                               com ! na frente, o achado não pode existir.
    arquivos-run ARQ           "saída mudança status" de cada arquivo do último run arquivo a arquivo (o nome
                               da saída, <filename>_<timestamp UTC>.<ext>; o de origem não sai do raw).
    nos-run ARQ                "nó status" de cada nó do run_results.json, na ordem.
    linhas ARQ.parquet         número de linhas de um Parquet.
    tokens ARQ COL...          as colunas de um Parquet só têm token HMAC (64 hex), nunca o valor do stdin.
    trocar ARQ REGEX NOVO      troca as linhas que casam com a regex (re.M); falha se nenhuma casar.
    ajuda PASTA "cmd sub"...   roda o --help de cada comando pelo daedaluspy.cli.main, num processo só,
                               e grava PASTA/<cmd>.out e PASTA/<cmd>.rc.
    caminhos PROJETO ENT@DATA[@ARQ]...  "spec<TAB>container/caminho" do 'path --json' de cada spec, pelo
                               mesmo main(), num processo só.
    so-codigo PROJETO "cmd"... comandos que só leem código, num processo só, com a rede bloqueada: todos
                               com 0, sem conexão e sem pyspark (UX-26).
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple


# ---------------------------------------------------------------------------
# varredura de canários
# ---------------------------------------------------------------------------
def _texts_of_parquet(path: Path) -> Iterable[Tuple[str, str]]:
    """(onde, texto) de tudo o que um Parquet guarda: metadata, estatísticas e cada valor."""
    import pyarrow.parquet as pq

    parquet = pq.ParquetFile(path)
    meta = parquet.metadata
    for key, value in (meta.metadata or {}).items():
        yield "metadata do arquivo", key.decode("utf-8", "replace") + "=" + value.decode("utf-8", "replace")
    for key, value in (parquet.schema_arrow.metadata or {}).items():
        yield "metadata do schema", key.decode("utf-8", "replace") + "=" + value.decode("utf-8", "replace")
    for group in range(meta.num_row_groups):
        row_group = meta.row_group(group)
        for index in range(row_group.num_columns):
            column = row_group.column(index)
            stats = column.statistics
            if stats is not None and stats.has_min_max:
                yield f"estatística da coluna {column.path_in_schema}", f"{stats.min!r} {stats.max!r}"
    table = parquet.read()
    for name in table.column_names:
        values = table.column(name).to_pylist()
        rendered = []
        for value in values:
            if isinstance(value, bytes):
                rendered.append(value.decode("utf-8", "replace"))
            else:
                rendered.append(str(value))
        yield f"coluna {name}", "\n".join(rendered)


def _texts_of(path: Path) -> Iterable[Tuple[str, str]]:
    data = path.read_bytes()
    yield "bytes", data.decode("latin-1")  # 1 byte = 1 caractere: a busca em ASCII casa byte a byte
    if data[:4] == b"PAR1":
        yield from _texts_of_parquet(path)
    elif data[:2] == b"PK":
        with zipfile.ZipFile(path) as archive:
            for member in archive.namelist():
                yield f"membro {member}", archive.read(member).decode("latin-1")


def cmd_varrer(folders: List[str]) -> int:
    """
    stdin: {"aberto": {rótulo: valor}, "token": {rótulo: valor}, "token_permitido_em": [pasta]}.
    "aberto" não pode aparecer em lugar nenhum, nem no conteúdo nem no nome do arquivo ou da pasta;
    "token" não pode aparecer fora das colunas de dado dos Parquet de clear/model (onde o token é o
    próprio dado mascarado).
    """
    spec = json.load(sys.stdin)
    opened: Dict[str, str] = spec.get("aberto", {})
    tokens: Dict[str, str] = spec.get("token", {})
    allowed = [Path(p).resolve() for p in spec.get("token_permitido_em", [])]
    leaks: List[str] = []
    files = decoded = 0
    for folder in folders:
        root = Path(folder)
        if not root.exists():
            continue
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            files += 1
            in_data = any(path.resolve().is_relative_to(a) for a in allowed)
            relative = path.relative_to(root).as_posix()
            for label, value in opened.items():  # o nome também (AUD-30): CPF no nome do arquivo de origem
                if value and value in relative:
                    leaks.append(f"{label} no nome: {root}/{relative.replace(value, f'<{label}>')}")
            parquet_read = False
            try:
                for where, text in _texts_of(path):
                    parquet_read = parquet_read or where.startswith("coluna")
                    for label, value in opened.items():
                        if value and value in text:
                            leaks.append(f"{label} em {path} ({where})")
                    # no dado de clear/model o token é o valor mascarado; na metadata, nunca
                    if in_data and not where.startswith("metadata"):
                        continue
                    for label, value in tokens.items():
                        if value and value in text:
                            leaks.append(f"{label} em {path} ({where})")
            except Exception as exc:  # arquivo que não consigo ler não pode passar como limpo
                leaks.append(f"ilegível: {path} ({type(exc).__name__})")
            if path.read_bytes()[:4] == b"PAR1":
                decoded += 1
                if not parquet_read and not any(leak.startswith(f"ilegível: {path} ") for leak in leaks):
                    leaks.append(f"Parquet sem coluna lida: {path}")
            elif path.suffix == ".parquet":  # .parquet que não é Parquet não passa como varrido
                leaks.append(f"não decodificado: {path} (sem a assinatura PAR1)")
    for leak in sorted(set(leaks)):
        print(f"VAZOU  {leak}")
    print(f"varredura: {files} arquivo(s), {decoded} Parquet decodificado(s), {len(set(leaks))} ocorrência(s)")
    return 1 if leaks else 0


def cmd_plantar_parquet(target: str) -> int:
    import pyarrow as pa
    import pyarrow.parquet as pq

    value = sys.stdin.read()
    path = Path(target)
    path.parent.mkdir(parents=True, exist_ok=True)
    filler = [f"linha {i:04d} " * 4 for i in range(200)]
    table = pa.table({"texto": filler[:100] + [value] + filler[100:]})
    pq.write_table(table, path, compression="gzip", use_dictionary=False, write_statistics=False)
    visible = value.encode("utf-8") in path.read_bytes()
    print(f"plantado em {path}; visível nos bytes: {'sim' if visible else 'não'}")
    return 1 if visible else 0  # se os bytes mostrassem o valor, a prova não provaria a decodificação


def cmd_parquet_sem_lib(target: str) -> int:
    """ClienteAtivo gravado por fora: colunas certas, CPF e e-mail sem máscara e sem marcador."""
    import datetime as dt

    import pyarrow as pa
    import pyarrow.parquet as pq

    path = Path(target)
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table({
        "id_cliente": pa.array([90], pa.int64()),
        "cpf": pa.array(["sem-mascara-fora-da-lib"], pa.string()),
        "email": pa.array(["fora.da.lib@example.com"], pa.string()),
        "uf": pa.array(["SP"], pa.string()),
        "data_cadastro": pa.array([dt.date(2026, 12, 1)], pa.date32()),
    })
    pq.write_table(table, path)
    return 0


def cmd_parquet_colunas(target: str, columns: List[str]) -> int:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = Path(target)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({c: pa.array(["x"], pa.string()) for c in columns}), path)
    return 0


def cmd_tabelas_iguais(left: str, right: str) -> int:
    import pyarrow.parquet as pq

    a, b = pq.ParquetFile(left).read(), pq.ParquetFile(right).read()
    same = a.schema.remove_metadata().equals(b.schema.remove_metadata()) and a.equals(b, check_metadata=False)
    print(f"{a.num_rows} e {b.num_rows} linha(s): {'iguais' if same else 'DIFERENTES'}")
    return 0 if same else 1


# ---------------------------------------------------------------------------
# JSON
# ---------------------------------------------------------------------------
def cmd_json(path: str, exit_code: str = "") -> int:
    text = Path(path).read_text(encoding="utf-8")
    try:
        doc = json.loads(text)
    except json.JSONDecodeError as exc:
        print(f"stdout não é um único JSON: {exc.msg} (linha {exc.lineno})")
        return 1
    if exit_code != "":
        for key in ("schema_version", "command", "ok", "exit_code", "result", "errors", "warnings"):
            if key not in doc:
                print(f"envelope sem '{key}'")
                return 1
        if int(doc["exit_code"]) != int(exit_code):
            print(f"envelope diz exit_code={doc['exit_code']}, o processo saiu com {exit_code}")
            return 1
    return 0


def _get(doc: Any, dotted: str) -> Any:
    for part in dotted.split(".") if dotted else []:
        doc = doc[int(part)] if isinstance(doc, list) else doc[part]
    return doc


def cmd_jget(path: str, dotted: str) -> int:
    value = _get(json.loads(Path(path).read_text(encoding="utf-8")), dotted)
    print(json.dumps(value, ensure_ascii=False, sort_keys=True) if isinstance(value, (dict, list)) else value)
    return 0


def cmd_schema(path: str, schema_path: str) -> int:
    import jsonschema

    for needed in (path, schema_path):
        if not Path(needed).is_file():
            print(f"arquivo ausente: {needed}")
            return 1
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    schema = json.loads(Path(schema_path).read_text(encoding="utf-8"))
    errors = sorted(jsonschema.Draft202012Validator(schema).iter_errors(doc), key=lambda e: list(e.path))
    for error in errors[:5]:
        print(f"schema: {'/'.join(str(p) for p in error.path) or '(raiz)'}: {error.message[:160]}")
    return 1 if errors else 0


def _without_volatile(doc: Any) -> Any:
    if isinstance(doc, dict):
        return {k: _without_volatile(v) for k, v in doc.items() if k not in ("generated_at", "invocation_id")}
    if isinstance(doc, list):
        return [_without_volatile(v) for v in doc]
    return doc


def cmd_manifest_igual(left: str, right: str) -> int:
    a = json.loads(Path(left).read_text(encoding="utf-8"))
    b = json.loads(Path(right).read_text(encoding="utf-8"))
    volatile_changed = a["metadata"].get("invocation_id") != b["metadata"].get("invocation_id")
    same = _without_volatile(a) == _without_volatile(b)
    print(f"fora de generated_at/invocation_id: {'iguais' if same else 'DIFERENTES'}; "
          f"invocation_id {'mudou' if volatile_changed else 'igual'}")
    return 0 if same else 1


def cmd_gov_contagens(folder: str, day: str, manifest_path: str) -> int:
    import pyarrow.parquet as pq

    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    counts = {}
    for table_dir in sorted(Path(folder).glob("gov_*")):
        snapshots = sorted(p.name for p in table_dir.iterdir() if p.is_dir())
        files = sorted(table_dir.rglob("*.parquet"))
        counts[table_dir.name] = (sum(pq.read_metadata(f).num_rows for f in files), snapshots, len(files))
    entities = manifest["entities"].values() if isinstance(manifest["entities"], dict) else manifest["entities"]
    columns = sum(len(e.get("columns", [])) for e in entities)
    edges = len(manifest["edges"])
    problems = []
    if counts.get("gov_column", (None,))[0] != columns:
        problems.append(f"gov_column tem {counts.get('gov_column', (0,))[0]} linha(s), o manifest tem {columns} coluna(s)")
    if counts.get("gov_lineage", (None,))[0] != edges:
        problems.append(f"gov_lineage tem {counts.get('gov_lineage', (0,))[0]} linha(s), o manifest tem {edges} aresta(s)")
    for name, (_, snapshots, files) in counts.items():
        if snapshots != [f"snapshot_date={day}"] or files != 1:
            problems.append(f"{name}: snapshots {snapshots} com {files} arquivo(s) (esperado 1 snapshot de {day})")
    print(" ".join(f"{name}={rows}" for name, (rows, _, _) in counts.items()))
    for problem in problems:
        print(problem)
    return 1 if problems else 0


# ---------------------------------------------------------------------------
# docs serve
# ---------------------------------------------------------------------------
def _listening(port: int) -> List[str]:
    """Endereços em LISTEN na porta, lidos de /proc/net/tcp e tcp6 (sem ss nem lsof)."""
    found = []
    for table, width in (("/proc/net/tcp", 8), ("/proc/net/tcp6", 32)):
        try:
            lines = Path(table).read_text().splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            parts = line.split()
            local, state = parts[1], parts[3]
            address, hex_port = local.split(":")
            if state != "0A" or int(hex_port, 16) != port:
                continue
            if width == 8:
                found.append(socket.inet_ntop(socket.AF_INET, bytes.fromhex(address)[::-1]))
            else:
                raw = b"".join(bytes.fromhex(address[i:i + 8])[::-1] for i in range(0, 32, 8))
                found.append(socket.inet_ntop(socket.AF_INET6, raw))
    return sorted(set(found))


def cmd_docs_serve(daedaluspy: str, root: str) -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    process = subprocess.Popen([daedaluspy, "docs", "serve", "--port", str(port)], cwd=root,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    addresses: List[str] = []
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and process.poll() is None:
        addresses = _listening(port)
        if addresses:
            break
        time.sleep(0.1)
    if process.poll() is None:
        process.send_signal(signal.SIGINT)  # o Ctrl-C de quem está no terminal
    try:
        out, err = process.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        out, err = process.communicate()
        print("docs serve não encerrou com SIGINT em 10 s")
        return 1
    print(f"escutando em: {', '.join(addresses) or 'nada'} (porta {port}); após SIGINT saiu com {process.returncode}")
    problems = []
    if addresses != ["127.0.0.1"]:
        problems.append("o bind não é só 127.0.0.1")
    if process.returncode != 130:  # Ctrl-C sai com 130 em todo comando, docs serve também
        problems.append(f"saída {process.returncode} depois do Ctrl-C (esperado 130)")
    if "Traceback" in out + err:
        problems.append("traceback depois do Ctrl-C")
    for problem in problems:
        print(problem)
    return 1 if problems else 0


# ---------------------------------------------------------------------------
# conferências pequenas
# ---------------------------------------------------------------------------
def cmd_achados(path: str, specs: List[str]) -> int:
    findings = json.loads(Path(path).read_text(encoding="utf-8"))["result"]["findings"]
    missing = []
    for spec in specs:
        forbidden = spec.startswith("!")  # !COD:TRECHO: esse achado não pode existir
        code, _, piece = spec.lstrip("!").partition(":")
        found = any(f["code"] == code and piece in f"{f.get('path') or ''} {f.get('message') or ''}" for f in findings)
        if found == forbidden:
            missing.append(spec)
    codes = sorted({f["code"] for f in findings})
    print(f"{len(findings)} achado(s): {', '.join(codes)}" + (f"; não confere: {', '.join(missing)}" if missing else ""))
    return 1 if missing else 0


def cmd_arquivos_run(path: str) -> int:
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    for item in doc["results"][0]["run"]["files"]:
        print(item["file"], item["change"], item["status"])
    return 0


def cmd_nos_run(path: str) -> int:
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    for item in doc["results"]:
        print(item["node"], item["phase"], item["status"])
    return 0


def cmd_linhas(path: str) -> int:
    import pyarrow.parquet as pq

    print(pq.read_metadata(path).num_rows)
    return 0


def cmd_tokens(path: str, columns: List[str]) -> int:
    import re

    import pyarrow.parquet as pq

    opened = [v for v in sys.stdin.read().split("\n") if v]
    table = pq.ParquetFile(path).read()
    token = re.compile(r"[0-9a-f]{64}")
    bad = []
    for column in columns:
        values = [v for v in table.column(column).to_pylist() if v is not None]
        if not values or not all(isinstance(v, str) and token.search(v) for v in values):
            bad.append(f"{column}: nem todo valor é token")
        if any(v in opened for v in values):
            bad.append(f"{column}: valor aberto")
    print(f"{table.num_rows} linha(s); " + ("; ".join(bad) if bad else f"{', '.join(columns)} só com token"))
    return 1 if bad else 0


def cmd_trocar(path: str, pattern: str, new: str) -> int:
    import re

    file = Path(path)
    text = file.read_text(encoding="utf-8")
    changed, count = re.subn(pattern, lambda m: m.expand(new), text, flags=re.M)
    if not count:
        print(f"trocar: nenhuma linha casa com {pattern!r} em {file}")
        return 1
    file.write_text(changed, encoding="utf-8")
    return 0



def _cli(argv: List[str]) -> Tuple[int, str, str]:
    """Roda o daedaluspy.cli.main (o mesmo do executável) neste processo: (código, stdout, stderr)."""
    import contextlib
    import io

    from daedaluspy.cli import main as cli_main

    out, err = io.StringIO(), io.StringIO()
    code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = int(cli_main(argv) or 0)
        except SystemExit as exc:
            code = exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)
    return code, out.getvalue(), err.getvalue()


def cmd_caminhos(project: str, specs: List[str]) -> int:
    """
    Para cada ENTIDADE@DATA[@ARQUIVO], "spec<TAB>container/caminho" como o ``daedaluspy path --json``
    devolve, pelo mesmo main(), num processo só (o roteiro chama o path para cada partição que semeia).
    """
    os.chdir(project)
    for spec in specs:
        entity, day, *file = spec.split("@")
        code, out, err = _cli(["path", entity, "--date", day, "--json"] + (["--file", file[0]] if file else []))
        if code:
            print(f"path {spec} saiu com {code}: {(out + err)[-300:]}", file=sys.stderr)
            return 1
        result = json.loads(out)["result"]
        print(f"{spec}\t{result['container']}/{result['path']}")
    return 0


def cmd_so_codigo(project: str, commands: List[str]) -> int:
    """
    Comandos que só leem código (UX-26), pelo mesmo main(), num processo só e com a rede bloqueada
    (connect levanta). Quem chama tira do ambiente a credencial, a chave e a raiz do lake. Confere
    o código 0 de cada um, nenhuma tentativa de conexão e nenhum pyspark carregado.
    """
    attempts: List[str] = []

    def blocked(*args: Any, **kwargs: Any) -> Any:
        attempts.append(type(args[0]).__name__ if args else "?")
        raise OSError("rede bloqueada pelo scripts/e2e.sh")

    socket.socket.connect = blocked  # type: ignore[method-assign]
    socket.socket.connect_ex = blocked  # type: ignore[method-assign]
    socket.create_connection = blocked  # type: ignore[assignment]
    os.chdir(project)
    problems = []
    for command in commands:
        code, out, err = _cli(command.split())
        if code != 0:
            last = (err or out).strip().splitlines()[-1:] or [""]
            problems.append(f"'{command}' saiu com {code}: {last[0][:160]}")
    if attempts:
        problems.append(f"{len(attempts)} tentativa(s) de conexão")
    if any(name.split(".")[0] == "pyspark" for name in sys.modules):
        problems.append("carregou pyspark")
    print(f"{len(commands)} comando(s) sem credencial, sem chave e com a rede bloqueada"
          + (": " + "; ".join(problems) if problems else ": todos com 0"))
    return 1 if problems else 0


def cmd_ajuda(folder: str, commands: List[str]) -> int:
    out_dir = Path(folder)
    out_dir.mkdir(parents=True, exist_ok=True)
    for command in commands:
        code, out, err = _cli(command.split() + ["--help"])
        name = command.replace(" ", "_")
        (out_dir / f"{name}.out").write_text(out + err, encoding="utf-8")
        (out_dir / f"{name}.rc").write_text(f"{code}\n", encoding="utf-8")
    return 0


def main(argv: List[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    command, args = argv[0], argv[1:]
    handlers = {
        "varrer": lambda: cmd_varrer(args),
        "plantar-parquet": lambda: cmd_plantar_parquet(args[0]),
        "parquet-sem-lib": lambda: cmd_parquet_sem_lib(args[0]),
        "parquet-colunas": lambda: cmd_parquet_colunas(args[0], args[1:]),
        "tabelas-iguais": lambda: cmd_tabelas_iguais(args[0], args[1]),
        "json": lambda: cmd_json(*args[:2]),
        "jget": lambda: cmd_jget(args[0], args[1]),
        "schema": lambda: cmd_schema(args[0], args[1]),
        "manifest-igual": lambda: cmd_manifest_igual(args[0], args[1]),
        "gov-contagens": lambda: cmd_gov_contagens(args[0], args[1], args[2]),
        "docs-serve": lambda: cmd_docs_serve(args[0], args[1]),
        "achados": lambda: cmd_achados(args[0], args[1:]),
        "arquivos-run": lambda: cmd_arquivos_run(args[0]),
        "nos-run": lambda: cmd_nos_run(args[0]),
        "linhas": lambda: cmd_linhas(args[0]),
        "tokens": lambda: cmd_tokens(args[0], args[1:]),
        "trocar": lambda: cmd_trocar(args[0], args[1], args[2]),
        "ajuda": lambda: cmd_ajuda(args[0], args[1:]),
        "caminhos": lambda: cmd_caminhos(args[0], args[1:]),
        "so-codigo": lambda: cmd_so_codigo(args[0], args[1:]),
    }
    if command not in handlers:
        print(f"subcomando desconhecido: {command}")
        return 2
    return handlers[command]()


if __name__ == "__main__":
    os.environ.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    sys.exit(main(sys.argv[1:]))
