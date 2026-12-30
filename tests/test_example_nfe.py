"""
Ponta a ponta do pipeline arquivo a arquivo do exemplo (examples/vendas): XML de NF-e no raw,
um parquet por XML no clear e o controle em _control/fiscal_item_nota_fiscal_clear/arquivos.parquet.

Fora do raw cada XML se chama ``item_nota_fiscal_<timestamp UTC>.parquet`` (o ``filename`` do
alvo mais o instante em que a lib começou o XML): o nome de origem fica no raw. O controle guarda
a chave do arquivo (HMAC do caminho no raw), o etag, o nome da saída e o instante.
"""
import json
import os
import re
import shutil
import sys
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

import pytest

from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import cpf

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "vendas"
PIPELINE = "fiscal_item_nota_fiscal_clear"
MASK_KEY = "chave-do-exemplo-com-mais-de-16"
DAY = datetime(2026, 12, 18)
CPF = cpf("123456789")  # o mesmo CPF fictício do nfe_exemplo.py, gerado na hora
CONFIG = Path("sparkJobsFiles") / PIPELINE / "config.py"
OUTPUT = re.compile(r"^item_nota_fiscal_\d{8}T\d{12}Z\.parquet$")  # o nome da saída fora do raw
CLEAR = ("lake", "datalake", "clear", "fiscal", "item_nota_fiscal", "2026", "12", "2026.12.18")


@pytest.fixture
def project(tmp_path, monkeypatch):
    root = tmp_path / "vendas"
    shutil.copytree(EXAMPLE, root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("DATA_MASK_KEY", MASK_KEY)
    monkeypatch.setenv("DAEDALUSPY_ARTIFACTS_DIR", str(tmp_path / "art"))
    monkeypatch.delenv("DAEDALUSPY_RUN_RESULTS_DIR", raising=False)
    yield root
    purge_modules("corp_data")
    purge_modules(PIPELINE)


@contextmanager
def lib(root: Path):
    """Importa a corp_data e o XML de exemplo da cópia do projeto."""
    purge_modules("corp_data")
    purge_modules(PIPELINE)
    paths = [str(root), str(root / "sparkJobsFiles")]
    sys.path[:0] = paths
    try:
        from corp_data.config.config import LocalConfig
        from corp_data.data.clear.item_nota_fiscal import ItemNotaFiscal
        from corp_data.data.raw.nota_fiscal_xml import NotaFiscalXml
        from fiscal_item_nota_fiscal_clear.tests.nfe_exemplo import nfe_xml

        yield LocalConfig.from_env(os.environ, "datalake"), NotaFiscalXml, ItemNotaFiscal, nfe_xml
    finally:
        for path in paths:
            sys.path.remove(path)
        purge_modules("corp_data")
        purge_modules(PIPELINE)


def clear_names(tmp_path: Path) -> List[str]:
    """Os arquivos do ItemNotaFiscal (clear) em 2026-12-18."""
    folder = tmp_path.joinpath(*CLEAR)
    return sorted(p.name for p in folder.iterdir()) if folder.is_dir() else []


def control(tmp_path: Path) -> List[Dict[str, Any]]:
    """As linhas do controle do pipeline do exemplo."""
    import pyarrow.parquet as pq

    return pq.read_table(tmp_path / "lake" / "datalake" / "_control" / PIPELINE / "arquivos.parquet").to_pylist()


def seed(root: Path, bad: bool):
    with lib(root) as (client, NotaFiscalXml, _, nfe_xml):
        nota = NotaFiscalXml(DAY)
        nota.write_data_by_file(nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")],
                                        cpf=CPF), "nfe_001.xml", client)
        nota.write_data_by_file(nfe_xml("35261211222333000181550010000000022", [
            ("P2", "Caderno", "1", "12.00", "12.00"), ("P3", "Lapis", "3", "1.00", "3.00")], cpf=None),
            "nfe_002.xml", client)
        third = b"<nfeProc><NFe>" if bad else nfe_xml(
            "35261211222333000181550010000000033", [("P4", "Borracha", "1", "2.00", "2.00")])
        nota.write_data_by_file(third, "nfe_003.xml", client)


def _run(cli_runner, project, *extra):
    return cli_runner(["run", PIPELINE, "--date", "2026-12-18", *extra], cwd=project)


def _files(tmp_path):
    session = json.loads((tmp_path / "art" / "run_results.json").read_text(encoding="utf-8"))
    return [(f["file"], f["change"], f["status"]) for f in session["results"][0]["run"]["files"]]


def test_file_by_file_new_retry_changed_and_forced(project, cli_runner, tmp_path):
    seed(project, bad=True)
    first = _run(cli_runner, project)
    assert first["returncode"] == 1, first["stdout"] + first["stderr"]
    files = _files(tmp_path)  # na ordem da janela: nfe_001, nfe_002, nfe_003
    names = [name for name, _, _ in files]
    assert all(OUTPUT.match(name) for name in names) and len(set(names)) == 3, names
    assert [(change, status) for _, change, status in files] == [("novo", "success"), ("novo", "success"),
                                                                ("novo", "failed")]
    assert "2 ok · 1 falhou" in first["stdout"] and f"--file {names[2]}" in first["stderr"]
    # FILE-02: uma saída por XML, com o nome da saída; o XML que falhou não grava nada
    assert clear_names(tmp_path) == sorted(names[:2])

    again = _run(cli_runner, project)
    retry = _files(tmp_path)
    assert again["returncode"] == 1 and [(c, s) for _, c, s in retry] == [("nova tentativa", "failed")]
    assert OUTPUT.match(retry[0][0]) and retry[0][0] not in names  # cada tentativa tem o seu instante

    seed(project, bad=False)  # o XML corrigido chega com outro etag; os outros dois não mudam
    fixed = _run(cli_runner, project)
    changed = _files(tmp_path)
    assert fixed["returncode"] == 0 and [(c, s) for _, c, s in changed] == [("alterado", "success")]
    assert clear_names(tmp_path) == sorted([*names[:2], changed[0][0]])

    by_raw = _run(cli_runner, project, "--file", "nfe_001.xml")  # --file pelo nome no raw
    forced = _files(tmp_path)
    assert by_raw["returncode"] == 0 and [(c, s) for _, c, s in forced] == [("forçado", "success")]
    assert names[0] not in clear_names(tmp_path) and forced[0][0] in clear_names(tmp_path)  # a antiga saiu
    by_output = _run(cli_runner, project, "--file", forced[0][0])  # --file pelo nome da saída
    again_forced = _files(tmp_path)
    assert by_output["returncode"] == 0 and [(c, s) for _, c, s in again_forced] == [("forçado", "success")]
    assert forced[0][0] not in clear_names(tmp_path) and len(clear_names(tmp_path)) == 3
    assert _run(cli_runner, project)["returncode"] == 0 and _files(tmp_path) == []
    assert all(OUTPUT.match(name) for name in clear_names(tmp_path))


def test_unknown_file_exits_2_without_echoing_the_name(project, cli_runner, tmp_path):
    seed(project, bad=False)
    assert _run(cli_runner, project)["returncode"] == 0
    known = clear_names(tmp_path)
    result = _run(cli_runner, project, "--file", "nfe_01.xml")
    assert result["returncode"] == 2, result["stdout"] + result["stderr"]
    assert "nfe_01.xml" not in result["stdout"] + result["stderr"]  # o digitado pode ser o nome de origem
    assert "não está na janela" in result["stderr"] and all(name in result["stderr"] for name in known)
    typo = known[0][:-12] + ("1" if known[0][-12] != "1" else "2") + known[0][-11:]  # um dígito do instante
    close = _run(cli_runner, project, "--file", typo)
    assert close["returncode"] == 2 and "Você quis dizer '" in close["stderr"]


def test_ledger_and_masked_target(project, cli_runner, tmp_path):
    import pyarrow.parquet as pq

    seed(project, bad=True)
    _run(cli_runner, project)
    rows = control(tmp_path)
    assert set(rows[0]) == {"source_key", "date_reference", "etag", "output_name", "output_path", "written_at",
                            "status", "rows", "error", "invocation_id", "leftover"}  # nenhuma coluna com o nome de origem
    ok = [row for row in rows if row["status"] == "success"]
    bad = next(row for row in rows if row["status"] == "failed")
    assert sorted(row["rows"] for row in ok) == [1, 2]
    assert all(row["output_path"].endswith("/" + row["output_name"]) and OUTPUT.match(row["output_name"]) for row in ok)
    assert bad["output_path"] is None and "ParseError" in bad["error"] and OUTPUT.match(bad["output_name"])
    assert all(re.fullmatch(r"[0-9a-f]{64}", row["source_key"]) for row in rows)
    assert all(len(row["etag"]) == 32 for row in rows)
    # o instante do nome, em UTC e com microssegundos, é o mesmo do nome da saída
    for row in rows:
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", row["written_at"])
        stamp = re.sub(r"[-:.]", "", row["written_at"])
        assert row["output_name"] == f"item_nota_fiscal_{stamp}.parquet"
    assert "nfe_00" not in json.dumps(rows)

    folder = tmp_path.joinpath(*CLEAR)
    cpfs = [c for name in clear_names(tmp_path) for c in pq.read_table(folder / name).column("cpf_destinatario").to_pylist()
            if c is not None]
    assert CPF not in cpfs and cpfs and all(c.startswith("h1:") and len(c) == 83 for c in cpfs)
    shown = cli_runner(["show", "ItemNotaFiscal", "--date", "2026-12-18", "--json"], cwd=project)
    assert CPF not in shown["stdout"] and '"cpf_destinatario": "***"' in shown["stdout"]


def test_freshness_of_file_entity(project, cli_runner):
    seed(project, bad=False)
    assert _run(cli_runner, project)["returncode"] == 0
    result = cli_runner(["freshness", "--select", "ItemNotaFiscal", "--json"], cwd=project)
    item = json.loads(result["stdout"])["result"]["entities"][0]
    assert result["returncode"] == 0 and item["status"] == "ok" and item["files"] == 3
