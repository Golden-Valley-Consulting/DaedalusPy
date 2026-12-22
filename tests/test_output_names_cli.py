"""
O nome da saída (``<filename>_<timestamp UTC>.<ext>``) pelo CLI, no exemplo NF-e (examples/vendas).

Canários: XMLs no raw com nome de pessoa e CPF em várias formas no nome do arquivo. Nada disso
sai do raw: saída, controle, ``run_results.json``, ``run --file``, ``path``, ``show``, ``audit lake``,
``privacy subject``, ``retention`` e ``governance export`` mostram o nome da saída ou ``***``.
"""
from __future__ import annotations

import io
import json
import sys
import traceback
import unicodedata
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.governance_helpers import cpf
from tests.test_example_nfe import (  # noqa: F401  (fixtures do exemplo NF-e)
    CLEAR,
    CONFIG,
    DAY,
    MASK_KEY,
    OUTPUT,
    PIPELINE,
    _files,
    _run,
    clear_names,
    control,
    lib,
    project,
)
from tests.test_output_names import _leaked, _leaks

NFE_PIPELINE = PIPELINE

PERSON = "Maria Ficticia Souza"
CPF = cpf("739182645")
CPF_FMT = cpf("739182645", formatted=True)
BLOCKS = (CPF[:3], CPF[3:6], CPF[6:9], CPF[9:])
SOURCE_NAMES = {
    "pessoa": f"Curriculo {PERSON}.xml",
    "sublinhado": f"nota_{'_'.join(BLOCKS)}.xml",
    "espaco": f"doc {' '.join(BLOCKS)}.xml",
    "url": f"contrato%20{CPF_FMT}.xml",
    "colchete": unicodedata.normalize("NFD", f"Ficha {PERSON} [assinado] {CPF_FMT}.xml"),
}


def _seed_canaries(root: Path) -> None:
    """Um XML por forma; o da pessoa traz o CPF no conteúdo (para o privacy subject achar)."""
    with lib(root) as (client, NotaFiscalXml, _, nfe_xml):
        nota = NotaFiscalXml(DAY)
        for number, (kind, name) in enumerate(SOURCE_NAMES.items(), start=1):
            xml = nfe_xml(f"352612112223330001815500100000000{number}1", [("P1", "Caneta", "2", "1.50", "3.00")],
                          cpf=CPF if kind == "pessoa" else None)
            nota.write_data_by_file(xml, name, client)


def test_canaries_never_leave_raw(project, cli_runner, tmp_path, monkeypatch):  # noqa: F811
    _seed_canaries(project)
    outputs = []

    def run(argv, stdin=None, code=0):
        if stdin is not None:
            monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
        result = cli_runner(argv, cwd=project)
        outputs.append((" ".join(argv), result))
        assert result["returncode"] == code, (argv, result["stdout"] + result["stderr"])
        return result

    run(["run", PIPELINE, "--date", "2026-12-18"])
    names = [name for name, _, _ in _files(tmp_path)]
    assert len(names) == len(SOURCE_NAMES) and all(OUTPUT.match(name) for name in names)
    assert clear_names(tmp_path) == sorted(names)
    rows = control(tmp_path)
    assert all(row["output_path"].endswith("/" + row["output_name"]) for row in rows)

    pessoa = SOURCE_NAMES["pessoa"]
    run(["run", PIPELINE, "--date", "2026-12-18", "--file", pessoa])  # pelo nome no raw
    forced = _files(tmp_path)[0][0]
    run(["run", PIPELINE, "--date", "2026-12-18", "--file", forced])  # pelo nome da saída
    current = _files(tmp_path)[0][0]
    assert current != forced and current in clear_names(tmp_path) and forced not in clear_names(tmp_path)
    missing = run(["run", PIPELINE, "--date", "2026-12-18", "--file", f"Curriculo {PERSON} 2.xml"], code=2)
    assert "não está na janela" in missing["stderr"]

    raw_path = run(["path", "NotaFiscalXml", "--date", "2026-12-18", "--file", pessoa])
    assert "/2026.12.18/***.xml" in raw_path["stdout"] and f"/{current}" in raw_path["stdout"]
    out_path = run(["path", "ItemNotaFiscal", "--date", "2026-12-18", "--file", pessoa, "--json"])
    assert json.loads(out_path["stdout"])["result"]["path"].endswith(f"/2026.12.18/{current}")
    direct = run(["path", "ItemNotaFiscal", "--date", "2026-12-18", "--file", current])
    assert f"/2026.12.18/{current}" in direct["stdout"]
    run(["path", "ItemNotaFiscal", "--date", "2026-12-18", "--file", f"Curriculo {PERSON} 2.xml"], code=2)

    for asked in (pessoa, current):
        shown = run(["show", "ItemNotaFiscal", "--date", "2026-12-18", "--file", asked, "--json"])
        assert json.loads(shown["stdout"])["result"]["paths"][0].endswith(f"/{current}")
    unknown = run(["show", "ItemNotaFiscal", "--date", "2026-12-18", "--file", f"Curriculo {PERSON} 2.xml"], code=2)
    assert "FILE_UNKNOWN" in unknown["stdout"] + unknown["stderr"] or "não é um nome de saída" in unknown["stderr"]
    run(["show", "NotaFiscalXml", "--date", "2026-12-18", "--file", pessoa])  # raw: XML não tabular, ***.xml
    run(["show", "ItemNotaFiscal", "--date", "2026-12-18"])
    run(["audit", "lake", "--date", "2026-12-18"])
    audit = run(["audit", "lake", "--date", "2026-12-18", "--json"])
    assert not [f for f in json.loads(audit["stdout"])["result"]["findings"] if f["code"] in ("LAKE-12", "LAKE-13")]
    found = run(["privacy", "subject", "--json"], stdin=CPF_FMT)
    assert current in found["stdout"]
    run(["retention", "--date", "2032-06-01", "--json"])
    run(["governance", "export", "--date", "2026-12-18", "--to", str(tmp_path / "gov")])
    gov_run = pq.read_table(next((tmp_path / "gov" / "gov_run").rglob("*.parquet"))).to_pylist()
    assert gov_run and not _leaks(str(gov_run))
    for command, result in outputs:
        assert not _leaks(result["stdout"] + result["stderr"]), command
    assert _leaked(tmp_path) == []
    raw = tmp_path / "lake" / "datalake" / "raw" / "sefaz" / "nfe" / "2026" / "12" / "2026.12.18"
    assert sorted(p.name for p in raw.iterdir()) == sorted(SOURCE_NAMES.values())  # o raw guarda o de origem


def test_step_error_with_person_name_stays_out_and_shows_only_with_verbose(project, cli_runner, tmp_path):  # noqa: F811
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        xml = nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")])
        NotaFiscalXml(DAY).write_data_by_file(xml.replace(b'nItem="1"', f'nItem="{PERSON} {CPF_FMT}"'.encode()),
                                              SOURCE_NAMES["pessoa"], client)
    quiet = _run(cli_runner, project)
    name = _files(tmp_path)[0][0]
    assert quiet["returncode"] == 1 and "verbose:" not in quiet["stderr"]
    assert f"ValueError no arquivo {name} (steps.py:" in quiet["stdout"]
    loud = _run(cli_runner, project, "--verbose")
    retry = _files(tmp_path)[0][0]
    assert loud["returncode"] == 1 and f"verbose: ValueError no arquivo {retry}" in loud["stderr"]
    assert PERSON in loud["stderr"] and CPF_FMT not in loud["stderr"] and PERSON not in loud["stdout"]
    assert not _leaks(quiet["stdout"] + quiet["stderr"])
    export = cli_runner(["governance", "export", "--date", "2026-12-18", "--to", str(tmp_path / "gov")], cwd=project)
    assert export["returncode"] == 0, export["stderr"]
    assert _leaked(tmp_path) == []


def test_generated_main_raises_without_the_source_name(project, tmp_path):  # noqa: F811
    """AUD-52: o main() do exemplo (entrada do Synapse e do Databricks) falha sem cadeia com o nome."""
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        xml = nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")])
        NotaFiscalXml(DAY).write_data_by_file(xml.replace(b'nItem="1"', f'nItem="{PERSON}"'.encode()),
                                              SOURCE_NAMES["pessoa"], client)
        from corp_data.governance.masks import MaskKey
        from corp_data.tools.logger import ConsoleDestination, Logger
        from fiscal_item_nota_fiscal_clear.main import main

        with pytest.raises(Exception) as caught:  # como o notebook chama: o lake, a chave e o logger prontos
            main("2026-12-18", lake=client, mask_key=MaskKey(MASK_KEY, origin="teste"), logger=Logger([ConsoleDestination()]))
        text = "".join(traceback.format_exception(caught.value))
    assert type(caught.value).__name__ == "PipelineFailed" and caught.value.__cause__ is None
    assert "Ficticia" not in text and not _leaks(text)


def test_audit_lake_flags_outputs_outside_the_name_pattern(project, cli_runner, tmp_path):  # noqa: F811
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        NotaFiscalXml(DAY).write_data_by_file(
            nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")]), "nfe_001.xml", client)
    assert _run(cli_runner, project)["returncode"] == 0
    clear = tmp_path.joinpath(*CLEAR)
    for name in (f"Curriculo {PERSON}.parquet", f"nfe_{CPF}.parquet", "pii-abcdefghijkl.parquet"):  # saídas da 2.0
        pq.write_table(pa.table({"x": [1]}), clear / name)
    result = cli_runner(["audit", "lake", "--date", "2026-12-18", "--json"], cwd=project)
    assert result["returncode"] == 3 and not _leaks(result["stdout"] + result["stderr"])
    findings = json.loads(result["stdout"])["result"]["findings"]
    lake12 = [f for f in findings if f["code"] == "LAKE-12"]
    lake13 = [f for f in findings if f["code"] == "LAKE-13"]
    assert len(lake12) == 1 and len(lake13) == 2  # o do CPF não repete no LAKE-13
    for finding in lake12 + lake13:
        assert finding["severity"] == "error" and finding["path"].endswith("/2026.12.18/***.parquet"), finding
    assert lake13[0]["entity"] == "ItemNotaFiscal" and "<filename>_<timestamp" in lake13[0]["message"]
    text = cli_runner(["audit", "lake", "--date", "2026-12-18"], cwd=project)
    assert "LAKE-13" in text["stdout"] and not _leaks(text["stdout"] + text["stderr"])
    export = cli_runner(["governance", "export", "--date", "2026-12-18", "--to", str(tmp_path / "gov")], cwd=project)
    assert export["returncode"] == 0, export["stderr"]
    drift = pq.read_table(next((tmp_path / "gov" / "gov_drift").rglob("*.parquet"))).to_pylist()
    assert {row["code"] for row in drift} >= {"LAKE-12", "LAKE-13"} and not _leaks(str(drift))
    planted = {f"Curriculo {PERSON}.parquet", f"nfe_{CPF}.parquet"}
    assert [f for f in _leaked(tmp_path) if not any(f.endswith(p) for p in planted)] == []


def test_path_and_show_without_key_are_four_part_errors(project, cli_runner, monkeypatch):  # noqa: F811
    """AUD-42: achar a saída pelo nome no raw pede a chave (a chave do arquivo é HMAC); nada vaza."""
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        NotaFiscalXml(DAY).write_data_by_file(
            nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")]), f"nfe_{CPF}.xml", client)
    monkeypatch.delenv("DATA_MASK_KEY")
    for argv in (["path", "ItemNotaFiscal", "--date", "2026-12-18", "--file", f"nfe_{CPF}.xml"],
                 ["show", "ItemNotaFiscal", "--date", "2026-12-18", "--file", f"nfe_{CPF}.xml"]):
        result = cli_runner(argv, cwd=project)
        out = result["stdout"] + result["stderr"]
        assert result["returncode"] == 1, out
        assert "erro interno" not in out and "sem chave de máscara" in out and "corrigir:" in out
        assert CPF not in out


def test_old_control_through_the_cli(project, cli_runner, tmp_path, caplog):  # noqa: F811
    """Controle e saída do formato anterior (nome de origem, como na 2.0): o run avisa, refaz o arquivo e apaga a saída antiga."""
    with lib(project) as (client, NotaFiscalXml, _, nfe_xml):
        nota = NotaFiscalXml(DAY)
        nota.write_data_by_file(nfe_xml("35261211222333000181550010000000011", [("P1", "Caneta", "2", "1.50", "3.00")]),
                                SOURCE_NAMES["pessoa"], client)
        etag = nota.stat_by_file(SOURCE_NAMES["pessoa"], client).etag
        raw_path = nota.path_by_file(SOURCE_NAMES["pessoa"])
    clear = tmp_path.joinpath(*CLEAR)
    clear.mkdir(parents=True)
    old_output = f"Curriculo {PERSON}.parquet"
    pq.write_table(pa.table({"x": [1]}), clear / old_output)
    folder = tmp_path / "lake" / "datalake" / "_control" / PIPELINE
    folder.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{
        "path": raw_path, "file": SOURCE_NAMES["pessoa"], "date_reference": "2026-12-18", "etag": etag,
        "status": "success", "rows": 1, "error": None, "output_path": "/".join(CLEAR[2:]) + "/" + old_output,
        "processed_at": "2026-12-18T00:00:00Z", "invocation_id": "antigo",
    }]), folder / "arquivos.parquet")
    with caplog.at_level("WARNING"):
        result = _run(cli_runner, project)
    assert result["returncode"] == 0, result["stdout"] + result["stderr"]
    assert "formato anterior" in caplog.text and not _leaks(caplog.text)
    assert not _leaks(result["stdout"] + result["stderr"])
    assert [(c, s) for _, c, s in _files(tmp_path)] == [("novo", "success")]
    assert len(clear_names(tmp_path)) == 1 and OUTPUT.match(clear_names(tmp_path)[0])
    assert "Ficticia" not in json.dumps(control(tmp_path))
    assert _leaked(tmp_path) == []


def test_screens_hide_names_that_are_not_output_names():
    """Rede extra das telas: _arquivo e o arquivo do gov_run fora do padrão (lib ou run de antes da 2.1) saem ***."""
    import pandas as pd

    from daedaluspy.governance.export import _pipeline_rows
    from daedaluspy.project.reader import _hide_source_names

    frame = pd.DataFrame({"_arquivo": ["item_nota_fiscal_20261218T101500123456Z.parquet", f"Curriculo {PERSON}.xml",
                                       "pii-abcdefghijkl.xml", None, "***"]})
    shown = _hide_source_names(frame)["_arquivo"].tolist()
    assert shown[0] == "item_nota_fiscal_20261218T101500123456Z.parquet" and shown[1:3] == ["***", "***"]
    assert pd.isna(shown[3]) and shown[4] == "***"
    run = {"pipeline": NFE_PIPELINE, "files": [
        {"file": f"Curriculo {PERSON}.xml", "steps": [{"step": "CriaItensDaNota", "status": "success"}]},
        {"file": "item_nota_fiscal_20261218T101500123456Z.parquet", "steps": [{"step": "CriaItensDaNota"}]},
    ]}
    steps = [row["step"] for row in _pipeline_rows(run)[0]]
    assert steps == ["*** · CriaItensDaNota", "item_nota_fiscal_20261218T101500123456Z.parquet · CriaItensDaNota"]

