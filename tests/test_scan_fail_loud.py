"""
AUD-12: a varredura do ``check`` (PRIV-07, PRIV-09) e a descoberta de libs e pipelines
nunca pulam nada em silêncio.

- Arquivo em cp1252 ou UTF-16 é varrido (antes era pulado por não ser UTF-8).
- Arquivo acima do limite, sem permissão, notebook inválido ou pasta que não dá para
  listar voltam como aviso "não conferido" com o caminho.
- Pasta sem permissão na descoberta vira DPY012 no ``check`` e aviso no stderr.

A suíte roda como root no CI de container, onde ``chmod 000`` não bloqueia leitura:
o erro de permissão é simulado no ponto exato em que o sistema operacional o daria.
"""
import json
import logging
import os
import subprocess
from pathlib import Path

import pytest

from daedaluspy.governance import scan
from daedaluspy.project import discovery
from daedaluspy.project.discovery import purge_modules
from tests.governance_helpers import cpf

WARN = "warn"


def _ok(result):
    assert result["returncode"] == 0, f"stdout:\n{result['stdout']}\nstderr:\n{result['stderr']}"
    return result


def _deny_scandir(monkeypatch, blocked: Path) -> None:
    """``os.scandir`` da pasta ``blocked`` falha como falharia sem permissão de leitura."""
    original = os.scandir

    def scandir(path=".", *args, **kwargs):
        if Path(os.fsdecode(path)).resolve() == blocked.resolve():
            raise PermissionError(13, "Permission denied", os.fsdecode(path))
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, "scandir", scandir)


def _deny_iterdir(monkeypatch, blocked: Path) -> None:
    """``Path.iterdir`` da pasta ``blocked`` falha como falharia sem permissão de leitura."""
    original = Path.iterdir

    def iterdir(self):
        if self.resolve() == blocked.resolve():
            raise PermissionError(13, "Permission denied", str(self))
        return original(self)

    monkeypatch.setattr(Path, "iterdir", iterdir)


# ---------------------------------------------------------------------------
# varredura (scan): codificação, tamanho, permissão
# ---------------------------------------------------------------------------
def test_cp1252_file_with_real_cpf_is_scanned(tmp_path):
    data = tmp_path / "fixtures" / "clientes.csv"
    data.parent.mkdir()
    data.write_bytes(f"id;nome;cpf\n1;José Conceição;{cpf('529982247', formatted=True)}\n".encode("cp1252"))
    with pytest.raises(UnicodeDecodeError):
        data.read_text(encoding="utf-8")  # o arquivo de fato não é UTF-8
    hits = scan.personal_data(tmp_path, [])
    assert [(h.file, h.line, h.kind) for h in hits] == [("fixtures/clientes.csv", 2, "CPF")]


def test_utf16_with_bom_is_scanned(tmp_path):
    data = tmp_path / "export.txt"
    data.write_bytes(f"cpf\r\n{cpf('111444777', formatted=True)}\r\n".encode("utf-16"))
    hits = scan.personal_data(tmp_path, [])
    assert [(h.file, h.line, h.kind) for h in hits] == [("export.txt", 2, "CPF")]


def test_cp1252_notebook_is_scanned_for_lake_reads(tmp_path):
    notebook = tmp_path / "analise.ipynb"
    cells = {"cells": [{"cell_type": "code", "source": ["# relatório de exceção\n", "df = pd.read_parquet('x')\n"]}]}
    notebook.write_bytes(json.dumps(cells, ensure_ascii=False).encode("cp1252"))
    hits = scan.lake_bypass(tmp_path, [], [])
    assert [(h.file, h.kind) for h in hits] == [("analise.ipynb", "leitura direta")]


def test_file_above_limit_is_reported_not_skipped(tmp_path, monkeypatch):
    monkeypatch.setattr(scan, "MAX_BYTES", 64)
    big = tmp_path / "dump.csv"
    big.write_text("id,valor\n" + "1,2\n" * 40, encoding="utf-8")
    hits = scan.personal_data(tmp_path, [])
    assert len(hits) == 1 and hits[0].kind == scan.SKIPPED and hits[0].file == "dump.csv"
    assert "acima do limite" in hits[0].detail


def test_unreadable_folder_is_reported_by_both_scans(tmp_path, monkeypatch):
    blocked = tmp_path / "jobs" / "segredo"
    blocked.mkdir(parents=True)
    (blocked / "dados.csv").write_text("id\n1\n", encoding="utf-8")
    _deny_scandir(monkeypatch, blocked)
    for hits in (scan.personal_data(tmp_path, []), scan.lake_bypass(tmp_path, [tmp_path / "jobs"], [])):
        assert [(h.file, h.kind) for h in hits] == [("jobs/segredo", scan.SKIPPED)]
        assert "sem permissão" in hits[0].detail


def test_folder_git_could_not_open_is_reported(tmp_path, monkeypatch):
    """Em repositório git, o ls-files só avisa no stderr e sai com 0: o aviso vira SKIPPED."""
    import subprocess

    (tmp_path / "ok.csv").write_text("id\n1\n", encoding="utf-8")
    seen = {}

    def run(command, **kwargs):
        seen.update(kwargs.get("env") or {})
        return subprocess.CompletedProcess(
            command, 0, stdout=b"ok.csv\0",
            stderr=b"warning: could not open directory 'dados/privados/': Permission denied\n",
        )

    monkeypatch.setattr(scan.subprocess, "run", run)
    hits = scan.personal_data(tmp_path, [])
    assert [(h.file, h.kind) for h in hits] == [("dados/privados", scan.SKIPPED)]
    assert seen.get("LC_ALL") == "C"


def test_unreadable_file_is_reported(tmp_path, monkeypatch):
    target = tmp_path / "fixtures.csv"
    target.write_text("id\n1\n", encoding="utf-8")
    original = Path.stat

    def stat(self, *args, **kwargs):
        if self.name == "fixtures.csv":
            raise PermissionError(13, "Permission denied", str(self))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)
    hits = scan.personal_data(tmp_path, [])
    assert [(h.file, h.kind) for h in hits] == [("fixtures.csv", scan.SKIPPED)]
    assert "PermissionError" in hits[0].detail


def test_broken_notebook_and_cell_are_reported(tmp_path):
    (tmp_path / "quebrado.ipynb").write_text("{não é json", encoding="utf-8")
    cells = {"cells": [{"cell_type": "code", "source": ["def (:\n"]}]}
    (tmp_path / "celula.ipynb").write_text(json.dumps(cells), encoding="utf-8")
    hits = {h.file: h for h in scan.lake_bypass(tmp_path, [], [])}
    assert set(hits) == {"quebrado.ipynb", "celula.ipynb"}
    assert all(h.kind == scan.SKIPPED for h in hits.values())
    assert "notebook ilegível" in hits["quebrado.ipynb"].detail
    assert "célula 1" in hits["celula.ipynb"].detail


def test_pipeline_code_that_does_not_parse_is_reported(tmp_path):
    jobs = tmp_path / "jobs"
    jobs.mkdir()
    (jobs / "steps.py").write_text("def quebrado(:\n", encoding="utf-8")
    hits = scan.lake_bypass(tmp_path, [jobs], [])
    assert [(h.file, h.kind) for h in hits] == [("jobs/steps.py", scan.SKIPPED)]


def test_direct_reads_keeps_tolerant_contract():
    assert scan.direct_reads("def (:") == []
    with pytest.raises(SyntaxError):
        scan.parse_reads("def (:")


# ---------------------------------------------------------------------------
# descoberta: pasta sem permissão não some
# ---------------------------------------------------------------------------
def test_discovery_reports_unreadable_folder(tmp_path, monkeypatch, caplog):
    blocked = tmp_path / "jobs"
    (blocked / "p1").mkdir(parents=True)
    _deny_iterdir(monkeypatch, blocked)
    unreadable = []
    with caplog.at_level(logging.WARNING, logger=discovery.__name__):
        assert discovery.find_pipelines(tmp_path, unreadable) == []
    assert unreadable == [blocked.resolve()]
    assert any("não pôde ser listada" in r.getMessage() and str(blocked.resolve()) in r.getMessage()
               for r in caplog.records)


# ---------------------------------------------------------------------------
# check: o aviso chega ao relatório com o caminho
# ---------------------------------------------------------------------------
@pytest.fixture
def project(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "shop"]))
    _ok(cli_runner(["create-data", "Pedido", "--tier", "raw", "--cloud", "azure", "--columns", "id:int", "valor:float"]))
    _ok(cli_runner(["create-data", "Resumo", "--tier", "clear", "--cloud", "azure", "--columns", "id:int", "valor:float"]))
    _ok(cli_runner(["create-pipeline", "loja", "Resumo", "--tier", "clear", "--sources", "pedidos=Pedido:raw",
                    "--output", "jobs"]))
    yield temp_workspace
    for name in ("shop", "loja_resumo_clear"):
        purge_modules(name)


def _check(cli_runner):
    result = cli_runner(["check", "--json"])
    return result["returncode"], json.loads(result["stdout"])["data"]["findings"]


def test_check_warns_about_file_above_limit(project, cli_runner, monkeypatch):
    monkeypatch.setattr(scan, "MAX_BYTES", 256)
    (project / "jobs" / "loja_resumo_clear" / "tests" / "massa.csv").write_text("id\n" + "1\n" * 200, encoding="utf-8")
    code, findings = _check(cli_runner)
    assert code == 0
    skipped = [f for f in findings if f["code"] == "PRIV-09" and f["file"].endswith("massa.csv")]
    assert len(skipped) == 1 and skipped[0]["severity"] == WARN
    assert skipped[0]["message"].startswith("não conferido") and "acima do limite" in skipped[0]["message"]


def test_check_finds_cpf_in_cp1252_fixture(project, cli_runner):
    fixture = project / "jobs" / "loja_resumo_clear" / "tests" / "clientes.csv"
    fixture.write_bytes(f"nome;cpf\nJoão;{cpf('529982247', formatted=True)}\n".encode("cp1252"))
    code, findings = _check(cli_runner)
    assert code == 3
    assert any(f["code"] == "PRIV-09" and f["severity"] == "error" and f["file"].endswith("clientes.csv")
               and f["line"] == 2 for f in findings)


def test_check_warns_about_unreadable_pipeline_folder(project, cli_runner, monkeypatch):
    blocked = project / "jobs"
    _deny_iterdir(monkeypatch, blocked)
    _deny_scandir(monkeypatch, blocked)
    code, findings = _check(cli_runner)
    assert code == 0, findings
    dpy = [f for f in findings if f["code"] == "DPY012"]
    assert [(f["severity"], f["file"]) for f in dpy] == [(WARN, "jobs")]
    assert {f["code"] for f in findings if f["file"] == "jobs"} == {"DPY012", "PRIV-07", "PRIV-09"}
    strict = cli_runner(["check", "--json", "--warn-error"])
    assert strict["returncode"] == 3


def test_parsing_what_a_source_delivered_is_not_a_lake_read():
    assert scan.direct_reads('pd.read_xml(data.read(self.notas), parser="etree")') == []
    for code in ('pd.read_xml("raw/notas/nfe.xml")', 'pd.read_parquet(path)', "pd.read_csv(open(caminho).read())"):
        assert scan.direct_reads(code), code


def test_service_may_parse_a_response_in_memory_but_not_read_a_path():
    em_memoria = "pl.read_csv(io.BytesIO(resposta.content))"
    assert scan.parse_reads(em_memoria, service=True) == []
    assert scan.parse_reads(em_memoria)  # em step, o dado vem pela fonte
    for code in ('pl.read_csv("raw/notas.csv")', "pl.read_parquet(caminho)", 'spark.read.parquet("raw/notas")'):
        assert scan.parse_reads(code, service=True), code


@pytest.mark.parametrize("above", ["normal", "tests", "governance"])
def test_folder_above_the_project_does_not_turn_the_scan_off(tmp_path, above):
    root = tmp_path / above / "projeto"
    root.mkdir(parents=True)
    (root / "ler.py").write_text('import pandas as pd\nx = pd.read_parquet("clear/x.parquet")\nm = "joao.silva@empresa-inventada.com.br"\n')
    assert [h.file for h in scan.lake_bypass(root, [root], [])] == ["ler.py"]
    assert [h.kind for h in scan.personal_data(root, [])] == ["e-mail"]


def _project_with_a_leak(root):
    lib = root / "corp_data"
    lib.mkdir(parents=True)
    (lib / "ler.py").write_text('import pandas as pd\nx = pd.read_parquet("clear/x.parquet")\nm = "joao.silva@empresa-inventada.com.br"\n')
    return lib


def _git(folder, *args):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],  # noqa: S603, S607
                   cwd=folder, check=True, capture_output=True)


@pytest.mark.parametrize("case", ["repositório dentro", "ignorado por cima", "lib ignorada", "lake na raiz", "lake acima"])
def test_scan_reaches_what_git_does_not_list(tmp_path, monkeypatch, case):
    root = tmp_path / "casa" / "projeto"
    lib = _project_with_a_leak(root)
    if case == "repositório dentro":  # como um submódulo: o git de fora lista só a pasta
        _git(root, "init")
        _git(lib, "init")
        _git(lib, "add", "-A")
        _git(lib, "commit", "-m", "x")
    elif case == "ignorado por cima":
        _git(root.parent, "init")
        (root.parent / ".gitignore").write_text("projeto/\n")
    elif case == "lib ignorada":
        _git(root, "init")
        (root / ".gitignore").write_text("corp_data/\n")
        (root / "leia.md").write_text("x")
    else:
        monkeypatch.setenv("LAKE_LOCAL_ROOT", str(root if case == "lake na raiz" else root.parent))
    assert [h.file for h in scan.lake_bypass(root, [lib], [lib])] == ["corp_data/ler.py"]
    assert [h.kind for h in scan.personal_data(root, [lib])] == ["e-mail"]


def test_submodule_that_was_not_cloned_is_a_warning(tmp_path):
    """Um clone sem --recurse-submodules (o padrão do actions/checkout) prendia a varredura num laço."""
    theme, project, clone = (tmp_path / name for name in ("tema", "projeto", "clone"))
    lib = _project_with_a_leak(project)
    theme.mkdir()
    (theme / "leia.md").write_text("tema")
    for folder in (theme, project):
        _git(folder, "init")
    _git(theme, "add", "-A")
    _git(theme, "commit", "-m", "x")
    _git(project, "-c", "protocol.file.allow=always", "submodule", "add", str(theme), "docs_tema")
    _git(project, "add", "-A")
    _git(project, "commit", "-m", "x")
    _git(tmp_path, "clone", str(project), str(clone))
    hits = scan.personal_data(clone, [clone / lib.name])
    assert [(h.file, h.kind) for h in hits] == [("corp_data/ler.py", "e-mail"), ("docs_tema", scan.SKIPPED)]
    assert [(h.file, h.kind) for h in scan.lake_bypass(clone, [clone / lib.name], [])][-1] == ("docs_tema", scan.SKIPPED)
