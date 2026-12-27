"""
Arestas de geração e de artefatos (AUD-19): step inicial de fonte JSON/XML devolve
DataFrame, nome de classe fora de PascalCase é recusado, ``.daedaluspy/`` fica fora do git
e a leitura sem máscara do APPEND/MERGE não vira caminho de leitura.
"""
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from daedaluspy.project.discovery import purge_modules
from tests.cli_fixtures import _ok, local_lake
from tests.governance_helpers import govern_lib

pytestmark = pytest.mark.usefixtures("cli_env")
DAY = datetime(2026, 12, 18)
PACKAGE = Path(__file__).resolve().parent.parent / "daedaluspy"


def _lib(root: Path):
    sys.path.insert(0, str(root))
    purge_modules("corp")
    return root


def _drop(root: Path):
    sys.path.remove(str(root))
    purge_modules("corp")


@pytest.fixture
def corp(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "corp"]))
    yield temp_workspace
    purge_modules("corp")
    purge_modules("fiscal_nota_clear")


@pytest.mark.parametrize("extension, expected", [
    ("json", "return pl.json_normalize(data.read(self.notas))"),
    ("xml", "return pl.DataFrame([{field.tag: field.text for field in row} for row in rows])"),
])
def test_first_step_of_file_source_returns_dataframe(corp, cli_runner, extension, expected):
    _ok(cli_runner(["create-data", "NotaRecebida", "--tier", "raw", "--cloud", "azure", "--save-by", "file",
                    "--extension", extension, "--columns", "chave:str,valor:decimal"]))
    _ok(cli_runner(["create-data", "Nota", "--tier", "clear", "--cloud", "azure",
                    "--columns", "chave:str,valor:decimal", "--primary-key", "chave"]))
    _ok(cli_runner(["create-pipeline", "fiscal", "Nota", "--tier", "clear", "--sources", "notas=NotaRecebida",
                    "--lib-name", "corp", "--output", "jobs"]))
    pipeline = corp / "jobs" / "fiscal_nota_clear"
    assert expected in (pipeline / "steps.py").read_text(encoding="utf-8")
    config = (pipeline / "config.py").read_text(encoding="utf-8")  # 2.1: sem file_names; a saída é filename + timestamp
    assert "self.notas = Source.each_file(NotaRecebida, client=lake)" in config and "FileNames" not in config
    assert "<filename>_<timestamp UTC>" in config
    # o teste gerado monta a fonte no formato que o read_data_by_file devolve, e passa
    unit = cli_runner(["test", "--unit", "fiscal_nota_clear"], cwd=corp)
    assert unit["returncode"] == 0, unit["stdout"] + unit["stderr"]

    root = _lib(corp)
    try:
        from corp.data.raw.nota_recebida import NotaRecebida

        records = [{"chave": "a", "valor": "1.50"}, {"chave": "b", "valor": "2"}]
        payload = records if extension == "json" else pd.DataFrame(records).to_xml(index=False, parser="etree")
        NotaRecebida(DAY).write_data_by_file(
            payload if extension == "json" else payload.encode("utf-8"), f"n1.{extension}", *local_lake("corp"))
    finally:
        _drop(root)
    govern_lib(corp / "corp", {"raw/nota_recebida": (), "clear/nota": ()})  # o run grava: dono (GOV-01)
    run = cli_runner(["run", "fiscal_nota_clear", "--date", "2026-12-18"], cwd=corp)
    assert run["returncode"] == 0, run["stdout"] + run["stderr"]
    assert "2 linhas" in run["stdout"]


def test_zip_source_asks_for_the_parser(corp, cli_runner):
    """ZIP e PDF não têm forma tabular: o step inicial pede o parser em vez de devolver bytes."""
    _ok(cli_runner(["create-data", "Pacote", "--tier", "raw", "--cloud", "azure", "--save-by", "file",
                    "--extension", "zip", "--columns", "chave:str"]))
    _ok(cli_runner(["create-data", "Nota", "--tier", "clear", "--cloud", "azure", "--columns", "chave:str"]))
    _ok(cli_runner(["create-pipeline", "fiscal", "Nota", "--tier", "clear", "--sources", "pacotes=Pacote",
                    "--lib-name", "corp", "--output", "jobs"]))
    steps = (corp / "jobs" / "fiscal_nota_clear" / "steps.py").read_text(encoding="utf-8")
    assert "raise NotImplementedError(\"Escreva a leitura do ZIP da fonte 'pacotes' neste step.\")" in steps
    assert 'return data["pacotes"]' not in steps


@pytest.mark.parametrize("argv, suggestion", [
    (["create-data", "pessoa_ruim", "--tier", "raw", "--cloud", "azure"], "PessoaRuim"),
    (["create-service", "minha_api", "--type", "api"], "MinhaApi"),
])
def test_class_names_are_never_fixed_silently(corp, cli_runner, argv, suggestion):
    before = sorted(p.relative_to(corp) for p in corp.rglob("*"))
    result = cli_runner(argv)
    assert result["returncode"] == 2
    assert f"Você quis dizer '{suggestion}'?" in result["stderr"]
    assert sorted(p.relative_to(corp) for p in corp.rglob("*")) == before


def test_create_lib_with_snake_systemname_derives_pascal_service(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "corp", "--systemname", "meu_erp"]))
    service = temp_workspace / "corp" / "service" / "api" / "meuerp" / "meuerp_service.py"
    found = list((temp_workspace / "corp" / "service").rglob("*_service.py"))
    assert found, list((temp_workspace / "corp" / "service").rglob("*"))
    assert "class MeuErpService" in found[0].read_text(encoding="utf-8"), service


def test_artifacts_folder_ignores_itself(corp, cli_runner, monkeypatch):
    """UX-29 no efeito: .daedaluspy/ fica fora do git onde o CLI roda, sem tocar no .gitignore do projeto."""
    monkeypatch.delenv("DAEDALUSPY_RUN_RESULTS_DIR", raising=False)
    (corp / ".gitignore").write_text("original\n", encoding="utf-8")
    _ok(cli_runner(["create-data", "Nota", "--tier", "raw", "--cloud", "azure", "--columns", "chave:str"]))
    _ok(cli_runner(["ls"], cwd=corp))
    marker = corp / ".daedaluspy" / ".gitignore"
    assert marker.read_text(encoding="utf-8").splitlines()[-1] == "*"
    assert (corp / ".gitignore").read_text(encoding="utf-8") == "original\n"
    assert ".daedaluspy/" in (corp / "corp" / ".gitignore").read_text(encoding="utf-8")
    if shutil.which("git") is None:  # pragma: no cover
        pytest.skip("git ausente")
    subprocess.run(["git", "init", "-q"], cwd=corp, check=True)
    ignored = subprocess.run(["git", "check-ignore", "-q", ".daedaluspy/manifest.json"], cwd=corp)
    assert ignored.returncode == 0


def test_run_results_in_the_daedaluspy_folder_stays_out_of_git(tmp_path):
    """A pasta do run_results.json é recebida (run_results_dir); quando é a .daedaluspy/, ela ganha um .gitignore."""
    from daedaluspy.lib_template.data.base import LocalStorageProvider
    from daedaluspy.pipeline_template.base import GITIGNORED_RUN_RESULTS_DIR
    from tests.lib_fixtures import venda_flow

    lake = LocalStorageProvider(tmp_path / "lake", "datalake").client()
    folder = tmp_path / GITIGNORED_RUN_RESULTS_DIR / "pipelines" / "vendas"
    flow = venda_flow(lake, run_results_dir=tmp_path / GITIGNORED_RUN_RESULTS_DIR)
    result = flow._write_run_results(flow._result("success", datetime.now(), 0.0, None, []))
    assert Path(result.run_results_path).parent.name == GITIGNORED_RUN_RESULTS_DIR
    assert (tmp_path / GITIGNORED_RUN_RESULTS_DIR / ".gitignore").read_text(encoding="utf-8").endswith("*\n")
    other = venda_flow(lake, run_results_dir=folder)  # outra pasta: nada de .gitignore escondido
    other._write_run_results(other._result("success", datetime.now(), 0.0, None, []))
    assert not (folder / ".gitignore").exists()
    assert venda_flow(lake)._write_run_results(flow._result("success", datetime.now(), 0.0, None, [])).run_results_path is None


# ---------------------------------------------------------------------------
# _load_existing_for_write não é caminho de leitura (MSK-02)
# ---------------------------------------------------------------------------
def test_unmasked_read_only_inside_the_write(tmp_path):
    from daedaluspy.lib_template.data.base import LocalStorageProvider, UnmaskedReadRefused
    from tests.lib_fixtures import Cliente

    client = LocalStorageProvider(tmp_path / "lake", "datalake").client()
    entity = Cliente(DAY)
    path = entity.path_by_date()
    with pytest.raises(UnmaskedReadRefused, match="read_data_by_"):
        entity._load_existing_for_write(path, client)
    entity._writing_path = "outro/caminho.parquet"  # escopo de outra gravação não abre este caminho
    with pytest.raises(UnmaskedReadRefused):
        entity._load_existing_for_write(path, client)
    entity._writing_path = None
    written = entity._write_combined(Cliente.fake(rows=2, seed=1), path, client,
                                     combine=lambda old, new: pd.concat([old, new]), write=lambda df: "gravado")
    assert written == "gravado"  # só o caminho volta para quem chamou
    assert entity._writing_path is None


def test_nothing_outside_the_write_calls_the_unmasked_read():
    """Só o _write_combined (na entidade) chama a leitura sem máscara; CLI, show e test leem pelo read_data_by_*."""
    callers = sorted(
        path.relative_to(PACKAGE).as_posix() for path in PACKAGE.rglob("*.py")
        if "_load_existing_for_write(" in path.read_text(encoding="utf-8")
    )
    assert callers == ["lib_template/data/base/entity.py"]
    text = (PACKAGE / "lib_template" / "data" / "base" / "entity.py").read_text(encoding="utf-8")
    assert text.count("self._load_existing_for_write(") == 1


def test_setup_py_comes_from_string_template():
    """setup.py sai de templates/lib/setup.py.tmpl (string.Template): chaves e '$' do valor ficam como estão."""
    from daedaluspy.generators.render import render
    from daedaluspy.generators.setup_file import SETUP_TEMPLATE, render_setup_py

    assert SETUP_TEMPLATE == "lib/setup.py.tmpl"
    text = render_setup_py("corp", description="Lib 'x' {y} $z")
    compile(text, "setup.py", "exec")
    assert "description=\"Lib 'x' {y} $z\"" in text and 'f"{PACKAGE}.{name}"' in text
    assert text == render(SETUP_TEMPLATE, lib_name="corp", version="'0.1.0'", author="'DaedalusPy User'",
                          email="'user@example.com'", description=repr("Lib 'x' {y} $z"), python_requires="3.10")


def test_parse_date_and_load_project_live_in_common():
    """AUD-18: uma parse_date e uma load_project para todos os comandos (lgpd, audit e governance inclusive)."""
    import daedaluspy.commands.privacy as lgpd
    from daedaluspy.commands import audit, common, governance

    assert lgpd.parse_date is common.parse_date and lgpd.load_project is common.load_project
    assert audit.load_project is common.load_project and governance.load_project is common.load_project
    assert common.parse_optional_date(None, "--from") is None
    for name in ("project/project.py", "governance/export.py", "governance/ropa.py", "project/docs.py"):
        assert "def _role(" not in (PACKAGE / name).read_text(encoding="utf-8"), name


def test_create_data_by_file_outside_raw_declares_filename(corp, cli_runner):
    """2.1: fora do raw cada arquivo se chama <filename>_<timestamp UTC>; no raw o nome é o de origem."""
    for name, tier, extension in (("NotaLote", "clear", "parquet"), ("NotaLoteRaw", "raw", "csv")):
        _ok(cli_runner(["create-data", name, "--tier", tier, "--cloud", "azure", "--save-by", "file",
                        "--extension", extension, "--columns", "chave:str"]))
    clear = next(corp.rglob("clear/nota_lote.py")).read_text(encoding="utf-8")
    assert 'self.filename = "nota_lote"' in clear
    assert "nota_lote_<timestamp UTC>.parquet" in clear and "nota_lote_20261218T101500123456Z.parquet" in clear
    assert "self.filename = None" in next(corp.rglob("raw/nota_lote_raw.py")).read_text(encoding="utf-8")
    check = cli_runner(["check"], cwd=corp)
    assert "DPY005" not in check["stdout"] + check["stderr"]  # a docstring gerada é a que o check confere
