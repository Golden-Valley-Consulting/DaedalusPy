"""
Entidade sem dono: GOV-01 e GOV-02 são aviso no ``check``, em qualquer
ambiente; o ``build``, o ``run`` e o ``backfill`` do CLI e o ``main`` gerado saem com 3 antes
de executar, até a entidade ter domínio, dono e steward (e, na model, ``certified_by``).

O projeto sai do CLI como uma pessoa faria: create-lib, create-data, create-pipeline. Nada é
semeado como dono provisório.
"""
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

from daedaluspy.project.discovery import purge_modules
from tests.cli_fixtures import _json, _ok, local_lake, run_main
from tests.frame_helpers import put
from tests.governance_helpers import cpf, govern_lib, govern_model

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = "2026-12-18"
PIPELINE = "loja_venda_clear"
MODEL = "loja_resumo_model"
TARGET = Path("datalake") / "clear" / "venda" / "2026" / "12" / "2026.12.18" / "venda.parquet"


@pytest.fixture(autouse=True)
def _purge():
    yield
    for name in ("corp", PIPELINE, MODEL):
        purge_modules(name)


@pytest.fixture
def fresh(temp_workspace, cli_runner, tmp_path):
    """Pipeline novo, sem dado pessoal e sem dono: Pedido (raw) → loja_venda_clear → Venda; o raw no lake."""
    _ok(cli_runner(["create-lib", "corp"]))
    _ok(cli_runner(["create-data", "Pedido", "--tier", "raw", "--cloud", "azure", "--columns", "id:int,valor:float",
                    "--primary-key", "id"]))
    created = _ok(cli_runner(["create-data", "Venda", "--tier", "clear", "--cloud", "azure", "--columns",
                              "id:int,valor:float", "--primary-key", "id"]))
    assert "dono: aponte self.domain = Domains.<NOME>" in created["stdout"]
    assert "build e run saem com 3" in created["stdout"]
    _ok(cli_runner(["create-pipeline", "loja", "Venda", "--tier", "clear", "--sources", "pedidos=Pedido:raw",
                    "--output", "jobs"]))
    _seed(temp_workspace)
    return temp_workspace


def _seed(root: Path) -> None:
    sys.path.insert(0, str(root))
    try:
        purge_modules("corp")
        from corp.data.raw.pedido import Pedido

        Pedido(datetime(2026, 12, 18)).write_data_by_date(Pedido.fake(rows=5, seed=1), *local_lake("corp"))
    finally:
        sys.path.remove(str(root))
        purge_modules("corp")


def _lake() -> Path:
    return Path(os.environ["LAKE_LOCAL_ROOT"])


def _run_results() -> dict:
    return json.loads((Path(os.environ["DAEDALUSPY_RUN_RESULTS_DIR"]) / "run_results.json").read_text(encoding="utf-8"))


def _check(cli_runner):
    result = cli_runner(["check", "--json"])
    return result["returncode"], _json(result)["result"]["findings"]


def test_create_lib_seeds_no_owner(fresh):
    """Sem dono provisório: domains.py nasce sem domínio e a entidade nasce com self.domain = None."""
    lib = fresh / "corp"
    registry = (lib / "governance" / "domains.py").read_text(encoding="utf-8").split("class Domains:", 1)[1]
    assert "= Domain(" not in registry
    code = "".join(p.read_text(encoding="utf-8") for p in lib.rglob("*.py"))
    assert "owner=PENDING" not in code and "pendente@example.invalid" not in code and "import PENDING" not in code
    entity = (lib / "data" / "clear" / "venda.py").read_text(encoding="utf-8")
    assert "        self.domain = None  # aponte o domínio dono: Domains.<NOME>" in entity


def test_pending_marker_is_gone():
    from daedaluspy.lib_template import governance
    from daedaluspy.lib_template.governance import Role

    assert not hasattr(governance, "PENDING") and not hasattr(Role("Papel", contact="g@example.com"), "pending")
    assert not (Path(governance.__file__).parents[2] / "templates" / "lib" / "provisional_domain.py.tmpl").exists()


@pytest.mark.parametrize("env", [None, "dev", "ci", "prod", "hml"])
def test_check_warns_in_any_environment(fresh, cli_runner, monkeypatch, env):
    """CRT-05: o primeiro check sai com 0; GOV-01 é aviso, com a correção, também em prod e hml."""
    if env is None:
        monkeypatch.delenv("DAEDALUS_ENV", raising=False)
    else:
        monkeypatch.setenv("DAEDALUS_ENV", env)
    code, findings = _check(cli_runner)
    assert code == 0, [f for f in findings if f["severity"] == "error"]
    owners = [f for f in findings if f["code"] in ("GOV-01", "GOV-02")]
    assert {(f["code"], f["object"], f["severity"]) for f in owners} == {
        ("GOV-01", "corp.Pedido", "warn"), ("GOV-01", "corp.Venda", "warn")}
    for finding in owners:
        assert "build e run saem com 3" in finding["message"]
        assert "governance/domains.py" in finding["fix"] and "owner=Role(" in finding["fix"]
        assert "self.domain = Domains.NOME" in finding["fix"]
        assert finding["file"].endswith(".py") and finding["line"]


def test_generated_tests_pass_without_owner(fresh):
    """CRT-05: os testes gerados (lib e pipeline) passam sem dono; for_test e run_until não cobram."""
    generated = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "corp", "jobs"], cwd=fresh,
        capture_output=True, text=True, env={**os.environ, "DAEDALUS_ENV": "test"},
    )
    assert generated.returncode == 0, generated.stdout[-2000:]


def test_run_exits_3_in_four_parts_and_runs_nothing(fresh, cli_runner):
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 3
    err = result["stderr"]
    assert "ERRO [contrato] 2 entidade(s) sem dono na seleção (GOV-01): corp.Pedido, corp.Venda." in err
    assert "  onde:     corp/data/raw/pedido.py:" in err
    assert "  corrigir: declare o domínio em governance/domains.py" in err
    assert "Nada foi executado nem gravado. exit 3" in err
    assert "ERRO  GOV-01  corp.Venda: sem domínio (dono e steward)" in result["stdout"]
    assert not (_lake() / TARGET).exists()
    payload = _run_results()
    assert payload["exit_code"] == 3 and payload["status"] == "failed"
    assert [(r["node"], r["status"]) for r in payload["results"]] == [("governança", "failed")]
    envelope = _json(cli_runner(["run", PIPELINE, "--date", DAY, "--json"]))
    assert [e["code"] for e in envelope["errors"]] == ["OWNER_MISSING"] and envelope["exit_code"] == 3


def test_build_and_backfill_exit_3(fresh, cli_runner):
    build = cli_runner(["build", PIPELINE, "--date", DAY, "--json"])
    assert build["returncode"] == 3
    envelope = _json(build)
    assert [e["code"] for e in envelope["errors"]] == ["OWNER_MISSING"]
    assert {(f["code"], f["severity"]) for f in envelope["result"]["findings"] if f["code"] == "GOV-01"} == {
        ("GOV-01", "error")}
    backfill = cli_runner(["backfill", PIPELINE, "--from", "2026-12-17", "--to", DAY, "--json"])
    assert backfill["returncode"] == 3
    data = _json(backfill)
    assert data["result"]["dates"] == {"2026-12-17": "não executada", DAY: "não executada"}
    assert [e["code"] for e in data["errors"]] == ["OWNER_MISSING"]
    dry = _ok(cli_runner(["backfill", PIPELINE, "--from", "2026-12-17", "--to", DAY, "--dry-run"]))
    assert "sem dono (GOV-01/GOV-02)" in dry["stderr"]
    assert not (_lake() / TARGET).exists()


def test_run_until_only_warns(fresh, cli_runner):
    """O --until não grava: roda, mostra a amostra e avisa que run e build saem com 3."""
    steps = [line.split("(")[0].split()[-1] for line in (fresh / "jobs" / PIPELINE / "steps.py").read_text(
        encoding="utf-8").splitlines() if line.startswith("class ")]
    result = _ok(cli_runner(["run", PIPELINE, "--date", DAY, "--until", steps[0]]))
    assert "nada gravado" in result["stdout"] and "sem dono (GOV-01/GOV-02)" in result["stderr"]
    assert not (_lake() / TARGET).exists()


def test_generated_main_exits_3(fresh):
    """Produção roda pelo main gerado, sem o daedaluspy: o FlowBuilder.run cobra o dono antes do collect."""
    main = _main(fresh)
    assert main.returncode == 3, main.stderr[-2000:]
    assert ("FALHOU na governança: Venda (alvo) sem dono: GOV-01 sem domínio (dono e steward); "
            "Pedido (fonte 'pedidos') sem dono: GOV-01 sem domínio (dono e steward). "
            "Onde: corp.data.clear.venda.Venda (self.domain); corp.data.raw.pedido.Pedido (self.domain).") in main.stderr
    assert "Nada foi lido nem gravado." in main.stderr
    assert not (_lake() / TARGET).exists()


def _main(root: Path) -> subprocess.CompletedProcess:
    """O pipeline gerado rodando como no notebook/job, sem o daedaluspy."""
    return run_main(root, "corp", PIPELINE, "--date", DAY)


def test_source_without_owner_also_blocks(fresh, cli_runner):
    """O alvo com dono não basta: a entidade que o pipeline lê também precisa de dono, no CLI e no main (AUD-31)."""
    govern_lib(fresh / "corp", {"clear/venda": ()})
    result = cli_runner(["run", PIPELINE, "--date", DAY])
    assert result["returncode"] == 3 and "1 entidade(s) sem dono na seleção (GOV-01): corp.Pedido." in result["stderr"]
    main = _main(fresh)
    assert main.returncode == 3, main.stderr[-2000:]
    assert "FALHOU na governança: Pedido (fonte 'pedidos') sem dono: GOV-01 sem domínio (dono e steward)." in main.stderr
    assert "Nada foi lido nem gravado." in main.stderr
    assert not (_lake() / TARGET).exists()


@pytest.mark.parametrize("governed", [(), ("clear/venda",), ("raw/pedido",), ("raw/pedido", "clear/venda")])
def test_cli_and_generated_main_charge_the_same_entities(fresh, cli_runner, governed):
    """AUD-31: no mesmo projeto, o daedaluspy run e o main gerado saem com o mesmo código e cobram as mesmas entidades."""
    govern_lib(fresh / "corp", {where: () for where in governed})
    expected = 0 if len(governed) == 2 else 3
    cli = cli_runner(["run", PIPELINE, "--date", DAY, "--json"])
    assert cli["returncode"] == expected
    cli_missing = sorted({f["object"].split(".")[-1] for f in _json(cli)["result"].get("findings", [])
                          if f["code"] in ("GOV-01", "GOV-02")})
    main = _main(fresh)
    assert main.returncode == expected, main.stderr[-2000:]
    main_missing = sorted(name for name in ("Pedido", "Venda") if f"{name} (" in main.stderr)
    assert cli_missing == main_missing
    assert (_lake() / TARGET).exists() is (expected == 0)


def test_after_declaring_owner_everything_is_0(fresh, cli_runner):
    govern_lib(fresh / "corp", {"raw/pedido": (), "clear/venda": ()})
    code, findings = _check(cli_runner)
    assert code == 0 and not [f for f in findings if f["code"] in ("GOV-01", "GOV-02")]
    _ok(cli_runner(["run", PIPELINE, "--date", DAY]))
    assert (_lake() / TARGET).exists()
    _ok(cli_runner(["build", PIPELINE, "--date", DAY]))


def test_model_without_certification_blocks_build(fresh, cli_runner):
    """GOV-02: a model com domínio e sem certified_by ainda não tem quem responda pela certificação."""
    govern_lib(fresh / "corp", {"raw/pedido": (), "clear/venda": ()})
    _ok(cli_runner(["create-data", "Resumo", "--tier", "model", "--cloud", "azure", "--columns", "id:int,valor:float",
                    "--primary-key", "id"]))
    _ok(cli_runner(["create-pipeline", "loja", "Resumo", "--tier", "model", "--sources", "vendas=Venda:clear",
                    "--output", "jobs"]))
    lib = fresh / "corp"
    govern_lib(lib, {"model/resumo": ()})  # domínio, sem certified_by
    code, findings = _check(cli_runner)
    assert code == 0
    assert {(f["code"], f["object"], f["severity"]) for f in findings if f["code"] in ("GOV-01", "GOV-02")} == {
        ("GOV-02", "corp.Resumo", "warn")}
    build = cli_runner(["build", "--select", f"{PIPELINE}+", "--date", DAY])
    assert build["returncode"] == 3 and "(GOV-02): corp.Resumo" in build["stderr"]
    assert not (_lake() / TARGET).exists()  # nem o pipeline governado roda: nada é executado
    govern_model(lib, "resumo")
    _ok(cli_runner(["build", "--select", f"{PIPELINE}+", "--date", DAY]))


def test_ropa_is_incomplete_without_owner_of_personal_data(fresh, cli_runner):
    """A LGPD não relaxa: dado pessoal sem domínio com dono deixa o registro do art. 37 INCOMPLETO."""
    _ok(cli_runner(["create-data", "Cliente", "--tier", "raw", "--cloud", "azure", "--columns", "id:int,cpf:str",
                    "--primary-key", "id"]))
    code, findings = _check(cli_runner)
    assert code == 3  # PRIV-01 (Category.TODO) continua erro
    errors = {f["code"] for f in findings if f["severity"] == "error"}
    assert "PRIV-01" in errors and "GOV-01" not in errors
    ropa = cli_runner(["privacy", "ropa", "--json", "--output", str(fresh / "ropa")])
    assert ropa["returncode"] == 3
    missing = _json(ropa)["result"]["ropa"]["missing"]
    assert any(item.startswith("corp.Cliente: sem domínio com dono") for item in missing), missing


def test_build_warn_error_turns_check_warnings_into_errors(fresh, cli_runner):
    """--warn-error no build: aviso do check vira erro (exit 3, BUILD_CHECK_FAILED), sem erro interno."""
    govern_lib(fresh / "corp", {"raw/pedido": (), "clear/venda": ()})
    build = cli_runner(["build", PIPELINE, "--date", DAY, "--warn-error", "--json"])
    assert build["returncode"] == 3, build["stderr"]
    envelope = _json(build)
    assert [e["code"] for e in envelope["errors"]] == ["BUILD_CHECK_FAILED"]
    assert envelope["result"]["findings"] and {f["severity"] for f in envelope["result"]["findings"]} == {"error"}
    assert not (_lake() / TARGET).exists()


# ---------------------------------------------------------------------------
# Costura com a coluna fora do contrato (AUD-20): o portão de dono e a máscara convivem
# ---------------------------------------------------------------------------
CANARY = cpf("271828182")  # fictício, dígitos calculados
CANARY_FORMATTED = cpf("271828182", formatted=True)


def _seed_with_undeclared(root: Path) -> None:
    """O raw ganha uma coluna que o contrato de Pedido não declara, com um CPF dentro."""
    sys.path.insert(0, str(root))
    try:
        purge_modules("corp")
        from corp.data.raw.pedido import Pedido

        frame = put(Pedido.fake(rows=3, seed=1), observacao=CANARY_FORMATTED)
        Pedido(datetime(2026, 12, 18)).write_data_by_date(frame, *local_lake("corp"))
    finally:
        sys.path.remove(str(root))
        purge_modules("corp")


def _no_canary(*texts: str) -> None:
    for text in texts:
        assert CANARY not in text and CANARY_FORMATTED not in text, "CPF aberto na saída"


def _steps(root: Path) -> list:
    return [line.split("(")[0].split()[-1] for line in (root / "jobs" / PIPELINE / "steps.py").read_text(
        encoding="utf-8").splitlines() if line.startswith("class ")]


def test_owner_gate_and_undeclared_column_together(fresh, cli_runner):
    """
    Entidade sem dono e coluna fora do contrato ao mesmo tempo: quem grava (run, build, backfill)
    sai com 3 sem ler nada; quem só lê (run --until, test, show) roda, oculta a coluna e avisa as
    duas coisas como AVISO (nunca o aviso cru do Python); em nenhum caminho o CPF sai aberto.
    """
    _seed_with_undeclared(fresh)
    until = _steps(fresh)[0]
    for argv in (["run", PIPELINE, "--date", DAY], ["build", PIPELINE, "--date", DAY],
                 ["backfill", PIPELINE, "--from", DAY, "--to", DAY]):
        for extra in ([], ["--json"]):
            result = cli_runner([*argv, *extra])
            assert result["returncode"] == 3, (argv, result["stderr"])
            _no_canary(result["stdout"], result["stderr"])
            if extra:
                assert [e["code"] for e in _json(result)["errors"]] == ["OWNER_MISSING"]
    assert not (_lake() / TARGET).exists()

    preview = cli_runner(["run", PIPELINE, "--date", DAY, "--until", until])
    assert preview["returncode"] == 0, preview["stderr"]
    _no_canary(preview["stdout"], preview["stderr"])
    assert "observacao" in preview["stdout"] and "***" in preview["stdout"]
    assert "AVISO: corp.Pedido, corp.Venda sem dono (GOV-01/GOV-02)" in preview["stderr"]
    assert "AVISO: Pedido: coluna(s) fora do contrato: observacao" in preview["stderr"]
    assert "return apply_masks" not in preview["stderr"]  # o aviso vem no formato do CLI
    envelope = _json(cli_runner(["run", PIPELINE, "--date", DAY, "--until", until, "--json"]))
    assert any("sem dono" in w for w in envelope["warnings"])
    assert any(w.startswith("Pedido: coluna(s) fora do contrato") for w in envelope["warnings"])

    for argv in (["test", "Pedido", "--date", DAY], ["show", "Pedido", "--date", DAY]):
        for extra in ([], ["--json"]):
            result = cli_runner([*argv, *extra])
            assert result["returncode"] == 0, (argv, result["stderr"])
            _no_canary(result["stdout"], result["stderr"])
            if extra:
                assert any("fora do contrato" in w for w in _json(result)["warnings"]), argv
            else:
                assert "AVISO: Pedido: coluna(s) fora do contrato: observacao" in result["stderr"], argv
    assert not (_lake() / TARGET).exists()


def test_generated_main_gate_and_undeclared_column(fresh):
    """O main gerado (sem o daedaluspy): sem dono sai 3; o --until roda e oculta a coluna de fora; com dono, grava sem ela."""
    _seed_with_undeclared(fresh)

    def main(*argv: str) -> subprocess.CompletedProcess:
        return run_main(fresh, "corp", PIPELINE, "--date", DAY, *argv)

    blocked = main()
    assert blocked.returncode == 3 and "FALHOU na governança" in blocked.stderr
    _no_canary(blocked.stdout, blocked.stderr)
    preview = main("--until", _steps(fresh)[0])
    assert preview.returncode == 0, preview.stderr[-2000:]
    assert "observacao" in preview.stdout and "***" in preview.stdout
    _no_canary(preview.stdout, preview.stderr)
    assert not (_lake() / TARGET).exists()

    govern_lib(fresh / "corp", {"raw/pedido": (), "clear/venda": ()})
    done = main()
    assert done.returncode == 0, done.stderr[-2000:]
    assert "descartadas: observacao" in done.stdout
    _no_canary(done.stdout, done.stderr)
    written = (_lake() / TARGET).read_bytes()
    assert CANARY.encode() not in written and CANARY_FORMATTED.encode() not in written


def test_after_owner_run_and_build_hide_the_undeclared_column(fresh, cli_runner):
    """Com dono declarado, run e build gravam sem a coluna de fora e o aviso continua no formato do CLI."""
    _seed_with_undeclared(fresh)
    govern_lib(fresh / "corp", {"raw/pedido": (), "clear/venda": ()})
    for argv in (["run", PIPELINE, "--date", DAY], ["build", PIPELINE, "--date", DAY]):
        result = _ok(cli_runner(argv))
        _no_canary(result["stdout"], result["stderr"])
        assert "descartadas: observacao" in result["stdout"]
        assert "AVISO: Pedido: coluna(s) fora do contrato: observacao" in result["stderr"]
    assert (_lake() / TARGET).exists()


def test_owner_missing_four_parts_and_exit_precedence(fresh, cli_runner):
    """
    OWNER_MISSING tem as quatro partes no JSON; erro de uso (2) vence a falta de dono (3), como
    manda ``EXIT_PRECEDENCE``: a linha de comando é conferida antes do portão.
    """
    for argv in (["run", PIPELINE, "--date", DAY], ["build", PIPELINE, "--date", DAY],
                 ["backfill", PIPELINE, "--dates", DAY]):
        error = _json(cli_runner([*argv, "--json"]))["errors"][0]
        assert error["code"] == "OWNER_MISSING" and error["exit_code"] == 3 and error["kind"] == "contrato"
        assert error["message"] and error["where"].startswith("corp/data/") and "governance/domains.py" in error["fix"]
        assert error["not_done"] == "Nada foi executado nem gravado."
    for argv in (["run", PIPELINE, "--date", "2026-13-01"], ["build", "nao_existe", "--date", DAY],
                 ["backfill", PIPELINE, "--from", DAY, "--to", "2026-12-01"],
                 ["run", PIPELINE, "--date", DAY, "--until", "NaoExiste"]):
        result = cli_runner([*argv, "--json"])
        assert result["returncode"] == 2, (argv, result["stdout"][-1500:])
        assert "OWNER_MISSING" not in result["stdout"], argv
    assert not (_lake() / TARGET).exists()


def _declaration_line(path: Path) -> int:
    lines = path.read_text(encoding="utf-8").splitlines()
    return next(n for n, text in enumerate(lines, 1) if text.strip().startswith("self.domain ="))


@pytest.mark.parametrize("command", ["run", "build", "backfill"])
def test_owner_missing_message_is_built_only_from_code(fresh, cli_runner, monkeypatch, command):
    """
    OWNER_MISSING fica fora do scrub (aceito na auditoria): as quatro partes são exatamente as montadas com
    o comando, o código da política, lib.Entidade, arquivo:linha da declaração e a correção fixa. Nada do
    ambiente, do lake ou da linha de comando entra, mesmo com canários em todos eles.
    """
    from daedaluspy.commands.gates import NOTHING_RAN
    from daedaluspy.lib_template.governance.types import DOMAIN_FIX

    canaries = {"DAEDALUS_CANARIO_SEGREDO": "segredo-canario-7f3a9", "AZURE_STORAGE_KEY": "chave-canario-91be2",
                "DATA_MASK_KEY": "mascara-canario-0123456789abcdef"}
    for name, value in canaries.items():
        monkeypatch.setenv(name, value)
    dates = ["--date", DAY] if command != "backfill" else ["--from", "2026-12-17", "--to", DAY]
    result = cli_runner([command, PIPELINE, *dates, "--json"])
    assert result["returncode"] == 3
    errors = [e for e in _json(result)["errors"] if e["code"] == "OWNER_MISSING"]
    assert len(errors) == 1
    line = _declaration_line(fresh / "corp" / "data" / "raw" / "pedido.py")
    assert {key: errors[0][key] for key in ("message", "where", "fix", "not_done")} == {
        "message": (f"2 entidade(s) sem dono na seleção (GOV-01): corp.Pedido, corp.Venda. O {command} não roda "
                    "pipeline que lê ou grava entidade sem domínio, dono e steward."),
        "where": f"corp/data/raw/pedido.py:{line}",
        "fix": DOMAIN_FIX,
        "not_done": NOTHING_RAN,
    }
    shown = result["stdout"] + result["stderr"]
    for value in (*canaries.values(), "2026-12-17"):
        assert value not in json.dumps(errors[0], ensure_ascii=False)
    assert not any(value in shown for value in canaries.values())


def test_lib_ownership_message_is_built_only_from_code():
    """O OwnershipMissing da lib (main gerado) também fica fora do scrub: só nomes, papel, atributo e correção fixa."""
    from daedaluspy.lib_template.governance.types import DOMAIN_FIX, EntityOwnership, ownership_gaps
    from daedaluspy.pipeline_template.base import OwnershipMissing

    class Pedido:
        domain = None
        tier = "raw"

    class Venda(Pedido):
        tier = "clear"

    missing = [EntityOwnership("alvo", Venda, ownership_gaps(Venda())),
               EntityOwnership("fonte 'pedidos'", Pedido, ownership_gaps(Pedido()))]
    module = __name__
    assert str(OwnershipMissing(missing)) == (
        "Venda (alvo) sem dono: GOV-01 sem domínio (dono e steward); "
        "Pedido (fonte 'pedidos') sem dono: GOV-01 sem domínio (dono e steward). "
        f"Onde: {module}.Venda (self.domain); {module}.Pedido (self.domain). "
        f"Como corrigir: {DOMAIN_FIX}. Nada foi lido nem gravado."
    )
