"""
AUD-05 (UX-21, CRT-02, UX-20): ``--dry-run`` em create-*, upgrade, docs generate, backfill,
governance export e retention lista cada arquivo com a ação (criar, sobrescrever,
inalterado), mostra o diff de quem seria sobrescrito, sai com 0 e não toca em nada (hash
da árvore igual antes e depois). ``create-lib --force`` regrava só a base gerenciada e
preserva a governança da empresa e as entidades.
"""
import hashlib
import os

import pytest

from tests.cli_fixtures import _json, _ok, _seed_lake
from tests.governance_helpers import govern_shop

pytestmark = pytest.mark.usefixtures("cli_env")

DAY = "2026-12-18"
SEEDS = ("domains.py", "purposes.py", "policies.py", "organization.py")


def tree_hash(*roots):
    """Hash de todos os arquivos (caminho e bytes) das pastas; pasta que não existe entra como ausente."""
    digest = hashlib.sha256()
    for root in roots:
        if not root.exists():
            digest.update(f"<sem {root}>".encode())
            continue
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            digest.update(str(path.relative_to(root)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def _actions(result):
    return {item["path"]: item["action"] for item in _json(result)["result"]["files"]}


# ---------------------------------------------------------------------------
# create-*
# ---------------------------------------------------------------------------
def test_create_lib_dry_run_on_empty_folder_creates_nothing(temp_workspace, cli_runner):
    result = _ok(cli_runner(["create-lib", "corp", "--dry-run", "--json"]))
    actions = _actions(result)
    assert actions["corp/governance/domains.py"] == "criar"
    assert set(actions.values()) == {"criar"}
    assert list(temp_workspace.iterdir()) == []
    text = _ok(cli_runner(["create-lib", "corp", "--dry-run"]))["stdout"]
    assert "  criar        corp/data/base/entity.py" in text and "Nada foi gravado." in text


@pytest.fixture
def lib(temp_workspace, cli_runner):
    _ok(cli_runner(["create-lib", "corp"]))
    _ok(cli_runner(["create-data", "Pessoa", "--tier", "raw", "--cloud", "azure", "--columns", "id:int,nome:str"]))
    return temp_workspace / "corp"


def test_create_lib_dry_run_shows_overwrite_diff_and_preserved_without_touching(lib, cli_runner):
    (lib / "governance" / "domains.py").write_text("# domínio da empresa\n", encoding="utf-8")
    base = lib / "data" / "base" / "entity.py"
    base.write_text(base.read_text(encoding="utf-8") + "# editado à mão\n", encoding="utf-8")
    before = tree_hash(lib)
    result = _ok(cli_runner(["create-lib", "corp", "--dry-run", "--json"]))
    assert tree_hash(lib) == before
    data = _json(result)
    actions = _actions(result)
    assert actions["corp/data/base/entity.py"] == "sobrescrever"
    assert actions["corp/governance/domains.py"] == "preservar"
    assert actions["corp/config/config.py"] == "inalterado"
    diff = next(f["diff"] for f in data["result"]["files"] if f["path"] == "corp/data/base/entity.py")
    assert "-# editado à mão" in diff and diff.startswith("--- a/corp/data/base/entity.py")
    assert any("sem --force o create-lib recusa" in w for w in data["warnings"])
    assert data["result"]["summary"]["sobrescrever"] == 1
    text = _ok(cli_runner(["create-lib", "corp", "--dry-run"]))["stdout"]
    assert "+++ b/corp/data/base/entity.py" in text
    assert tree_hash(lib) == before


def test_create_lib_force_keeps_company_governance_and_entities(lib, cli_runner):
    """Antes, create-lib --force apagava o domínio, o DPO e as finalidades da empresa."""
    seeds = {name: f"# {name} da empresa\nVALOR = 1\n" for name in SEEDS}
    for name, text in seeds.items():
        (lib / "governance" / name).write_text(text, encoding="utf-8")
    entity = lib / "data" / "raw" / "pessoa.py"
    entity_text = entity.read_text(encoding="utf-8") + "# ajuste da empresa\n"
    entity.write_text(entity_text, encoding="utf-8")
    base = lib / "data" / "base" / "entity.py"
    pristine = base.read_text(encoding="utf-8")
    base.write_text(pristine + "# editado à mão\n", encoding="utf-8")
    result = _ok(cli_runner(["create-lib", "corp", "--force", "--json"]))
    for name, text in seeds.items():
        assert (lib / "governance" / name).read_text(encoding="utf-8") == text
    assert entity.read_text(encoding="utf-8") == entity_text
    assert base.read_text(encoding="utf-8") == pristine  # a base gerenciada volta ao gerado
    data = _json(result)
    assert "corp/governance/domains.py" in data["result"]["preserved"]
    assert any("preservados" in w and "governance/organization.py" in w for w in data["warnings"])


def test_create_lib_force_twice_gives_same_bytes(lib, cli_runner):
    _ok(cli_runner(["create-lib", "corp", "--force"]))
    first = tree_hash(lib)
    _ok(cli_runner(["create-lib", "corp", "--force"]))
    assert tree_hash(lib) == first


def test_create_data_dry_run_new_and_existing(lib, cli_runner):
    before = tree_hash(lib)
    result = _ok(cli_runner(["create-data", "Pedido", "--tier", "raw", "--cloud", "azure", "--dry-run", "--json"]))
    assert _actions(result)["corp/data/raw/pedido.py"] == "criar"
    result = _ok(cli_runner(["create-data", "Pessoa", "--tier", "raw", "--cloud", "azure",
                             "--columns", "id:int,nome:str,email:str", "--dry-run", "--json"]))
    data = _json(result)
    assert _actions(result)["corp/data/raw/pessoa.py"] == "sobrescrever"
    diff = next(f["diff"] for f in data["result"]["files"] if f["path"] == "corp/data/raw/pessoa.py")
    assert '+        EMAIL = Column("email"' in diff
    assert any("sem --force" in w for w in data["warnings"])
    assert tree_hash(lib) == before


def test_create_service_dry_run(lib, cli_runner):
    before = tree_hash(lib)
    result = _ok(cli_runner(["create-service", "Erp", "--type", "api", "--dry-run", "--json"]))
    assert _actions(result)["corp/service/api/erp/erp_service.py"] == "criar"
    assert tree_hash(lib) == before


def test_create_pipeline_and_step_dry_run(shop, cli_runner):
    before = tree_hash(shop)
    result = _ok(cli_runner(["create-pipeline", "loja", "Vendas", "--tier", "clear", "--sources", "pedidos=Pedido",
                             "--output", "jobs", "--dry-run", "--json"]))
    assert _actions(result)["jobs/loja_vendas_clear/config.py"] == "sobrescrever"
    result = _ok(cli_runner(["create-step", "loja_vendas_clear", "RemoveNulos", "--reads", "pedidos",
                             "--dry-run", "--json"]))
    actions = _actions(result)
    assert actions["jobs/loja_vendas_clear/steps.py"] == "sobrescrever"
    assert actions["jobs/loja_vendas_clear/tests/test_remove_nulos.py"] == "criar"
    diff = next(f["diff"] for f in _json(result)["result"]["files"] if f["path"].endswith("flowbuilder.py"))
    assert "+                RemoveNulos(pedidos=config.pedidos)," in diff  # o step recebe a fonte do config
    assert tree_hash(shop) == before


# ---------------------------------------------------------------------------
# upgrade, docs generate, backfill, governance export, retention
# ---------------------------------------------------------------------------
def test_upgrade_dry_run_touches_nothing_and_uses_common_vocabulary(lib, cli_runner):
    base = lib / "data" / "base" / "entity.py"
    base.write_text(base.read_text(encoding="utf-8").replace("v2.", "v1.", 1), encoding="utf-8")
    before = tree_hash(lib)
    result = _ok(cli_runner(["upgrade", "--dry-run", "--json"]))
    assert tree_hash(lib) == before
    changes = {a["file"]: a["change"] for a in _json(result)["result"]["libs"][0]["actions"]}
    assert changes["config/config.py"] == "inalterado"


def test_docs_generate_dry_run(shop, cli_runner):
    artifacts = shop / ".daedaluspy"
    result = _ok(cli_runner(["docs", "generate", "--dry-run", "--json"]))
    assert not artifacts.exists()
    assert set(_actions(result).values()) == {"criar"}
    _ok(cli_runner(["docs", "generate"]))
    before = tree_hash(shop)
    result = _ok(cli_runner(["docs", "generate", "--dry-run", "--json"]))
    assert tree_hash(shop) == before
    actions = _actions(result)
    assert actions[".daedaluspy/manifest.json"] == "inalterado"  # só o metadata mudaria
    assert actions[".daedaluspy/docs/index.html"] == "inalterado"


def test_dry_run_does_not_write_bytecode_in_the_project(shop, cli_runner):
    for cache in shop.rglob("__pycache__"):
        for item in cache.iterdir():
            item.unlink()
        cache.rmdir()
    before = tree_hash(shop)
    _ok(cli_runner(["docs", "generate", "--dry-run"]))
    assert tree_hash(shop) == before
    assert not any(shop.rglob("__pycache__"))


def test_backfill_dry_run_writes_no_manifest_and_shows_partition_action(shop, cli_runner, tmp_path):
    govern_shop(shop)  # o run grava: as entidades precisam de dono (GOV-01)
    _seed_lake(shop)
    lake = tmp_path / "lake"
    _ok(cli_runner(["run", "loja_vendas_clear", "--date", DAY]))
    for artifact in (shop / ".daedaluspy").glob("manifest.json"):
        artifact.unlink()
    before = tree_hash(shop, lake)
    result = _ok(cli_runner(["backfill", "loja_vendas_clear", "--from", "2026-12-17", "--to", DAY,
                             "--dry-run", "--json"]))
    assert tree_hash(shop, lake) == before
    plan = {item["date"]: item["action"] for item in _json(result)["result"]["plan"]}
    assert plan == {"2026-12-17": "criar", DAY: "sobrescrever"}
    assert not (shop / ".daedaluspy" / "manifest.json").exists()


def test_governance_export_dry_run(shop, cli_runner):
    govern_shop(shop)
    target = shop / "gov"
    result = _ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20",
                             "--dry-run", "--json"]))
    assert not target.exists()
    plan = _json(result)["result"]["plan"]
    assert {item["action"] for item in plan} == {"criar"}
    _ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20"]))
    before = tree_hash(target)
    result = _ok(cli_runner(["governance", "export", "--to", str(target), "--date", "2026-12-20",
                             "--dry-run", "--json"]))
    assert tree_hash(target) == before
    entity = next(i for i in _json(result)["result"]["plan"] if i["table"] == "gov_entity")
    assert entity["action"] == "sobrescrever" and entity["rows_before"] == entity["rows"]


def test_retention_dry_run_writes_no_artifact(shop, cli_runner, tmp_path):
    govern_shop(shop)
    _seed_lake(shop)
    artifacts = shop / ".daedaluspy"
    before = tree_hash(artifacts, tmp_path / "lake", tmp_path / "run_results")
    result = _ok(cli_runner(["retention", "--date", "2032-06-01", "--dry-run", "--json"]))
    assert _json(result)["result"]["dry_run"] is True
    assert tree_hash(artifacts, tmp_path / "lake", tmp_path / "run_results") == before
    # --dry-run vale mais que --apply: mostra o que o --apply faria, sai com 0 e não toca em nada
    both = cli_runner(["retention", "--date", "2032-06-01", "--dry-run", "--apply", "--json"])
    assert both["returncode"] == 0
    assert _json(both)["result"]["dry_run"] is True and _json(both)["result"]["applied"] is False
    assert "o que o --apply faria" in _json(both)["message"]
    assert tree_hash(artifacts, tmp_path / "lake", tmp_path / "run_results") == before


def test_every_writing_command_accepts_dry_run(cli_runner):
    """UX-21: o --help de cada comando que escreve arquivo traz --dry-run."""
    commands = [["create-lib"], ["create-data"], ["create-service"], ["create-pipeline"], ["create-step"],
                ["upgrade"], ["docs", "generate"], ["backfill"], ["governance", "export"], ["retention"]]
    for command in commands:
        result = cli_runner([*command, "--help"])
        assert result["returncode"] == 0
        assert "--dry-run" in result["stdout"], command


def test_dry_run_env_is_restored(cli_runner, temp_workspace):
    """O dry-run desliga o .pyc só durante o comando (o pytest roda tudo no mesmo processo)."""
    import sys

    flag = sys.dont_write_bytecode
    _ok(cli_runner(["create-lib", "corp", "--dry-run"]))
    assert sys.dont_write_bytecode == flag
    assert os.listdir(temp_workspace) == []
