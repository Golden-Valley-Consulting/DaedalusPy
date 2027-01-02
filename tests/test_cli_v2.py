"""Testes dos geradores e comandos da v2: create-*, check, run, test, path, doctor, upgrade e --json."""
import ast
import json
import re
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from daedaluspy._validation import DaedalusError
from daedaluspy.generators.render import read_stamp, render
from daedaluspy.generators.service import ServiceGenerator
from daedaluspy.lib_template import MANAGED_FILES, SEED_FILES, TEMPLATE_VERSION, content_digest
from daedaluspy.lib_template.tools.text import ServiceNames
from daedaluspy.policies import ERROR, Finding, Policy, PolicyRegistry, default_registry
from daedaluspy.project.discovery import purge_modules
from tests.cli_fixtures import MASK_KEY, _json, _ok, _seed_lake
from tests.governance_helpers import govern_shop

pytestmark = pytest.mark.usefixtures("cli_env")

LIB_TEMPLATE = Path(__file__).resolve().parent.parent / "daedaluspy" / "lib_template"


@pytest.fixture
def governed_shop(shop):
    """O ``shop`` com domínio, finalidade, titular e guarda decididos: o check passa sem erro."""
    return govern_shop(shop)


# ---------------------------------------------------------------------------
# create-lib
# ---------------------------------------------------------------------------
class TestCreateLib:
    def test_managed_files_are_stamped_and_seed_files_are_not(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "rot"]))
        lib = temp_workspace / "rot"
        for relative in MANAGED_FILES:
            assert read_stamp(lib / relative) == (relative, TEMPLATE_VERSION), relative
        for relative in SEED_FILES:
            assert (lib / relative).is_file()
            assert read_stamp(lib / relative) is None
        for package in ("data/raw", "data/clear", "data/model", "service", "tests", "tests/data"):
            assert (lib / package / "__init__.py").is_file()

    def test_stamped_file_is_the_template_plus_one_line(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "rot"]))
        generated = (temp_workspace / "rot" / "data" / "base" / "entity.py").read_text(encoding="utf-8")
        original = (LIB_TEMPLATE / "data" / "base" / "entity.py").read_text(encoding="utf-8")
        stamp = f"# daedaluspy-template: data/base/entity.py v{TEMPLATE_VERSION} sha256:{content_digest(original)}"
        assert generated == f"{stamp}\n{original}"

    def test_generated_lib_never_imports_daedaluspy(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "rot", "--dataname", "Cliente"]))
        for file in (temp_workspace / "rot").rglob("*.py"):
            tree = ast.parse(file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert not any(a.name.split(".")[0] == "daedaluspy" for a in node.names), file
                if isinstance(node, ast.ImportFrom) and node.level == 0:
                    assert (node.module or "").split(".")[0] != "daedaluspy", file

    def test_json_output(self, temp_workspace, cli_runner):
        data = _json(_ok(cli_runner(["create-lib", "rot", "--json"])))
        assert data["ok"] is True and data["exit_code"] == 0
        assert data["data"]["lib"] == "rot"

    def test_error_in_json_still_exits_non_zero(self, temp_workspace, cli_runner):
        result = cli_runner(["create-lib", "1lib", "--json"])
        assert result["returncode"] == 2  # nome inválido é erro de uso (CRT-03)
        assert _json(result)["ok"] is False


# ---------------------------------------------------------------------------
# create-data
# ---------------------------------------------------------------------------
class TestCreateData:
    @pytest.mark.parametrize("save_by, expected", [
        ("date", 'path_by_date() == "raw/nota/2026/12/2026.12.18/nota.csv"'),
        ("datetime", 'path_by_datetime() == "raw/nota/2026/12/2026.12.18/09.05_nota.csv"'),
        ("sufix", 'path_by_sufix() == "raw/nota/exemplo/nota.csv"'),
        ("file", 'path_by_file("arquivo_recebido.csv") == "raw/nota/2026/12/2026.12.18/arquivo_recebido.csv"'),
    ])
    def test_save_by_generates_path_test_that_passes(self, temp_workspace, cli_runner, save_by, expected):
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "Nota", "--tier", "raw", "--cloud", "azure", "--save-by", save_by,
                        "--columns", "numero:int,valor:float"]))
        test_file = temp_workspace / "rot" / "tests" / "data" / "test_nota.py"
        assert expected in test_file.read_text(encoding="utf-8")
        sys.path.insert(0, str(temp_workspace))
        try:
            purge_modules("rot")
            namespace = {}
            exec(compile(test_file.read_text(encoding="utf-8"), str(test_file), "exec"), namespace)  # noqa: S102
            namespace[f"test_caminho_{save_by}"]()
            namespace["test_fake_respeita_o_contrato"]()
        finally:
            sys.path.remove(str(temp_workspace))

    def test_docstring_shows_the_path(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "VendaDia", "--tier", "clear", "--cloud", "aws", "--path-prefix", "vendas/dia"]))
        code = (temp_workspace / "rot" / "data" / "clear" / "venda_dia.py").read_text(encoding="utf-8")
        assert "Grava por data (SaveByDate) no container datalake:" in code
        assert "clear/vendas/dia/AAAA/MM/AAAA.MM.DD/venda_dia.parquet" in code
        assert 'HandlerFactory.get_file_handler("parquet")' in code
        assert 'AWSStorageProvider(container="datalake")' in code

    @pytest.mark.parametrize("extra, provider", [
        (["--cloud", "onelake", "--container", "ws_dados", "--lakehouse", "vendas"],
         'OneLakeStorageProvider(workspace="ws_dados", lakehouse="vendas")'),
        (["--cloud", "databricks", "--container", "main.lake.landing"],
         'DatabricksStorageProvider(container="main.lake.landing")'),
        (["--cloud", "snowflake", "--container", "CORP_DB.LAKE.DATALAKE"],
         'SnowflakeStageProvider(container="CORP_DB.LAKE.DATALAKE")'),
        (["--cloud", "snowflake", "--container", "raw_stage"], 'SnowflakeStageProvider(container="RAW_STAGE")'),
    ])
    def test_multicloud_entities(self, temp_workspace, cli_runner, extra, provider):
        """Costura 7: onelake, databricks e snowflake com o container/lakehouse/volume/stage de cada um."""
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "Nota", "--tier", "raw", "--columns", "id:int", *extra]))
        code = (temp_workspace / "rot" / "data" / "raw" / "nota.py").read_text(encoding="utf-8")
        assert f"self.storage_provider = {provider}" in code
        assert provider.split("(")[0] in code.split("class Nota")[0]  # importado da lib
        assert _ok(cli_runner(["check"]))

    @pytest.mark.parametrize("extra, message", [
        (["--cloud", "snowflake"], "--cloud snowflake pede --container"),
        (["--cloud", "databricks"], "--cloud databricks pede --container"),
        (["--cloud", "onelake", "--container", "ws"], "pede --lakehouse"),
        (["--cloud", "databricks", "--container", "x;drop"], "inválido para databricks"),
        (["--cloud", "aws", "--container", "Nome Com Espaço"], "inválido"),
    ])
    def test_multicloud_requires_valid_container(self, temp_workspace, cli_runner, extra, message):
        _ok(cli_runner(["create-lib", "rot"]))
        result = cli_runner(["create-data", "Nota", "--tier", "raw", "--columns", "id:int", *extra])
        assert result["returncode"] == 2 and message in result["stderr"], result["stderr"]
        assert not (temp_workspace / "rot" / "data" / "raw" / "nota.py").exists()

    def test_types_and_personal_hints(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "Pessoa", "--tier", "raw", "--cloud", "azure",
                        "--columns", "id:int,cpf,nome_produto,email,nascimento:date,saldo:decimal,ativo:bool"]))
        code = (temp_workspace / "rot" / "data" / "raw" / "pessoa.py").read_text(encoding="utf-8")
        assert 'CPF = Column("cpf", str, personal=Personal(Category.TODO))' in code
        assert 'EMAIL = Column("email", str, personal=Personal(Category.TODO))' in code
        assert 'NOME_PRODUTO = Column("nome_produto", str)' in code
        assert 'SALDO = Column("saldo", Decimal(18, 2))' in code
        assert "from datetime import date, datetime" in code
        assert "self.subject_key = self.Columns.CPF" in code

    @pytest.mark.parametrize("extra, message", [
        (["--tier", "clear", "--extension", "csv"], "Parquet"),
        (["--tier", "raw", "--columns", "x:texto"], "não suportado"),
        (["--tier", "raw", "--columns", "a:int", "--primary-key", "b"], "--primary-key"),
        (["--tier", "raw", "--container", "Data Lake"], "Container"),
        (["--tier", "raw", "--path-prefix", "../fora"], "path_prefix"),
        (["--tier", "raw", "--description", 'x"""; import os'], "--description"),
    ])
    def test_invalid_input_fails_without_writing(self, temp_workspace, cli_runner, extra, message):
        _ok(cli_runner(["create-lib", "rot"]))
        result = cli_runner(["create-data", "Ruim", "--cloud", "azure", *extra])
        assert result["returncode"] != 0
        assert message in result["stderr"]
        assert not list((temp_workspace / "rot" / "data").rglob("ruim.py"))

    def test_generated_code_is_lint_clean(self, shop):
        ruff = shutil.which("ruff")
        if ruff is None:
            pytest.skip("ruff não instalado")
        import subprocess

        result = subprocess.run(
            [ruff, "check", "--isolated", "--line-length", "120", "--select", "E,F,W,I,B",
             "--target-version", "py311", "shop/data/raw", "shop/data/clear", "shop/tests", "jobs"],
            cwd=shop, capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stdout


# ---------------------------------------------------------------------------
# create-pipeline e create-step
# ---------------------------------------------------------------------------
class TestCreatePipelineAndStep:
    def test_pipeline_files(self, shop):
        pipeline = shop / "jobs" / "loja_vendas_clear"
        config = (pipeline / "config.py").read_text(encoding="utf-8")
        assert ("        self,\n        lake: Any,\n        mask_key: Optional[MaskKey],\n        logger: Logger,\n"
                "        lineage: Optional[Lineage] = None,\n    ) -> None:") in config
        assert "self.pedidos = Source(Pedido, client=lake)" in config and "self.clientes = Source(Cliente, client=lake)" in config
        assert "self.target = Target(Vendas, client=lake, mode=WriteMode.OVERWRITE_PARTITION)" in config
        assert 'success_message="Success: Processamento de Vendas no loja."' in config and "logger=logger" in config
        assert "from_env" not in config and "os.environ" not in config  # quem monta os clientes é quem chama
        main = (pipeline / "main.py").read_text(encoding="utf-8")
        assert "    date_reference: date | datetime | str | None,\n    lake: Any,\n    mask_key: MaskKey | None,\n" in main
        assert "raise MissingDateReference(" in main and "return date.today()" not in main
        base = (pipeline / "base" / "__init__.py").read_text(encoding="utf-8")  # a base mora no pipeline, como na 1.x
        assert base.startswith("# daedaluspy-template: base/__init__.py v") and "from shop.data.base import" in base
        assert "import daedaluspy" not in base and "from daedaluspy" not in base  # nada importa o DaedalusPy
        assert "from .base import Engine, PipelineConfig, Source, Target, WriteMode" in config

    def test_step_is_inserted_in_flow_in_order(self, shop, cli_runner):
        _ok(cli_runner(["create-step", "loja_vendas_clear", "CalculaTotal", "--no-flow"]))
        _ok(cli_runner(["create-step", "jobs/loja_vendas_clear", "AplicaDesconto"]))
        flow = (shop / "jobs" / "loja_vendas_clear" / "flowbuilder.py").read_text(encoding="utf-8")
        assert "    AdicionaCliente,\n    AplicaDesconto,\n    CriaVendas,\n)" in flow
        assert ("                CriaVendas(pedidos=config.pedidos, clientes=config.clientes),\n"
                "                AdicionaCliente(clientes=config.clientes),\n"
                "                AplicaDesconto(),\n            ],") in flow
        assert "CalculaTotal" not in flow
        assert (shop / "jobs" / "loja_vendas_clear" / "tests" / "test_aplica_desconto.py").is_file()

    @pytest.mark.parametrize("args, message, code", [
        (["AdicionaCliente"], "já existe", 1),
        (["Novo", "--reads", "estoque"], "fonte 'estoque' não existe", 2),
        (["Novo", "--description", 'a"""b'], "--description", 2),
    ])
    def test_step_errors_write_nothing(self, shop, cli_runner, args, message, code):
        steps = shop / "jobs" / "loja_vendas_clear" / "steps.py"
        before = steps.read_text(encoding="utf-8")
        result = cli_runner(["create-step", "loja_vendas_clear", *args])
        assert result["returncode"] == code
        assert message in result["stderr"]
        assert steps.read_text(encoding="utf-8") == before

    def test_unknown_pipeline(self, shop, cli_runner):
        result = cli_runner(["create-step", "loja_venda_clear", "Novo"])
        assert result["returncode"] == 2 and "não encontrado" in result["stderr"]
        assert "Você quis dizer 'loja_vendas_clear'?" in result["stderr"]

    def test_missing_target_is_a_warning(self, temp_workspace, cli_runner):
        """O alvo costuma nascer depois, com create-data: falta dele é aviso."""
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "Outra", "--tier", "raw", "--cloud", "azure", "--columns", "id:int"]))
        result = _ok(cli_runner(["create-pipeline", "erp", "Fantasma", "--tier", "clear", "--sources", "a=Outra"]))
        assert "Fantasma (clear) não existe" in result["stderr"]

    def test_missing_source_exits_2_with_did_you_mean_and_creates_nothing(self, temp_workspace, cli_runner):
        """AUD-26: como o create-step --reads, fonte que não está na lib é erro de uso, com a sugestão."""
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "Pessoa", "--tier", "raw", "--cloud", "azure", "--columns", "id:int"]))
        before = sorted(p.relative_to(temp_workspace) for p in temp_workspace.rglob("*"))
        result = cli_runner(["create-pipeline", "loja", "Produto", "--tier", "clear", "--sources", "x=Pessao"])
        assert result["returncode"] == 2
        assert ("ERRO [uso] --sources: a entidade Pessao (raw) da fonte 'x' não existe em rot. "
                "Você quis dizer 'Pessoa'? Entidades: Pessoa.") in result["stderr"]
        assert "  corrigir: --sources x=Pessoa:raw" in result["stderr"]
        assert "Nada foi criado nem alterado." in result["stderr"]
        assert sorted(p.relative_to(temp_workspace) for p in temp_workspace.rglob("*")) == before
        assert not (temp_workspace / "loja_produto_clear").exists()
        dry = cli_runner(["create-pipeline", "loja", "Produto", "--tier", "clear", "--sources", "x=Pessao", "--dry-run"])
        assert dry["returncode"] == 2 and "Você quis dizer 'Pessoa'?" in dry["stderr"]

    def test_source_in_another_tier_suggests_the_tier(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "rot"]))
        _ok(cli_runner(["create-data", "Pessoa", "--tier", "clear", "--cloud", "azure", "--columns", "id:int"]))
        result = cli_runner(["create-pipeline", "loja", "Resumo", "--tier", "model", "--sources", "x=Pessoa:raw"])
        assert result["returncode"] == 2
        assert "a entidade Pessoa da fonte 'x' não está na camada raw de rot; está em clear." in result["stderr"]
        assert "  corrigir: --sources x=Pessoa:clear" in result["stderr"]

    @pytest.mark.parametrize("cloud, factory", [
        ("aws", "AWSConfig"), ("google", "GoogleConfig"), ("local", "LocalContainer"), ("onelake", "OneLakeConfig"),
        ("databricks", "DatabricksConfig"), ("snowflake", "SnowflakeConfig"), ("azure", "AzureConfig"),
    ])
    def test_connection_factory_by_cloud(self, temp_workspace, cli_runner, cloud, factory):
        """O config recebe o lake pronto; o README mostra como o notebook monta o lake e a chave daquela nuvem."""
        _ok(cli_runner(["create-pipeline", "erp", "Nota", "--tier", "raw", "--cloud", cloud, "--lib", "rot"]))
        config = (temp_workspace / "erp_nota_raw" / "config.py").read_text(encoding="utf-8")
        assert "rot.config" not in config and "        self,\n        lake: Any,\n" in config
        readme = (temp_workspace / "erp_nota_raw" / "README.md").read_text(encoding="utf-8")
        assert factory in readme
        source = "DOTENV" if cloud == "local" else "SPARK"
        assert f"mask_key = MaskConfig(env_source=EnvSource.{source}" in readme and "MaskKey" not in readme

    def test_invalid_source_spec(self, temp_workspace, cli_runner):
        result = cli_runner(["create-pipeline", "erp", "Nota", "--tier", "raw", "--sources", "Pedidos"])
        assert result["returncode"] == 2 and "nome=Entidade" in result["stderr"]


# ---------------------------------------------------------------------------
# check e políticas
# ---------------------------------------------------------------------------
class TestCheck:
    def test_clean_project_prints_plan(self, governed_shop, cli_runner):
        result = _ok(cli_runner(["check"]))
        assert f"shop (lib v{TEMPLATE_VERSION}): 3 entidade(s)" in result["stdout"]
        assert "loja_vendas_clear → Vendas (clear)" in result["stdout"]
        assert "1  CriaVendas" in result["stdout"] and "2  AdicionaCliente" in result["stdout"]
        assert "check: 0 erro(s)" in result["stdout"]

    def test_json_has_manifest_and_policies(self, governed_shop, cli_runner):
        data = _json(_ok(cli_runner(["check", "loja_vendas_clear", "--json"])))["data"]
        assert [lib["name"] for lib in data["manifest"]["libs"]] == ["shop"]
        entities = {e["name"]: e for e in data["manifest"]["libs"][0]["entities"]}
        assert entities["Vendas"]["layout"] == "clear/vendas/{yyyy}/{mm}/{yyyy}.{mm}.{dd}/vendas.parquet"
        assert {"DPY001", "DPY005", "DPY009"} <= set(data["policies"])

    def test_broken_entity_exits_3(self, shop, cli_runner):
        entity = shop / "shop" / "data" / "raw" / "cliente.py"
        entity.write_text(entity.read_text(encoding="utf-8").replace('"parquet"', '"x"').replace(
            'self.path_prefix = "cliente"', 'self.path_prefix = "Cliente-X"'), encoding="utf-8")
        result = cli_runner(["check", "--json"])
        assert result["returncode"] == 3
        codes = {f["code"] for f in _json(result)["data"]["findings"] if f["severity"] == ERROR}
        assert "DPY002" in codes

    def test_warnings_for_docstring_unused_step_and_big_execute(self, governed_shop, cli_runner):
        shop = governed_shop
        entity = shop / "shop" / "data" / "raw" / "pedido.py"
        entity.write_text(entity.read_text(encoding="utf-8").replace("raw/pedido/AAAA", "raw/outro/AAAA"), encoding="utf-8")
        _ok(cli_runner(["create-step", "loja_vendas_clear", "Sobra", "--no-flow"]))
        steps = shop / "jobs" / "loja_vendas_clear" / "steps.py"
        big = "".join(f"        x{i} = {i}\n" for i in range(25))
        steps.write_text(steps.read_text(encoding="utf-8").replace(
            '        return data.read(self.pedidos)', big + '        return data.read(self.pedidos)'), encoding="utf-8")
        result = _ok(cli_runner(["check"]))
        out = result["stdout"]
        assert "AVISO DPY005" in out and "shop.Pedido" in out
        assert "AVISO DPY008" in out and "Sobra" in out
        assert "AVISO DPY009" in out and "execute() com 26 linhas" in out

    def test_company_policy_from_lib(self, shop, cli_runner):
        policies = shop / "shop" / "governance" / "policies.py"
        policies.write_text(policies.read_text(encoding="utf-8") + (
            '\n\n@policy("ACME-01", severity="error")\n'
            "def clear_tem_dominio(entity):\n"
            '    """Entidade clear precisa de domínio definitivo."""\n'
            '    if entity.tier == "clear" and entity.domain is None:\n'
            '        return "entidade clear sem domínio definitivo"\n'
        ), encoding="utf-8")
        result = cli_runner(["check"])
        assert result["returncode"] == 3
        assert "ERRO  ACME-01  shop.Vendas: entidade clear sem domínio definitivo" in result["stdout"]

    def test_broken_pipeline_config_exits_3(self, shop, cli_runner):
        config = shop / "jobs" / "loja_vendas_clear" / "config.py"
        config.write_text(config.read_text(encoding="utf-8").replace(
            'name="loja_vendas_clear"', 'name="LojaVendas"'), encoding="utf-8")
        result = cli_runner(["check"])
        assert result["returncode"] == 3
        assert "ERRO  DPY006  loja_vendas_clear: PipelineConfigError" in result["stdout"]
        assert "(config.py:" in result["stdout"]  # aponta o arquivo do usuário, não a base

    def test_nothing_to_check(self, temp_workspace, cli_runner):
        result = cli_runner(["check"])
        assert result["returncode"] == 2 and "Nenhuma lib nem pipeline" in result["stderr"]


class TestPolicyRegistry:
    def test_default_registry_codes_are_unique(self):
        codes = [p.code for p in default_registry()]
        assert len(codes) == len(set(codes)) and codes[0] == "DPY001"

    def test_duplicate_code_is_rejected(self):
        registry = default_registry()
        with pytest.raises(ValueError, match="duas vezes"):
            registry.register(type(registry.get("DPY001"))())

    def test_company_policy_with_a_taken_code_says_where_it_is(self):
        manifest = SimpleNamespace(libs=[SimpleNamespace(name="corp_data", policies=[SimpleNamespace(code="DPY001")])])
        with pytest.raises(DaedalusError, match="DPY001 da lib corp_data") as failed:
            default_registry().with_lib_policies(manifest)
        assert failed.value.code == "POLICY_DUPLICATE" and "corp_data/governance/policies.py" in str(failed.value.where)

    def test_broken_policy_becomes_error_finding(self):
        class Quebrada(Policy):
            code = "TST-01"

            def run(self, manifest):
                raise RuntimeError("bug")

        findings = PolicyRegistry([Quebrada()]).run(manifest=None)
        assert findings == [Finding("TST-01", ERROR, "política TST-01 falhou ao rodar: RuntimeError")]  # CHK-06, sem str(e)

    def test_finding_rejects_unknown_severity(self):
        with pytest.raises(ValueError):
            Finding("X", "info", "msg")


# ---------------------------------------------------------------------------
# run, test, path
# ---------------------------------------------------------------------------
class TestRun:
    """O run grava: as entidades precisam de dono (domínio com owner e steward), senão sai com 3."""

    def test_run_writes_target_and_run_results(self, governed_shop, cli_runner, tmp_path):
        shop = governed_shop  # run e build cobram o dono (GOV-01): o shop governado
        _seed_lake(shop)
        result = _ok(cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18"]))
        assert "OK em" in result["stdout"]
        assert (tmp_path / "lake" / "datalake" / "clear" / "vendas" / "2026" / "12" / "2026.12.18" / "vendas.parquet").is_file()
        run_results = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        assert run_results["metadata"]["schema_version"] == "1"
        assert run_results["status"] == "success" and run_results["exit_code"] == 0
        node = run_results["results"][0]
        assert node["node"] == "loja_vendas_clear" and node["status"] == "success"
        steps = [r["step"] for r in node["run"]["results"] if r["kind"] == "step"]
        assert steps == ["CriaVendas", "AdicionaCliente"]
        own = tmp_path / "run_results" / "pipelines" / "loja_vendas_clear" / "run_results.json"
        assert json.loads(own.read_text(encoding="utf-8"))["status"] == "success"

    def test_personal_data_is_masked_in_the_target(self, governed_shop, cli_runner, tmp_path):
        shop = governed_shop  # run e build cobram o dono (GOV-01): o shop governado
        import pyarrow.parquet as pq

        _seed_lake(shop)
        _ok(cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18"]))
        table = pq.read_table(tmp_path / "lake" / "datalake" / "clear" / "vendas" / "2026" / "12" / "2026.12.18" / "vendas.parquet")
        names = table.column("nome_cliente").to_pylist()
        assert all(re.fullmatch(r"h1:[0-9a-f]{80}", n) for n in names if n is not None)
        assert b"daedalus.masked" in table.schema.metadata

    def test_until_writes_nothing(self, governed_shop, cli_runner, tmp_path):
        shop = governed_shop  # run e build cobram o dono (GOV-01): o shop governado
        _seed_lake(shop)
        result = _ok(cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18", "--until", "CriaVendas"]))
        assert "até CriaVendas (nada gravado)" in result["stdout"]
        assert not (tmp_path / "lake" / "datalake" / "clear").exists()

    def test_contract_failure_exits_3(self, governed_shop, cli_runner, tmp_path):
        shop = governed_shop  # run e build cobram o dono (GOV-01): o shop governado
        _seed_lake(shop)
        steps = shop / "jobs" / "loja_vendas_clear" / "steps.py"
        steps.write_text(steps.read_text(encoding="utf-8").replace(
            'return data.target.join(clientes, on="cliente_id", how="left")', "return data.target"), encoding="utf-8")
        result = cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18", "--json"])
        assert result["returncode"] == 3
        data = _json(result)["data"]
        assert data["status"] == "failed"
        node = data["results"][0]
        assert node["exit_code"] == 3 and "nome_cliente" in node["run"]["error"]
        saved = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
        assert saved["status"] == "failed" and saved["exit_code"] == 3
        assert not (tmp_path / "lake" / "datalake" / "clear").exists()

    def test_missing_source_exits_1(self, governed_shop, cli_runner):
        """Com dono declarado (senão seria 3), fonte ausente na data sai com 1."""
        result = cli_runner(["run", "loja_vendas_clear", "--date", "2026-12-18"])
        assert result["returncode"] == 1

    def test_invalid_date_exits_2(self, shop, cli_runner):
        result = cli_runner(["run", "loja_vendas_clear", "--date", "18/12/2026"])
        assert result["returncode"] == 2 and "AAAA-MM-DD" in result["stderr"]


class TestPytestAndPath:
    def test_test_command_runs_generated_tests(self, shop, cli_runner):
        result = _ok(cli_runner(["test", "loja_vendas_clear"]))
        assert "passed" in result["stdout"]

    def test_test_command_fails_loud(self, shop, cli_runner):
        test_file = shop / "jobs" / "loja_vendas_clear" / "tests" / "test_steps.py"
        test_file.write_text(test_file.read_text(encoding="utf-8") + "\n\ndef test_quebra():\n    assert False\n", encoding="utf-8")
        result = cli_runner(["test", "loja_vendas_clear"])
        assert result["returncode"] == 1 and "1 failed" in result["stdout"]

    def test_path_by_date(self, shop, cli_runner):
        result = _ok(cli_runner(["path", "Pedido", "--date", "2026-01-31"]))
        assert "Pedido (raw) · SaveByDate · container datalake" in result["stdout"]
        assert "raw/pedido/2026/01/2026.01.31/pedido.csv" in result["stdout"]

    def test_path_errors(self, shop, cli_runner):
        assert cli_runner(["path", "Pedido"])["returncode"] == 2
        unknown = cli_runner(["path", "Pedid", "--date", "2026-01-01"])
        assert unknown["returncode"] == 2 and "Você quis dizer 'Pedido'?" in unknown["stderr"]
        assert cli_runner(["path", "Pedido", "--date", "31/01/2026"])["returncode"] == 2


# ---------------------------------------------------------------------------
# doctor e upgrade
# ---------------------------------------------------------------------------
class TestDoctorAndUpgrade:
    def test_doctor_never_prints_secret_values(self, shop, cli_runner, monkeypatch):
        pytest.importorskip("azure.storage.blob")  # sem o SDK o doctor falha de propósito; o job de integração tem
        monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", "AccountKey=segredo-que-nao-pode-vazar")
        result = _ok(cli_runner(["doctor", "--json"]))
        assert "segredo-que-nao-pode-vazar" not in result["stdout"] + result["stderr"]
        assert MASK_KEY not in result["stdout"] + result["stderr"]
        data = _json(result)["data"]
        assert data["env"]["AZURE_STORAGE_CONNECTION_STRING"] is True
        assert data["libs"] == [{"name": "shop", "path": str((shop / "shop").resolve()), "template_version": TEMPLATE_VERSION}]

    def test_doctor_short_mask_key_is_a_problem(self, temp_workspace, cli_runner, monkeypatch):
        monkeypatch.setenv("DATA_MASK_KEY", "curta")
        assert cli_runner(["doctor"])["returncode"] == 1

    @staticmethod
    def _age(path: Path, version: str = "1.9.0", relative: str = "") -> None:
        """Simula um arquivo base gerado por uma versão antiga, sem edição à mão (hash do conteúdo atual)."""
        body = path.read_text(encoding="utf-8").split("\n", 1)[1] + "# antigo\n"
        relative = relative or read_stamp(path)[0]
        path.write_text(f"# daedaluspy-template: {relative} v{version} sha256:{content_digest(body)}\n{body}",
                        encoding="utf-8")

    def test_upgrade_dry_run_writes_nothing_and_shows_diff(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "upg"]))
        base = temp_workspace / "upg" / "data" / "base" / "entity.py"
        self._age(base)
        (temp_workspace / "upg" / "governance" / "masks.py").unlink()
        before = base.read_text(encoding="utf-8")
        result = _ok(cli_runner(["upgrade", "--dry-run"]))
        assert "atualizar  data/base/entity.py" in result["stdout"] and f"v1.9.0 → v{TEMPLATE_VERSION}" in result["stdout"]
        assert "criar      governance/masks.py" in result["stdout"]
        assert "--- a/data/base/entity.py" in result["stdout"] and "-# antigo" in result["stdout"]
        assert base.read_text(encoding="utf-8") == before
        assert not (temp_workspace / "upg" / "governance" / "masks.py").exists()

    def test_upgrade_updates_pristine_and_refuses_edited(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "upg"]))
        lib = temp_workspace / "upg"
        base = lib / "data" / "base" / "entity.py"
        self._age(base)
        storage = lib / "data" / "base" / "columns.py"
        storage.write_text(storage.read_text(encoding="utf-8") + "# editado à mão\n", encoding="utf-8")
        masks = lib / "governance" / "masks.py"
        masks.write_text("# base 1.x sem carimbo\n", encoding="utf-8")
        domains = lib / "governance" / "domains.py"
        domains.write_text("# da empresa\n", encoding="utf-8")
        aged = base.read_text(encoding="utf-8")

        refused = cli_runner(["upgrade", "upg", "--json"])
        assert refused["returncode"] == 1
        envelope = _json(refused)
        assert envelope["errors"][0]["code"] == "UPGRADE_EDITED"
        assert sorted(envelope["data"]["refused"]) == ["upg/data/base/columns.py", "upg/governance/masks.py"]
        assert base.read_text(encoding="utf-8") == aged  # nada gravado quando algo é recusado
        text = cli_runner(["upgrade"])
        assert text["returncode"] == 1 and "+# editado à mão" not in text["stdout"]
        assert "-# editado à mão" in text["stdout"] and "upgrade --force" in text["stderr"]

        _ok(cli_runner(["upgrade", "--force"]))
        for path, relative in ((base, "data/base/entity.py"), (storage, "data/base/columns.py"), (masks, "governance/masks.py")):
            assert read_stamp(path) == (relative, TEMPLATE_VERSION)
        assert domains.read_text(encoding="utf-8") == "# da empresa\n"

    def test_upgrade_up_to_date_is_nothing_to_do(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "upg"]))
        before = {p: p.read_bytes() for p in (temp_workspace / "upg").rglob("*.py")}
        result = _ok(cli_runner(["upgrade", "upg"]))
        assert "nada a fazer" in result["stdout"]
        assert {p: p.read_bytes() for p in (temp_workspace / "upg").rglob("*.py")} == before

    def test_upgrade_accepts_pristine_2_0_0_stamp_without_hash(self, temp_workspace, cli_runner):
        from daedaluspy.generators.released import RELEASED_DIGESTS
        from daedaluspy.generators.render import Stamp
        from daedaluspy.generators.upgrade import is_pristine
        from daedaluspy.lib_template import OBSOLETE_FILES

        assert set(RELEASED_DIGESTS["2.0.0"]) <= set(MANAGED_FILES) | set(OBSOLETE_FILES)
        assert not is_pristine("data/base.py", "# x\nconteúdo editado\n", Stamp("data/base.py", "2.0.0"))
        assert not is_pristine("data/base.py", "# x\nqualquer\n", Stamp("data/base.py", "1.0.0"))

    def test_upgrade_removes_obsolete_file_and_fixes_company_imports(self, temp_workspace, cli_runner):
        """governance/base.py virou types.py: o upgrade apaga o velho intacto e ajusta só o import dos arquivos da empresa."""
        _ok(cli_runner(["create-lib", "upg"]))
        governance = temp_workspace / "upg" / "governance"
        old = governance / "base.py"
        old.write_text((governance / "types.py").read_text(encoding="utf-8"), encoding="utf-8")
        self._age(old)
        domains = governance / "domains.py"
        domains.write_text(domains.read_text(encoding="utf-8").replace("from .types import ", "from .base import "),
                           encoding="utf-8")
        (governance / "terms.py").write_text("# glossário antigo\n", encoding="utf-8")
        result = _ok(cli_runner(["upgrade", "upg"]))
        assert "apagar     governance/base.py" in result["stdout"]
        assert "ajustar    governance/domains.py" in result["stdout"]
        assert "aviso      governance/terms.py" in result["stdout"]
        assert not old.exists() and (governance / "terms.py").exists()
        assert "from .types import " in domains.read_text(encoding="utf-8")

    def test_upgrade_turns_pipeline_base_py_into_base_folder(self, shop, cli_runner):
        """O base.py único do pipeline vira a pasta base/: o upgrade cria os arquivos e apaga o velho intacto."""
        pipeline = shop / "jobs" / "loja_vendas_clear"
        old = pipeline / "base.py"
        old.write_text((pipeline / "base" / "flow.py").read_text(encoding="utf-8"), encoding="utf-8")
        self._age(old, relative="base.py")
        shutil.rmtree(pipeline / "base")
        result = _ok(cli_runner(["upgrade"]))
        assert "criar      base/config.py" in result["stdout"] and "apagar     base.py" in result["stdout"]
        assert not old.exists()
        assert read_stamp(pipeline / "base" / "flow.py") == ("base/flow.py", TEMPLATE_VERSION)
        assert "from .base import " in (pipeline / "config.py").read_text(encoding="utf-8")

    def test_upgrade_refuses_to_delete_edited_pipeline_base_py(self, shop, cli_runner):
        old = shop / "jobs" / "loja_vendas_clear" / "base.py"
        old.write_text("# daedaluspy-template: base.py v2.0.0 sha256:00\neditado = True\n", encoding="utf-8")
        result = cli_runner(["upgrade"])
        assert result["returncode"] == 1 and "recusado   base.py" in result["stdout"]
        assert old.exists()

    def test_upgrade_refuses_to_delete_edited_obsolete_file(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "upg"]))
        old = temp_workspace / "upg" / "governance" / "base.py"
        old.write_text("# daedaluspy-template: governance/base.py v2.0.0 sha256:00\neditado = True\n", encoding="utf-8")
        result = cli_runner(["upgrade", "upg"])
        assert result["returncode"] == 1 and "recusado   governance/base.py" in result["stdout"]
        assert old.exists()
        _ok(cli_runner(["upgrade", "upg", "--force"]))
        assert not old.exists()

    def test_upgrade_unknown_lib_suggests(self, temp_workspace, cli_runner):
        _ok(cli_runner(["create-lib", "upg"]))
        result = cli_runner(["upgrade", "ugp"])
        assert result["returncode"] == 2 and "Você quis dizer 'upg'?" in result["stderr"]

    def test_upgrade_without_lib(self, temp_workspace, cli_runner):
        assert cli_runner(["upgrade"])["returncode"] == 1


class TestRender:
    def test_missing_variable_is_an_error(self):
        with pytest.raises(DaedalusError, match="falta a variável"):
            render("step.py.tmpl", step="X")

    def test_unknown_template(self):
        with pytest.raises(DaedalusError, match="não existe"):
            render("nao_existe.tmpl")

    def test_braces_need_no_escaping(self):
        code = render("service/db_service.py.tmpl", **ServiceGenerator.template_values(ServiceNames("Pg")))
        assert 'sql.SQL("SELECT {} FROM {}")' in code
        compile(code, "pg_service.py", "exec")


def test_step_with_the_same_class_in_two_tiers_and_quotes(temp_workspace, cli_runner):
    """O teste gerado importa a fonte com o apelido do config, e a descrição não quebra o steps.py."""
    import ast

    for command in (["create-lib", "duo"],
                    ["create-data", "Pedido", "--tier", "raw", "--cloud", "azure", "--columns", "id:int"],
                    ["create-data", "Pedido", "--tier", "clear", "--cloud", "azure", "--columns", "id:int"],
                    ["create-pipeline", "duo", "Pedido", "--tier", "clear", "--sources", "pedidos=Pedido:raw", "--output", "jobs"]):
        assert cli_runner(command)["returncode"] == 0
    step = ["create-step", "duo_pedido_clear", "Limpa", "--reads", "pedidos", "--description"]
    refused = cli_runner([*step, 'Tira os "cancelados"'])
    assert refused["returncode"] == 2 and "aspas no fim" in refused["stdout"] + refused["stderr"]
    assert cli_runner([*step, 'Tira os "cancelados" do dia'])["returncode"] == 0
    folder = temp_workspace / "jobs" / "duo_pedido_clear"
    ast.parse((folder / "steps.py").read_text(encoding="utf-8"))
    written = "".join(p.read_text(encoding="utf-8") for p in (folder / "tests").rglob("*limpa*.py"))
    assert "from duo.data.raw.pedido import Pedido as PedidoRaw" in written
    reserved = cli_runner(["create-pipeline", "duo", "Pedido", "--tier", "clear", "--sources", "target=Pedido:raw", "--output", "x"])
    assert reserved["returncode"] == 2


def test_source_name_the_generated_code_uses_is_refused():
    """A fonte vira atributo do config e do step: um nome já usado deixava o pipeline ou o teste dele quebrado."""
    from daedaluspy._validation import DaedalusError
    from daedaluspy.generators.pipeline import RESERVED_SOURCE_NAMES, parse_sources
    from daedaluspy.pipeline_template.base import PipelineConfig, ProcessStep

    config = PipelineConfig.__dataclass_fields__ if hasattr(PipelineConfig, "__dataclass_fields__") else {}
    used = {name for owner in (ProcessStep, PipelineConfig) for name in dir(owner) if not name.startswith("_")} | set(config)
    assert used - RESERVED_SOURCE_NAMES == set()
    for name in ("data", "self", "description", "validate"):
        with pytest.raises(DaedalusError) as refused:
            parse_sources([f"{name}=PedidoVenda:raw"], "clear")
        assert refused.value.exit_code == 2


def test_create_step_with_a_repeated_source_and_a_taken_name(shop, cli_runner):
    _ok(cli_runner(["create-step", "loja_vendas_clear", "Confere", "--reads", "pedidos", "pedidos,,pedidos"]))
    code = (shop / "jobs" / "loja_vendas_clear" / "steps.py").read_text(encoding="utf-8")
    compile(code, "steps.py", "exec")
    assert "def __init__(self, pedidos: Source) -> None:" in code
    for name in ("Vendas", "PipelineData"):
        assert cli_runner(["create-step", "loja_vendas_clear", name])["returncode"] == 2
