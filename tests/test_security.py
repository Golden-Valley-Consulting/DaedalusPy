"""Testes de regressão dos achados de segurança da auditoria (SEC-01, SEC-02, SEC-04, SEC-05)."""
import pytest

from daedaluspy.generators.render import render
from daedaluspy.generators.service import ServiceGenerator
from daedaluspy.lib_template.tools.text import ServiceNames
from tests.conftest import validate_python_syntax


class TestNoOverwrite:
    """SEC-01: nada fora da pasta da lib é tocado, e nada é sobrescrito sem --force."""

    def test_create_lib_does_not_touch_current_directory(self, temp_workspace, cli_runner):
        for name in ("README.md", "setup.py", ".gitignore", "requirements.txt"):
            (temp_workspace / name).write_text("original", encoding="utf-8")

        result = cli_runner(["create-lib", "safe_lib"])

        assert result["success"], result["stderr"]
        for name in ("README.md", "setup.py", ".gitignore", "requirements.txt"):
            assert (temp_workspace / name).read_text(encoding="utf-8") == "original"
            assert (temp_workspace / "safe_lib" / name).exists()

    def test_create_lib_refuses_existing_dir_without_force(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "dup_lib"])["success"]
        readme = temp_workspace / "dup_lib" / "README.md"
        readme.write_text("editado", encoding="utf-8")

        result = cli_runner(["create-lib", "dup_lib"])
        assert not result["success"]
        assert "--force" in result["stderr"]
        assert readme.read_text(encoding="utf-8") == "editado"

        # --force regrava só a base gerenciada; README, setup.py e governança são da empresa (AUD-05)
        base = temp_workspace / "dup_lib" / "data" / "base" / "entity.py"
        base.write_text("editado", encoding="utf-8")
        assert cli_runner(["create-lib", "dup_lib", "--force"])["success"]
        assert readme.read_text(encoding="utf-8") == "editado"
        assert base.read_text(encoding="utf-8") != "editado"

    def test_create_data_refuses_existing_entity(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "ent_lib"])["success"]
        args = ["create-data", "Cliente", "--tier", "raw", "--cloud", "azure"]
        assert cli_runner(args)["success"]
        assert not cli_runner(args)["success"]
        assert cli_runner(args + ["--force"])["success"]

    def test_create_pipeline_refuses_existing_files(self, temp_workspace, cli_runner):
        args = ["create-pipeline", "vendas", "Cliente", "--tier", "raw", "--output", str(temp_workspace)]
        assert cli_runner(args)["success"]
        assert not cli_runner(args)["success"]
        assert cli_runner(args + ["--force"])["success"]


class TestInputValidation:
    """SEC-04: nomes viram caminhos e código, então precisam ser identificadores válidos."""

    @pytest.mark.parametrize("name", ["../escaped", "a/b", "class", "1lib", "lib-name", "x\nimport os", ""])
    def test_create_lib_rejects_invalid_names(self, temp_workspace, cli_runner, name):
        result = cli_runner(["create-lib", name])
        assert not result["success"]
        assert not (temp_workspace.parent / "escaped").exists()

    def test_create_data_rejects_code_in_name(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "val_lib"])["success"]
        result = cli_runner(["create-data", "X:\n    pass", "--tier", "raw", "--cloud", "azure"])
        assert not result["success"]

    def test_create_data_rejects_code_in_columns(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "col_lib"])["success"]
        result = cli_runner([
            "create-data", "Ok", "--tier", "raw", "--cloud", "azure",
            "--columns", "a='\nimport os#",
        ])
        assert not result["success"]

    def test_columns_with_types_generate_valid_python(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "typed_lib"])["success"]
        result = cli_runner([
            "create-data", "Produto", "--tier", "raw", "--cloud", "azure",
            "--columns", "nome:str,idade:int", "ativo:bool",
        ])
        assert result["success"], result["stderr"]
        entity = temp_workspace / "typed_lib" / "data" / "raw" / "produto.py"
        content = entity.read_text(encoding="utf-8")
        # v2: Columns tipadas; o nome da coluna entra só como literal de texto
        assert 'NOME = Column("nome", str' in content and 'IDADE = Column("idade", int)' in content
        assert validate_python_syntax(entity)

    def test_invalid_models_json_fails_loudly(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "json_lib"])["success"]
        result = cli_runner(["create-service", "Api", "--type", "api", "--models", "{bad"])
        assert not result["success"]
        assert "JSON" in result["stderr"]

    def test_create_lib_with_dataname_generates_real_entity(self, temp_workspace, cli_runner):
        """Antes o erro era engolido e a entidade virava um arquivo só com comentário."""
        result = cli_runner(["create-lib", "full_lib", "--dataname", "Cliente", "--systemname", "vendas"])
        assert result["success"], result["stderr"]
        entity = (temp_workspace / "full_lib" / "data" / "raw" / "cliente.py").read_text(encoding="utf-8")
        assert "class Cliente(BaseEntity)" in entity
        service = temp_workspace / "full_lib" / "service" / "api" / "vendas" / "vendas_service.py"
        assert "class VendasService" in service.read_text(encoding="utf-8")


class TestSqlTemplate:
    """SEC-02: identificadores via psycopg2.sql, valores sempre como parâmetros."""

    def test_db_service_template_composes_identifiers(self):
        code = render("service/db_service.py.tmpl", **ServiceGenerator.template_values(ServiceNames("Pg")))
        compile(code, "pg_service.py", "exec")
        assert "from psycopg2 import sql" in code
        assert "sql.Identifier" in code
        assert 'f"SELECT' not in code and 'f"INSERT' not in code
        assert 'f"UPDATE' not in code and 'f"DELETE' not in code


class TestApiAuthTemplate:
    """A chave da API não sai em texto aberto."""

    def test_base_url_must_be_https(self):
        values = ServiceGenerator.template_values(ServiceNames("Erp"))
        namespace: dict = {"__name__": "erp_auth"}
        exec(compile(render("service/api_auth.py.tmpl", **values), "erp_auth.py", "exec"), namespace)
        auth = namespace[values["auth_class"]]
        assert auth("https://api.example.com", "k").base_url
        for url in ("http://api.example.com", "api.example.com", ""):
            with pytest.raises(ValueError, match="https"):
                auth(url, "k")
        assert auth("http://erp.interno", "k", allow_http=True).allow_http


class TestExitCodes:
    """SEC-05: erro tem que sair com código diferente de zero."""

    def test_build_wheel_missing_path_fails(self, temp_workspace, cli_runner):
        assert not cli_runner(["build-wheel", "nao_existe"])["success"]

    def test_install_library_missing_path_fails(self, temp_workspace, cli_runner):
        assert not cli_runner(["install-library", "nao_existe"])["success"]


class TestNamingConvention:
    """Padrão forçado: arquivo da entidade em snake_case, classe em PascalCase (nunca corrigido sozinho)."""

    @pytest.mark.parametrize(
        "given, module, cls",
        [
            ("PedidoVenda", "pedido_venda", "PedidoVenda"),
            ("UserAPI", "user_api", "UserAPI"),
            ("Cliente", "cliente", "Cliente"),
        ],
    )
    def test_entity_file_and_class_names(self, temp_workspace, cli_runner, given, module, cls):
        assert cli_runner(["create-lib", "nome_lib"])["success"]
        result = cli_runner(["create-data", given, "--tier", "raw", "--cloud", "azure"])
        assert result["success"], result["stderr"]
        entity = temp_workspace / "nome_lib" / "data" / "raw" / f"{module}.py"
        assert entity.exists()
        assert f"class {cls}(BaseEntity)" in entity.read_text(encoding="utf-8")

    @pytest.mark.parametrize("given, suggestion", [("pedido_venda", "PedidoVenda"), ("pedidoVenda", "PedidoVenda")])
    def test_non_pascal_class_name_is_refused_with_suggestion(self, temp_workspace, cli_runner, given, suggestion):
        assert cli_runner(["create-lib", "nome_lib"])["success"]
        result = cli_runner(["create-data", given, "--tier", "raw", "--cloud", "azure"])
        assert result["returncode"] == 2
        assert f"Você quis dizer '{suggestion}'?" in result["stderr"]
        assert not (temp_workspace / "nome_lib" / "data" / "raw" / "pedido_venda.py").exists()

    def test_pipeline_imports_snake_case_module(self, temp_workspace, cli_runner):
        assert cli_runner(["create-lib", "pipe_lib"])["success"]
        assert cli_runner(["create-data", "PedidoVenda", "--tier", "clear", "--cloud", "azure"])["success"]
        result = cli_runner(["create-pipeline", "vendas", "PedidoVenda", "--tier", "clear", "--output", "."])
        assert result["success"], result["stderr"]
        config = (temp_workspace / "vendas_pedido_venda_clear" / "config.py").read_text(encoding="utf-8")
        assert "from pipe_lib.data.clear.pedido_venda import PedidoVenda" in config
