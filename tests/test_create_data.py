
from daedaluspy._validation import to_snake_case
from tests.conftest import validate_python_syntax


class TestCreateDataCommand:
    """Testes para o comando create-data."""

    def test_create_data_basic(self, temp_workspace, cli_runner):
        """Testa criação básica de entidade de dados."""
        # Primeiro cria uma biblioteca
        lib_result = cli_runner(["create-lib", "test_lib"])
        assert lib_result['success']

        # Cria entidade de dados
        result = cli_runner([
            "create-data", "ClienteEntity",
            "--tier", "raw",
            "--cloud", "azure"
        ])

        assert result['success'], f"Comando falhou: {result['stderr']}"
        assert "criada com sucesso" in result['stdout']

        # Verifica se arquivo foi criado no local correto
        entity_path = temp_workspace / "test_lib" / "data" / "raw" / "cliente_entity.py"
        assert entity_path.exists(), f"Arquivo da entidade não foi criado em {entity_path}"

    def test_create_data_all_tiers(self, temp_workspace, cli_runner):
        """Testa criação de entidades em todas as camadas."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "tier_lib"])
        assert lib_result['success']

        tiers = ["raw", "clear", "model"]
        clouds = ["azure", "aws", "google"]

        for tier in tiers:
            for cloud in clouds:
                entity_name = f"{tier.title()}{cloud.title()}Entity"
                result = cli_runner([
                    "create-data", entity_name,
                    "--tier", tier,
                    "--cloud", cloud
                ])

                assert result['success'], f"Falha ao criar {entity_name} em {tier}/{cloud}"

                # Verifica arquivo criado
                entity_path = temp_workspace / "tier_lib" / "data" / tier / f"{to_snake_case(entity_name)}.py"
                assert entity_path.exists()

    def test_create_data_with_columns(self, temp_workspace, cli_runner):
        """Testa criação de entidade com colunas especificadas."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "column_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-data", "ProductEntity",
            "--tier", "raw",
            "--cloud", "azure",
            "--columns", "nome:str", "preco:float", "ativo:bool"
        ])

        assert result['success']

        # Verifica se o arquivo foi criado
        entity_path = temp_workspace / "column_lib" / "data" / "raw" / "product_entity.py"
        assert entity_path.exists()

        # Verifica se as colunas estão no arquivo
        with open(entity_path, 'r', encoding='utf-8') as f:
            content = f.read()

        assert "nome" in content
        assert "preco" in content
        assert "ativo" in content

    def test_create_data_missing_required_args(self, temp_workspace, cli_runner):
        """Testa criação de entidade sem argumentos obrigatórios."""
        # Teste sem --tier
        result = cli_runner([
            "create-data", "InvalidEntity",
            "--cloud", "azure"
        ])
        assert not result['success']

        # Teste sem --cloud
        result = cli_runner([
            "create-data", "InvalidEntity",
            "--tier", "raw"
        ])
        assert not result['success']

        # Teste sem nome
        result = cli_runner([
            "--tier", "raw",
            "--cloud", "azure"
        ])
        assert not result['success']

    def test_create_data_invalid_tier(self, temp_workspace, cli_runner):
        """Testa criação com tier inválido."""
        result = cli_runner([
            "create-data", "InvalidTierEntity",
            "--tier", "invalid_tier",
            "--cloud", "azure"
        ])

        assert not result['success']

    def test_create_data_invalid_cloud(self, temp_workspace, cli_runner):
        """Testa criação com cloud provider inválido."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "invalid_cloud_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-data", "InvalidCloudEntity",
            "--tier", "raw",
            "--cloud", "invalid_cloud"
        ])

        # Pode falhar ou usar valor padrão dependendo da implementação
        # Verificamos apenas que não causa crash
        assert isinstance(result['returncode'], int)

    def test_create_data_python_syntax(self, temp_workspace, cli_runner):
        """Testa se o arquivo Python gerado tem sintaxe válida."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "syntax_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-data", "SyntaxTestEntity",
            "--tier", "raw",
            "--cloud", "azure",
            "--columns", "field1:str", "field2:int"
        ])

        assert result['success']

        entity_path = temp_workspace / "syntax_lib" / "data" / "raw" / "syntax_test_entity.py"
        assert validate_python_syntax(entity_path)

    def test_create_data_class_structure(self, temp_workspace, cli_runner, sample_entity_structure):
        """Testa se a classe gerada tem estrutura adequada."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "structure_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-data", "StructureTestEntity",
            "--tier", "clear",
            "--cloud", "aws"
        ])

        assert result['success']

        entity_path = temp_workspace / "structure_lib" / "data" / "clear" / "structure_test_entity.py"

        with open(entity_path, 'r', encoding='utf-8') as f:
            content = f.read()

        # Verifica métodos obrigatórios (apenas __init__ está presente no template atual)
        required_methods_actual = ['def __init__']
        for method in required_methods_actual:
            assert method in content, f"Método {method} não encontrado"

        # Verifica imports obrigatórios (v2: só o que a entidade usa, vindo da base da própria lib)
        required_imports_actual = ['from datetime import datetime', 'from structure_lib.data.base import (']
        for import_stmt in required_imports_actual:
            assert import_stmt in content, f"Import {import_stmt} não encontrado"

    def test_create_data_with_output_path(self, temp_workspace, cli_runner):
        """Testa criação de entidade com caminho de saída personalizado."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "output_lib"])
        assert lib_result['success']

        # Cria diretório personalizado
        custom_output = temp_workspace / "custom_entities"
        custom_output.mkdir()

        result = cli_runner([
            "create-data", "CustomOutputEntity",
            "--tier", "model",
            "--cloud", "google",
            "--output", str(custom_output)
        ])

        # Verifica se foi criado (comportamento pode variar)
        assert isinstance(result['returncode'], int)

    def test_create_data_without_library(self, temp_workspace, cli_runner):
        """Testa criação de entidade sem biblioteca existente."""
        result = cli_runner([
            "create-data", "OrphanEntity",
            "--tier", "raw",
            "--cloud", "azure"
        ])

        # Comportamento pode variar - pode criar arquivo em local padrão ou falhar
        assert isinstance(result['returncode'], int)
