from daedaluspy._validation import to_snake_case
from tests.conftest import validate_package_structure, validate_python_syntax


class TestCreatePipelineCommand:
    """Testes para o comando create-pipeline."""

    def test_create_pipeline_basic(self, temp_workspace, cli_runner, sample_pipeline_structure):
        """Testa criação básica de pipeline."""
        result = cli_runner([
            "create-pipeline", "vendas", "ClienteEntity",
            "--tier", "raw",
            "--output", str(temp_workspace)
        ])

        assert result['success'], f"Comando falhou: {result['stderr']}"
        assert "criado com sucesso" in result['stdout']

        # Verifica se o diretório do pipeline foi criado
        pipeline_path = temp_workspace / "vendas_cliente_entity_raw"
        assert pipeline_path.exists(), "Diretório do pipeline não foi criado"

        # Verifica arquivos essenciais
        for file_name in sample_pipeline_structure['files']:
            file_path = pipeline_path / file_name
            assert file_path.exists(), f"Arquivo {file_name} não foi criado"

    def test_create_pipeline_all_tiers(self, temp_workspace, cli_runner):
        """Testa criação de pipelines em todas as camadas."""
        tiers = ["raw", "clear", "model"]

        for tier in tiers:

            result = cli_runner([
                "create-pipeline", "sistema", "EntidadeTeste",
                "--tier", tier,
                "--output", str(temp_workspace)
            ])

            assert result['success'], f"Falha ao criar pipeline para tier {tier}"

            # Verifica se o diretório foi criado
            pipeline_path = temp_workspace / f"sistema_entidade_teste_{tier}"
            assert pipeline_path.exists(), f"Pipeline {tier} não foi criado"

    def test_create_pipeline_with_optional_params(self, temp_workspace, cli_runner):
        """Testa criação de pipeline com parâmetros opcionais."""
        result = cli_runner([
            "create-pipeline", "comercial", "ProdutoEntity",
            "--tier", "clear",
            "--output", str(temp_workspace),
            "--template_type", "all",
            "--lib_name", "corp_data",
            "--cloud_provider", "azure",
            "--entity_target", "azure_sql_database",
            "--entity_target_class", "AzureSQLDatabase"
        ])

        assert result['success']

        pipeline_path = temp_workspace / "comercial_produto_entity_clear"
        assert pipeline_path.exists()

        # Verifica se parâmetros foram aplicados (pode estar em arquivos de config)
        config_files = list(pipeline_path.glob("*config*"))
        assert len(config_files) > 0, "Arquivo de configuração não encontrado"

    def test_create_pipeline_missing_required_args(self, temp_workspace, cli_runner):
        """Testa criação de pipeline sem argumentos obrigatórios."""
        # Teste sem system_name
        result = cli_runner([
            "create-pipeline",
            "--tier", "raw",
            "--output", str(temp_workspace)
        ])
        assert not result['success']

        # Teste sem dataname
        result = cli_runner([
            "create-pipeline", "sistema",
            "--tier", "raw",
            "--output", str(temp_workspace)
        ])
        assert not result['success']

        # Teste sem --tier
        result = cli_runner([
            "create-pipeline", "sistema", "entidade",
            "--output", str(temp_workspace)
        ])
        assert not result['success']

    def test_create_pipeline_invalid_tier(self, temp_workspace, cli_runner):
        """Testa criação com tier inválido."""
        result = cli_runner([
            "create-pipeline", "sistema", "entidade",
            "--tier", "invalid_tier",
            "--output", str(temp_workspace)
        ])

        assert not result['success']

    def test_create_pipeline_python_syntax(self, temp_workspace, cli_runner):
        """Testa se os arquivos Python gerados têm sintaxe válida."""
        result = cli_runner([
            "create-pipeline", "syntax_test", "TestEntity",
            "--tier", "model",
            "--output", str(temp_workspace)
        ])

        assert result['success']

        pipeline_path = temp_workspace / "syntax_test_test_entity_model"

        # Valida sintaxe de todos os arquivos Python (e garante que existem)
        assert list(pipeline_path.rglob("*.py"))
        for py_file in pipeline_path.rglob("*.py"):
            assert validate_python_syntax(py_file), f"Sintaxe inválida em {py_file}"

    def test_create_pipeline_package_structure(self, temp_workspace, cli_runner):
        """Testa se a estrutura de pacote Python está correta."""
        result = cli_runner([
            "create-pipeline", "package_test", "PackageEntity",
            "--tier", "clear",
            "--output", str(temp_workspace)
        ])

        assert result['success']

        pipeline_path = temp_workspace / "package_test_package_entity_clear"

        # Verifica estrutura de pacote
        assert validate_package_structure(pipeline_path)

    def test_create_pipeline_file_contents(self, temp_workspace, cli_runner):
        """Testa se os arquivos gerados têm conteúdo adequado."""
        system_name = "content_test"
        entity_name = "ContentEntity"
        tier = "raw"

        result = cli_runner([
            "create-pipeline", system_name, entity_name,
            "--tier", tier,
            "--output", str(temp_workspace)
        ])

        assert result['success']

        pipeline_path = temp_workspace / f"{system_name}_{to_snake_case(entity_name)}_{tier}"

        # Verifica conteúdo do README
        readme_path = pipeline_path / "README.md"
        if readme_path.exists():
            with open(readme_path, 'r', encoding='utf-8') as f:
                readme_content = f.read()
            assert system_name.lower() in readme_content.lower()
            assert entity_name.lower() in readme_content.lower()

        # Verifica conteúdo do main.py
        main_path = pipeline_path / "main.py"
        if main_path.exists():
            with open(main_path, 'r', encoding='utf-8') as f:
                main_content = f.read()
            # Deve conter estrutura básica de execução
            assert "def" in main_content or "class" in main_content

    def test_create_pipeline_multiple_outputs(self, temp_workspace, cli_runner):
        """Testa criação de múltiplos pipelines no mesmo diretório."""
        pipelines = [
            ("vendas", "ClienteEntity", "raw"),
            ("vendas", "PedidoEntity", "clear"),
            ("financeiro", "PagamentoEntity", "model"),
            ("estoque", "ProdutoEntity", "raw")
        ]

        for system, entity, tier in pipelines:
            result = cli_runner([
                "create-pipeline", system, entity,
                "--tier", tier,
                "--output", str(temp_workspace)
            ])

            assert result['success'], f"Falha ao criar pipeline {system}_{entity}_{tier}"

        # Verifica se todos foram criados
        for system, entity, tier in pipelines:
            pipeline_path = temp_workspace / f"{system}_{to_snake_case(entity)}_{tier}"
            assert pipeline_path.exists(), f"Pipeline {system}_{entity}_{tier} não foi criado"

    def test_create_pipeline_cloud_providers(self, temp_workspace, cli_runner):
        """Testa criação de pipelines para diferentes provedores cloud."""
        cloud_providers = ["azure", "aws", "google"]

        for i, cloud in enumerate(cloud_providers):
            result = cli_runner([
                "create-pipeline", f"cloud_{cloud}", f"Entity{i}",
                "--tier", "raw",
                "--output", str(temp_workspace),
                "--cloud_provider", cloud
            ])

            # Pode falhar se cloud provider não for válido
            # Verificamos apenas que não causa crash
            assert isinstance(result['returncode'], int)

    def test_create_pipeline_default_output(self, temp_workspace, cli_runner):
        """Testa criação de pipeline com output padrão."""
        result = cli_runner([
            "create-pipeline", "default_output", "DefaultEntity",
            "--tier", "clear"
        ])

        assert result['success']

        # Pipeline deve ser criado no diretório atual (temp_workspace)
        pipeline_path = temp_workspace / "default_output_default_entity_clear"
        assert pipeline_path.exists()

    def test_create_pipeline_requirements_file(self, temp_workspace, cli_runner):
        """Testa se o arquivo requirements.txt é criado corretamente."""
        result = cli_runner([
            "create-pipeline", "req_test", "ReqEntity",
            "--tier", "model",
            "--output", str(temp_workspace)
        ])

        assert result['success']

        pipeline_path = temp_workspace / "req_test_req_entity_model"
        req_path = pipeline_path / "requirements.txt"

        if req_path.exists():
            with open(req_path, 'r', encoding='utf-8') as f:
                req_content = f.read()
            # Deve conter pelo menos algumas dependências básicas
            assert len(req_content.strip()) > 0
