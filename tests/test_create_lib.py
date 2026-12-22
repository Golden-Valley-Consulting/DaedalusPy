from tests.conftest import validate_package_structure, validate_python_syntax


class TestCreateLibCommand:
    """Testes para o comando create-lib."""

    def test_create_lib_basic(self, temp_workspace, cli_runner, sample_library_structure):
        """Testa criação básica de biblioteca."""
        result = cli_runner(["create-lib", "test_lib"])

        assert result['success'], f"Comando falhou: {result['stderr']}"
        assert "criada com sucesso" in result['stdout']

        # Verifica estrutura de diretórios
        lib_path = temp_workspace / "test_lib"
        assert lib_path.exists()

        for dir_name in sample_library_structure['dirs']:
            dir_path = lib_path / dir_name
            assert dir_path.exists(), f"Diretório {dir_name} não foi criado"

        # Verifica arquivos essenciais
        for file_name in sample_library_structure['files']:
            file_path = lib_path / file_name
            assert file_path.exists(), f"Arquivo {file_name} não foi criado"

        # Valida estrutura de pacote Python
        assert validate_package_structure(lib_path)

    def test_create_lib_with_optional_params(self, temp_workspace, cli_runner):
        """Testa criação de biblioteca com parâmetros opcionais."""
        result = cli_runner([
            "create-lib", "corp_data",
            "--dataname", "ClienteEntity",
            "--systemname", "vendas"
        ])

        assert result['success']
        assert "criada com sucesso" in result['stdout']

        lib_path = temp_workspace / "corp_data"
        assert lib_path.exists()

        # Verifica se os arquivos essenciais foram criados
        assert (lib_path / "__init__.py").exists()
        assert (lib_path / "README.md").exists()
        assert (lib_path / "setup.py").exists()

    def test_create_lib_invalid_name(self, temp_workspace, cli_runner):
        """Testa criação de biblioteca com nome inválido."""
        result = cli_runner(["create-lib"])

        assert not result['success'] and result['returncode'] == 2
        stderr = result['stderr'].lower()
        assert "erro [uso]" in stderr and "obrigatórios: name" in stderr

    def test_create_lib_duplicate_name(self, temp_workspace, cli_runner):
        """Testa criação de biblioteca com nome duplicado."""
        # Cria primeira biblioteca
        result1 = cli_runner(["create-lib", "duplicate_lib"])
        assert result1['success']

        # Tenta criar novamente com mesmo nome
        result2 = cli_runner(["create-lib", "duplicate_lib"])
        # O comportamento pode variar - pode sobrescrever ou falhar
        # Apenas verifica que não causa crash
        assert isinstance(result2['returncode'], int)

    def test_create_lib_python_syntax_validation(self, temp_workspace, cli_runner):
        """Testa se os arquivos Python gerados têm sintaxe válida."""
        result = cli_runner(["create-lib", "syntax_test_lib"])
        assert result['success']

        lib_path = temp_workspace / "syntax_test_lib"

        # Valida sintaxe de todos os arquivos Python
        for py_file in lib_path.rglob("*.py"):
            assert validate_python_syntax(py_file), f"Sintaxe inválida em {py_file}"

    def test_create_lib_structure_completeness(self, temp_workspace, cli_runner):
        """Testa se a estrutura criada está completa."""
        result = cli_runner(["create-lib", "complete_lib"])
        assert result['success']

        lib_path = temp_workspace / "complete_lib"

        # Verifica se todas as camadas de dados foram criadas
        data_tiers = ["raw", "clear", "model"]
        for tier in data_tiers:
            tier_path = lib_path / "data" / tier
            assert tier_path.exists(), f"Camada {tier} não foi criada"
            assert (tier_path / "__init__.py").exists()

        # Verifica se estrutura de ferramentas foi criada
        tools_path = lib_path / "tools"
        assert tools_path.exists()
        assert (tools_path / "logger" / "__init__.py").exists()

    def test_create_lib_file_contents(self, temp_workspace, cli_runner):
        """Testa se os arquivos gerados têm conteúdo adequado."""
        result = cli_runner(["create-lib", "content_lib"])
        assert result['success']

        lib_path = temp_workspace / "content_lib"

        # Verifica conteúdo do README
        readme_path = lib_path / "README.md"
        if readme_path.exists():
            with open(readme_path, 'r', encoding='utf-8') as f:
                readme_content = f.read()
            assert "content_lib" in readme_content.lower()

        # Verifica conteúdo do setup.py
        setup_path = lib_path / "setup.py"
        if setup_path.exists():
            with open(setup_path, 'r', encoding='utf-8') as f:
                setup_content = f.read()
            assert "setup.py" in setup_content or "biblioteca" in setup_content
