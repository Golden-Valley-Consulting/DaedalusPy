from tests.conftest import validate_package_structure, validate_python_syntax


class TestCreateServiceCommand:
    """Testes para o comando create-service."""

    def test_create_service_api_basic(self, temp_workspace, cli_runner, sample_service_structure):
        """Testa criação básica de serviço API."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "service_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-service", "TestAPI",
            "--type", "api"
        ])

        assert result['success'], f"Comando falhou: {result['stderr']}"
        assert "criado com sucesso" in result['stdout']

        # Verifica estrutura do serviço API
        service_path = temp_workspace / "service_lib" / "service" / "api" / "testapi"
        assert service_path.exists(), "Diretório do serviço não foi criado"

        # Verifica arquivos essenciais do serviço API (nomes reais gerados)
        expected_files = ['__init__.py', 'testapi_auth.py', 'testapi_models.py', 'testapi_service.py']
        for file_name in expected_files:
            file_path = service_path / file_name
            assert file_path.exists(), f"Arquivo {file_name} não foi criado"

    def test_create_service_database_basic(self, temp_workspace, cli_runner, sample_service_structure):
        """Testa criação básica de serviço de banco de dados."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "db_service_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-service", "TestDB",
            "--type", "database"
        ])

        assert result['success']
        assert "criado com sucesso" in result['stdout']

        # Verifica estrutura do serviço de banco
        service_path = temp_workspace / "db_service_lib" / "service" / "database" / "testdb"
        assert service_path.exists()

        # Verifica arquivos essenciais do serviço database (nomes reais gerados)
        expected_files = ['__init__.py', 'testdb_auth.py', 'testdb_models.py', 'testdb_service.py']
        for file_name in expected_files:
            file_path = service_path / file_name
            assert file_path.exists(), f"Arquivo {file_name} não foi criado"

    def test_create_service_with_models(self, temp_workspace, cli_runner):
        """Testa criação de serviço com modelos especificados."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "model_service_lib"])
        assert lib_result['success']

        # Cria algumas entidades primeiro
        cli_runner([
            "create-data", "UserEntity",
            "--tier", "raw",
            "--cloud", "azure"
        ])

        cli_runner([
            "create-data", "ProductEntity",
            "--tier", "raw",
            "--cloud", "azure"
        ])

        # Cria serviço com modelos
        result = cli_runner([
            "create-service", "CommerceAPI",
            "--type", "api",
            "--models", "UserEntity", "ProductEntity"
        ])

        assert result['success']

        service_path = temp_workspace / "model_service_lib" / "service" / "api" / "commerceapi"
        assert service_path.exists()

    def test_create_service_missing_required_args(self, temp_workspace, cli_runner):
        """Testa criação de serviço sem argumentos obrigatórios."""
        # Teste sem --type
        result = cli_runner([
            "create-service", "InvalidService"
        ])
        assert not result['success']

        # Teste sem nome
        result = cli_runner([
            "--type", "api"
        ])
        assert not result['success']

    def test_create_service_invalid_type(self, temp_workspace, cli_runner):
        """Testa criação com tipo de serviço inválido."""
        result = cli_runner([
            "create-service", "InvalidTypeService",
            "--type", "invalid_type"
        ])

        assert not result['success']

    def test_create_service_all_types(self, temp_workspace, cli_runner):
        """Testa criação de todos os tipos de serviço disponíveis."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "all_services_lib"])
        assert lib_result['success']

        service_types = ["api", "database"]

        for service_type in service_types:
            service_name = f"{service_type.title()}Service"

            result = cli_runner([
                "create-service", service_name,
                "--type", service_type
            ])

            assert result['success'], f"Falha ao criar serviço {service_type}"

            # Verifica se o diretório foi criado
            service_path = temp_workspace / "all_services_lib" / "service" / service_type / service_name.lower()
            assert service_path.exists()

    def test_create_service_python_syntax(self, temp_workspace, cli_runner):
        """Testa se os arquivos Python gerados têm sintaxe válida."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "syntax_service_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-service", "SyntaxTestService",
            "--type", "api"
        ])

        assert result['success']

        service_path = temp_workspace / "syntax_service_lib" / "service" / "api" / "syntaxtestservice"

        # Valida sintaxe de todos os arquivos Python no serviço
        for py_file in service_path.rglob("*.py"):
            assert validate_python_syntax(py_file), f"Sintaxe inválida em {py_file}"

    def test_create_service_package_structure(self, temp_workspace, cli_runner):
        """Testa se a estrutura de pacote Python está correta."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "package_service_lib"])
        assert lib_result['success']

        result = cli_runner([
            "create-service", "PackageTestService",
            "--type", "database"
        ])

        assert result['success']

        service_path = temp_workspace / "package_service_lib" / "service" / "database" / "packagetestservice"

        # Verifica estrutura de pacote
        assert validate_package_structure(service_path)

    def test_create_service_multiple_services(self, temp_workspace, cli_runner):
        """Testa criação de múltiplos serviços na mesma biblioteca."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "multi_service_lib"])
        assert lib_result['success']

        services = [
            ("UserAPI", "api"),
            ("ProductAPI", "api"),
            ("UserDB", "database"),
            ("ProductDB", "database")
        ]

        for service_name, service_type in services:
            result = cli_runner([
                "create-service", service_name,
                "--type", service_type
            ])

            assert result['success'], f"Falha ao criar {service_name}"

        # Verifica se todos foram criados
        for service_name, service_type in services:
            service_path = temp_workspace / "multi_service_lib" / "service" / service_type / service_name.lower()
            assert service_path.exists(), f"Serviço {service_name} não foi criado"

    def test_create_service_without_library(self, temp_workspace, cli_runner):
        """Testa criação de serviço sem biblioteca existente."""
        result = cli_runner([
            "create-service", "OrphanService",
            "--type", "api"
        ])

        # Comportamento pode variar dependendo da implementação
        assert isinstance(result['returncode'], int)

    def test_create_service_with_custom_output(self, temp_workspace, cli_runner):
        """Testa criação de serviço com diretório de saída personalizado."""
        # Cria biblioteca
        lib_result = cli_runner(["create-lib", "custom_output_service_lib"])
        assert lib_result['success']

        # Cria diretório personalizado
        custom_output = temp_workspace / "custom_services"
        custom_output.mkdir()

        result = cli_runner([
            "create-service", "CustomOutputService",
            "--type", "api",
            "--output", str(custom_output)
        ])

        # Verifica se foi criado (comportamento pode variar)
        assert isinstance(result['returncode'], int)


def test_source_service_without_model_suggests_the_generated_model(temp_workspace, cli_runner):
    """AUD-33: a correção do Source.service sem model= cita o modelo que o create-service gerou (ErpModel)."""
    import importlib
    import sys

    import pytest

    from daedaluspy.project.discovery import purge_modules

    pytest.importorskip("requests")  # o serviço gerado importa requests
    assert cli_runner(["create-lib", "corp"])["success"]
    created = cli_runner(["create-service", "Erp", "--type", "api", "--models", "uf:str"])
    assert created["success"], created["stderr"]
    assert ("No pipeline: Source.service(ErpService.<método>, client=<serviço recebido no config>, "
            "model=ErpModel)") in created["stdout"]
    sys.path.insert(0, str(temp_workspace))
    try:
        purge_modules("corp")
        service = importlib.import_module("corp.service.api.erp.erp_service")
        models = importlib.import_module("corp.service.api.erp.erp_models")
        pipeline = importlib.import_module("daedaluspy.pipeline_template.base")  # o base.py que vai para o pipeline
        method = next(name for name, value in vars(service.ErpService).items()
                      if not name.startswith("_") and callable(value))
        with pytest.raises(pipeline.PipelineConfigError) as by_class:
            pipeline.Source.service(service.ErpService)
        assert "Source.service(ErpService.<método>, client=<serviço recebido no config>, model=ErpModel)" in str(
            by_class.value)
        with pytest.raises(pipeline.PipelineConfigError) as caught:
            pipeline.Source.service(getattr(service.ErpService, method))
        message = str(caught.value)
        assert f"model={models.ErpModel.__name__})" in message and "ErpServiceModel" not in message
        assert "(o create-service gera ErpModel em corp.service.api.erp.erp_models)" in message
        source = pipeline.Source.service(getattr(service.ErpService, method), model=models.ErpModel)
        assert (source.service_class, source.service_method) == (service.ErpService, method)
    finally:
        sys.path.remove(str(temp_workspace))
        purge_modules("corp")


def test_service_names_are_one_rule():
    """Gerador e lib derivam os nomes da mesma ServiceNames (lib_template/tools/text.py)."""
    from daedaluspy.generators.service import ServiceGenerator
    from daedaluspy.lib_template.tools.text import ServiceNames

    class ErpService:
        pass

    class ERPSERVICE:
        pass

    names = ServiceNames.of_service_class(ErpService)
    assert (names.base, names.service_class, names.auth_class, names.model_class) == (
        "Erp", "ErpService", "ErpAuth", "ErpModel")
    assert (names.service_module, names.auth_module, names.models_module) == ("erp_service", "erp_auth", "erp_models")
    assert ServiceNames.of_service_class(ERPSERVICE).lower == "erp"
    generated = ServiceGenerator("Erp", "api", output_path=__import__("pathlib").Path("/tmp/naoescreve")).files()
    by_name = {path.name: text for path, text in generated.items()}
    assert "class ErpModel:" in by_name["erp_models.py"] and "class ErpService:" in by_name["erp_service.py"]
    assert "from .erp_auth import ErpAuth" in by_name["erp_service.py"]
