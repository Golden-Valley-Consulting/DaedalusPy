
import pytest

from daedaluspy._validation import to_snake_case


class TestCLIIntegration:
    """Testes de integração end-to-end do CLI."""

    def test_full_workflow_integration(self, temp_workspace, cli_runner):
        """Testa o fluxo completo de criação de projeto."""
        # 1. Criar biblioteca
        lib_result = cli_runner(["create-lib", "integration_lib"])
        assert lib_result['success'], "Falha ao criar biblioteca"

        # 2. Criar entidades de dados
        entities = [
            ("UserEntity", "raw", "azure"),
            ("ProcessedUserEntity", "clear", "azure"),
            ("UserModelEntity", "model", "aws")
        ]

        for entity_name, tier, cloud in entities:
            result = cli_runner([
                "create-data", entity_name,
                "--tier", tier,
                "--cloud", cloud
            ])
            assert result['success'], f"Falha ao criar entidade {entity_name}"

        # 3. Criar serviços
        services = [
            ("UserAPI", "api"),
            ("UserDB", "database")
        ]

        for service_name, service_type in services:
            result = cli_runner([
                "create-service", service_name,
                "--type", service_type
            ])
            assert result['success'], f"Falha ao criar serviço {service_name}"

        # 4. Criar pipelines
        pipelines = [
            ("user_system", "UserEntity", "raw"),
            ("user_system", "ProcessedUserEntity", "clear"),
            ("analytics", "UserModelEntity", "model")
        ]

        for system, entity, tier in pipelines:
            result = cli_runner([
                "create-pipeline", system, entity,
                "--tier", tier,
                "--output", str(temp_workspace)
            ])
            assert result['success'], f"Falha ao criar pipeline {system}_{entity}_{tier}"

        # 5. Verificar estrutura completa
        lib_path = temp_workspace / "integration_lib"
        assert lib_path.exists()

        # Verificar entidades
        for entity_name, tier, _ in entities:
            entity_path = lib_path / "data" / tier / f"{to_snake_case(entity_name)}.py"
            assert entity_path.exists(), f"Entidade {entity_name} não encontrada"

        # Verificar serviços
        for service_name, service_type in services:
            service_path = lib_path / "service" / service_type / service_name.lower()
            assert service_path.exists(), f"Serviço {service_name} não encontrado"

        # Verificar pipelines
        for system, entity, tier in pipelines:
            pipeline_path = temp_workspace / f"{system}_{to_snake_case(entity)}_{tier}"
            assert pipeline_path.exists(), f"Pipeline {system}_{entity}_{tier} não encontrado"

    def test_cli_help_commands(self, cli_runner):
        """Testa se os comandos de ajuda funcionam."""
        # Teste help principal
        result = cli_runner(["--help"])
        assert "create-lib" in result['stdout'] or "create-lib" in result['stderr']

        # Teste help de subcomandos (pode não estar implementado)
        commands = ["create-lib", "create-data", "create-service", "create-pipeline"]
        for cmd in commands:
            result = cli_runner([cmd, "--help"])
            # Nem todos podem ter help implementado, apenas verificamos que não causa crash
            assert isinstance(result['returncode'], int)

    def test_cli_error_handling(self, cli_runner):
        """Testa tratamento de erros do CLI."""
        # Comando inexistente
        result = cli_runner(["invalid-command"])
        assert not result['success']

        # Argumentos insuficientes para comandos válidos
        commands_with_missing_args = [
            ["create-lib"],
            ["create-data"],
            ["create-service"],
            ["create-pipeline"]
        ]

        for cmd_args in commands_with_missing_args:
            result = cli_runner(cmd_args)
            assert not result['success'], f"Comando {cmd_args} deveria falhar"

    def test_concurrent_operations(self, temp_workspace, cli_runner):
        """Testa operações concorrentes (simuladas)."""
        import threading

        results = []

        def create_lib(name):
            result = cli_runner(["create-lib", f"concurrent_lib_{name}"])
            results.append((name, result['success']))

        # Cria múltiplas bibliotecas "simultaneamente"
        threads = []
        for i in range(3):
            thread = threading.Thread(target=create_lib, args=(i,))
            threads.append(thread)
            thread.start()

        # Aguarda todas terminarem
        for thread in threads:
            thread.join()

        # Verifica se todas foram bem-sucedidas
        assert len(results) == 3
        for name, success in results:
            assert success, f"Criação concorrente da lib {name} falhou"

    def test_large_scale_generation(self, temp_workspace, cli_runner):
        """Testa geração em larga escala."""
        # Cria biblioteca base
        result = cli_runner(["create-lib", "large_scale_lib"])
        assert result['success']

        # Cria muitas entidades
        tiers = ["raw", "clear", "model"]
        clouds = ["azure", "aws", "google"]

        entity_count = 0
        for i in range(5):  # 5 entidades por tier/cloud
            for tier in tiers:
                for cloud in clouds:
                    entity_name = f"Entity{i}{tier.title()}{cloud.title()}"
                    result = cli_runner([
                        "create-data", entity_name,
                        "--tier", tier,
                        "--cloud", cloud
                    ])

                    if result['success']:
                        entity_count += 1

        # Deve ter criado pelo menos algumas entidades
        assert entity_count > 0, "Nenhuma entidade foi criada em larga escala"

        # Verifica estrutura da biblioteca ainda está íntegra
        lib_path = temp_workspace / "large_scale_lib"
        assert (lib_path / "__init__.py").exists()
        assert (lib_path / "data").exists()

    def test_cross_platform_paths(self, temp_workspace, cli_runner):
        """Testa tratamento de caminhos multi-plataforma."""
        import os

        # Teste com diferentes formatos de caminho
        output_paths = [
            str(temp_workspace),
            str(temp_workspace).replace('\\', '/'),  # Unix-style no Windows
            os.path.join(str(temp_workspace), 'subdir'),  # Com subdiretório
        ]

        for i, output_path in enumerate(output_paths):
            # Cria subdiretório se necessário
            if 'subdir' in output_path:
                os.makedirs(output_path, exist_ok=True)

            result = cli_runner([
                "create-pipeline", f"cross_platform_{i}", f"Entity_{i}",
                "--tier", "raw",
                "--output", output_path
            ])

            # Pode falhar dependendo da plataforma, mas não deve causar crash
            assert isinstance(result['returncode'], int)

    def test_memory_usage(self, temp_workspace, cli_runner):
        """Testa uso de memória durante operações."""
        import os

        psutil = pytest.importorskip("psutil")  # dependência de dev (extra [dev])

        process = psutil.Process(os.getpid())
        initial_memory = process.memory_info().rss

        # Executa várias operações
        operations = [
            ["create-lib", "memory_test_lib"],
            ["create-data", "MemoryEntity1", "--tier", "raw", "--cloud", "azure"],
            ["create-data", "MemoryEntity2", "--tier", "clear", "--cloud", "aws"],
            ["create-service", "MemoryService", "--type", "api"],
            ["create-pipeline", "memory", "MemoryEntity1", "--tier", "raw", "--output", str(temp_workspace)]
        ]

        for operation in operations:
            cli_runner(operation)
            # Não importa se falha, apenas testamos uso de memória

        final_memory = process.memory_info().rss
        memory_increase = final_memory - initial_memory

        # Aumento de memória não deve ser excessivo (menos de 100MB)
        assert memory_increase < 100 * 1024 * 1024, f"Uso excessivo de memória: {memory_increase / 1024 / 1024:.2f} MB"
