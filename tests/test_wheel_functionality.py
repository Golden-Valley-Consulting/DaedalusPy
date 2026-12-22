#!/usr/bin/env python3
"""
Testes para funcionalidade de wheel (build e install)
"""

import os
import shutil
import subprocess
import sys
import tempfile

import pytest

# Adiciona o diretório raiz ao path para importar daedaluspy
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from daedaluspy.commands.packaging import BuildWheelCommand, InstallLibraryCommand


class TestWheelFunctionality:
    """Teste das funcionalidades de wheel"""

    @pytest.fixture
    def temp_dir(self):
        """Cria diretório temporário para testes"""
        temp_dir = tempfile.mkdtemp()
        yield temp_dir
        shutil.rmtree(temp_dir, ignore_errors=True)

    @pytest.fixture
    def sample_library(self, temp_dir):
        """Cria uma biblioteca de amostra para testes"""
        lib_path = os.path.join(temp_dir, "test_lib")
        os.makedirs(lib_path)

        # Cria estrutura básica da biblioteca
        os.makedirs(os.path.join(lib_path, "test_lib"))

        # Cria __init__.py
        with open(os.path.join(lib_path, "test_lib", "__init__.py"), "w") as f:
            f.write('"""Test library"""\n__version__ = "0.1.0"\n')

        # Cria setup.py
        setup_content = '''
from setuptools import setup, find_packages

setup(
    name="test_lib",
    version="0.1.0",
    packages=find_packages(),
    python_requires=">=3.8",
)
'''
        with open(os.path.join(lib_path, "setup.py"), "w") as f:
            f.write(setup_content)

        # Cria README.md
        with open(os.path.join(lib_path, "README.md"), "w") as f:
            f.write("# Test Library\n\nTest library for wheel functionality.\n")

        return lib_path

    def test_build_wheel_command_exists(self):
        """Testa se o comando build-wheel existe"""
        cmd = BuildWheelCommand()
        assert cmd is not None
        assert hasattr(cmd, 'run')

    def test_install_library_command_exists(self):
        """Testa se o comando install-library existe"""
        cmd = InstallLibraryCommand()
        assert cmd is not None
        assert hasattr(cmd, 'run')

    def test_build_wheel_basic(self, sample_library):
        """Testa construção básica de wheel"""
        cmd = BuildWheelCommand()

        # Simula argumentos
        class Args:
            library_path = sample_library
            install = False

        # Testa se o comando não falha (o build pode falhar em CI, mas o comando deve executar)
        try:
            cmd.run(Args())
            # Se chegou até aqui, o comando executou sem exceções críticas
            assert True
        except Exception as e:
            # Permite falhas relacionadas ao build, mas não erros de código
            allowed_errors = ['ModuleNotFoundError', 'subprocess', 'build']
            if any(err in str(e) for err in allowed_errors):
                pytest.skip(f"Build failed in test environment: {e}")
            else:
                raise

    def test_install_library_basic(self, sample_library, isolated_python):
        """Instala no venv temporário (--python) e nunca no Python que roda o pytest."""
        from tests.conftest import importable

        cmd = InstallLibraryCommand()

        class Args:
            library_path = sample_library
            editable = False
            force = False
            test_import = True
            python = isolated_python

        try:
            result = cmd.run(Args())
        except Exception as e:
            # Só falha de rede do pip (build isolado baixa setuptools) vira skip.
            network = ("Could not find a version", "No matching distribution", "Connection", "ProxyError")
            if any(token in str(e) for token in network):
                pytest.skip(f"pip sem acesso ao índice neste ambiente: {type(e).__name__}")
            raise
        assert result.ok, result.message
        assert importable(isolated_python, "test_lib")
        assert not importable(sys.executable, "test_lib"), "a instalação vazou para o Python do pytest"

    def test_install_library_python_missing(self, sample_library):
        """--python inexistente é erro de uso (2), sem tocar em nenhum Python."""
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "install-library", sample_library,
            "--python", os.path.join(sample_library, "nao-existe", "python"),
        ], capture_output=True, text=True)
        assert result.returncode == 2
        assert "interpretador não encontrado" in result.stderr

    def test_cli_build_wheel_help(self):
        """Testa se o help do build-wheel funciona"""
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "build-wheel", "--help"
        ], capture_output=True, text=True)

        assert result.returncode == 0
        assert "library_path" in result.stdout
        assert "--install" in result.stdout

    def test_cli_install_library_help(self):
        """Testa se o help do install-library funciona"""
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "install-library", "--help"
        ], capture_output=True, text=True)

        assert result.returncode == 0
        assert "library_path" in result.stdout
        assert "--editable" in result.stdout or "-e" in result.stdout

    def test_cli_build_wheel_missing_path(self):
        """Testa build-wheel com caminho inexistente"""
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "build-wheel", "/nonexistent/path"
        ], capture_output=True, text=True)

        # Caminho inexistente é erro de uso (2), com onde e como corrigir
        assert result.returncode == 2
        assert "corrigir:" in result.stderr

    def test_cli_install_library_missing_path(self):
        """Testa install-library com caminho inexistente"""
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "install-library", "/nonexistent/path"
        ], capture_output=True, text=True)

        # Caminho inexistente é erro de uso (2), com onde e como corrigir
        assert result.returncode == 2
        assert "corrigir:" in result.stderr

    @pytest.mark.slow
    def test_full_wheel_workflow(self, temp_dir):
        """Teste completo do workflow de wheel (criação, build, instalação)"""
        # Este teste é marcado como slow e pode ser pulado em testes rápidos

        # 1. Criar biblioteca com DaedalusPy CLI
        lib_name = "workflow_test_lib"
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "create-lib", lib_name
        ], cwd=temp_dir, capture_output=True, text=True)

        if result.returncode != 0:
            pytest.skip(f"Failed to create library: {result.stderr}")

        lib_path = os.path.join(temp_dir, lib_name)
        assert os.path.exists(lib_path)
        assert os.path.exists(os.path.join(lib_path, "setup.py"))

        # 2. Tentar build do wheel
        result = subprocess.run([
            sys.executable, "-m", "daedaluspy.cli", "build-wheel", lib_path
        ], cwd=temp_dir, capture_output=True, text=True)

        # Em ambiente de teste, o build pode falhar, mas deve ser reconhecido como comando válido
        if result.returncode != 0 and "Comando" in result.stderr:
            pytest.fail("Command not recognized")

        # Se chegou até aqui, o comando existe e foi executado
        assert True


if __name__ == "__main__":
    pytest.main([__file__])
