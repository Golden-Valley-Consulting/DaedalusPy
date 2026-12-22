import os
import shutil
import subprocess
import sys
import tempfile
import venv
from pathlib import Path

import pytest

from tests.cli_fixtures import cli_env, shop, shop_model  # noqa: F401  (fixtures dos testes de CLI)

# A suíte roda como ambiente de teste: a chave da máscara pode vir de DATA_MASK_KEY (SEC-07).
# Quem testa produção declara DAEDALUS_ENV=prod no próprio teste.
os.environ.setdefault("DAEDALUS_ENV", "test")


@pytest.fixture
def temp_workspace():
    """Cria um workspace temporário para testes e limpa após o uso."""
    temp_dir = tempfile.mkdtemp()
    original_dir = os.getcwd()
    os.chdir(temp_dir)

    yield Path(temp_dir)

    os.chdir(original_dir)
    shutil.rmtree(temp_dir)


@pytest.fixture(scope="session")
def isolated_python(tmp_path_factory):
    """Python de um venv temporário: testes que instalam pacotes não sujam o Python do pytest.

    O venv enxerga os pacotes do sistema (setuptools, wheel) para não depender de rede,
    mas o que ``pip install`` grava fica só nele e some no fim da sessão.
    """
    root = tmp_path_factory.mktemp("venv-isolado")
    try:
        venv.EnvBuilder(system_site_packages=True, with_pip=True).create(root)
    except (OSError, subprocess.CalledProcessError) as exc:  # pragma: no cover - ambiente sem ensurepip
        pytest.skip(f"não foi possível criar um venv temporário: {type(exc).__name__}")
    python = root / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    assert python.is_file(), python
    return str(python)


def importable(python, module):
    """True se ``module`` importa no interpretador ``python``."""
    probe = subprocess.run([python, "-c", "import importlib, sys; importlib.import_module(sys.argv[1])", module],
                           capture_output=True, text=True)
    return probe.returncode == 0


@pytest.fixture
def cli_runner():
    """Executa o CLI do DaedalusPy no mesmo processo (para medir cobertura)."""
    import contextlib
    import io

    from daedaluspy.cli import main

    def run_command(cmd_args, cwd=None):
        """Executa um comando CLI e retorna o resultado."""
        stdout, stderr = io.StringIO(), io.StringIO()
        original_dir = os.getcwd()
        returncode = 0
        try:
            if cwd:
                os.chdir(cwd)
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                try:
                    main(list(cmd_args))
                except SystemExit as exc:
                    code = exc.code
                    returncode = code if isinstance(code, int) else (0 if code is None else 1)
        finally:
            os.chdir(original_dir)

        return {
            'returncode': returncode,
            'stdout': stdout.getvalue(),
            'stderr': stderr.getvalue(),
            'success': returncode == 0
        }

    return run_command


@pytest.fixture
def sample_library_structure():
    """Estrutura esperada de uma biblioteca padrão."""
    return {
        'dirs': [
            'config',
            'data',
            'data/raw',
            'data/clear',
            'data/model',
            'service',
            'tools',
            'tools/logger'
        ],
        'files': [
            '__init__.py',
            'README.md',
            'setup.py',
            'config/__init__.py',
            'config/config.py',
            'data/__init__.py',
            'data/raw/__init__.py',
            'data/clear/__init__.py',
            'data/model/__init__.py',
            'service/__init__.py',
            'tools/__init__.py',
            'tools/logger/__init__.py'
        ]
    }


@pytest.fixture
def sample_entity_structure():
    """Estrutura esperada de uma entidade de dados."""
    return {
        'required_methods': [
            'def __init__',
            'def validate',
            'def to_dict',
            'def from_dict'
        ],
        'required_imports': [
            'from enum import Enum',
            'from typing import'
        ]
    }


@pytest.fixture
def sample_service_structure():
    """Estrutura esperada de um serviço."""
    return {
        'api_files': [
            '__init__.py',
            'auth_template.py',
            'models_template.py',
            'service_template.py'
        ],
        'database_files': [
            '__init__.py',
            'service_template.py'
        ]
    }


@pytest.fixture
def sample_pipeline_structure():
    """Estrutura esperada de um pipeline."""
    return {
        'files': [
            '__init__.py',
            'config.py',
            'flowbuilder.py',
            'steps.py',
            'main.py',
            'README.md',
            'requirements.txt',
            '.gitignore',
            'tests/__init__.py',
            'tests/test_steps.py',
        ]
    }


def validate_python_syntax(file_path):
    """Valida se um arquivo Python tem sintaxe correta."""
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            compile(f.read(), file_path, 'exec')
        return True
    except SyntaxError:
        return False


def check_file_exists(base_path, relative_path):
    """Verifica se um arquivo existe no caminho especificado."""
    full_path = Path(base_path) / relative_path
    return full_path.exists()


def check_dir_exists(base_path, relative_path):
    """Verifica se um diretório existe no caminho especificado."""
    full_path = Path(base_path) / relative_path
    return full_path.is_dir()


def validate_package_structure(base_path):
    """Valida se a estrutura de pacote Python está correta."""
    base = Path(base_path)

    # Verifica se existe __init__.py na raiz
    if not (base / '__init__.py').exists():
        return False

    # Verifica recursivamente se todos os diretórios têm __init__.py
    for item in base.rglob('*'):
        if item.is_dir():
            # Ignora diretórios especiais
            if item.name.startswith('.') or item.name == '__pycache__':
                continue
            if not (item / '__init__.py').exists():
                return False

    return True


def count_files_with_extension(base_path, extension):
    """Conta arquivos com extensão específica."""
    base = Path(base_path)
    return len(list(base.rglob(f'*.{extension}')))
