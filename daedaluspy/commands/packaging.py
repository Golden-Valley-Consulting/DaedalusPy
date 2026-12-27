"""Comandos de empacotamento: build-wheel e install-library."""
import argparse
import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, List, Optional

from daedaluspy._validation import EXIT_USAGE, DaedalusError, did_you_mean, scrub, validate_identifier
from daedaluspy.commands.base import Command, CommandResult, arg


def library_path(raw_path: Any, command: str = "build-wheel") -> Path:
    """Pasta da lib com ``setup.py`` ou ``pyproject.toml``. Caminho errado é erro de uso (exit 2)."""
    lib_path = Path(raw_path).resolve()
    if not lib_path.is_dir():
        nearby = sorted(p.name for p in lib_path.parent.iterdir() if p.is_dir() and (p / "setup.py").is_file()) \
            if lib_path.parent.is_dir() else []
        raise DaedalusError(
            f"Biblioteca não encontrada em {lib_path}.{did_you_mean(lib_path.name, nearby, 'Libs aqui')}",
            exit_code=EXIT_USAGE, where=str(lib_path), code="LIB_PATH_MISSING",
            fix=f"daedaluspy {command} <pasta da lib com setup.py>, ex.: daedaluspy {command} corp_data",
            not_done="Nada foi construído nem instalado.",
        )
    if not (lib_path / "setup.py").exists() and not (lib_path / "pyproject.toml").exists():
        raise DaedalusError(
            f"{lib_path.name} não tem setup.py nem pyproject.toml.", exit_code=EXIT_USAGE, where=str(lib_path),
            code="LIB_NOT_PACKAGE", fix="aponte a pasta criada pelo daedaluspy create-lib (ela tem setup.py)",
            not_done="Nada foi construído nem instalado.",
        )
    return lib_path


PYTHON_HELP = "Python onde instalar (ex.: .venv/bin/python); padrão: o Python que roda o daedaluspy"


def target_python(args: Any) -> str:
    """Interpretador que recebe a instalação: ``--python`` (um venv) ou o que roda o daedaluspy."""
    value = arg(args, "python")
    if not value:
        return sys.executable
    path = Path(value)
    if not path.is_file():
        raise DaedalusError(f"--python {value}: interpretador não encontrado.", exit_code=2,
                            fix="aponte o python de um venv, ex.: --python .venv/bin/python")
    return str(path)


def pip_install(targets: List[Path], force: bool = False, editable: bool = False, python: Optional[str] = None) -> None:
    cmd = [python or sys.executable, "-m", "pip", "install"]
    if editable:
        cmd.append("-e")
    cmd.extend(str(t) for t in targets)
    if force:
        cmd.append("--force-reinstall")
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise DaedalusError(f"Erro na instalação:\n{scrub(result.stderr.strip())}")


class BuildWheelCommand(Command):
    name = "build-wheel"
    help = "Constrói o wheel da biblioteca"
    examples = (
        "daedaluspy build-wheel corp_data",
        "daedaluspy build-wheel corp_data --install --python .venv/bin/python",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("library_path", help="Caminho para a biblioteca (diretório com setup.py ou pyproject.toml)")
        parser.add_argument("--install", action="store_true", help="Instala o wheel depois de construir")
        parser.add_argument("--python", help=PYTHON_HELP)

    def execute(self, args: Any) -> CommandResult:
        lib_path = library_path(args.library_path, self.name)
        if importlib.util.find_spec("build") is None:
            raise DaedalusError("O pacote 'build' não está instalado. Rode: pip install build")
        shutil.rmtree(lib_path / "build" / "lib", ignore_errors=True)  # sobra de outro build: traria módulo já apagado
        result = subprocess.run(
            [sys.executable, "-m", "build", "--wheel", "--outdir", str(lib_path / "dist"), str(lib_path)],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise DaedalusError(f"Erro ao construir wheel:\n{scrub((result.stderr or result.stdout).strip())}")
        wheels = sorted((lib_path / "dist").glob("*.whl"), key=lambda p: p.stat().st_mtime)
        if not wheels:
            raise DaedalusError("O build terminou, mas nenhum wheel foi encontrado em dist/.")
        wheel = wheels[-1]
        lines = [f"Wheel construído com sucesso: {wheel}"]
        if arg(args, "install", False):
            pip_install([wheel], force=True, python=target_python(args))
            lines.append("Wheel instalado com sucesso.")
        return CommandResult(message="\n".join(lines), data={"wheel": str(wheel), "installed": bool(arg(args, "install"))})


class InstallLibraryCommand(Command):
    name = "install-library"
    help = "Instala uma biblioteca local (wheel de dist/ ou a pasta)"
    examples = (
        "daedaluspy install-library corp_data --test-import",
    )

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("library_path", help="Caminho para a biblioteca (diretório com setup.py ou pyproject.toml)")
        parser.add_argument("--editable", "-e", action="store_true", help="Instalação editável (desenvolvimento)")
        parser.add_argument("--force", action="store_true", help="Força reinstalação")
        parser.add_argument("--test-import", dest="test_import", action="store_true",
                            help="Importa a lib depois de instalar")
        parser.add_argument("--python", help=PYTHON_HELP)

    def execute(self, args: Any) -> CommandResult:
        lib_path = library_path(args.library_path, self.name)
        python = target_python(args)
        editable = arg(args, "editable", False)
        if editable:
            pip_install([lib_path], force=arg(args, "force", False), editable=True, python=python)
        else:
            wheels = sorted((lib_path / "dist").glob("*.whl"), key=lambda p: p.stat().st_mtime)
            pip_install([wheels[-1] if wheels else lib_path], force=arg(args, "force", False), python=python)
        mode = "editável" if editable else "normal"
        lines = [f"Biblioteca instalada com sucesso ({mode}): {lib_path.name}"]
        if arg(args, "test_import", False):
            self._test_import(lib_path, python)
            lines.append(f"Importação de '{lib_path.name}' bem-sucedida.")
        return CommandResult(message="\n".join(lines), data={"library": lib_path.name, "mode": mode})

    @staticmethod
    def _test_import(lib_path: Path, python: Optional[str] = None) -> None:
        lib_name = validate_identifier(lib_path.name.lower().replace("-", "_"), "Nome do pacote")
        result = subprocess.run(
            [python or sys.executable, "-c", "import importlib, sys; importlib.import_module(sys.argv[1])", lib_name],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise DaedalusError(f"Falha ao importar '{lib_name}':\n{scrub(result.stderr.strip())}")


COMMANDS = (BuildWheelCommand, InstallLibraryCommand)


def register(subparsers: Any) -> None:
    for command in COMMANDS:
        command.register(subparsers)
