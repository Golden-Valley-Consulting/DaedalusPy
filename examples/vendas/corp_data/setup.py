#!/usr/bin/env python3
"""Setup da biblioteca corp_data, gerado pelo DaedalusPy."""
from pathlib import Path

from setuptools import find_packages, setup
from setuptools.command.build_py import build_py

PACKAGE = "corp_data"
HERE = Path(__file__).parent


class _BuildPy(build_py):
    """Não empacota o próprio setup.py dentro do pacote."""

    def find_package_modules(self, package, package_dir):
        modules = super().find_package_modules(package, package_dir)
        return [m for m in modules if not (package == PACKAGE and m[1] == "setup")]


def _requirements():
    path = HERE / "requirements.txt"
    if not path.exists():
        return []
    lines = path.read_text(encoding="utf-8").splitlines()
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


readme = HERE / "README.md"

setup(
    name=PACKAGE,
    version='0.1.0',
    author='DaedalusPy User',
    author_email='user@example.com',
    description='Biblioteca de dados corp_data',
    long_description=readme.read_text(encoding="utf-8") if readme.exists() else "",
    long_description_content_type="text/markdown",
    package_dir={PACKAGE: "."},
    packages=[PACKAGE] + [
        f"{PACKAGE}.{name}"
        for name in find_packages(where=".", exclude=("build*", "dist*", "tests*", "*.egg-info"))
    ],
    cmdclass={"build_py": _BuildPy},
    python_requires=">=3.10",
    install_requires=_requirements(),
    classifiers=[
        "Programming Language :: Python :: 3",
        "Operating System :: OS Independent",
        "Topic :: Software Development :: Libraries :: Python Modules",
    ],
)
