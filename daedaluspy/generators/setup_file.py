"""
Geração do ``setup.py`` das bibliotecas criadas pelo DaedalusPy.

A biblioteca usa layout plano: ``<lib>/`` é ao mesmo tempo a raiz do projeto
(setup.py, README.md, requirements.txt) e o pacote Python ``<lib>``. O setup.py
gerado mapeia o pacote para o próprio diretório e não empacota o setup.py.

O texto mora em ``templates/lib/setup.py.tmpl`` (``string.Template``, como os outros
templates pequenos): as chaves do código Python ficam como estão, sem escape.
"""
from pathlib import Path
from typing import List, Optional, Union

from daedaluspy._validation import validate_identifier, write_file
from daedaluspy.generators.render import render

SETUP_TEMPLATE = "lib/setup.py.tmpl"

MANIFEST_TEMPLATE = "include README.md\ninclude requirements.txt\n"


def render_setup_py(
    lib_name: str,
    version: str = "0.1.0",
    author: str = "DaedalusPy User",
    email: str = "user@example.com",
    description: str = "A data engineering library",
    python_requires: str = "3.10",
) -> str:
    validate_identifier(lib_name, "Nome da biblioteca")
    return render(  # versão, autor, e-mail e descrição entram como literal Python (repr)
        SETUP_TEMPLATE,
        lib_name=lib_name,
        version=repr(version),
        author=repr(author),
        email=repr(email),
        description=repr(description),
        python_requires=python_requires,
    )


def generate_setup_file(
    lib_dir: Union[str, Path],
    version: str = "0.1.0",
    author: str = "DaedalusPy User",
    email: str = "user@example.com",
    description: Optional[str] = None,
    force: bool = False,
) -> List[Path]:
    """Escreve setup.py e MANIFEST.in dentro de ``lib_dir``."""
    lib_dir = Path(lib_dir)
    lib_name = lib_dir.name
    description = description or f"Uma biblioteca de engenharia de dados: {lib_name}"
    return [
        write_file(lib_dir / "setup.py", render_setup_py(lib_name, version, author, email, description), force=force),
        write_file(lib_dir / "MANIFEST.in", MANIFEST_TEMPLATE, force=force),
    ]
