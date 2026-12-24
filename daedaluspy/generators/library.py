"""
Gerador da biblioteca de dados (``daedaluspy create-lib``).

A lib nasce em ``<base_dir>/<nome>/`` e nada fora dessa pasta é tocado. Os
arquivos base vêm de ``daedaluspy/lib_template`` com o carimbo de versão na
linha 1 (inclusive o logger em ``tools/logger``); os arquivos de governança da
empresa (domínios, finalidades, glossário, organização, políticas) são gerados
uma vez, sem carimbo.
"""
from pathlib import Path
from typing import Any, Dict, List, Optional

from daedaluspy import __version__
from daedaluspy._validation import (
    NOTHING_CREATED,
    DaedalusError,
    ensure_within,
    to_pascal_case,
    validate_identifier,
)
from daedaluspy.generators.plan import PRESERVE, FileChange, plan_files
from daedaluspy.generators.render import lib_template_source, render, require_current_base, stamped, write_all
from daedaluspy.generators.setup_file import MANIFEST_TEMPLATE, render_setup_py
from daedaluspy.lib_template import MANAGED_FILES, SEED_FILES

# Pacotes da lib que só precisam de um __init__.py com docstring.
_PACKAGES = {
    "__init__.py": "Biblioteca de dados {lib}, gerada pelo DaedalusPy {version}.",
    "data/raw/__init__.py": "Entidades da camada raw: o dado como chegou da origem.",
    "data/clear/__init__.py": "Entidades da camada clear: dado limpo, tipado e em Parquet.",
    "data/model/__init__.py": "Entidades da camada model: dado pronto para consumo.",
    "service/__init__.py": "Serviços de integração com os sistemas de origem.",
    "tests/__init__.py": "Testes da biblioteca {lib}.",
    "tests/data/__init__.py": "Testes das entidades (gerados pelo create-data).",
}


PRESERVED = "da empresa (--force não regrava)"


class LibraryGenerator:
    """Cria a estrutura completa de uma biblioteca de dados em ``<base_dir>/<name>/``."""

    def __init__(
        self,
        name: str,
        data_name: Optional[str] = None,
        system_name: Optional[str] = None,
        base_dir: Optional[Path] = None,
        force: bool = False,
    ):
        self.name = validate_identifier(name, "Nome da biblioteca")
        self.data_name = validate_identifier(data_name, "--dataname") if data_name else None
        self.system_name = validate_identifier(system_name, "--systemname") if system_name else None
        self.base_dir = Path(base_dir or Path.cwd()).resolve()
        self.lib_dir = ensure_within(self.base_dir, self.base_dir / self.name)
        self.force = force
        self.kept: List[Path] = []

    def files(self) -> Dict[Path, str]:
        """Todos os arquivos da lib, já renderizados (caminho → conteúdo)."""
        values = {"lib": self.name, "version": __version__}
        files: Dict[str, str] = {}
        for relative, doc in _PACKAGES.items():
            files[relative] = f'"""{doc.format(**values)}"""\n'
        for relative in MANAGED_FILES:
            files[relative] = stamped(relative)
        for relative in SEED_FILES:
            files[relative] = lib_template_source(relative)
        files["README.md"] = render("lib/README.md.tmpl", **values)
        files["requirements.txt"] = render("lib/requirements.txt.tmpl", **values)
        files[".gitignore"] = render("lib/gitignore.tmpl", **values)
        files["setup.py"] = render_setup_py(
            self.name, description=f"Biblioteca de dados {self.name}", python_requires="3.10"
        )
        files["MANIFEST.in"] = MANIFEST_TEMPLATE
        return {self.lib_dir / relative: content for relative, content in files.items()}

    def all_files(self) -> Dict[Path, str]:
        """A lib e, com ``--dataname``/``--systemname``, a entidade e o serviço: tudo o que o create-lib grava."""
        files = self.files()
        extras: Dict[Path, str] = {}
        if self.data_name:
            extras.update(self._entity_generator(self.data_name).files())
        if self.system_name:
            extras.update(self._service_generator(self.system_name).all_files())
        for path, content in extras.items():
            files.setdefault(path, content)  # o __init__.py com docstring da lib vale mais que o vazio
        return files

    def preserved(self) -> List[Path]:
        """
        Arquivos que já existem e o create-lib nunca regrava, nem com ``--force``: a governança da
        empresa (domains, purposes, policies, terms, organization), entidades, serviços, README,
        setup.py e requirements. Só a base gerenciada (com carimbo) é regenerada; para ela, o
        caminho certo é ``daedaluspy upgrade``.
        """
        return self._preserved(self.all_files())

    def _preserved(self, files: Dict[Path, str]) -> List[Path]:
        managed = {(self.lib_dir / relative).resolve() for relative in MANAGED_FILES}
        return sorted(p for p in files if p.resolve() not in managed and p.exists())

    def plan(self) -> List[FileChange]:
        """O que o create-lib faria com cada arquivo (criar, sobrescrever, inalterado ou preservar)."""
        return self._plan(self.all_files())

    def _plan(self, files: Dict[Path, str]) -> List[FileChange]:
        return plan_files(files, base=self.base_dir, preserve=self._preserved(files), preserve_reason=PRESERVED)

    def refuses(self) -> bool:
        """Sem ``--force``, pasta existente e não vazia é recusada (CRT-02)."""
        return self.lib_dir.exists() and any(self.lib_dir.iterdir()) and not self.force

    def generate(self) -> List[Path]:
        """
        Escreve a lib. Pasta existente e não vazia só com ``force``, e mesmo assim só a base
        gerenciada é regravada: o que ``preserved()`` lista fica como está. Devolve os arquivos da
        lib gerados agora (criados, sobrescritos e inalterados); ``self.kept`` guarda os preservados.
        """
        if self.refuses():
            raise DaedalusError(
                f"A pasta '{self.lib_dir.name}' já existe e não está vazia.", where=str(self.lib_dir),
                code="LIB_EXISTS", not_done=NOTHING_CREATED,
                fix=(f"daedaluspy create-lib {self.name} --dry-run (mostra o que mudaria); --force regenera só a base "
                     f"(a governança da empresa e as entidades ficam); para atualizar a base use daedaluspy upgrade"),
            )
        require_current_base(self.lib_dir, "create-lib")  # só o upgrade ajusta as entidades e os pipelines
        files = self.all_files()
        plan = self._plan(files)
        self.kept = [change.path for change in plan if change.action == PRESERVE]
        write_all({change.path: files[change.path] for change in plan if change.writes}, force=True)
        return [change.path for change in plan if change.action != PRESERVE]

    def _entity_generator(self, data_name: str) -> Any:
        from daedaluspy.generators.entity import EntityGenerator

        return EntityGenerator(classname=data_name, tier="raw", cloud="azure", lib_dir=self.lib_dir, force=True)

    def _service_generator(self, system_name: str) -> Any:
        from daedaluspy.generators.service import ServiceGenerator

        # o nome do sistema (meu_erp) dá o nome da classe do serviço (MeuErp): derivação, não correção
        return ServiceGenerator(to_pascal_case(system_name), "api", lib_dir=self.lib_dir, force=True)
