"""
Gerador de serviço de integração (``daedaluspy create-service``).

Escreve ``<lib>/service/<tipo>/<nome>/`` com auth, service e models. O
serviço de banco compõe SQL com ``psycopg2.sql`` (identificadores escapados,
valores sempre como parâmetros).
"""
import re
from pathlib import Path
from typing import Dict, List, Optional, Set

from daedaluspy._validation import (
    did_you_mean,
    find_library,
    usage,
    validate_class_name,
    validate_identifier,
    validate_type_annotation,
)
from daedaluspy.generators.render import render, write_all
from daedaluspy.lib_template.tools.text import ServiceNames

SERVICE_TYPES = ("api", "database")
_TEMPLATES = {
    "api": ("service/api_auth.py.tmpl", "service/api_service.py.tmpl"),
    "database": ("service/db_auth.py.tmpl", "service/db_service.py.tmpl"),
}
# tipo do --models → como ele se escreve; os genéricos (Optional[str], list[int]) saem como vieram
MODEL_TYPES = {"str": "str", "int": "int", "float": "float", "bool": "bool", "date": "date", "datetime": "datetime",
               "decimal": "Decimal"}
_GENERIC = ("Optional", "Dict", "Any", "list", "dict", "None")
_WORD = re.compile(r"[A-Za-z_]\w*")


def _type_of(field: Dict) -> str:
    return str(field.get("type") or "str").replace("List[", "list[")


def _written(match: "re.Match[str]") -> str:
    return match[0] if match[0] in _GENERIC else MODEL_TYPES[match[0].lower()]


class ServiceGenerator:
    """Gera auth, service e models de uma integração."""

    def __init__(
        self,
        service_name: str,
        service_type: str,
        models: Optional[List[Dict]] = None,
        output_path: Optional[Path] = None,
        lib: Optional[str] = None,
        lib_dir: Optional[Path] = None,
        force: bool = False,
    ):
        if service_type not in SERVICE_TYPES:
            raise usage(f"Tipo de serviço '{service_type}' inválido.{did_you_mean(service_type, SERVICE_TYPES, 'Tipos')}",
                        "--type", "--type api|database", "SERVICE_TYPE_INVALID")
        self.service_name = validate_class_name(service_name, "Nome do serviço")  # vira classe: <Nome>Service
        self.service_type = service_type
        self.models = self._validate_models(models or [])
        self.output_path = Path(output_path) if output_path else None
        self.lib = lib
        self.lib_dir = Path(lib_dir) if lib_dir else None
        self.force = force

    @staticmethod
    def _validate_models(models: List[Dict]) -> List[Dict]:
        seen: Set[str] = set()
        for model in models:
            if not isinstance(model, dict):
                raise usage(f"Campo de modelo inválido: {model!r}.", "--models", "--models id:int nome:str",
                            "MODEL_INVALID")
            validate_identifier(model.get("name"), "Nome do campo do modelo")
            if model["name"] in seen:
                raise usage(f"Campo repetido no modelo: '{model['name']}'.", "--models", "declare cada campo uma vez",
                            "MODEL_INVALID")
            seen.add(model["name"])
            validate_type_annotation(_type_of(model), f"Tipo do campo '{model['name']}'")
            unknown = next((w for w in _WORD.findall(_type_of(model)) if w not in _GENERIC and w.lower() not in MODEL_TYPES), None)
            if unknown is not None:
                raise usage(f"Tipo '{unknown}' do campo '{model['name']}' não suportado."
                            f"{did_you_mean(unknown, MODEL_TYPES, 'Tipos')}", "--models",
                            f"--models {model['name']}:<{'|'.join(MODEL_TYPES)}>", "MODEL_TYPE_INVALID")
            default = model.get("default")
            if default is not None and not isinstance(default, (str, int, float, bool)):
                raise usage(f"Valor padrão inválido para '{model['name']}': use texto, número ou booleano.",
                            "--models", '--models \'{"name": "ativo", "type": "bool", "default": true}\'',
                            "MODEL_DEFAULT_INVALID")
        return models

    def _model_columns(self) -> str:
        if not self.models:
            return "id: int\n    name: str = \"\""
        lines = []
        for field in sorted(self.models, key=lambda f: f.get("default") is not None):  # com valor padrão, depois
            line = f"{field['name']}: {_WORD.sub(_written, _type_of(field))}"
            if field.get("default") is not None:
                line += f" = {field['default']!r}"
            lines.append(line)
        return "\n    ".join(lines)

    def _model_imports(self) -> str:
        """Os imports da biblioteca padrão que os tipos dos campos pedem."""
        used = {word.lower() for field in self.models for word in _WORD.findall(_type_of(field))}
        dates = ", ".join(sorted(used & {"date", "datetime"}))
        return (f"from datetime import {dates}\n" if dates else "") + ("from decimal import Decimal\n" if "decimal" in used else "")

    @property
    def names(self) -> ServiceNames:
        """Classes e módulos do serviço: a mesma regra que a lib usa nas mensagens (``tools/text.py``)."""
        return ServiceNames(self.service_name)

    def output_dir(self) -> Path:
        lower = self.names.lower
        if self.output_path:
            return self.output_path / lower
        lib_dir = self.lib_dir.resolve() if self.lib_dir else find_library(self.lib)
        return lib_dir / "service" / self.service_type / lower

    @staticmethod
    def template_values(names: ServiceNames) -> Dict[str, str]:
        """As variáveis dos templates de serviço: os nomes de ``ServiceNames``, nunca montados no template."""
        return {"service": names.base, "service_class": names.service_class, "auth_class": names.auth_class,
                "model_class": names.model_class, "auth_module": names.auth_module}

    def files(self) -> Dict[Path, str]:
        names = self.names
        auth_tmpl, service_tmpl = _TEMPLATES[self.service_type]
        out = self.output_dir()
        values = self.template_values(names)
        return {
            out / "__init__.py": f'"""Serviço {names.base} ({self.service_type})."""\n',
            out / f"{names.auth_module}.py": render(auth_tmpl, **values),
            out / f"{names.service_module}.py": render(service_tmpl, **values),
            out / f"{names.models_module}.py": render("service/models.py.tmpl", **values, columns=self._model_columns(),
                                                       type_imports=self._model_imports()),
        }

    def all_files(self) -> Dict[Path, str]:
        """Os arquivos do serviço e os ``__init__.py`` dos pacotes que faltam: o que o ``generate`` grava."""
        files = self.files()
        out = self.output_dir()
        if not self.output_path:
            for package in (out.parent.parent, out.parent):
                init = package / "__init__.py"
                if not init.exists():
                    files[init] = f'"""Serviços ({package.name})."""\n'
        return files

    def generate(self) -> Path:
        """Escreve o serviço; confere todos os arquivos antes de escrever o primeiro."""
        files = self.all_files()
        out = self.output_dir()
        write_all({p: c for p, c in files.items() if p.parent == out}, force=self.force)
        write_all({p: c for p, c in files.items() if p.parent != out}, force=True)
        return out
