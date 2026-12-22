"""Modelo de dados do serviço Meuerp."""
from dataclasses import asdict, dataclass
from typing import Any, Dict, Optional  # noqa: F401  (Optional fica à mão para campos opcionais)


@dataclass
class MeuerpModel:
    """Um registro devolvido pelo serviço Meuerp."""

    uf: str
    regiao: str

    def to_dict(self) -> Dict[str, Any]:
        """Converte o modelo para um dicionário."""
        return asdict(self)
