"""
Serviço de integração Meuerp: versão fake local, para o exemplo rodar sem rede.

O create-service gerou um cliente HTTP (requests). Aqui ele foi trocado por
dados fixos com a mesma interface: o pipeline usa
``Source.service(MeuerpService, "listar_regioes", model=MeuerpModel)`` e a
conexão ``"meuerp"`` do config.py instancia esta classe. Em produção, troque o
corpo dos métodos pela chamada real à API; o pipeline não muda.
"""
from dataclasses import dataclass
from typing import Dict, List, Optional

from .meuerp_auth import MeuerpAuth

_REGIOES = {
    "Norte": ("AC", "AM", "AP", "PA", "RO", "RR", "TO"),
    "Nordeste": ("AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"),
    "Centro-Oeste": ("DF", "GO", "MS", "MT"),
    "Sudeste": ("ES", "MG", "RJ", "SP"),
    "Sul": ("PR", "RS", "SC"),
}


@dataclass
class MeuerpService:
    """Consultas ao ERP. Sem ``auth``, responde com os dados fixos do exemplo."""

    auth: Optional[MeuerpAuth] = None

    def listar_regioes(self) -> List[Dict[str, str]]:
        """Região de cada UF, um registro por UF (formato do MeuerpModel)."""
        return [{"uf": uf, "regiao": regiao} for regiao, ufs in _REGIOES.items() for uf in ufs]
