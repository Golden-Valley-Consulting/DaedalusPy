"""Credenciais da API Meuerp. Carregue os valores de variáveis de ambiente ou de um cofre."""
from dataclasses import dataclass, field
from urllib.parse import urlsplit


@dataclass
class MeuerpAuth:
    """Endereço e chave da API Meuerp. A chave nunca aparece em repr nem em log."""

    base_url: str
    api_key: str = field(repr=False)
    allow_http: bool = False  # True só para API sem TLS na rede interna: a chave vai em texto aberto

    def __post_init__(self) -> None:
        if urlsplit(self.base_url).scheme != "https" and not self.allow_http:
            raise ValueError("base_url precisa começar com https://: em http a chave da API vai em texto aberto.")
