# corp_data

Biblioteca de dados gerada pelo DaedalusPy 2.1.0. Tudo que roda mora aqui: produção
não depende do pacote `daedaluspy`.

| Pasta | O que guarda |
|---|---|
| `data/base/` | Base das entidades, um arquivo por tema (gerada; `daedaluspy upgrade` atualiza) |
| `data/raw`, `data/clear`, `data/model` | Entidades por camada (`daedaluspy create-data`) |
| `governance/` | Domínios, finalidades e políticas da empresa (`domains.py`, `purposes.py`, `policies.py`) |
| `config/` | Fábricas de conexão (`AzureConfig.from_env`) e segredos |
| `service/` | Serviços de integração (`daedaluspy create-service`) |

Variáveis de ambiente usadas em dev: `LAKE_LOCAL_ROOT` (lake em disco) e `DATA_MASK_KEY`
(chave do HMAC que mascara dado pessoal em toda leitura).
