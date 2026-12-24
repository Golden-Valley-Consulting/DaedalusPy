# vendas_venda_cliente_clear

Pipeline `vendas_venda_cliente_clear`: monta `VendaCliente` (camada `clear`) a partir das fontes de `config.py`.

| Arquivo | O que guarda |
|---|---|
| `config.py` | `VendaClienteConfig(lake, meuerp, mask_key, logger)`: cada fonte num atributo (`self.pedidos = Source(...)`), o alvo em `self.target`, o logger e as mensagens de sucesso e de erro |
| `steps.py` | Um `ProcessStep` por coisa que o pipeline faz; o step recebe no `__init__` a fonte que lê e registra as próprias métricas com `self.add_metric(...)` |
| `flowbuilder.py` | `VendaClienteFlow(config)`: a ordem dos steps |
| `main.py` | `main(date_reference, lake, meuerp, mask_key, logger)`: recebe tudo pronto de quem chama e devolve o `RunResult` |
| `tests/` | Testes dos steps com `Entidade.fake()` |

```bash
daedaluspy check vendas_venda_cliente_clear                    # plano numerado, sem dado nem credencial
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18     # o CLI monta clientes, chave e logger; grava .daedaluspy/run_results.json
daedaluspy create-step vendas_venda_cliente_clear NomeDoStep    # novo step, já com teste
daedaluspy test --unit vendas_venda_cliente_clear               # testes dos steps (pytest)
daedaluspy test vendas_venda_cliente_clear --date 2026-12-18    # regras de VendaCliente no dado gravado
```

Em produção nada importa `daedaluspy`: com a lib `corp_data` instalada, o notebook ou o job monta o
cliente do lake, a chave da máscara e o logger, e chama o `main`:

```python
from corp_data.config.config import AzureConfig, EnvSource, MaskConfig
from corp_data.service.api.meuerp.meuerp_service import MeuerpService
from corp_data.config.secrets import KeyVaultSecretProvider
from corp_data.tools.logger import BlobStorageDestination, EmailDestination, Logger
from vendas_venda_cliente_clear.main import main

azure = AzureConfig(env_source=EnvSource.SPARK, spark_session=spark)  # AZURE_APP_* do Spark
lake = azure.container_client(account_url="https://<conta>.blob.core.windows.net", container="datalake")
meuerp = MeuerpService()
# dev e testes: EnvSource.DOTENV, env_file_path=".env" · cofre: EnvSource.VAULT, secret_provider=cofre
mask_key = MaskConfig(env_source=EnvSource.SPARK, spark_session=spark).mask_key()
cofre = KeyVaultSecretProvider("https://<cofre>.vault.azure.net")  # o segredo do e-mail de alerta
logger = Logger([
    BlobStorageDestination(lake, prefix="logs/vendas_venda_cliente_clear"),  # todo run: o resumo do run em JSON
    EmailDestination(tenant_id="<tenant>", client_id="<app>", sender_email="<remetente>",
                     recipient_email="<time de dados>", secrets=cofre),  # só em erro
])
result = main("2026-12-18", lake=lake, meuerp=meuerp, mask_key=mask_key, logger=logger)
print(result.format())   # os steps, as métricas de cada um e o resumo
result.summary           # RunSummary: total_steps, successful_steps, failed_steps, rows_read, rows_written, metrics
```

No fim de cada run o flow entrega ao `logger` o resumo (`success_message` ou `error_message` do
config, com o `correlation_id` igual ao `invocation_id` do run_results.json). O e-mail sai só em erro.

Para a linhagem de cada run aparecer no DataHub, no OpenMetadata ou no Marquez, passe também `lineage=`:

```python
from corp_data.tools.lineage import Lineage, LineageEndpoint

lineage = Lineage("<ambiente>", [LineageEndpoint("https://<catálogo>/api/v1/lineage", token="<token do cofre>")])
```
