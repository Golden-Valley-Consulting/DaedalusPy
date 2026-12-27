# Linhagem

O DaedalusPy mostra a linhagem de dois jeitos:

| Quero | Uso |
| --- | --- |
| Ver no terminal de onde uma tabela vem e quem a usa | [`daedaluspy lineage`](cli.md#lineage), só pelo código |
| Ver no catálogo da empresa o que rodou de verdade | Eventos OpenLineage a cada run, nesta página |

[OpenLineage](https://openlineage.io/) é o padrão aberto que DataHub, OpenMetadata, Marquez e outros catálogos leem.

## Ligar no CLI

```bash
export OPENLINEAGE_URL=https://marquez.empresa.com
export OPENLINEAGE_NAMESPACE=corp_data_prod
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
```

O código do pipeline não muda. Uma lib de versão anterior precisa antes de `daedaluspy upgrade`.

| Variável | O que é |
| --- | --- |
| `OPENLINEAGE_URL` | O servidor do catálogo. Sem ela, nada é enviado |
| `OPENLINEAGE_NAMESPACE` | O nome deste ambiente no catálogo. Obrigatória com a URL: separa produção de dev |
| `OPENLINEAGE_ENDPOINT` | O caminho no servidor. Padrão: `api/v1/lineage` |
| `OPENLINEAGE_API_KEY` | O token, se o catálogo pede. Vem do cofre (`SECRETS_PROVIDER`); no ambiente, só em dev e CI |
| `OPENLINEAGE_DISABLED` | `true` desliga o envio |

O caminho muda com o catálogo:

| Catálogo | `OPENLINEAGE_ENDPOINT` |
| --- | --- |
| Marquez | o padrão |
| [DataHub](https://docs.datahub.com/docs/lineage/openlineage) | `openapi/openlineage/api/v1/lineage` |
| [OpenMetadata](https://docs.open-metadata.org/v2.1.x/how-to-guides/data-lineage/openlineage) | `api/v1/openlineage/lineage` |

## Ligar no notebook ou no job

Quem monta o lake, a chave e o logger monta também a linhagem:

```python
from corp_data.tools.lineage import Lineage, LineageEndpoint, LineageStorage

lineage = Lineage(
    namespace="corp_data_prod",
    destinations=[
        LineageEndpoint("https://marquez.empresa.com/api/v1/lineage", token=cofre.get_secret("OPENLINEAGE_API_KEY")),
        LineageStorage(VendaCliente.sample().storage_provider, lake),  # cópia em logs/lineage/<pipeline>/ (opcional)
    ],
)
result = main("2026-12-18", lake=lake, meuerp=meuerp, mask_key=mask_key, logger=logger, lineage=lineage)
```

Pipeline criado antes desta versão não tem o parâmetro `lineage` no `config.py` nem no `main.py`: acrescente-o nos dois
e passe `lineage=lineage` ao `super().__init__`.

Para outro destino, como uma fila, herde de `LineageDestination` e escreva o `send(event)`.

## O que vai no evento

Cada run envia dois eventos com o mesmo id: `START`, e no fim `COMPLETE`, `FAIL` ou `ABORT` (Ctrl-C).

- **Pipeline:** nome, descrição, donos, data de referência e motor.
- **Fontes e alvo:** endereço, descrição, donos, colunas com tipo e descrição, e linhas lidas ou gravadas.
- **Dado pessoal:** a etiqueta `dado_pessoal` em cada coluna marcada com `Personal`, com a categoria.
- **Erro:** o tipo, o step e o `correlation_id` do log.

O evento nunca leva um valor, o nome de um arquivo de origem nem o texto de um erro. `run --until` não grava, então
também não envia.

## Nomes no catálogo

O nome segue a [convenção do OpenLineage](https://openlineage.io/docs/spec/naming), para o catálogo juntar a tabela com a
que ele já conhece. A data não entra no nome.

| Onde | Namespace | Nome |
| --- | --- | --- |
| Azure e OneLake | `abfss://<container>@<conta>.dfs.core.windows.net` | `clear/vendas/venda_cliente` |
| S3 e GCS | `s3://<bucket>` e `gs://<bucket>` | `clear/vendas/venda_cliente` |
| Unity Catalog | `unitycatalog://<workspace>` | `<catálogo>.<schema>.<tabela>` |
| Snowflake | `snowflake://<conta>` | `<BANCO>.<SCHEMA>.<TABELA>` |
| BigQuery | `bigquery` | `<projeto>.<dataset>.<tabela>` |
| Redshift | `redshift://<cluster>.<região>:<porta>` | `<banco>.<schema>.<tabela>` |
| Glue | `arn:aws:glue:<região>:<conta>` | `table/<banco>/<tabela>` |
| Synapse | `sqlserver://<host>:<porta>` | `<schema>.<tabela>` |
| Fabric Warehouse | `fabric-warehouse://<host>` | `<banco>.<schema>.<tabela>` |
| PostgreSQL e SQL Server | `postgres://<host>:<porta>` e `mssql://<host>:<porta>` | `<banco>.<schema>.<tabela>` |

O padrão não define nome para catálogo Iceberg, volume do Databricks nem stage do Snowflake. Neles o namespace é
`iceberg://<catálogo>`, `databricks://<volume>` e `snowflake://<stage>`. O método de um serviço fica no namespace do
ambiente.

## Quando o catálogo não responde

O run continua e sai com o código de sempre, porque o dado já está gravado. O aviso aparece no terminal, no log do run e
no campo `lineage_error` do `run_results.json`. Cada envio espera até 10 segundos; mude com `LineageEndpoint(..., timeout=5)`.

Erro de configuração (URL inválida, namespace ausente, token por `http`) para antes de ler.

## Limites

- A linhagem é entre tabelas. A de coluna ainda não existe.
- O OpenMetadata só liga tabelas que ele já conhece ou sabe criar, e pede o mapa de namespaces na configuração dele.
- Duas entidades na mesma pasta do lake aparecem como um nó só.
- No Marquez, os donos e a etiqueta `dado_pessoal` aparecem só no JSON de facets, no fim da tela da tabela.
- Os eventos foram conferidos com as classes do cliente oficial do OpenLineage e num Marquez 0.51.1 de verdade. Num
  DataHub ou OpenMetadata, ainda não.
