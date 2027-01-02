# Tabelas e catálogo

Uma entidade pode gravar numa tabela em vez de num arquivo Parquet. A classe, os steps e os comandos
são os mesmos: mudam só o formato e o destino. No Databricks, no Snowflake, no BigQuery, no Redshift, no
Glue e no Fabric, a tabela já nasce registrada no catálogo da plataforma.

## Qual escolher

| Quero | Formato | No `create-data` |
| --- | --- | --- |
| Arquivos simples no lake, lidos por qualquer ferramenta | Parquet (o padrão) | nada |
| Uma tabela no mesmo lake, com transação | Delta | `--extension delta` |
| Uma tabela num catálogo aberto | Iceberg | `--cloud iceberg --container <catálogo> --schema <namespace>` |
| Uma tabela no PostgreSQL | SQL | `--cloud sql --container <banco> --schema <schema>` |
| Uma tabela no SQL Server ou no Azure SQL | T-SQL | `--cloud tsql --container <banco> --schema <schema>` |

E a tabela no catálogo de cada plataforma:

| Plataforma | No `create-data` | Provider na entidade |
| --- | --- | --- |
| Databricks (Unity Catalog) | `--cloud unity --container <catálogo> --schema <schema>` | `UnityCatalogStorageProvider(catalog=, schema=)` |
| Snowflake | `--cloud snowflake_db --container <banco> --schema <schema>` | `SnowflakeStorageProvider(database=, schema=)` |
| BigQuery | `--cloud bigquery --container <projeto> --schema <dataset>` | `BigQueryStorageProvider(project=, dataset=)` |
| Amazon Redshift | `--cloud redshift --container <banco> --schema <schema>` | `RedshiftStorageProvider(database=, schema=)` |
| AWS Glue (Iceberg no S3, lido pelo Athena) | `--cloud glue --container <bucket> --schema <banco do Glue>` | `GlueStorageProvider(bucket=, database=)` |
| Azure Synapse (SQL pool dedicado) | `--cloud synapse_sql --container <banco> --schema <schema>` | `SynapseStorageProvider(database=, schema=)` |
| Fabric (Warehouse) | `--cloud fabric_warehouse --container <warehouse> --schema <schema>` | `FabricWarehouseStorageProvider(warehouse=, schema=)` |
| Fabric (lakehouse) | `--cloud onelake --container <workspace> --lakehouse <lakehouse> --extension delta --schema dbo` | `OneLakeStorageProvider(workspace=, lakehouse=, schema=)` |

`--cloud databricks` e `--cloud snowflake` continuam sendo os de arquivo: o volume e o stage.

Vale para `clear` e `model`. A `raw` também pode ser uma tabela, inclusive uma que já existe:
veja [Ler uma tabela que já existe](#ler-uma-tabela-que-já-existe).

## Passo a passo

Você precisa de uma lib com o domínio `vendas`: são os dois primeiros comandos dos
[Primeiros passos](getting_started.md). Tudo abaixo roda no seu computador, sem banco nem nuvem.

### 1. Instale o pacote do formato

<!-- doc-test: exemplo já instalado -->
```bash
pip install deltalake                    # Delta
pip install "pyiceberg[pyarrow,sql-sqlite]" # Iceberg (o sqlite é só do catálogo local)
pip install sqlalchemy "psycopg[binary]" # SQL
pip install sqlalchemy pyodbc            # T-SQL
```

Em produção, eles vêm com a lib: `corp_data[delta]`, `[iceberg]`, `[sql]` ou `[tsql]`. Nas plataformas,
`[unity]`, `[snowflake]`, `[bigquery]`, `[redshift]`, `[glue]` e, no Synapse e no Fabric, `[tsql]`. O T-SQL, o
Synapse e o Fabric precisam também do ODBC Driver 18 for SQL Server na máquina. No notebook do Databricks, o Unity
Catalog não pede pacote nenhum.

### 2. Crie as entidades e o pipeline

Este exemplo grava a venda em Delta e o resumo no banco:

```bash
daedaluspy create-data PedidoVenda --tier raw --cloud azure --domain vendas --columns id_pedido:int,valor:decimal --primary-key id_pedido
daedaluspy create-data Venda --tier clear --cloud azure --extension delta --domain vendas --columns id_pedido:int,valor:decimal --primary-key id_pedido
daedaluspy create-data VendaDw --tier model --cloud sql --container dw --schema vendas --domain vendas --columns id_pedido:int,valor:decimal --primary-key id_pedido
daedaluspy create-pipeline vendas Venda --tier clear --sources pedidos=PedidoVenda
daedaluspy create-pipeline vendas VendaDw --tier model --sources vendas=Venda
```

O `create-data` escreve o destino na entidade:

```python
# Venda
self.file_handler = HandlerFactory.get_file_handler("delta")
self.storage_provider = AzureStorageProvider(container="datalake")

# VendaDw
self.file_handler = HandlerFactory.get_file_handler("sql")
self.storage_provider = SQLStorageProvider(database="dw", schema="vendas")
```

Os outros destinos são `IcebergStorageProvider(catalog="corp", namespace="vendas")`, com o formato
`"iceberg"`, e `TSQLStorageProvider(database="dw", schema="vendas")`, com o formato `"sql"`.

### 3. Rode

```bash
export LAKE_LOCAL_ROOT=./lake
daedaluspy seed PedidoVenda --date 2026-12-18
daedaluspy run vendas_venda_clear --date 2026-12-18
daedaluspy run vendas_venda_dw_model --date 2026-12-18
daedaluspy show VendaDw --date 2026-12-18
daedaluspy path VendaDw --date 2026-12-18
```

Com `LAKE_LOCAL_ROOT`, o banco é um arquivo sqlite em `lake/_sql`, e o catálogo Iceberg fica em
`lake/_iceberg`. A entidade não muda entre o seu computador e a produção.

## Que parte da tabela cada run troca

O `save_by` da entidade decide. Num arquivo ele vira pasta; numa tabela, vira uma coluna da lib:

| `--save-by` | Coluna da lib | O que a gravação troca |
| --- | --- | --- |
| `date` (o padrão) | `_date_reference` | As linhas daquele dia |
| `datetime` | `_date_reference`, com a hora | As linhas daquele instante |
| `sufix` | `_path_sufix` | As linhas do sufixo |
| `table` | nenhuma | A tabela inteira |

- Com `table`, a entidade declara `self.save_by = SaveByTable()`, e os métodos são `read_data_by_table` e
  `write_data_by_table`.
- `SaveByFile` não vale para tabela, porque ela não tem um arquivo para nomear.
- A coluna `_written_at` guarda a hora da gravação, usada pelo `freshness`.
- As colunas da lib não aparecem no DataFrame que você lê.

A tabela se chama como o `filename` da entidade. Para usar outro nome, passe `table="..."` ao provider. A
tabela Delta fica na pasta `<camada>/<path_prefix>/<filename>` do lake; no OneLake com `schema`, em
`Tables/<schema>/<filename>`, que o lakehouse registra sozinho.

## O que vai para o catálogo

A entidade já descreve o dado, e a lib leva essa descrição para onde as pessoas procuram:

| Na entidade | No catálogo |
| --- | --- |
| A primeira linha da docstring | A descrição da tabela |
| `description` da coluna (ou, sem ela, `definition`) | A descrição da coluna |
| `personal` da coluna | A marca `[dado pessoal: <categoria>]` no fim da descrição da coluna |

- Vale para o Unity Catalog, o Snowflake, o BigQuery, o Redshift, o Glue e todo catálogo Iceberg. O Synapse e o
  Warehouse do Fabric não guardam descrição: lá a tabela aparece só com nome e tipos.
- A descrição é atualizada a cada gravação, só quando mudou na entidade. O que alguém escreveu à mão numa coluna que a
  entidade descreve é substituído.
- Se a identidade não pode alterar a tabela, o dado é gravado do mesmo jeito e sai um aviso (`CatalogWarning`).
- A marca informa, mas não protege: a permissão e a política de acesso continuam sendo as da plataforma.

## Garantias

- **Uma transação por gravação.** Quem lê vê a versão anterior ou a nova, nunca a metade.
  `WriteMode.APPEND` e `WriteMode.MERGE` rodam na mesma transação.
- **O `MERGE` diferencia maiúscula e acento na chave**, mesmo num banco que não diferencia. No SQL Server, no Synapse e no Fabric,
  espaço no fim da chave não conta: `A` e `A ` são a mesma.
- **A tabela nasce do contrato.** A primeira gravação cria o schema e a tabela. Coluna nova na entidade
  é acrescentada.
- **A lib nunca apaga nem converte coluna.** Coluna a mais ou de outro tipo levanta
  `TableSchemaError`, e nada é gravado.
- **Em `clear` e `model`, dado pessoal é gravado mascarado**, como no Parquet. Na `raw` ele fica aberto:
  restrinja o acesso à tabela.
- **A retenção apaga também as versões antigas** do Delta e do Iceberg, onde a linha apagada ainda poderia
  ser lida. Rode-a fora do horário de carga: depois dela, não dá para voltar a uma versão anterior. O que cada
  plataforma ainda guarda está em [Limites](#limites).

## Ler uma tabela que já existe

Um cadastro no SQL Server é uma entidade `raw` como outra. Crie com `--save-by table` e aponte o nome
da tabela:

```bash
daedaluspy create-data ClienteErp --tier raw --cloud tsql --container erp --schema dbo --save-by table --domain vendas --columns id_cliente:int,segmento:str --primary-key id_cliente
```

<!-- doc-test: diff corp_data/data/raw/cliente_erp.py -->
```diff
-        self.storage_provider = TSQLStorageProvider(database="erp", schema="dbo")
+        self.storage_provider = TSQLStorageProvider(database="erp", schema="dbo", table="Clientes")
```

```bash
daedaluspy check
```

A lib só lê uma tabela que ela não criou, e nunca a sobrescreve. Você pode declarar só as colunas que
usa. Se uma delas não existe na tabela, a leitura falha e diz qual. O `audit lake` acusa as colunas que
você não declarou (`LAKE-03`).

Para testar sem o banco, `daedaluspy seed ClienteErp --date 2026-12-18` cria a tabela no lake local, com dado falso.

## Conectar em produção

Quem chama o pipeline monta a conexão e a passa ao `main`. O README gerado em cada pipeline traz o
trecho pronto:

| Destino | Parâmetro do `main` | Como montar |
| --- | --- | --- |
| Delta | `lake` | A mesma conexão do lake: veja [Nuvens](clouds.md#provedores) |
| Iceberg | `catalogo` | `IcebergConfig.from_env(os.environ, catalog="corp", secrets=cofre)` |
| SQL | `banco` | `DatabaseConfig.from_env(os.environ, database="dw", secrets=cofre)` |
| T-SQL | `banco` | `TSQLConfig.from_env(os.environ, database="dw", secrets=cofre)` |
| Unity Catalog, no notebook ou no job | `catalogo` | `UnityCatalogConfig.from_spark(spark, catalog="main")` |
| Unity Catalog, fora do Databricks | `catalogo` | `UnityCatalogConfig.from_env(os.environ, catalog="main", secrets=cofre)`, por um SQL warehouse |
| Snowflake | `banco` | `SnowflakeDatabaseConfig.from_env(os.environ, database="DW", secrets=cofre)` |
| BigQuery | `banco` | `BigQueryConfig.from_env(os.environ, project="corp-dados")` |
| Redshift | `banco` | `RedshiftConfig.from_env(os.environ, database="dw", secrets=cofre)` |
| Glue | `catalogo` | `GlueConfig.from_env(os.environ, bucket="corp-tabelas")` |
| Synapse | `banco` | `SynapseConfig.from_env(os.environ, database="dw", secrets=cofre)` |
| Fabric Warehouse | `banco` | `FabricWarehouseConfig.from_env(os.environ, database="dw", secrets=cofre)` |

| Config | Variáveis | No cofre |
| --- | --- | --- |
| `DatabaseConfig` | `DB_HOST`, `DB_USER`, `DB_PORT`, `DB_DRIVER` (padrão `postgresql`), `DB_SSLMODE` (padrão `require`; só PostgreSQL) | `DB_PASSWORD` |
| `TSQLConfig` | `MSSQL_HOST`, `MSSQL_PORT`, `MSSQL_USER`, `MSSQL_AUTHENTICATION`, `MSSQL_DRIVER`, `MSSQL_TRUST_SERVER_CERTIFICATE` (só dev) | `MSSQL_PASSWORD`, só quando há `MSSQL_USER`. Sem usuário, vale a managed identity |
| `IcebergConfig` | `ICEBERG_TYPE` (`rest`, `glue`, `hive` ou `sql`), `ICEBERG_URI`, `ICEBERG_WAREHOUSE`, `ICEBERG_SCOPE` | `ICEBERG_CREDENTIAL` ou `ICEBERG_TOKEN`, no catálogo REST |
| `UnityCatalogConfig` | `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_CLIENT_ID` (com `from_spark`, nenhuma) | `DATABRICKS_CLIENT_SECRET` |
| `SnowflakeDatabaseConfig` | `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_ROLE` e `SNOWFLAKE_AUTHENTICATOR=WORKLOAD_IDENTITY`, ou `SNOWFLAKE_USER` | `SNOWFLAKE_PRIVATE_KEY`, só quando há `SNOWFLAKE_USER` |
| `BigQueryConfig` | `BIGQUERY_LOCATION` | Nada: vale a service account do job |
| `RedshiftConfig` | `REDSHIFT_HOST`, `REDSHIFT_PORT`, `AWS_REGION` e `REDSHIFT_WORKGROUP` ou `REDSHIFT_CLUSTER` (papel IAM), ou `REDSHIFT_USER` | `REDSHIFT_PASSWORD`, só quando há `REDSHIFT_USER` |
| `GlueConfig` | `AWS_REGION`, `GLUE_CATALOG_ID` (opcional) | Nada: vale o papel IAM do job |
| `SynapseConfig` | `SYNAPSE_HOST`, `SYNAPSE_USER`, `SYNAPSE_AUTHENTICATION`, `SYNAPSE_DRIVER` | `SYNAPSE_PASSWORD`, só quando há `SYNAPSE_USER`. Sem usuário, vale a managed identity |
| `FabricWarehouseConfig` | As mesmas, com `FABRIC_WAREHOUSE_` no lugar de `SYNAPSE_` | `FABRIC_WAREHOUSE_PASSWORD`, idem |

Cada conexão é de um banco só. Quando a fonte está num banco e o alvo em outro, o `create-pipeline` cria um
parâmetro para cada um, com o nome do banco: `banco_erp` e `banco_dw`.

**Permissões.** A identidade do job precisa ler e gravar na tabela. Na primeira gravação, precisa também
criar o schema e a tabela, e coluna nova pede `ALTER`. Se a empresa não dá isso ao job, crie a tabela
antes, com as colunas da lib:

| Coluna | Quando existe | Tipo |
| --- | --- | --- |
| `_date_reference` | `save_by` por data, ou por data e hora | Data, ou data e hora |
| `_path_sufix` | `save_by` por sufixo | Texto |
| `_written_at` | Sempre | Data e hora com fuso |

Cada plataforma pede ainda um lugar para a carga, que a lib limpa no fim:

| Plataforma | Além de ler, gravar e criar a tabela |
| --- | --- |
| Unity Catalog, por um SQL warehouse | `CREATE VOLUME`, `READ VOLUME` e `WRITE VOLUME` no schema (o volume `daedalus_carga`). Pelo Spark, nada |
| Snowflake | `CREATE STAGE` e `CREATE TABLE` no schema (os dois são temporários) |
| BigQuery | `roles/bigquery.jobUser` no projeto e `roles/bigquery.dataEditor` no dataset (a tabela de carga expira em 6 horas) |
| Redshift | `TEMP` no banco |

O jeito mais seguro é deixar a lib criar a tabela no banco de desenvolvimento e copiar a definição.

**Logs e controle.** São arquivos. Um pipeline que só usa banco ou catálogo registra no terminal, e o
[arquivo a arquivo](file_by_file.md) precisa de uma fonte ou de um alvo no lake.

**Spark.** Lê e grava Delta quando a sessão tem o Delta Lake, que o Databricks, o Synapse e o Fabric já
trazem, e cada nó grava a sua parte. Com `UnityCatalogConfig.from_spark`, ele lê e grava a tabela do Unity Catalog direto.
As outras tabelas são lidas e gravadas pelo driver. Veja [Gravação direta dos nós](clouds.md#gravação-direta-dos-nós).

## Carga por arquivo

No Redshift, no Synapse e no Fabric, passe uma `LoadArea`: a lib grava um Parquet nela e o banco o lê com `COPY`.

```python
area = LoadArea(AWSStorageProvider("corp-carga"), client=AWSConfig.from_env(os.environ, "corp-carga"),
                identity="arn:aws:iam::123456789012:role/carga")
dw = RedshiftConfig.from_env(os.environ, database="dw", secrets=cofre, load_area=area)
```

| Banco | Container | `identity` |
| --- | --- | --- |
| Redshift | Bucket do S3, na mesma região do banco | ARN do papel IAM; sem ela, o papel padrão do cluster |
| Synapse | ADLS Gen2 | Sem ela, a managed identity do workspace |
| Fabric | ADLS Gen2, ou OneLake pelos ids | `Workspace Identity`; sem ela, a de quem está conectado |

Em `clear` e `model`, o arquivo vai mascarado. **No `raw`, ele leva o dado aberto**, como a própria tabela. Ele é apagado no fim, mesmo com
erro, mas sobra se o processo for morto. Use um container só para a carga: acesso restrito, expiração de 1 dia, sem versionamento nem soft delete.

Quem lê o arquivo precisa de permissão: no Redshift, o papel IAM lê o bucket; no Synapse e no Fabric, a identidade lê o container e o
usuário tem `ADMINISTER DATABASE BULK OPERATIONS`.

A lib confere quantas linhas entraram antes de trocar a parte. O
dado ainda precisa caber na memória do step. Os comandos foram conferidos sem conta de nuvem: teste antes num ambiente de
desenvolvimento.

## Limites

- Delta no Azure foi testado em contas reais (Blob e ADLS Gen2). PostgreSQL e SQL Server foram testados em servidores
  reais, locais. Não foram testados: Delta no GCS, no OneLake e em conta real da AWS; Iceberg com catálogo REST ou Hive;
  MySQL e Oracle.
- **Das plataformas com catálogo, só o Unity Catalog foi testado numa conta real**: um workspace do Azure Databricks, com os
  pipelines em serverless, da ingestão à tabela final. O mesmo código de pipeline também rodou no Azure Synapse, mas isso não
  confirma a gravação em tabela com `synapse_sql`.
- Snowflake, BigQuery, Redshift, Glue, as tabelas do Synapse e as do Fabric foram testados só no motor local mais próximo:
  fakesnow (Snowflake), PostgreSQL (Redshift), SQL Server (Synapse e Fabric), moto (Glue) e um cliente falso sobre DuckDB
  (BigQuery). Rode o primeiro pipeline num ambiente de desenvolvimento.
- **O que a retenção não consegue apagar na hora.** O Snowflake guarda o dado apagado por mais 7 dias no Fail-safe, o
  BigQuery pelo time travel do dataset (2 a 7 dias) e mais 7 de fail-safe, e o Warehouse do Fabric pelo prazo de retenção
  do item. A lib avisa a cada vez. Em arquivo, vale o mesmo para o soft delete (ligado por padrão no Cloud Storage, 7 dias;
  opcional no Azure) e para o versionamento do bucket: a lib apaga o arquivo, e a nuvem guarda a cópia pelo prazo que você
  configurou nela.
- O Synapse guarda texto de até 4.000 caracteres por coluna e o Fabric de até 8.000 bytes. Texto maior é recusado, nunca
  cortado.
- A carga passa pela máquina que roda o step, menos em Delta e no Unity Catalog com Spark e no
  [step em SQL](pipeline_system.md#step-em-sql) com `Engine.SQL`. No Redshift, no Synapse e no Fabric ela vai por `INSERT`, em
  lotes, que serve para milhares de linhas. Para mais, use a [carga por arquivo](#carga-por-arquivo).
- Duas gravações ao mesmo tempo na mesma parte: o Redshift faz a segunda esperar, e o Delta, o Iceberg e o BigQuery podem
  recusar uma delas. No Snowflake e no Synapse, não rode o mesmo dia duas vezes em
  paralelo. No Warehouse do Fabric o conflito é da tabela inteira: não rode nem dias diferentes em paralelo.
- No Lakehouse do Fabric, o SQL analytics endpoint pode não mostrar coluna `datetime`: a lib a grava sem fuso
  (`timestamp_ntz`). O Spark e o Power BI pelo Delta leem.
- O SQL pool serverless do Synapse não grava tabela, só lê arquivos.
- Delta não funciona com o Files API do Databricks nem com o stage do Snowflake. Neles, use a tabela da plataforma
  (`--cloud unity` ou `snowflake_db`).
- O `audit lake` confere o schema, a retenção e as colunas de uma tabela, mas não a máscara dos valores; o
  `audit cloud` confere.
  Quem grava nela por fora da lib só é barrado pela permissão do banco ou do lake.
- `Engine.SQL` roda no Snowflake e no Redshift, e foi testado só no simulador do Snowflake e pelos comandos do Redshift.

Veja também: [Entidades e serviços](entities_and_services.md) | [Nuvens](clouds.md) | [Pipelines](pipeline_system.md)
