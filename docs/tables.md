# Tabelas: Delta, Iceberg, SQL e T-SQL

Uma entidade pode gravar numa tabela em vez de num arquivo Parquet. A classe, os steps e os comandos
são os mesmos: mudam só o formato e o destino.

## Qual escolher

| Quero | Formato | No `create-data` |
| --- | --- | --- |
| Arquivos simples no lake, lidos por qualquer ferramenta | Parquet (o padrão) | nada |
| Uma tabela no mesmo lake, com transação | Delta | `--extension delta` |
| Uma tabela num catálogo aberto | Iceberg | `--cloud iceberg --container <catálogo> --schema <namespace>` |
| Uma tabela no PostgreSQL | SQL | `--cloud sql --container <banco> --schema <schema>` |
| Uma tabela no SQL Server ou no Azure SQL | T-SQL | `--cloud tsql --container <banco> --schema <schema>` |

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

Em produção, eles vêm com a lib: `corp_data[delta]`, `[iceberg]`, `[sql]` ou `[tsql]`. O T-SQL precisa também
do ODBC Driver 18 for SQL Server na máquina.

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

A tabela se chama como o `filename` da entidade. Para usar outro nome no Iceberg, no SQL ou no T-SQL,
passe `table="..."` ao provider. A tabela Delta fica na pasta `<camada>/<path_prefix>/<filename>` do lake.

## Garantias

- **Uma transação por gravação.** Quem lê vê a versão anterior ou a nova, nunca a metade.
  `WriteMode.APPEND` e `WriteMode.MERGE` rodam na mesma transação.
- **A tabela nasce do contrato.** A primeira gravação cria o schema e a tabela. Coluna nova na entidade
  é acrescentada.
- **A lib nunca apaga nem converte coluna.** Coluna a mais ou de outro tipo levanta
  `TableSchemaError`, e nada é gravado.
- **Em `clear` e `model`, dado pessoal é gravado mascarado**, como no Parquet. Na `raw` ele fica aberto:
  restrinja o acesso à tabela.
- **A retenção apaga também as versões antigas** do Delta e do Iceberg, onde a linha apagada ainda poderia
  ser lida. Rode-a fora do horário de carga: depois dela, não dá para voltar a uma versão anterior.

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

| Config | Variáveis | No cofre |
| --- | --- | --- |
| `DatabaseConfig` | `DB_HOST`, `DB_USER`, `DB_PORT`, `DB_DRIVER` (padrão `postgresql`), `DB_SSLMODE` (padrão `require`; só PostgreSQL) | `DB_PASSWORD` |
| `TSQLConfig` | `MSSQL_HOST`, `MSSQL_PORT`, `MSSQL_USER`, `MSSQL_AUTHENTICATION`, `MSSQL_DRIVER`, `MSSQL_TRUST_SERVER_CERTIFICATE` (só dev) | `MSSQL_PASSWORD`, só quando há `MSSQL_USER`. Sem usuário, vale a managed identity |
| `IcebergConfig` | `ICEBERG_TYPE` (`rest`, `glue`, `hive` ou `sql`), `ICEBERG_URI`, `ICEBERG_WAREHOUSE`, `ICEBERG_SCOPE` | `ICEBERG_CREDENTIAL` ou `ICEBERG_TOKEN`, no catálogo REST |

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

O jeito mais seguro é deixar a lib criar a tabela no banco de desenvolvimento e copiar a definição.

**Logs e controle.** São arquivos. Um pipeline que só usa banco ou catálogo registra no terminal, e o
[arquivo a arquivo](file_by_file.md) precisa de uma fonte ou de um alvo no lake.

**Spark.** Lê e grava Delta quando a sessão tem o Delta Lake, que o Databricks, o Synapse e o Fabric já
trazem. Tabela SQL e Iceberg é lida no driver e vira DataFrame do Spark.

## Limites

- PostgreSQL e SQL Server foram testados em servidores reais, locais. Não foram testados: Delta no
  GCS, no OneLake e em contas reais de Azure e AWS; Iceberg com catálogo REST, Glue ou Hive; MySQL e Oracle.
- O Warehouse do Fabric não é suportado.
- Delta não funciona com o Files API do Databricks nem com o stage do Snowflake. No Databricks, use o Volume
  montado ou `from_spark`.
- O `audit lake` confere o schema, a retenção e as colunas de uma tabela, mas não a máscara dos valores.
  Quem grava nela por fora da lib só é barrado pela permissão do banco ou do lake.
- O step continua em Python. A lib não roda steps escritos em SQL.

Veja também: [Entidades e serviços](entities_and_services.md) | [Nuvens](clouds.md) | [Pipelines](pipeline_system.md)
