# Nuvens: storage, segredos e Spark

A lib gerada roda igual em disco local, Azure (Synapse, ADLS Gen2), Microsoft Fabric
(OneLake), Databricks (Unity Catalog Volumes), AWS (Glue, EMR), GCP (Dataproc) e
Snowflake (stage interno). Este guia diz, para cada uma: o que declarar na entidade,
como o pipeline abre a conexão, de onde vêm os segredos, qual papel dar à identidade
(menor privilégio) e como instalar o wheel da lib no cluster.

Regras que valem para todas:

- **A nuvem e o container ficam na entidade, explícitos.**
  `self.storage_provider = AzureStorageProvider(container="datalake")`. O cliente que chega
  na leitura e na gravação é conferido: cliente de outra nuvem ou de outro container é
  `StorageClientError`, e nada é lido nem gravado.
- **Identidade antes de segredo.** O padrão de produção é a identidade do ambiente
  (managed identity, papel IAM, service account, identidade do job). Segredo, quando
  existe, vem do cofre (`SECRETS_PROVIDER`). Variável de ambiente com segredo só vale em
  dev, e a lib avisa quando ela aparece fora de dev.
- **Nada é lido de `sparkContext.environment`, e nenhuma SparkSession é criada no import.**
  A conexão só abre quando o pipeline roda.
- **Erro do SDK vira erro da lib**, com o que fazer e sem segredo: `StorageNotFound`,
  `StoragePermissionError` (diz qual papel falta), `StorageError` (container ausente, rede).
  Nenhum erro é engolido.
- **Dado pessoal sai mascarado** em qualquer nuvem e em qualquer motor. Com Spark, o token
  HMAC é o mesmo dos outros motores.

## Escolha a sua nuvem

| Plataforma | O que declarar, variáveis e papéis |
|---|---|
| Azure Synapse | [Azure Synapse](#azure-synapse) |
| Microsoft Fabric | [Microsoft Fabric (OneLake)](#microsoft-fabric-onelake) |
| Databricks | [Databricks (Unity Catalog Volumes)](#databricks-unity-catalog-volumes) |
| AWS | [AWS Glue e EMR](#aws-glue-e-emr) |
| Google Cloud | [GCP Dataproc](#gcp-dataproc) |
| Snowflake | [Snowflake (stage interno)](#snowflake-stage-interno) |
| Seu computador ou o CI | [Local e CI](#local-e-ci) |

Antes, leia [Segredos](#segredos) e [Instalar a lib no cluster](#instalar-a-lib-no-cluster).

## Provedores

| Nuvem | Na entidade | Cliente (`client=` das fontes) | `url()` | Extra da lib |
|---|---|---|---|---|
| Local (dev/CI) | qualquer provedor | `LocalConfig.from_env` (`LocalContainer` em `LAKE_LOCAL_ROOT`) | `file:///…` | — |
| Azure Blob / ADLS Gen2 | `AzureStorageProvider(container="datalake")` | `AzureConfig.from_env` / `from_spark` | `abfss://datalake@conta.dfs.core.windows.net/…` | `[azure]` |
| Fabric OneLake | `OneLakeStorageProvider(workspace="Vendas", lakehouse="corp")` | `OneLakeConfig.from_env` / `from_spark` | `abfss://Vendas@onelake.dfs.fabric.microsoft.com/corp.Lakehouse/Files/…` | `[azure]` |
| AWS S3 | `AWSStorageProvider(container="corp-lake")` | `AWSConfig.from_env` / `from_spark` | `s3://corp-lake/…` (Spark: `s3a://`) | `[aws]` |
| Google Cloud Storage | `GoogleStorageProvider(container="corp-lake")` | `GoogleConfig.from_env` / `from_spark` | `gs://corp-lake/…` | `[gcp]` |
| Databricks Volumes | `DatabricksStorageProvider(container="main.lake.datalake")` | `DatabricksConfig.from_env` / `from_spark` | `/Volumes/main/lake/datalake/…` | `[databricks]` |
| Snowflake (stage interno) | `SnowflakeStageProvider(container="CORP_DB.LAKE.DATALAKE")` | `SnowflakeConfig.from_env` | `@CORP_DB.LAKE.DATALAKE/…` | `[snowflake]` |

Para gravar em tabela (Unity Catalog, Snowflake, BigQuery, Redshift, Glue, Synapse, Fabric, Iceberg ou banco SQL), veja [Tabelas](tables.md#conectar-em-produção).

Todos ficam em `data/base/clouds.py` e têm a mesma interface, com os nomes da 1.x e o cliente
sempre por último: `validate_client(storage_client)`, `get_data_buffer(path, storage_client)`
(devolve `BytesIO`), `save_data_buffer(buffer, path, storage_client)`, `list_paths(prefix,
storage_client)` (pasta, recursivo), `exists`, `stat` (tamanho, data em UTC, etag),
`last_modified`, `read_range(path, offset, length, storage_client)` (faixa de bytes), `delete`
(apagar o que não existe é erro), `url`, `spark_uri` e `check_access` (usado pelo
`doctor --connection`). O comportamento de cada operação está em [Contrato de storage](storage_contract.md).

Quem chama o pipeline (o notebook, o job ou o `daedaluspy run`) monta o cliente e passa ao
config, que o entrega a cada fonte e ao alvo:

```python
lake = AzureConfig.from_env(os.environ, "datalake", secrets=cofre)   # cliente do SDK
# lake = AzureConfig.from_spark(spark, "datalake", "corplake")       # sistema de arquivos do Spark (identidade do cluster)
config = VendaClienteConfig(lake=lake, meuerp=MeuerpService(), mask_key=mask_key, logger=logger)
```

A lib não lê variável de ambiente sozinha: as fábricas recebem o ambiente (`os.environ`) e o
container, sempre explícito (não há container padrão). O cliente é de um container só.
Entidades em containers diferentes recebem clientes diferentes: o config recebe os dois e
passa `Source(Entidade, client=bronze)`. Cliente de um container entregue a entidade de outro
é erro, nunca leitura no lugar errado.

`AzureConfig.from_env(environ, container, secrets=None)` tenta, nesta ordem, a identidade da
nuvem (`AZURE_STORAGE_ACCOUNT_URL`, managed identity) e o segredo
`AZURE_STORAGE_CONNECTION_STRING` no cofre recebido. Sem nenhum, falha dizendo o que definir.
As outras nuvens seguem a mesma forma. Para o lake em disco do dev e do CI, use
`LocalConfig.from_env(os.environ, "datalake")` (pasta de `LAKE_LOCAL_ROOT`). `from_spark`
devolve um `SparkFileSystem` na URI do lake (Hadoop FileSystem, com a identidade do cluster).
Ele precisa do Spark clássico (py4j). No Spark Connect e no serverless, use `from_env`.

## Credencial do pipeline: app registration ou a pessoa

Quem monta o cliente do pipeline diz com que credencial ele age. O pipeline lê e grava com ela, e só com ela:

```python
from corp_data.config.config import Access, AzureConfig

lake = AzureConfig.from_env(os.environ, container="datalake", secrets=cofre, access=Access.APP)   # app registration
lake = AzureConfig.from_env(os.environ, container="datalake", access=Access.USER)                 # OAuth da pessoa
```

- **`Access.APP`**: o app registration, ou o equivalente da plataforma. É o modo do job agendado. O secret vem do cofre.
- **`Access.USER`**: a pessoa entra pelo navegador da máquina que roda o pipeline. Serve para rodar à mão, no notebook local ou
  no `daedaluspy run`. Em servidor não há navegador. A lib não grava o token; o SDK do Databricks e a AWS CLI guardam o deles
  na pasta da pessoa.
- **Sem `access`**, nada muda: vale a identidade do ambiente ou o segredo do cofre, como antes.

O `daedaluspy run` e o `doctor` leem o modo de uma variável por plataforma, com `app` ou `user`. O parâmetro `access` vence a
variável. Se faltar algo para o modo pedido, a lib para e diz o quê; ela não tenta outra credencial.

| Plataforma | Variável | `app` | `user` |
|---|---|---|---|
| Azure e OneLake | `AZURE_ACCESS` | `AZURE_APP_TENANT`, `AZURE_APP_CLIENT_ID` e, no cofre, `AZURE_APP_CLIENT_SECRET` | `AZURE_APP_TENANT` e `AZURE_APP_CLIENT_ID` |
| SQL Server e Azure SQL, Synapse, Fabric Warehouse | `MSSQL_ACCESS`, `SYNAPSE_ACCESS`, `FABRIC_WAREHOUSE_ACCESS` | client id em `*_USER` e, no cofre, o secret em `*_PASSWORD` | `AZURE_APP_TENANT` e `AZURE_APP_CLIENT_ID` |
| S3, Glue e Redshift | `AWS_ACCESS` | `AWS_ACCESS_KEY_ID` e, no cofre, `AWS_SECRET_ACCESS_KEY` | `AWS_PROFILE` com IAM Identity Center, depois de `aws sso login` |
| Cloud Storage e BigQuery | `GOOGLE_ACCESS` | no cofre, `GOOGLE_SERVICE_ACCOUNT_KEY` (o JSON da chave) | `GOOGLE_APP_CLIENT_ID` (client OAuth do tipo desktop) e, no cofre, `GOOGLE_APP_CLIENT_SECRET` |
| Databricks Volumes e Unity Catalog | `DATABRICKS_ACCESS` | `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` e, no cofre, `DATABRICKS_CLIENT_SECRET` | `DATABRICKS_HOST` |
| Snowflake | `SNOWFLAKE_ACCESS` | `SNOWFLAKE_OAUTH_CLIENT_ID`, `SNOWFLAKE_OAUTH_TOKEN_URL`, `SNOWFLAKE_OAUTH_SCOPE` e, no cofre, `SNOWFLAKE_OAUTH_CLIENT_SECRET` | nada além de `SNOWFLAKE_ACCOUNT` |

O que preparar do lado da plataforma:

- **Entra ID, para `user`**: o app registration precisa do redirect `http://localhost` do tipo *Mobile and desktop applications* e
  das permissões delegadas do Azure Storage ou do Azure SQL. O papel no dado é da pessoa, não do app.
- **SQL Server**: os dois modos pedem Entra ID no servidor (Azure SQL, Synapse, Fabric, ou SQL Server ligado ao Entra ID).
- **Snowflake**: `app` pede uma integração *External OAuth* com o provedor de identidade. `user` usa a integração
  `SNOWFLAKE$LOCAL_APPLICATION`, que o administrador da conta pode desligar.

Sem os dois modos:

- **`DatabaseConfig`** (PostgreSQL, MySQL, Oracle): só usuário e senha do cofre. O login depende de cada banco.
- **`IcebergConfig`** (catálogo REST): a aplicação entra com `ICEBERG_CREDENTIAL` (OAuth2). Não há login de pessoa pelo
  navegador; ela passa um token em `ICEBERG_TOKEN`.
- **`from_spark`** usa a identidade do cluster. No Azure, com o Spark clássico, o app registration também serve:
  `AzureConfig(env_source=EnvSource.SPARK, spark_session=spark).spark_file_system(spark, container="datalake", account="corplake")`.
  Quem roda código no mesmo cluster consegue ler a configuração do Hadoop, inclusive o secret.

## Segredos

Toda origem implementa `SecretProvider.get_secret(name) -> str`. Monte a que o ambiente usa
(`KeyVaultSecretProvider("https://cofre.vault.azure.net")`, por exemplo) ou deixe
`secret_provider_from_env(os.environ)` escolher pela variável `SECRETS_PROVIDER` (é o que o CLI faz):

| `SECRETS_PROVIDER` | Classe | Variáveis | Identidade e papel mínimo |
|---|---|---|---|
| `keyvault` | `KeyVaultSecretProvider` | `AZURE_KEY_VAULT_URL` | managed identity com **Key Vault Secrets User** no cofre |
| `synapse` | `NotebookKeyVaultProvider` (nome do cofre) | `AZURE_KEY_VAULT_URL`, `SYNAPSE_KEY_VAULT_LINKED_SERVICE` | MI do workspace com Key Vault Secrets User |
| `fabric` | `NotebookKeyVaultProvider` (URL do cofre) | `AZURE_KEY_VAULT_URL` | identidade que executa o notebook, com Key Vault Secrets User |
| `aws` | `AwsSecretsManagerProvider` | `AWS_REGION`, `SECRETS_PREFIX` (opcional) | papel IAM com `secretsmanager:GetSecretValue` só em `<prefixo>*` |
| `gcp` | `GcpSecretManagerProvider` | `GOOGLE_CLOUD_PROJECT` | service account com `roles/secretmanager.secretAccessor` no segredo |
| `databricks` | `DatabricksSecretsProvider` | `DATABRICKS_SECRET_SCOPE` | identidade do job com READ no escopo |
| `env` | `EnvSecretProvider` | o próprio segredo | só dev/CI (`DAEDALUS_ENV=dev`); fora disso avisa |

Sem `SECRETS_PROVIDER`, o CLI só usa variável de ambiente em dev (`DAEDALUS_ENV=dev|ci|test|local`,
ou `LAKE_LOCAL_ROOT` definida sem `DAEDALUS_ENV`). Em produção, falha com
`SecretConfigError` dizendo o que configurar.

Os nomes dos segredos são lógicos, em maiúsculas (`AZURE_STORAGE_CONNECTION_STRING`,
`SNOWFLAKE_PRIVATE_KEY`, `DATABRICKS_CLIENT_SECRET`, `DATA_MASK_KEY`). No Key Vault eles
viram minúsculas com hífen (`azure-storage-connection-string`). No Secrets Manager,
recebem `SECRETS_PREFIX` na frente (`corp/AZURE_STORAGE_CONNECTION_STRING`).

A chave da máscara segue a mesma regra: veja [A chave](personal_data.md#a-chave). No CLI, fora de dev, `DATA_MASK_KEY`
no ambiente é ignorada, mesmo com `SECRETS_PROVIDER=env`.

O valor de um segredo nunca aparece em log, `repr`, `describe()` nem mensagem de erro (há
teste para isso). Os SDKs têm logs próprios: **não ligue DEBUG em `botocore`,
`azure.core.pipeline.policies.http_logging_policy` nem `urllib3` em produção**, porque
eles registram cabeçalhos e corpo das respostas, inclusive o valor de segredos.

## Instalar a lib no cluster

Gere o wheel com `daedaluspy build-wheel` (ou `python -m build` na pasta da lib). O cluster
precisa da lib e do SDK da nuvem. **Não instale o extra `[spark]` em cluster:** o pyspark
já vem com a plataforma, e outra versão quebra o runtime.

| Plataforma | Como instalar | Extra |
|---|---|---|
| Synapse | *Manage → Workspace packages*: envie o `.whl` e aplique ao Spark pool | `[azure]` já vem no runtime; confira a versão |
| Fabric | *Environment → Custom libraries*: envie o `.whl`, publique e anexe o ambiente ao notebook ou job | idem |
| Databricks | biblioteca do cluster ou do job a partir de um Volume (`/Volumes/main/libs/wheels/corp_data-1.0.0-py3-none-any.whl`) | `[databricks]` só fora do cluster |
| Glue | parâmetro `--additional-python-modules s3://artefatos/wheels/corp_data-1.0.0-py3-none-any.whl,boto3` | boto3 já vem |
| EMR | bootstrap action: `aws s3 cp s3://artefatos/wheels/corp_data-…whl /tmp/ && sudo python3 -m pip install /tmp/corp_data-…whl` | boto3 já vem |
| Dataproc | publique no Artifact Registry e crie o cluster com `--properties=dataproc:pip.packages='corp_data==1.0.0'` (Serverless: imagem de container própria) | `[gcp]` |
| Snowflake | a lib roda fora do Snowflake (job, container, Airflow): `pip install corp_data[snowflake]` | `[snowflake]` |

## Azure Synapse

```python
# entidade
self.storage_provider = AzureStorageProvider(container="datalake")

# pipeline
lake = AzureConfig.from_spark(spark, "datalake", "corplake")   # abfss:// com a identidade do workspace
```

- Variáveis (Spark pool → *Apache Spark configuration*, com `spark.yarn.appMasterEnv.<VAR>`
  e `spark.executorEnv.<VAR>`): `AZURE_STORAGE_ACCOUNT_NAME=corplake`,
  `SECRETS_PROVIDER=synapse`, `AZURE_KEY_VAULT_URL=https://cofre-dados.vault.azure.net/`,
  e `SYNAPSE_KEY_VAULT_LINKED_SERVICE=ls_keyvault`. São só nomes e URLs. Sem o linked service, o Synapse lê o
  cofre com a credencial de quem roda o notebook, e não com a identidade do workspace.
  Segredo não vai em configuração do pool.
- Segredos: `NotebookKeyVaultProvider` usa `notebookutils.credentials.getSecret` (ou
  `mssparkutils` em runtime antigo) com o nome do cofre. O `DefaultAzureCredential` não
  pega a identidade do workspace dentro do notebook. Por isso o lake vai por `from_spark` e
  os segredos por `SECRETS_PROVIDER=synapse`.
- Papéis (menor privilégio), na identidade gerenciada do workspace:
  - **Storage Blob Data Contributor** só no container `datalake`. Use **Storage Blob Data
    Reader** quando o pipeline só lê.
  - **Key Vault Secrets User** no cofre (modelo RBAC do Key Vault).
  - Nada de Owner ou Contributor na conta de storage.

## Microsoft Fabric (OneLake)

```python
self.storage_provider = OneLakeStorageProvider(workspace="Vendas", lakehouse="corp")
lake = OneLakeConfig.from_spark(spark, "Vendas", "corp")  # abfss://Vendas@onelake.dfs.fabric.microsoft.com/corp.Lakehouse/Files
```

- O lake começa em `<lakehouse>.Lakehouse/Files`. O container é o workspace.
- Use o nome do workspace e o do lakehouse, ou o GUID dos dois (aí a pasta é só o GUID, sem `.Lakehouse`). Workspace com
  espaço no nome só abre pelo GUID no Spark e no Delta.
- Variáveis: `ONELAKE_WORKSPACE`, `ONELAKE_LAKEHOUSE`, `SECRETS_PROVIDER=fabric` e
  `AZURE_KEY_VAULT_URL`. O Fabric recebe a URL do cofre.
- Fora do Fabric (job externo), use `OneLakeConfig.from_env`. Ele monta o `ContainerClient`
  em `https://onelake.blob.fabric.microsoft.com` com `DefaultAzureCredential` (service
  principal ou managed identity com acesso ao workspace).
- Papéis: **Contributor** no workspace para gravar. Para só ler, **Viewer** com *ReadAll*
  no item, ou uma regra de OneLake security que cubra a pasta `Files`. Para segredos,
  **Key Vault Secrets User** no cofre.

## Databricks (Unity Catalog Volumes)

```python
self.storage_provider = DatabricksStorageProvider(container="main.lake.datalake")
lake = DatabricksConfig.from_spark(spark, "main.lake.datalake")   # /Volumes/main/lake/datalake
# serverless / Spark Connect: DatabricksConfig.from_env(os.environ, "main.lake.datalake", secrets=cofre)
```

- No cluster, `DatabricksConfig.from_env` usa o caminho montado `/Volumes/...` com a
  identidade do job. Fora dele, usa o Files API do `databricks-sdk`:
  `DATABRICKS_HOST` + `DATABRICKS_CLIENT_ID` (OAuth M2M), com `DATABRICKS_CLIENT_SECRET`
  lido do cofre, ou a autenticação unificada do SDK (`DATABRICKS_CONFIG_PROFILE`).
- Variáveis do job: `DATABRICKS_VOLUME=main.lake.datalake`, `SECRETS_PROVIDER=databricks`
  e `DATABRICKS_SECRET_SCOPE=lake`.
- Permissões (menor privilégio) para o service principal do job:

```sql
GRANT USE CATALOG ON CATALOG main TO `sp-pipeline-vendas`;
GRANT USE SCHEMA ON SCHEMA main.lake TO `sp-pipeline-vendas`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME main.lake.datalake TO `sp-pipeline-vendas`;
```

  Use só `READ VOLUME` quando o pipeline só lê. No escopo de segredos, dê READ:
  `databricks secrets put-acl lake sp-pipeline-vendas READ`.
- Azure Databricks com ADLS Gen2 em *external location*: declare `AzureStorageProvider` e
  use `AzureConfig.from_spark`. A credencial vem da storage credential do Unity Catalog.

## AWS Glue e EMR

```python
self.storage_provider = AWSStorageProvider(container="corp-lake")
lake = AWSConfig.from_spark(spark, "corp-lake", scheme="s3")   # EMRFS/Glue: s3://
# fora do Spark (Lambda, ECS): AWSConfig.from_env(os.environ, "corp-lake") -> boto3 Bucket pela cadeia padrão
```

- No Glue e no EMR, o esquema do Spark é `s3://` (EMRFS). Em Spark open source, é `s3a://`
  (passe `scheme="s3a"`).
- Variáveis: `AWS_REGION`, `SECRETS_PROVIDER=aws` e `SECRETS_PREFIX=corp/`. No Glue, passe
  como parâmetros do job e monte com eles o cofre e o lake no script do job, antes de chamar o
  `main`. No EMR, use `spark.yarn.appMasterEnv.<VAR>` e `spark.executorEnv.<VAR>`.
- Política IAM mínima do papel do job:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:ListBucketMultipartUploads"], "Resource": "arn:aws:s3:::corp-lake"},
    {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
     "Resource": ["arn:aws:s3:::corp-lake/raw/*", "arn:aws:s3:::corp-lake/clear/*", "arn:aws:s3:::corp-lake/model/*",
                  "arn:aws:s3:::corp-lake/_control/*", "arn:aws:s3:::corp-lake/logs/*"]},
    {"Effect": "Allow", "Action": "secretsmanager:GetSecretValue",
     "Resource": "arn:aws:secretsmanager:sa-east-1:123456789012:secret:corp/*"}
  ]
}
```

  `s3:ListBucket` vale para o bucket inteiro: com uma condição por prefixo, o S3 responde 403 no lugar de 404 para
  arquivo que não existe, e a lib não sabe a diferença. `s3:DeleteObject` é preciso porque trocar a partição gravada pelo
  Spark apaga as partes antigas. Se o bucket ou o segredo usam CMK, dê `kms:Decrypt` e `kms:GenerateDataKey` na chave. A credencial vem do papel do job, nunca de chave
  de acesso no código.

## GCP Dataproc

```python
self.storage_provider = GoogleStorageProvider(container="corp-lake")
lake = GoogleConfig.from_spark(spark, "corp-lake")   # gs:// (conector do Dataproc)
```

- Variáveis: `GOOGLE_CLOUD_PROJECT`, `SECRETS_PROVIDER=gcp`. A credencial é a service
  account do cluster ou do batch (ADC). Fora do GCP, use Workload Identity Federation, não
  arquivo de chave. A tabela Delta é a exceção: o `deltalake` ainda não aceita Workload Identity Federation no GCS.
- Papéis na service account do job:
  - **`roles/storage.objectUser`** no bucket para ler e gravar. Use
    **`roles/storage.objectViewer`** para só ler. Uma IAM condition em
    `resource.name.startsWith(...)` restringe a leitura e a gravação a um prefixo, mas não vale para listar: a lib lista,
    então o papel precisa de `storage.objects.list` no bucket sem condição.
  - **`roles/secretmanager.secretAccessor`** só nos segredos usados.

## Snowflake (stage interno)

```python
self.storage_provider = SnowflakeStageProvider(container="CORP_DB.LAKE.DATALAKE")
lake = SnowflakeConfig.from_env(os.environ, "CORP_DB.LAKE.DATALAKE", secrets=cofre)   # motor Polars ou pandas
```

- A lib move arquivos com `PUT` e `GET`, lista com `LIST` e apaga com `REMOVE`. Carregar em
  tabela (`COPY INTO`) fica com o Snowflake. Nomes de arquivo aceitam só letras, números e
  `_ . / = + -`, e nenhuma aspa chega ao SQL. Como `REMOVE` apaga por prefixo, a lib
  recusa apagar quando o prefixo pega outros arquivos.
- Autenticação, sem senha. `SNOWFLAKE_AUTHENTICATOR` aceita:
  - `WORKLOAD_IDENTITY` (recomendado). Usa a identidade do ambiente (Azure, AWS ou
    GCP), sem segredo. Variáveis: `SNOWFLAKE_ACCOUNT` e
    `SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER=AZURE|AWS|GCP`. Precisa do conector 3.17 ou
    mais novo, e de um usuário de serviço criado com `WORKLOAD_IDENTITY` (veja *Workload
    identity federation* na documentação do Snowflake).
  - `SNOWFLAKE_JWT` (par de chaves). Variáveis: `SNOWFLAKE_USER` e `SNOWFLAKE_ACCOUNT`. Os
    segredos `SNOWFLAKE_PRIVATE_KEY` (PEM) e `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` (opcional)
    vêm do cofre.
  - Qualquer outro valor é recusado.
- Papel mínimo:

```sql
CREATE ROLE LAKE_RW;
GRANT USAGE ON DATABASE CORP_DB TO ROLE LAKE_RW;
GRANT USAGE ON SCHEMA CORP_DB.LAKE TO ROLE LAKE_RW;
GRANT READ, WRITE ON STAGE CORP_DB.LAKE.DATALAKE TO ROLE LAKE_RW;   -- só READ para quem lê
GRANT ROLE LAKE_RW TO USER SVC_LAKE;
```

## Configs das conexões

Cada config é uma dataclass cujo atributo tem o nome da variável, lida da fonte escolhida em `EnvSource`. Variável que falta é `ConfigError` (um
`ValueError`) na hora; segredo (atributo com `repr=False`) não aparece em `repr` nem em log.

```python
from corp_data.config.config import AzureConfig, DatabaseConfig, EnvSource

azure = AzureConfig(env_source=EnvSource.SPARK, spark_session=spark)    # variáveis do Spark (Synapse)
azure = AzureConfig(env_source=EnvSource.DOTENV, env_file_path=".env")  # arquivo .env (dev, extra [dotenv])
banco = DatabaseConfig(env_source=EnvSource.VAULT, secret_provider=cofre)  # cofre recebido, mesmos nomes
```

| Config | Variáveis |
|---|---|
| `AzureConfig` | `AZURE_APP_CLIENT_ID`, `AZURE_APP_CLIENT_SECRET`, `AZURE_APP_TENANT` (`credential()` devolve o `ClientSecretCredential`) |
| `GoogleConfig` | `GOOGLE_APP_CLIENT_ID`, `GOOGLE_APP_CLIENT_SECRET`, `GOOGLE_APP_TENANT` |
| `AWSConfig` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` |
| `DatabaseConfig` | `DB_HOST`, `DB_PORT` (número), `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_DRIVER` (padrão `postgresql`), `DB_SSLMODE` (padrão `require`) |

O serviço de banco gerado (`create-service X --type database`) recebe a config:
`XAuth.from_config(DatabaseConfig(env_source=EnvSource.VAULT, secret_provider=cofre))`.
`EnvSource.VAULT` lê os mesmos nomes do cofre recebido em `secret_provider=` (um
`SecretProvider`, abaixo); é a fonte recomendada em produção.

## Motores: Polars, pandas e Spark

O motor é declarado no config do pipeline, no `super().__init__(...)`, e diz que DataFrame os steps recebem e devolvem:

| Motor | Os steps usam | Quando |
|---|---|---|
| `Engine.POLARS` (padrão) | `polars.DataFrame` | O alvo cabe na memória de uma máquina |
| `Engine.PANDAS` | `pandas.DataFrame` | Steps que já existem em pandas, ou que usam uma biblioteca que só aceita pandas |
| `Engine.SPARK`, com `spark_session=` | `pyspark.sql.DataFrame` | O alvo não cabe numa máquina |

A leitura, a máscara, o contrato e a gravação são feitos em Polars nos dois primeiros. Com `Engine.PANDAS` só os steps
trabalham em pandas.

Com Spark (`SparkEngine`, em `base/engines.py` do pipeline):

- **Leitura pela URI.** Cada fonte-entidade é lida por `spark.read` na URI do provedor
  (`abfss://`, `s3a://`, `gs://`, `/Volumes/...` ou `file://`). Os formatos são `parquet`,
  `csv` e `delta`; para outros arquivos, use o motor Polars. As colunas do contrato são convertidas para o tipo
  da entidade com `try_cast`. Valor que não converte é `ContractError`, nunca nulo em silêncio,
  com a coluna, o tipo, quantas linhas falharam e o total, nunca o valor.
- **Log do Spark.** O log do próprio Spark (log4j) registra o nome original de cada arquivo lido, e a lib
  não controla esse log. Restrinja o acesso a ele como ao raw, ou suba o nível em produção
  (`spark.sparkContext.setLogLevel("FATAL")`).
- **Máscara nos executores.** O dado pessoal é mascarado com o mesmo `apply_masks` dos
  outros motores, lote por lote (`mapInArrow`). A coluna mascarada fica marcada no schema
  (`daedalus.masked`). A chave é lida no driver, que falha sem ela, e viaja na tarefa.
  Por isso **os executores precisam do wheel da lib instalado** (veja cada plataforma).
- **Steps** recebem e devolvem `pyspark.sql.DataFrame`. Fonte de serviço é lida
  no driver e vira DataFrame do Spark.
- Snowflake não tem URI para o Spark: com `SnowflakeStageProvider`, use o motor Polars.

### Gravação direta dos nós

Com `Engine.SPARK`, o alvo em **Parquet, Delta ou Unity Catalog** não passa pelo driver. Cada nó confere os tipos e as
regras, mascara e grava a sua parte. Chave repetida, `unique` e `min_rows` são contados no cluster. Com qualquer
erro no contrato, nada é gravado.

- **O Parquet vira uma pasta de partes.** Em vez de `venda_cliente.parquet`, a partição tem
  `venda_cliente/<instante>/part-*.parquet` e um `_partes.json`, que diz quais partes valem. Ele é escrito por
  último: gravação interrompida deixa a partição como estava. A lib, o CLI e os outros motores leem os dois formatos.
  Quem lê o lake por fora da lib precisa ler as partes listadas no `_partes.json`.
- **A sessão do Spark precisa de permissão de escrita no container do alvo.** Antes bastava a leitura, porque quem gravava era
  o cliente do lake.
- **`@check` recebe o alvo inteiro, e por isso o traz para o driver**, com o aviso `DriverCheck`. Se a regra olha uma linha por
  vez, declare `@check(each_row=True)` e cada nó confere a sua parte. O mesmo vale para regra própria (`Rule`) numa coluna.
- **Continuam passando pelo driver:** o arquivo a arquivo, o alvo em CSV, Iceberg ou banco SQL, e o Delta quando a sessão não
  tem o Delta Lake. Nesses casos, dimensione o driver para a maior partição do alvo.
- `WriteMode.APPEND` e `MERGE` num alvo Parquet leem e regravam a partição inteira, no cluster. Em tabela Delta ou do Unity
  Catalog, só as linhas que mudam.
- O resultado dos steps fica guardado no cluster (`persist`) entre a conferência e a gravação. O serverless não guarda, e o
  Spark refaz a conta.

## Local e CI

```bash
export LAKE_LOCAL_ROOT=/tmp/lake         # qualquer provedor lê e grava em /tmp/lake/<container>/...
export DATA_MASK_KEY=uma-chave-de-dev-com-mais-de-16
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
```

Para testar contra um Azure emulado, use o Azurite (`npm install azurite`) com
`DAEDALUS_ENV=dev`, `SECRETS_PROVIDER=env` e `AZURE_STORAGE_CONNECTION_STRING` apontando
para ele. O `url()` de um emulador é o endereço HTTP sem query string (nenhuma SAS vaza),
e o Spark não lê o emulador.

Para rodar os testes de nuvem do próprio DaedalusPy, veja [Testes do projeto](project_tests.md#testes-de-nuvem).

## `daedaluspy doctor`

```bash
daedaluspy doctor               # sem rede (o padrão; --offline deixa explícito)
daedaluspy doctor --connection  # abre cada conexão de lake dos pipelines e confere o acesso
daedaluspy doctor --json        # cada item: {name, status: ok|warn|fail|skipped, detail, fix}
```

Para cada nuvem usada pelas entidades, o doctor confere:

- o pacote do SDK (e diz qual extra instalar);
- a identidade ou o cofre configurado;
- a origem dos segredos (`SECRETS_PROVIDER` e a variável do cofre);
- com `--connection`, o alcance e a permissão de leitura no container, bucket, volume ou
  stage de cada entidade;
- a chave da máscara (item `máscara`).

### Chave da máscara

O doctor carrega a chave pelo mesmo caminho do `daedaluspy run`: com cofre, o `MaskConfig`
da própria lib do projeto (`EnvSource.VAULT` com o cofre de `SECRETS_PROVIDER`); em dev, a
`DATA_MASK_KEY` do ambiente. Assim, ele confere o que o pipeline vai encontrar, e não só se a
variável existe.

O peso do item depende do projeto. Basta uma coluna `personal` em qualquer entidade para
a chave ser obrigatória: o que não carrega é `FALHA` (saída 1). Sem dado pessoal, o mesmo
problema é `AVISO` (saída 0), porque nenhuma leitura depende da chave ainda.

| Situação | Com dado pessoal | Sem dado pessoal |
|---|---|---|
| Dev, chave ausente | `FALHA`: "chave de máscara ausente (DATA_MASK_KEY não definida)", com as entidades afetadas | `AVISO` |
| Dev, chave definida e curta (menos de 16 caracteres) | `FALHA` | `FALHA`: é erro de configuração |
| Fora de dev, sem cofre (`SECRETS_PROVIDER` ausente ou `env`) | `FALHA`: em produção a chave vem do cofre | `AVISO` |
| Cofre configurado, sem `--connection` (o padrão e `--offline`) | Confere só `SECRETS_PROVIDER` e a variável do cofre, sem rede. Variável faltando é `FALHA`. Completo é `ok`, e o detalhe diz que a chave não foi lida. | Variável faltando é `AVISO`. Completo é `ok`. |
| Cofre configurado, com `--connection` | Lê o segredo `DATA_MASK_KEY` no cofre. Segredo ausente ou sem acesso é `FALHA`. | `AVISO` |
| Lib sem `MaskKey` (base anterior à 2.0) ou que não importa | `FALHA`, com "rode `daedaluspy upgrade`" | `AVISO` |

"Dev" é `DAEDALUS_ENV` igual a `dev`, `ci`, `test` ou `local`, ou `LAKE_LOCAL_ROOT` definida
sem `DAEDALUS_ENV`. Qualquer outro valor de `DAEDALUS_ENV` conta como produção.

A variável do cofre é `AZURE_KEY_VAULT_URL` para `keyvault`, `synapse` e `fabric`,
`GOOGLE_CLOUD_PROJECT` para `gcp` e `DATABRICKS_SECRET_SCOPE` para `databricks`. O `aws` não
exige variável.

Com mais de uma lib com dado pessoal, sai um item por lib (`máscara <lib>`). O doctor
devolve o `MaskKey` da lib como o encontrou: não deixa cofre ligado nem chave em cache. O
valor da chave nunca aparece, nem o tamanho.

```bash
env -u DATA_MASK_KEY DAEDALUS_ENV=dev daedaluspy doctor   # projeto com dado pessoal: saída 1
SECRETS_PROVIDER=keyvault AZURE_KEY_VAULT_URL=https://cofre-dados.vault.azure.net/ \
  daedaluspy doctor --connection                          # lê DATA_MASK_KEY no Key Vault e testa o lake
```

Só nomes de variáveis aparecem, nunca valores. Qualquer item `FALHA` faz o doctor sair
com código 1. Cada falha também sai em quatro partes (o que, onde, como corrigir e "O
doctor só confere: nada foi alterado."), no stderr e em `errors[]` do `--json`.

## Limites conhecidos

- Os papéis acima seguem a documentação das plataformas, e os testes usam emuladores. Valide-os no
  primeiro deploy com `daedaluspy doctor --connection`.
- O que não foi testado em Delta, Iceberg e SQL está em [Tabelas](tables.md#limites).
- Com Spark, o alvo de uma partição é coletado no driver para validar e gravar um arquivo.
  Partições muito grandes pedem um driver maior, ou um alvo particionado em mais datas.
- `SparkFileSystem` precisa do Spark clássico (py4j). No Spark Connect e no serverless, use
  `from_env`.
- No Spark, entre os dois `rename` da troca há um instante em que o arquivo não está no
  caminho. Quem lê nesse instante recebe `StorageNotFound`, nunca um arquivo pela metade.
  O `rename` do Hadoop não sobrescreve, por isso a troca usa dois passos.
- O S3 grava com um `PutObject`, que aceita até 5 GiB por arquivo. Partição maior pede
  upload em partes, e a lib não faz isso.
- No Files API do Databricks e no stage do Snowflake não há leitura por faixa no SDK. O
  `audit lake` baixa o arquivo inteiro a cada leitura: uma para o rodapé do Parquet, outra
  para as estatísticas quando a entidade tem retenção, e uma para o cabeçalho do CSV. No
  cluster, prefira o Volume montado (`DatabricksConfig.from_env` dentro do Databricks) ou
  `from_spark`.
- No disco local e no Volume montado, o `stat` lê o arquivo inteiro para calcular o etag
  (SHA-256), porque o sistema de arquivos não dá um. O pipeline arquivo a arquivo usa esse
  etag para saber se o arquivo mudou.
- A retenção (`retention`) baixa a partição inteira para contar e reescrever linhas. Esse
  é o trabalho dela, mesmo quando só apaga o arquivo.
- A máscara no Spark roda nos executores. Eles precisam da mesma versão da lib que o
  driver, e a chave HMAC viaja serializada na tarefa, dentro do cluster.
