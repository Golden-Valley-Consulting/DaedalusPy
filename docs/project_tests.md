# Testes do projeto DaedalusPy

Esta página é para quem contribui com o DaedalusPy. Para testar o seu projeto, veja [Testes](tests.md).

## Rodar

```bash
pip install -e ".[dev]"
pytest -n logical --dist loadfile -rs   # em paralelo, como no CI; cobertura mínima de 85%; -rs mostra o motivo de cada teste pulado
pytest -m "not slow"      # pula os testes que instalam a lib gerada num venv temporário
ruff check .
mypy daedaluspy
bash scripts/e2e.sh       # roteiro ponta a ponta do CLI (todos os comandos e busca de dado pessoal vazado)
```

`make ci` roda o lint, os testes e o roteiro, que é o que o CI exige. Rode antes do push, com o Azurite e o Java
instalados: a maior parte das falhas do CI era de teste que ninguém tinha rodado antes.

Os testes de nuvem pedem dependências extras e, sem elas, são pulados: veja [Testes de nuvem](#testes-de-nuvem).

`scripts/e2e.sh` cria numa pasta temporária uma lib com dado pessoal, governa o
código gerado, roda do `create-lib` ao `governance export` e ao `test`, confere o
código de saída de cada comando e procura um CPF, um e-mail, um nome, a chave da
máscara e um segredo "canários" em todas as saídas e artefatos fora do raw.
`E2E_KEEP=1` mantém a pasta; `DAEDALUSPY` e `PYTHON` escolhem os executáveis.

`tests/test_independence.py` constrói o wheel da lib do exemplo, instala num
venv sem `daedaluspy` e roda o pipeline: prova que o código gerado não depende
do gerador. Ele precisa de rede para o build isolado.

## Testes de nuvem

Nenhum teste da suíte automática fala com uma nuvem real. Cada nuvem tem um emulador ou um dublê, e o SDK é o
de verdade sempre que existe emulador:

| Nuvem | Como o teste fala com ela | Precisa de |
|---|---|---|
| Azure Blob / ADLS Gen2 | Azurite, processo próprio, pela rede local | Node 22+ e `npm install azurite@3.38.0` |
| AWS S3 e Secrets Manager | moto, no mesmo processo (`mock_aws`), com credenciais falsas | o extra `cloud-tests` |
| Google Cloud Storage | gcp-storage-emulator, no mesmo processo, numa porta livre. O `google-cloud-storage` real fala HTTP com ele por `STORAGE_EMULATOR_HOST`. | o extra `cloud-tests` |
| Spark | Spark local | o extra `cloud-tests` e Java 17+ (`JAVA_HOME`); no Windows, gravar pede também o Hadoop com `winutils.exe` (`HADOOP_HOME`) |
| Databricks Files API, Snowflake, Key Vault, GCP Secret Manager, `dbutils.secrets` | dublês com a assinatura dos SDKs (`tests/cloud_fixtures.py`) | nada |
| Delta e Iceberg | Os SDKs reais (`deltalake`, `pyiceberg`) em disco; Delta também no Azurite e no servidor do moto | o extra `cloud-tests` |
| SQL e T-SQL | sqlite sempre; PostgreSQL e SQL Server reais quando a URL é dada | `DAEDALUS_TEST_POSTGRES_URL` e `DAEDALUS_TEST_MSSQL_URL` |
| Snowflake e BigQuery (tabelas) | fakesnow, e um cliente falso do BigQuery sobre o DuckDB (`tests/warehouse_fixtures.py`) | o extra `cloud-tests` |
| Glue | O servidor do moto, com o `pyiceberg` real | o extra `cloud-tests` |
| Redshift | PostgreSQL com as views `svv_*` | `DAEDALUS_TEST_POSTGRES_URL` |
| Synapse e Fabric Warehouse | SQL Server; o Fabric pede o servidor em UTF-8 (`MSSQL_COLLATION=Latin1_General_100_CI_AS_SC_UTF8`) | `DAEDALUS_TEST_MSSQL_URL` |
| Delta e Unity Catalog no Spark | Spark local com o Delta Lake | `DAEDALUS_TEST_DELTA_SPARK`, com as coordenadas do pacote |

Instalação, uma vez:

```bash
pip install -e ".[dev,cloud-tests]"
npm install --prefix ~/ferramentas/azurite azurite@3.38.0
export AZURITE_BLOB_BIN=~/ferramentas/azurite/node_modules/.bin/azurite-blob
```

Rodar:

```bash
python -m pytest -rs                                  # tudo; -rs mostra o motivo de cada teste pulado
python -m pytest tests/test_cloud_storage.py -rs      # contrato de storage em cada provedor
python -m pytest -m integration -rs                   # só os que precisam do Azurite (e o da lib sem daedaluspy)
python -m pytest -m "not integration"                 # sem Azurite
python -m pytest tests/test_table_formats.py -rs      # tabelas: todos os destinos
python -m pytest tests/test_table_catalog.py -rs      # tabelas: catálogo e conexão de cada plataforma
# Delta no Spark roda sozinho: a sessão do Spark é uma só por processo
DAEDALUS_TEST_DELTA_SPARK=io.delta:delta-spark_4.3_2.13:4.5.0 python -m pytest tests/test_table_spark.py -rs
```

Com `AZURITE_BLOB_BIN`, a sessão de teste sobe um Azurite em `127.0.0.1`, numa porta livre e
numa pasta temporária, e o derruba no fim. Para usar um Azurite que já está rodando,
defina `AZURITE_CONNECTION_STRING`:

```bash
azurite-blob --silent --location /tmp/azurite --blobHost 127.0.0.1 --blobPort 11000 \
  --skipApiVersionCheck --disableTelemetry --loose &
export AZURITE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=<chave pública do Azurite, em tests/cloud_fixtures.py>;BlobEndpoint=http://127.0.0.1:11000/devstoreaccount1;"
python -m pytest -m integration -rs
```

Sem Azurite, sem SDK ou sem Java, o teste é pulado e diz o que instalar (`-rs` mostra). A
suíte não falha por falta de emulador. Por isso, confira os pulados antes de dizer que a
nuvem foi testada. No CI, o job "Integração (Azurite, Spark, e2e)" de
`.github/workflows/test.yml` instala tudo e roda a suíte com o Azurite e o `scripts/e2e.sh`.

O que cada arquivo cobre:

- `tests/test_cloud_storage.py`: o contrato de storage igual em disco local, Azurite, moto,
  emulador do GCS, Volume montado, Files API e stage do Snowflake. Inclui gravação
  interrompida (Ctrl-C no `Put Block List`, no `PutObject`, no upload do GCS e no
  `os.replace`), `delete` que some da listagem e leitura por faixa no `audit lake`.
- `tests/test_cloud_spark.py`: o mesmo contrato e o pipeline no Spark local, inclusive a
  troca interrompida no `rename`.
- `tests/test_cloud_secrets.py`: cada `SecretProvider`, e que nenhum valor de segredo
  aparece em mensagem.
- `tests/test_cloud_doctor.py`: o `doctor` por nuvem, a chave da máscara e o
  `--connection` no Azurite.
- `tests/test_cloud_e2e_azurite.py`: o roteiro completo, descrito abaixo.

`tests/test_cloud_e2e_azurite.py` roda o mesmo roteiro do exemplo vendas no lake
local e no Azurite, e exige o mesmo resultado nos dois: códigos de saída, arquivos no
container, dado lido pela lib e achados. O roteiro cobre:

- `run` duas vezes (mesmo DataFrame), `run --until` (nada gravado) e `--until` com step
  inexistente (2);
- fonte ausente (1, com o caminho, e o alvo anterior intacto);
- `show` mascarado, `--unmask` (2) e `show` sem a chave (1);
- `build`, `backfill` (3 partições, `--dry-run` sem gravar, `--from` maior que `--to` dá 2,
  dia sem raw dá 1 com o comando de reprocesso) e `freshness` (vencida dá 4);
- `audit lake` com órfão e Parquet gravado sem a lib (3, somente leitura);
- `privacy subject` pelo stdin, `governance export` para pasta e para o lake;
- `retention`: o plano não grava, e o `--apply` apaga pelo `StorageProvider.delete` e
  grava o controle. Um segundo `--apply` não muda nada.

