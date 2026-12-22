# Contrato de storage

O que cada provedor da lib garante e como ele faz isso em cada nuvem. Leia se você mantém a lib ou
investiga um problema de storage. Para configurar a sua nuvem, veja [Nuvens](clouds.md).

## Operações

O contrato é testado igual em cada provedor (`tests/test_cloud_storage.py`, disco local,
Azurite, moto, gcp-storage-emulator, Volume montado, Spark local e os dublês do Files API e
do Snowflake):

| Operação | Comportamento em todo provedor |
|---|---|
| `save_data_buffer` | **Atômica.** Quem lê vê o arquivo anterior ou o novo inteiro. Falha ou Ctrl-C no meio deixa o anterior intacto e nenhum pedaço visível. |
| `read_range(path, offset, length, storage_client)` | Só a faixa pedida. Além do fim devolve menos bytes, ou `b""`. Arquivo ausente é `StorageNotFound`. |
| `list_paths` | Só arquivos, em ordem, relativos ao container. Pasta não é arquivo, e temporário da gravação também não. `"raw/vend"` não casa com `raw/vendas/…`. |
| `stat` | Tamanho, data de gravação em UTC e etag, sem baixar o conteúdo. O etag muda quando o conteúdo muda. |
| `delete` | Apaga um arquivo, que some da listagem. Apagar o que não existe é `StorageNotFound`, nunca silêncio. |

## Escrita atômica e leitura por faixa

| Provedor | Escrita atômica | `read_range` |
|---|---|---|
| Local, Volume montado | temporário oculto (`.<nome>.<uuid>.tmp`) e `os.replace` | `seek` no arquivo |
| Spark (`SparkFileSystem`) | temporário e `rename`. O arquivo anterior sai do caminho (`.bak`) e volta se a troca falhar. | `seek` no `FSDataInputStream` |
| Azure Blob / ADLS Gen2 / OneLake | acima de 64 MiB o SDK manda blocos (`Put Block`), e só o `Put Block List` publica o blob | `download_blob(offset, length)` |
| AWS S3 | um `PutObject`: o objeto só existe quando a requisição termina | `GetObject` com `Range: bytes=…` |
| GCS | upload simples ou resumable: o objeto só existe quando o upload é finalizado | `download_as_bytes(start, end)` |
| Databricks Files API, Snowflake stage | `upload(overwrite=True)` e `PUT … OVERWRITE=TRUE`, atômicos pelo serviço | sem faixa no SDK: baixa e corta |

## Listagem, metadado e exclusão

| Provedor | `list_paths` | `stat` | `delete` |
|---|---|---|---|
| Local, Volume montado | `rglob` na pasta. O temporário da gravação (`.<nome>.<uuid>.tmp`) não entra. | `os.stat`. O disco não tem etag, então o etag é o SHA-256 do conteúdo, e o arquivo é lido para calculá-lo. `last_modified` é só o `os.stat`, sem ler o arquivo. | `unlink` |
| Spark (`SparkFileSystem`) | `listFiles` recursivo. `.tmp`, `.bak` e `.crc` de trabalho não entram. | `getFileStatus`. O etag é tamanho + horário. | `delete`, depois de conferir que o arquivo existe |
| Azure Blob / ADLS Gen2 / OneLake | `list_blobs(name_starts_with=…)`. Pasta do ADLS Gen2 não entra (veja abaixo). | `get_blob_properties` (HEAD) | `delete_blob`. O 404 vira `StorageNotFound`. |
| AWS S3 | `objects.filter(Prefix=…)` | `HeadObject` | `HeadObject` e depois `DeleteObject`. O S3 aceita apagar objeto que não existe, então a lib confere antes. |
| GCS | `list_blobs(prefix=…)` | `get_blob` (só metadado) | `blob.delete`. O 404 vira `StorageNotFound`. |
| Databricks Files API | `list_directory_contents`, descendo nas pastas. Pasta ausente devolve lista vazia. | `get_metadata` (HEAD). O etag é tamanho + horário. | `files.delete` |
| Snowflake stage | `LIST @stage/prefixo/` | a linha do `LIST` (tamanho, MD5, horário) | `REMOVE`, só quando o prefixo pega exatamente esse arquivo |

Em todos, o prefixo da listagem é uma pasta. Chave terminada em `/`, que é marcador de pasta
no S3 e no GCS, não entra na lista. O horário do `stat` sai sempre em UTC.

`last_modified(client, path)` devolve só o horário de gravação (UTC). É o que o `freshness`
usa (`last_partition`): na nuvem é o mesmo HEAD do `stat`; no disco e no Volume montado é o
`os.stat`, sem o SHA-256 do conteúdo. O `audit lake` lê a listagem, o rodapé do Parquet e o
cabeçalho do CSV (`read_range`), nunca o arquivo inteiro. `tests/test_metadata_only.py` prova
os dois com um storage que conta os bytes lidos.

No ADLS Gen2 com namespace hierárquico, o Blob API lista cada pasta como um blob vazio
com metadata `hdi_isfolder=true`. O `AzureStorageProvider` descarta esses blobs, então
pasta não vira arquivo órfão no `audit lake`.

## Auditoria do lake na nuvem

O `audit lake` só lê metadado e não grava nada. Num lake de nuvem, ele também não baixa os
arquivos: pede só os bytes de que precisa, pelo `StorageProvider.read_range`.

| Formato | O que o audit lê | Quanto sai do storage |
|---|---|---|
| Parquet | O tamanho pelo `stat` (um HEAD) e o fim do arquivo. Do rodapé saem o schema, a metadata (`daedalus.masked`, identificador da chave) e o menor valor de cada row group, usado na retenção. | Os últimos 64 KiB, buscados uma vez por leitura do rodapé. Rodapé maior que isso pede outra faixa. |
| CSV | A primeira linha (o cabeçalho) | Faixas de 64 KiB desde o começo até achar o fim da linha, no máximo 1 MiB |

Como cada provedor atende:

| Provedor | Como o audit lê |
|---|---|
| Local, Volume do Databricks montado | O pyarrow abre o caminho no disco (ou em `/Volumes/...`) e lê o rodapé com `seek`. Não passa pelo `stat`, que no disco calcularia o hash do arquivo inteiro. |
| Azure Blob / ADLS Gen2 / OneLake, S3, GCS, Spark | `stat` e faixas: `download_blob(offset, length)`, `GetObject` com `Range`, `download_as_bytes(start, end)` e `seek` no Hadoop FileSystem |
| Databricks Files API, Snowflake stage | O SDK não tem faixa: cada faixa baixa o arquivo e corta (veja os limites) |

A leitura por faixa vem da base 2.1 da lib. Lib com base anterior, sem `read_range`, ainda
baixa o arquivo inteiro para ler o rodapé: rode `daedaluspy upgrade`.
