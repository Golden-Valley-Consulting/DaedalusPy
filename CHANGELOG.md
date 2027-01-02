# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/);
versões seguem [SemVer](https://semver.org/lang/pt-BR/).

## [Não lançado]

## [2.4.0] - 2027-01-02

O `COPY` e o `Engine.SQL` foram conferidos em motores locais e pelos comandos que a lib envia. Nenhum dos dois rodou ainda numa conta real
do Snowflake, do Redshift, do Synapse ou do Fabric.

### Adicionado
- **Step em SQL.** `SqlStep` roda um `SELECT` no Polars, no pandas, no Spark ou, com `Engine.SQL`, dentro do Snowflake e do Redshift.
- **Proteção do SQL.** O texto do `SqlStep` é conferido no `check` e no run: só lê as fontes do step e só chama função permitida. O valor do
  Python entra como literal. Pede o extra `step-sql`.
- **Carga por arquivo.** Com `LoadArea`, o Redshift, o Synapse e o Fabric carregam por `COPY` no lugar de `INSERT`.

## [2.3.0] - 2027-01-02

O Unity Catalog foi testado num workspace real do Azure Databricks, em serverless, depois da 2.2.0. As outras plataformas com
catálogo continuam testadas só em motores locais: veja os limites em `docs/tables.md`.

### Adicionado
- **`daedaluspy monitor`**: página de governança ao vivo, com o que pede ação e de quem é, execuções por data, qualidade,
  catálogo, linhagem, privacidade e conformidade. Os gráficos filtram as listas, e as
  cores vêm da meta de cada indicador, por área do DAMA-DMBOK. Mostra os ambientes e as nuvens lado a lado: cada ambiente mede e publica com
  `--collect --publish`, e a página busca pelo botão ou sozinha. O lugar é cadastrado na tela Fonte (`monitor_source.json`), em Azure,
  Fabric, AWS, Google Cloud, Databricks ou Snowflake. Uma falha fica à vista até a mesma data ser refeita. `--output` grava a
  página, e `--check` sai com 3 se há problema crítico. O `--collect` lê no lake as execuções que o `Logger` da lib gravou: a lib, os
  pipelines e o monitor podem ficar em repositórios separados, e o pipeline pode rodar em serverless, sem o DaedalusPy.
- **`daedaluspy privacy erase`**: elimina um titular a pedido dele, em arquivo e tabela, com plano, protocolo e conferência no
  fim. Respeita `legal_hold` e `--keep`.
- **`daedaluspy privacy incident`**: registro de incidente com os dados afetados tirados do código e os prazos da LGPD e da GDPR.
- **`daedaluspy governance quality`**: nota de 0 a 100 por entidade e dimensão; `--min` barra no CI. O `governance export` ganha a
  tabela `gov_quality_score`.
- **`daedaluspy governance report`**: página do comitê, com o que precisa de decisão, os domínios e a evolução.
- **`daedaluspy governance contract`**: contrato de cada entidade no padrão aberto ODCS 3.1.0; `--check` avisa quando fica atrás.
- **`daedaluspy privacy ripd`**: relatório de impacto por domínio, que volta para revisão quando o tratamento muda no código.
- **`daedaluspy discover`**: lê um lake ou banco que já existe e gera o rascunho das entidades, com colunas, tipos, chave e o
  dado pessoal marcado para revisão. O que a lib não consegue ler sai com o motivo. Só lê, e nenhum valor aparece.
- **CSV com outro separador e encoding**: `HandlerFactory.get_file_handler("csv", separator=";", encoding="cp1252")` lê e grava o
  CSV que o Excel em português exporta, em todos os motores, na auditoria e na retenção. O `discover` reconhece os dois sozinho e
  passa a trazer as colunas reais de JSON e Excel. Rode `daedaluspy upgrade`: a base da lib passa à 2.3.0.

### Documentação
- Novo [Guia para agentes de IA](docs/ai_agents.md): as regras, o que pede autorização, o fluxo completo, como ler o `--json` e o texto
  para o `AGENTS.md` do projeto.
- Nova página [Visão geral](docs/overview.md), com os objetivos, os papéis, cada entrega e os casos de uso. O README foi reescrito no mesmo
  sentido, em português e em inglês.

### Mudou
- **Python 3.11 ou superior**, no DaedalusPy e na lib gerada; o CI testa do 3.11 ao 3.15. O 3.10 perdeu o suporte oficial em outubro de
  2026, e o `pyarrow` sem a falha de segurança abaixo não existe para ele. Quem está no 3.10 fica na 2.2.0. No Databricks, use o Runtime
  15.4 LTS ou mais novo.

### Segurança
- **`pyarrow` a partir da 26.0.1.** Nas versões anteriores, um Parquet malicioso pode executar código (GHSA-9v8h-qqgm-4m35).
  O `requirements.txt` da lib gerada continua aceitando as anteriores (`pyarrow>=14.0.1`), porque a versão quem define é o cluster: confira a
  que está instalada onde a sua lib roda e, se ele aceitar, suba o mínimo.
- O aviso de segredo lido de variável de ambiente fora de desenvolvimento é um texto fixo: nada do ambiente entra no log.
- No repositório: o gitleaks roda antes de cada commit, um teste recusa qualquer texto com formato de credencial, e o CI e a publicação
  só instalam dependências travadas por hash, inclusive o `setuptools`, que monta o pacote.

### Corrigido
- **Iceberg e Glue locais no Windows**: toda gravação no catálogo local (`LAKE_LOCAL_ROOT`) falhava com `OSError`, porque o endereço
  da pasta ia num formato que o `pyarrow` recusa. Rode `daedaluspy upgrade` na lib.
- **Processo que quebrava ou ficava preso ao encerrar**: depois de ler Parquet, cerca de 1 em cada 100 comandos curtos no Linux terminava o
  trabalho e então caía com o código 134 (Python 3.10) ou não encerrava nunca (Python 3.13). Rode `daedaluspy upgrade` na lib.
- **Id da execução cortado no log**: cerca de 1 em cada 60 ids tem dígitos com forma de telefone ou cartão, e a limpeza de dado
  pessoal os trocava por `***`. O log não casava com a execução, e o monitor podia contá-la duas vezes. Rode `daedaluspy upgrade` na lib.
- **Managed identity no SQL Server, no Synapse e no Fabric**: sem usuário, a conexão era recusada pelo driver ODBC. A
  correção foi conferida no texto enviado ao driver, não em conta real.
- **Inteiro acima de 2^53** não é mais arredondado na conversão para o tipo do contrato.
- **Raw pelo Spark** mantém a coluna que a origem mandou e o contrato não declara, como já fazia nos outros motores.
- **Arquivo a arquivo**: a saída antiga que não pôde ser apagada fica anotada e é apagada no run seguinte, em vez de deixar o dado em dobro.
  O arquivo que falhou e foi corrigido na origem volta a ser processado, mesmo com `reprocess_changed_files=False`.
  Isso vale também para o arquivo renomeado, para a chave de máscara trocada e para o arquivo que saiu da origem. `Window.latest()` na fonte
  arquivo a arquivo lê a última data com arquivo; antes, lia só o dia do run.
  O controle aponta a saída nova antes de a antiga ser apagada: uma queda entre as duas não deixa o alvo sem saída.
  Um arquivo com erro não para mais os outros quando o alvo é MERGE, e a mesma entidade pode ser lida inteira e arquivo a arquivo no mesmo pipeline.
- **`optional` com `Window.latest()`**: a fonte ainda sem partição entra vazia, em vez de parar o run.
- **`--exclude`** tira mesmo o pipeline. Se a entidade que ele grava continuava na seleção, `run`, `build` e `backfill` o executavam. O
  comando que o `backfill` sugere para reprocessar as datas que falharam também leva o `--exclude`.
- **Lista e campo aninhado no Spark**: a coluna que a lib lê e entrega ao step do Spark continua lista ou estrutura. Antes, virava texto.
  A coluna binária também chega como binária.
- **Erro do Spark com valor do dado**: o Spark só faz a conta depois do step, e a mensagem do erro ia inteira para o `run_results.json` e para o
  controle. Agora sai só o tipo do erro, também no `run --until`.
- **APPEND e MERGE** não mudam mais o que já estava gravado: inteiro grande, `Decimal`, texto de CSV e campo aninhado voltam iguais.
- **Excel**: número com mais de 15 dígitos e texto que começa com `=` são gravados e lidos sem mudança. O número grande fica na planilha
  como texto, porque o Excel o arredondaria: uma soma na planilha não o conta.
- **Retenção e eliminação de titular em Excel** não mudam mais as outras linhas. O CPF e o CEP gravados como texto viravam número, sem o zero à
  esquerda, e a pessoa não era mais achada no pedido seguinte.
- **APPEND e MERGE com coluna pessoal** de data ou número funcionam em clear e model. Antes, paravam no contrato.
  O `@check` que olha o alvo inteiro e usa uma coluna dessas pede `each_row=True`: nas linhas já gravadas só há o valor mascarado.
- **`@check` e `unique` em coluna pessoal, no APPEND e no MERGE em arquivo**: a mesma pessoa em dois runs é reconhecida, também no Spark. Antes, a
  linha nova chegava aberta ao lado da antiga mascarada, e o repetido era gravado sem aviso.
  No `@check`, com máscara `PARTIAL` ou `REDACT`, que não distingue pessoas, sai o aviso `MaskedComparison` no lugar da recusa. Ele sai também
  quando a regra acusa o próprio valor mascarado e por isso não dá para conferir a repetição.
  O `unique` recusa o texto repetido em qualquer máscara: nessas colunas, use `HMAC`.
- **Coluna pessoal decimal no Polars 1.30**, a versão mínima: a máscara parava com "not yet implemented".
- **Valor padrão de coluna** (`default`) entra no tipo do contrato, sem truncar.
- **MERGE em banco que não diferencia maiúscula** (SQL Server, Synapse, Fabric e MySQL): `001A` não apaga mais `001a`. No MySQL, o MERGE inteiro
  fica numa transação só.
- **Retenção com linha sem data de partição**, gravada por fora da lib: a retenção trata as outras e termina com falha, que aponta a linha. Não
  alcança mais o resto da tabela.
  A busca de titular numa tabela assim sai como incompleta, nunca como "não encontrado", e o `audit cloud` sai como "não verificado".
- **`governance quality`**: uma entidade só com `freshness` medida não é mais aprovada.
- **Política da empresa que não carrega** agora é erro no `check`. Antes, as regras dela ficavam de fora sem aviso.
  Uma `@policy` com o código de outra também é erro.
- **Projeto dentro de uma pasta `tests` ou `governance`**: o nome da pasta de cima não desliga mais a varredura de privacidade.
- **Lib em submódulo git**, ou inteira ignorada pelo git, também passa pela varredura de privacidade do `check`. O submódulo
  que não foi baixado sai como aviso.
- **`create-step`**: o teste gerado importa a fonte com o apelido do config, e a descrição que quebraria o `steps.py` é recusada.
  Fonte repetida no `--reads` entra uma vez só. O `create-pipeline` recusa fonte com nome que o código gerado já usa, como `target` ou `data`.
- **README do pipeline com Fabric Warehouse**: mostra `FabricWarehouseConfig.from_env(..., database=...)`. O nome antigo, `warehouse=`,
  parava com `TypeError`.
- **Segredos no Synapse com Spark 3.5**: a leitura do Key Vault com linked service falhava, porque o `notebookutils` novo não o
  aceita. A lib agora usa o `mssparkutils`. Rode `daedaluspy upgrade` na lib.
- **`freshness` numa entidade sem prazo** agora diz a partição mais nova que existe, em vez de sair sem data. A entidade segue sem
  cobrança de atraso, e o monitor passa a medir a qualidade dela.
- **Tabela do Unity Catalog dentro do Databricks**: `freshness`, `test`, `audit` e o `monitor --collect` abrem a tabela pelo Spark do próprio
  job. Antes pediam um SQL warehouse. Com `DATABRICKS_HTTP_PATH` definida, o warehouse continua valendo.
- **`PRIV-07` no serviço**: o código de `<lib>/service/` pode abrir em memória o arquivo que baixou (`pl.read_csv(io.BytesIO(...))`). Ler um
  caminho do lake por lá continua sendo erro.
- **`PRIV-09` com endereço do Azure**: `abfss://container@conta.dfs.core.windows.net` não é mais acusado como e-mail.
- **`PRIV-09` com o contrato ODCS**: o contato do domínio que o `governance contract` grava não é mais acusado como e-mail vazado. Outro
  e-mail no mesmo arquivo continua sendo erro.
- **`freshness` com uma entidade que não abre** mede as outras e diz o motivo daquela. Antes, a medição inteira parava.

## [2.2.0] - 2026-12-27

### Mudou
- **Polars é o motor padrão.** Pipeline novo nasce com `engine=Engine.POLARS`, e a lib lê, mascara, valida e grava em
  Polars. O pandas continua como opção: `engine=Engine.PANDAS`. O Spark continua igual nos steps.
- **O Spark grava direto dos nós** em Parquet, Delta e Unity Catalog: cada nó confere o contrato, mascara e grava a sua
  parte, e o alvo não passa mais pelo driver. O Parquet gravado pelo Spark vira uma pasta de partes, publicada de uma
  vez pelo `_partes.json`. Veja `docs/clouds.md`.
- **Data em texto não é mais adivinhada.** O que não é `AAAA-MM-DD` para com erro até a coluna dizer o formato:
  `Column("data", date, date_format="%d/%m/%Y")`. Antes, `01/07/2026` era lido como 7 de janeiro.
- CSV sem cabeçalho para com erro; antes, a primeira linha virava nome de coluna.
- Duas linhas com a mesma chave pessoal escrita de jeitos diferentes (CPF com e sem ponto) contam como chave repetida.
- `create-pipeline` com fonte e alvo em containers diferentes gera um parâmetro por container (`lake_bronze`, `lake_prata`).
- `check` acusa (`DPY001`, erro) o arquivo base da lib ou do pipeline editado à mão.
- `create-pipeline` e `create-lib --force` param numa lib com a base de outra versão e pedem o `upgrade`.
- `@check` ganhou `each_row=True` (a regra olha uma linha por vez, e o Spark a confere em cada nó) e `engine="pandas"`; `Rule` também.

### Segurança
- Um lote de endurecimento da máscara, das mensagens de erro, da retenção e do Unity Catalog. Atualize a base das suas libs.
- Chave de máscara com menos de 5 caracteres diferentes é recusada.
- Campo que o contrato não declara, num JSON lido do raw, sai `***`, como a coluna de uma tabela.
- O contrato da entidade vai inteiro para os nós do Spark, e o nó para se as colunas pessoais não forem as que o driver viu.

### Como atualizar
Rode `daedaluspy upgrade`. O seu código em pandas continua em pandas: o `upgrade` escreve `engine=Engine.PANDAS` nos
configs, `engine="pandas"` nos `@check` e nos testes, e põe o `polars` nos `requirements.txt`. Confira à mão:
1. **`read_data_by_*`, `fake()` e `mask()` chamados direto** (num notebook, num serviço) devolvem Polars. Acrescente
   `.to_pandas()` onde o resto do código espera pandas.
2. **Data em texto fora de `AAAA-MM-DD`**: ponha `date_format` na coluna.
3. **Pipelines com Spark**: a identidade do cluster precisa gravar no container do alvo, e o wheel novo da lib precisa estar
   nos nós. Quem lê o Parquet do alvo por fora da lib passa a encontrar a pasta de partes.
4. Os `@check` da entidade gravada pelo Spark trazem o alvo ao driver até você declarar `each_row=True`.
5. **Processador sem AVX2** (em geral, de antes de 2013): o Polars fecha o Python sem erro. Rode `pip install "polars[rtcompat]"`.

### Corrigido
- O `audit lake` não dá mais `LAKE-12` num log da própria lib cujo nome sorteado lembra um telefone.
- `upgrade` põe o `engine` no fim da chamada e confere cada arquivo antes de gravar: com argumento por posição, o código
  ficava inválido. Também ajusta `Rule`, imports em várias linhas e testes de Spark, avisa a linha do que não ajusta e põe
  os extras novos no `setup.py`.
- Spark lê CSV pelo nome da coluna, junta partições com colunas diferentes e lê data e hora igual ao Polars.
- Unity Catalog: a retenção apaga também o que estava em deletion vectors. Primeira gravação funciona só com a permissão
  no schema, sem poder criar schema, em todas as plataformas.
- `create-service --models` aceita `date`, `datetime` e `decimal`. `build-wheel` não leva entidade apagada. Entidades com o
  mesmo nome em camadas diferentes funcionam no pipeline, no seletor e nos relatórios.
- Retenção: id inteiro grande com nulo não perde precisão, e entidade em guarda legal não é marcada como tratada.
- `audit lake`: arquivo corrompido não para a auditoria (`LAKE-14`), partes do Spark são conferidas (`LAKE-15`), `--prefix`
  errado sai com 2, e pastas com `_` dentro das camadas são vistas.
- OneLake aceita workspace e lakehouse por GUID. Managed identity com client id funciona no SQL Server, no Synapse e no Fabric.

### Adicionado
- **Linhagem no padrão OpenLineage.** Cada run avisa o início e o fim a um catálogo (DataHub, OpenMetadata, Marquez), com
  as fontes, o alvo, as colunas, a marca de dado pessoal, os donos e as linhas. No CLI, defina `OPENLINEAGE_URL` e
  `OPENLINEAGE_NAMESPACE`; no notebook, passe `lineage=Lineage(...)` ao config. Sem isso, nada é enviado. Catálogo fora do
  ar vira aviso e não derruba o run. Veja `docs/lineage.md`.
- **`daedaluspy audit cloud`**: confere a nuvem inteira contra o código (containers, tabelas, catálogo e cada valor pessoal)
  e diz, por entidade, se está conforme. `--publish` guarda o resultado no container. Veja `docs/governance.md`.
- **Tabela no catálogo de cada plataforma.** `create-data --cloud unity` (Databricks), `snowflake_db`, `bigquery`,
  `redshift`, `glue`, `synapse_sql` e `fabric_warehouse` gravam direto numa tabela, com o mesmo contrato, a mesma
  máscara e os mesmos métodos da entidade. Cada gravação troca a parte da tabela de uma vez.
- **Catálogo integrado.** A docstring da entidade, a descrição das colunas e a marca de dado pessoal vão para o catálogo no
  Unity Catalog, no Snowflake, no BigQuery, no Redshift, no Glue e em todo catálogo Iceberg.
- `OneLakeStorageProvider(..., schema="dbo")` grava a tabela Delta em `Tables/`, que o lakehouse do Fabric registra sozinho.
- O engine Spark lê e grava a tabela do Unity Catalog direto, sem passar pelo driver.
- Configs `UnityCatalogConfig`, `SnowflakeDatabaseConfig`, `BigQueryConfig`, `RedshiftConfig`, `GlueConfig`,
  `SynapseConfig` e `FabricWarehouseConfig`, e os extras `[unity]`, `[bigquery]`, `[redshift]` e `[glue]` na lib gerada.

O lake no Azure foi testado em contas reais (Blob e ADLS Gen2, Delta e login do Entra ID). As outras nuvens e as tabelas nas
plataformas (Unity Catalog, Snowflake, BigQuery, Redshift, Glue, Synapse e Fabric), não: veja os limites em `docs/tables.md`.
Libs que já existem ganham tudo isso com `daedaluspy upgrade`.

## [2.1.1] - 2026-12-24

### Corrigido
- Os links da página do PyPI abrem: o `README.md` usa o endereço completo do GitHub, porque o PyPI não
  resolve caminho relativo.
- Os READMEs não dizem mais que a 2.1 pode não estar no PyPI.

## [2.1.0] - 2026-12-23

Grafo, seleção e monitoramento do projeto, e pipeline arquivo a arquivo completo.
Libs 2.0.0 sobem com `daedaluspy upgrade`; o carimbo dos arquivos base passa a
guardar o hash do conteúdo gerado.

### Segurança
- **PostgreSQL só com TLS.** `DatabaseConfig` e o serviço de banco do `create-service` conectam com
  `sslmode=require`; antes valia o `prefer` do driver, que cai para texto aberto sem avisar. Use
  `DB_SSLMODE=verify-full` para conferir o certificado, ou `disable` num banco de dev sem TLS.
- **Chave de API só por HTTPS.** O auth gerado pelo `create-service --type api` recusa `base_url` sem
  `https://`. API sem TLS na rede interna pede `allow_http=True`.
- `docs serve` em 127.0.0.1 recusa requisição com `Host` de fora (DNS rebinding).
- Versões mínimas sem falha conhecida: `pyarrow>=14.0.1` (execução de código ao ler Parquet), `azure-identity>=1.16.1`,
  `pyspark>=3.5.8`, `python-dotenv>=1.2.2` e `snowflake-connector-python>=4.8.1` (`>=4.7.3` no Python 3.10).
- O `.gitignore` gerado ignora também `.env.*`, `*.pem` e `*.key`.
- A saída de erro do `build-wheel` passa pela limpeza de segredo, como a do `install-library`.

### Como atualizar da 2.0 (leia antes do `upgrade`)
1. `pip install -U daedaluspy`, depois `daedaluspy upgrade --dry-run` na pasta do projeto. Arquivo
   base editado à mão aparece como recusado, com o diff; revise e só então use `--force`.
2. `daedaluspy upgrade`, `daedaluspy check` e `daedaluspy test --unit`.
3. **Tokens antigos não são compatíveis: regrave com `backfill` depois do `upgrade`.** O clear e
   o model mascarados pela 2.0 guardam o token HMAC antigo (64 hex, sem `h1:`). A 2.1 não confia
   nele: mascara de novo na leitura, e o join entre partição antiga e partição nova não casa
   (mesmo titular, tokens diferentes). Liste as partições com `daedaluspy audit lake --date
   <hoje>` (achado `LAKE-07`, com o caminho) e reprocesse cada uma pelo pipeline que grava a
   entidade: `daedaluspy backfill <Entidade|pipeline> --dates d1,d2` (ou `--from/--to`). O
   `upgrade` não regrava dado; nada muda no lake até o `backfill`.
4. A chave da máscara chega por parâmetro, montada pelo `MaskConfig` no padrão das outras configs:
   `MaskConfig(env_source=EnvSource.SPARK | DOTENV | VAULT).mask_key()`; o engenheiro não precisa
   saber o nome da variável. No CLI, em produção, ela vem do cofre de `SECRETS_PROVIDER`;
   `DATA_MASK_KEY` no ambiente só vale com `DAEDALUS_ENV=dev|ci|test|local` (AUD-03). Configure o
   cofre antes do primeiro `run`.
5. **Entidade sem dono não grava.** Rode `daedaluspy check`: cada `AVISO GOV-01`/`GOV-02` é uma
   entidade sem domínio com `owner` e `steward` (ou model sem `certified_by`). O `check` só avisa,
   mas `run`, `build` e `backfill` saem com 3 (`OWNER_MISSING`) e o `main` gerado para com
   `OwnershipMissing` até você declarar o domínio em `governance/domains.py` e apontar
   `self.domain = Domains.<NOME>`. Vale para o alvo e para cada entidade que o pipeline lê, no
   CLI e no `main`. Não há dono provisório.
6. **`Source.service(...)` sem `model=` quebra** com `PipelineConfigError`: passe a dataclass do
   modelo do serviço (`<Nome>Model`, em `<nome>_models.py`, para um serviço do `create-service`).
   Coluna que o contrato (ou o model) não declara passa a sair `***` em toda leitura e amostra,
   com o aviso `UndeclaredColumns`; declare a coluna para ver o valor.
7. **No arquivo a arquivo, a saída fora do raw se chama `<filename>_<timestamp UTC>.<ext>`: o nome
   de origem não sai do raw.** Na 2.0 cada arquivo de origem gravava a saída com o próprio nome
   (`extrato_<nome>_<CPF>.csv` → `clear/.../extrato_<nome>_<CPF>.parquet`), e o controle, a coluna
   `_arquivo`, o `run_results.json` e as mensagens levavam esse nome. Na 2.1 o nome fora do raw é
   o `filename` da entidade alvo mais o instante da gravação em UTC, com microssegundos
   (`item_nota_fiscal_20261218T101500123456Z.parquet`), e o controle conhece o arquivo de origem
   só pela chave (HMAC do caminho no raw com a chave da máscara). Depois do `upgrade`:
   - toda entidade `SaveByFile` fora do raw declara `self.filename = "<nome>"` (o `create-data`
     da 2.1 já gera; sem ele a entidade não carrega e o `check` acusa `DPY002`, com o exemplo). No
     raw, `filename` continua `None`;
   - rode o pipeline de cada data com saída da 2.0 (`daedaluspy run <pipeline> --date <data>`): o
     controle da 2.0 é descartado com aviso, cada arquivo volta como novo, ganha a saída nova e a
     saída antiga dele é apagada quando dá para identificá-la (mesma data e mesmo etag);
   - rode `daedaluspy audit lake --date <data>`: cada `LAKE-13` (nome fora de
     `<filename>_<timestamp UTC>.<ext>`) ou `LAKE-12` (CPF, e-mail ou telefone no nome) é uma
     saída antiga que sobrou. O achado mostra a pasta, com o nome como `***`: liste a pasta no
     storage e apague o que não tem o padrão;
   - código que lê ou grava a saída pelo nome usa o nome da saída: `read_data_by_file(nome)` com
     o nome que o `run_results.json` e o `show` mostram, e `write_data_by_file(df,
     entidade.output_name(instante))` (outro nome levanta `OutputNameRequired`). Filtro pela
     coluna `_arquivo` passa a usar o nome da saída, igual no pandas e no Spark;
   - `run --file`, `show --file` e `path --file` aceitam o nome de origem ou o da saída. Sem a
     chave da máscara, o run arquivo a arquivo sai com 1 antes de ler qualquer arquivo.
   Quem usou uma prévia da 2.1 com `file_names=` na fonte: o parâmetro saiu (veja "Removido" na
   rodada 6); apague-o e o import que o acompanha, senão o config não carrega (`DPY006`).
8. **O pipeline gerado passa a ser montado com objetos recebidos por parâmetro** (nada de variável
   de classe, dicionário de fontes nem valor forçado). Pipeline da 2.0 não carrega na 2.1: gere de
   novo com `create-pipeline` (e `create-step`) e copie a regra de negócio de cada `execute`. A forma:
   - `config.py`: `class <X>Config(PipelineConfig)` com `__init__(self, lake, mask_key, logger)` (mais
     um parâmetro por serviço que o pipeline lê). Cada fonte é um atributo,
     `self.pedidos = Source(PedidoVenda, client=lake)`, `Source.each_file(NotaXml, client=lake)` ou
     `Source.service(meuerp.listar_regioes, model=MeuerpModel)`, e o alvo é
     `self.target = Target(VendaCliente, client=lake, mode=WriteMode...)`;
   - `steps.py`: o step recebe as fontes que lê no `__init__` (`super().__init__(reads=[pedidos])`) e
     lê com `data.read(self.pedidos)`; `data["nome"]` e `reads = (...)` saíram. Métrica do step:
     `self.add_metric("nome", número)` (no lugar do `StepResult.metadata` da 1.x);
   - `flowbuilder.py`: `<X>Flow(config, run_results_dir=None)` passa `steps=[Step(pedidos=config.pedidos), ...]`;
   - `main.py`: `main(data, lake=..., <serviços>..., mask_key=..., logger=..., run_results_dir=None)`.
     Quem chama (o notebook do Synapse ou do Databricks, o job) monta os clientes e passa. `python -m
     <pipeline>.main` explica isso e sai com 2: no job, use `<X>Flow(config).cli(["--date", data])`.
9. **A lib não lê variável de ambiente sozinha.** As fábricas do lake recebem o ambiente e o
   container: `LocalConfig.from_env(os.environ, "datalake")`, `AzureConfig.from_env(os.environ,
   "datalake", secrets=cofre)`, `AzureConfig.from_spark(spark, "datalake", conta)`;
   `LocalStorageProvider(raiz, container)` pede o container. As leituras e gravações da entidade
   recebem a chave: `read_data_by_date(cliente, mask_key)`, `write_data_by_date(df, cliente,
   mask_key)`. `MaskKey.use`, `MaskKey.load` e o estado de classe da chave saíram; `MaskKey(chave,
   origin=...)` é um objeto, e o `MaskConfig` é quem o monta.
10. **O logger do run voltou.** O config recebe o `Logger` da lib e as mensagens de sucesso e erro;
   no fim de cada run o logger recebe o resultado (sucesso, erro ou aviso, com o `invocation_id`
   como correlação). No CLI os logs vão para o lake em `logs/<pipeline>/AAAA/MM/AAAA.MM.DD/`. Log
   que não chega ao destino é `LogNotDelivered` (saída 1), registrado no `run_results.json`.
11. **A lib ficou mais enxuta e o pipeline voltou a ser código separado da lib, como na 1.x.**
   O `daedaluspy upgrade` faz tudo abaixo sozinho; revise só o que você escreveu à mão.
   - A lib não tem mais `pipeline/`. Cada pipeline ganha a sua pasta `base/` (`PipelineConfig`,
     `Source`, `Target`, `ProcessStep`, `FlowBuilder`), ao lado de `config`, `steps`, `flowbuilder`
     e `main`. Na `base/`, um arquivo por tema: `errors.py`, `config.py` (fontes, alvo, janela),
     `engines.py` (pandas e Spark), `data.py`, `step.py`, `cli.py`, `each_file.py` (arquivo a
     arquivo) e `flow.py` (`FlowBuilder`, resumo do run). O upgrade cria a pasta, apaga o `base.py`
     antigo do pipeline e troca `from <lib>.pipeline import X` por `from .base import X` (nos
     testes, `from ..base import X`).
   - A base da lib vira a pasta `data/base/`, um arquivo por tema: `storage.py` (contrato do
     storage e disco local), `clouds.py` (todas as nuvens), `handlers.py` (formatos de arquivo),
     `tables.py` (Delta, Iceberg, SQL e T-SQL), `entity.py` (`BaseEntity`, `DataLayerOptions`,
     `HandlerFactory`), `columns.py` (`Column`, tipos e regras) e `save_by.py` (`SaveBy*`). O upgrade cria a pasta e apaga `data/storage.py`, `data/base.py`,
     `data/columns.py` e `data/save_by.py`. Quem importa de `data.base` não muda; quem importava
     de `data.columns` ou `data.save_by` passa a importar de `data.base`.
   - O storage volta aos nomes da 1.x, com o cliente por último: `validate_client(storage_client)`,
     `get_data_buffer(path, storage_client)` (devolve `BytesIO`), `save_data_buffer(buffer, path,
     storage_client)`, `list_paths(prefix, storage_client)`; `exists`, `stat`, `last_modified`,
     `read_range`, `delete`, `url` e `spark_uri` também recebem o caminho antes do cliente. Código
     seu que chamava `read_bytes(client, path)` ou `write_bytes(client, path, data)` precisa trocar.
   - `governance/base.py` vira `governance/types.py`, sem o registro de termos (`terms.py` sai): o
     glossário fica na coluna, `Column(..., term="...", definition="...")`. A organização é
     `Company.ORGANIZATION`, não uma variável global.
   - Retenção, busca de titular e auditoria do lake saem da lib e ficam só no CLI
     (`daedaluspy retention`, `daedaluspy lgpd subject`, `daedaluspy audit lake`): o upgrade apaga
     `governance/retention.py`, `governance/subject.py` e `governance/lake.py`. A lib continua
     declarando `Retention`, `subject_key` e as máscaras; quem chamava `run_retention` ou
     `find_subject` direto passa a rodar o comando.
   - Docstrings da lib com uma linha.
12. **A empresa declara as leis de privacidade; a LGPD deixou de ser fixa.** O `upgrade` troca `LegalBasis.X` por
   `LGPD.X` em `governance/purposes.py`. Faça à mão:
   - declare `laws=(LGPD,)` (ou `(LGPD, GDPR)`...) em `Organization(...)`, em `governance/organization.py`. Sem isso
     o `check` reprova toda entidade com dado pessoal (`PRIV-10`);
   - troque `Art16.OBRIGACAO_LEGAL` por `LGPD.GUARDA_OBRIGACAO_LEGAL` nas entidades com `LegalHold` (também
     `GUARDA_PESQUISA`, `GUARDA_TRANSFERENCIA` e `GUARDA_USO_EXCLUSIVO`);
   - declare `country=` em cada `Recipient`: não há mais `"BR"` por padrão, e sem o país o ROPA sai INCOMPLETO;
   - os códigos `LGPD-01` a `LGPD-09` viraram `PRIV-01` a `PRIV-09`, e `daedaluspy lgpd` virou
     `daedaluspy privacy` (o nome antigo continua valendo). No ROPA, `cnpj` virou `identificador_fiscal`.

### Alterado (privacidade para qualquer lei)
- `PrivacyLaw`: a lei é uma classe com bases, artigos, categorias sensíveis, países e exceções de guarda. Prontas:
  `LGPD`, `GDPR` e `CCPA`. A empresa declara outra em `governance/organization.py`.
- `Purpose(legal_basis=...)` aceita uma base por lei; `self.laws` limita a entidade a parte das leis da empresa.
- `PRIV-10`: dado pessoal sem lei declarada, ou finalidade sem base numa lei que se aplica. `PRIV-02` também cobra
  `opt_out` na venda ou compartilhamento (CCPA).
- Categorias novas: `GOVERNMENT_ID`, `ACCOUNT_ACCESS`, `PRECISE_LOCATION`, `COMMUNICATIONS`, `CITIZENSHIP` e `NEURAL`.
- `rules.identifier(nome, formato, valid=)`: identificador de qualquer país (SSN, NIF, DNI) na validação, no `fake()`,
  no `privacy subject` e na `PRIV-09`. O formato não leva `^` nem `$`: a regra já confere o valor inteiro.
- O identificador declarado no alvo ou numa fonte do pipeline sai `***` nas mensagens de erro do run (terminal, log do
  lake, `run_results.json` e controle de arquivos), como o CPF.
- `privacy ropa`: uma linha por lei, com a base, o artigo e a transferência internacional de cada uma.
- `gov_column.legal_bases` e o `manifest.json` trazem a base com a lei (`LGPD.CONTRATO`).

### Adicionado (primeiros passos)
- **`daedaluspy create-domain`** acrescenta um domínio a `governance/domains.py`, com dono e steward
  obrigatórios. **`create-data --domain <nome>`** aponta o dono na entidade (e o `certified_by`, na
  model). Domínio que não existe é recusado com o comando que o cria. Sem `--domain`, nada mudou.
- **`daedaluspy seed <Entidade> --date D`** grava dado falso no lake local, no caminho que o `run` lê
  (`--rows`, `--seed`, `--force`). Recusa lake de nuvem e nunca troca partição sem `--force`.
- **`path` e `SourceNotFound` mostram o caminho completo no disco** quando o lake é local
  (`local_path` no JSON do `path`). Na nuvem, o `SourceNotFound` mostra o container.
- **`--help` em três seções**: Começar, Dia a dia e Governança.

### Alterado (erros de step)
- `KeyError` num step lista as colunas que existem no alvo e nas fontes. Só saem nomes do contrato; a
  chave procurada não aparece, porque pode ser um valor do dado.
- Conta de `Decimal` com `float` sugere `Decimal("0.9")`.
- `execute()` sem `return` é `StepReturnError` (um `PipelineError`): a mensagem sai inteira, também com
  dado do raw, e o `onde` aponta o `steps.py`, não o `base.py`.

### Corrigido (primeiros passos)
- `PRIV-07` não acusa mais `pd.read_xml(data.read(self.fonte))`, que o próprio `create-pipeline` gera: o
  conteúdo já veio pela entidade. Leitura direta do lake continua sendo erro.
- `create-pipeline` com fonte e alvo em bancos diferentes gera um parâmetro por banco (`banco_erp`, `banco_dw`).
- `WriteMode.MERGE` no Iceberg aceita coluna nova no contrato; antes, a gravação falhava.
- O serviço de banco do `create-service --type database` importa no Python 3.10; antes, falhava com `TypeError`.
- No Windows, `check` e os comandos `create-*` mostram o caminho com `/`, igual aos outros sistemas.
- `PRIV-05` acusa a coluna que aponta (`references`) para um id pessoal sem ser pessoal: o `privacy subject` não achava
  as linhas dela e saía com 0.
- `PRIV-05` não sugere mais que a entidade dona do id aponte `references` para ela mesma.
- `audit lake --prefix` não acusa mais `LAKE-01` para entidade fora do prefixo.

### Documentação
- Índice por objetivo em `docs/README.md` e páginas novas: primeiros passos, conceitos, tabelas, dado pessoal,
  leis de privacidade, governança, arquivo a arquivo, atualização, solução de problemas e testes do projeto. O `docs/cli.md`
  passa a ser só referência. `PORTABILITY.md` saiu (falava de Python 3.8).
- `tests/test_docs.py` confere links, âncoras e comandos, e roda inteiros o início rápido dos dois READMEs
  e os guias de primeiros passos, dado pessoal, leis de privacidade e tabelas.

### Adicionado
- **Tabelas Delta, Iceberg, SQL e T-SQL.** A entidade grava e lê tabela com os mesmos métodos do
  Parquet: `HandlerFactory.get_file_handler("delta" | "iceberg" | "sql")`, com
  `IcebergStorageProvider`, `SQLStorageProvider` e `TSQLStorageProvider`. A partição vira coluna
  (`_date_reference`, `_path_sufix`), `SaveByTable()` é a tabela inteira, cada gravação é uma
  transação, e tabela que não bate com o contrato é `TableSchemaError`, sem gravar. Conexões em
  `DatabaseConfig`, `TSQLConfig` e `IcebergConfig`; extras `[delta]`, `[iceberg]`, `[sql]` e
  `[tsql]`. No CLI: `create-data --extension delta`, `--cloud sql|tsql|iceberg`, `--schema` e
  `--save-by table`; retenção, auditoria, `backfill`, `show`, `freshness` e `doctor` entendem
  tabela. Quem usa arquivo não muda nada.
- `.daedaluspy/manifest.json`, `run_results.json` e `freshness.json` com
  `metadata.schema_version` e JSON Schema em `daedaluspy/schemas/`.
- Seletor no estilo dbt (`+`, `n+`, união, interseção, `--exclude`, métodos `tier:`,
  `tag:`, `owner:`, `domain:`, `type:`, `lib:`, `layout:`, `pii:`).
- Comandos `ls`, `lineage` (texto, JSON e Mermaid), `build` (check como portão,
  run e teste do alvo gravado), `backfill`, `freshness` (exit 4), `show` (dado
  pessoal como `***`, sem opção de abrir), `docs generate` e `docs serve`
  (só em 127.0.0.1 por padrão).
- `run` de vários pipelines com `--select`, na ordem do grafo; dependente de falha
  fica PULADO; `run_results.json` sempre gravado, inclusive em falha e Ctrl-C.
- Arquivo a arquivo: `StorageProvider.stat` (etag e horário de gravação),
  controle em `_control/<pipeline>/arquivos.parquet`, `stop_on_file_error` e
  `reprocess_changed_files` obrigatórios no Flow, `run --file` e `run_file()`.
- Políticas `DPY010` (ciclo no grafo) e `DPY011` (um produtor por entidade);
  `check --select/--exclude/--warn-error`.
- Ponto de extensão do site de docs (`DocsSection`, `register_docs_section`) e
  seção de glossário sempre presente, montada por `daedaluspy.governance.glossary.build_glossary`
  (termos de `governance/terms.py`, dono por papel, sinônimos e as colunas que usam cada termo).
- Exemplo NF-e XML → `ItemNotaFiscal` arquivo a arquivo em `examples/vendas/`.
- Painel: seção **Monitoramento** no `docs generate`, com a última execução de cada pipeline
  (status, linhas, arquivos com falha e o comando para reprocessar, pelo nome da saída), as
  execuções recentes, o freshness e o audit lake. "Últimas execuções" virou "Última chamada do CLI".
- Histórico de execuções: `run`, `build` e `backfill` guardam cada run em
  `pipelines/<nome>/history/` (500 por pipeline); o `gov_run` lê o histórico, não só o último run.

### Corrigido (painel de monitoramento)
- `gov_run` sem linha para o run que falhou antes do primeiro step (raw ausente, conexão): agora
  ele aparece como uma linha `step_kind=run` com o status e o erro.

### Alterado
- Envelope `--json` único (`schema_version`, `invocation_id`, `result`, `errors[]`);
  `data` continua como apelido de `result` até a 2.2.
- Erro em quatro partes (o que, onde, como corrigir, o que não aconteceu), sem
  traceback por padrão; "Você quis dizer" para nome digitado errado; sem comando
  sai com 2; Ctrl-C sai com 130.
- O `main()` gerado exige a data (`MissingDateReference`); nada de `date.today()`.
- `upgrade` recusa arquivo base editado à mão ou sem carimbo (exit 1, com diff) até
  `--force`, não grava nada pela metade e mostra o diff unificado no `--dry-run`.
- Gravação no lake local é atômica (arquivo temporário e troca).
- Flags em kebab-case; a forma com sublinhado segue aceita, com aviso.

### Alterado (config de conexões volta ao modelo da 1.x)
- `config/config.py` da lib volta a ter `EnvSource`, `BaseConfig` e as configs da 1.x com os
  mesmos nomes de variável: `AzureConfig` (`AZURE_APP_CLIENT_ID`, `AZURE_APP_CLIENT_SECRET`,
  `AZURE_APP_TENANT`), `GoogleConfig` (`GOOGLE_APP_*`), `AWSConfig` (`AWS_ACCESS_KEY_ID`,
  `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`) e `DatabaseConfig` (`DB_HOST`, `DB_PORT`, `DB_NAME`,
  `DB_USER`, `DB_PASSWORD`, `DB_DRIVER`). Fontes: `EnvSource.SPARK`, `EnvSource.DOTENV` e a nova
  `EnvSource.VAULT` (cofre de `SECRETS_PROVIDER`, mesmos nomes). Variável faltando é `ConfigError`,
  agora um `ValueError` como na 1.x; segredo fica fora do `repr` e dos logs.
- As fábricas do lake ficam nas mesmas classes: `AwsConfig` e `GcpConfig` da 2.0 voltam a se
  chamar `AWSConfig` e `GoogleConfig`.
- `AzureConfig.credential()` devolve o `ClientSecretCredential` do service principal.
- O serviço de banco gerado ganha `<Nome>Auth.from_config(DatabaseConfig(...))`.
- Extra `[dotenv]` na lib gerada (python-dotenv), para `EnvSource.DOTENV`.

### Alterado (pipeline em objetos, parâmetros recebidos, logger e métricas)
- `PipelineConfig(name, logger, success_message, error_message, tags=(), engine=Engine.PANDAS,
  mask_key=None, spark_session=None)`: fontes e alvo são atributos do config, cada um com o cliente
  que usa (`Source(Entidade, client=lake)`, `Target(Entidade, client=lake, mode=...)`). O nome do
  pipeline é validado no `__init__` do config.
- `ProcessStep(reads=[fontes])` com `data.read(fonte)`; `FlowBuilder(config, steps=[...],
  stop_on_file_error=None, reprocess_changed_files=None, run_results_dir=None)` com `run`,
  `run_until`, `cli(argv)`, `collect`, `preview`, `get_summary()` e `get_results()`.
- `RunResult.summary` (`RunSummary`): steps no total, com sucesso e com falha, linhas lidas e
  gravadas, arquivos e as métricas dos steps; `result.format()` mostra o run como o terminal.
- `Source.service` recebe o método do serviço (`MeuerpService.listar_regioes` ou o método da
  instância recebida no config) e o `model=`; classe ou nome do método no lugar dele dá
  `PipelineConfigError` com a forma certa, citando o `<Nome>Model` do `create-service`.
- `MaskConfig(BaseConfig)` com `DATA_MASK_KEY` e `.mask_key()`, nas fontes `EnvSource.SPARK`,
  `DOTENV` e `VAULT`. O README, o notebook de exemplo e os templates usam só ele.
- O CLI é quem monta o que o pipeline recebe (`daedaluspy/project/runtime.py`: cofre, chave da
  máscara, logger no lake, SparkSession) e passa ao config; a introspecção (`check`, `ls`,
  `lineage`, `docs`) monta o config sem clientes.
- `run_results.json` vai para a pasta recebida pelo flow; no CLI, `.daedaluspy/` (que ganha um
  `.gitignore`) ou `DAEDALUSPY_RUN_RESULTS_DIR`.
- `ConfigError` (variável faltando, cofre mal configurado) passa direto pela leitura da fonte, sem
  virar `SourceReadError`; erro do cofre mostra só o tipo da exceção (o texto do SDK pode ter a URL
  ou o nome do segredo).
- `doctor --connection` com `LAKE_LOCAL_ROOT` mostra `LocalConfig.from_env(...)`, não a nuvem.

### Adicionado (nuvens)
- Storage multi-cloud com o mesmo contrato (`read_bytes`, `write_bytes`, `list_paths`, `exists`,
  `url`, `stat`, `delete`, `check_access`, `spark_uri`, `describe`): Local, Azure Blob/ADLS Gen2,
  OneLake (Fabric), S3, GCS, Databricks (Unity Catalog Volumes) e stage interno do Snowflake.
  Cada provedor confere que o cliente é dele e do container declarado e traduz erro do SDK
  em `StorageNotFound`/`StoragePermissionError` sem vazar segredo.
- `config/secrets.py` (SEC-07): Key Vault com identidade gerenciada, notebookutils do
  Synapse/Fabric, AWS Secrets Manager, GCP Secret Manager e Databricks secrets como padrão;
  `Env` só em dev. Nada lido de `sparkContext.environment`.
- `pipeline/engines.py`: `Engine.SPARK` lê pela URI do lake, confere tipos com `try_cast` e
  mascara por partição (`mapInPandas`) com a mesma chave e o mesmo token do pandas.
- `doctor` por nuvem: SDK instalado, identidade, cofre e, com `--connection`, o alcance do container.
- Extras opcionais da lib gerada (`[azure]`, `[aws]`, `[gcp]`, `[databricks]`, `[snowflake]`,
  `[spark]`) e extra `cloud-tests` do daedaluspy (Azurite, moto, emulador do GCS, Spark local).
- Guia `docs/clouds.md` (Synapse, Fabric, Databricks, Glue/EMR, Dataproc, Snowflake).
- `create-data --cloud` aceita `onelake` (`--container <workspace> --lakehouse <nome>`),
  `databricks` (`--container catalogo.schema.volume`) e `snowflake` (`--container` com o stage,
  `BANCO.SCHEMA.STAGE` ou só o nome); sem o que o provedor pede, sai com 2.
- Um só mapa provedor → fábrica (`CONFIG_BY_PROVIDER` em `config/config.py` da lib), usado pelo
  gerador de pipeline, `doctor` e pelos comandos que abrem o lake.
- `build-wheel --install` e `install-library` aceitam `--python` para instalar num venv.

### Corrigido (nuvens)
- `doctor` com dado pessoal no projeto e sem a chave da máscara sai com 1 (AUD-08). A chave é
  carregada pelo `MaskKey` da própria lib, como no pipeline. Ausente, curta ou ilegível é falha
  quando alguma entidade tem coluna `personal`, e aviso quando nenhuma tem. Fora de dev, a chave
  em variável de ambiente é falha. Sem rede, o doctor confere só a configuração do cofre, e o
  `--connection` lê a chave. Cada falha do doctor sai em quatro partes.
- Contrato de storage igual em todo provedor, com `StorageProvider.read_range` (faixa de bytes):
  Azure `download_blob(offset, length)`, S3 `Range`, GCS `download_as_bytes(start, end)`,
  `seek` no disco, no Volume montado e no Spark. O Files API do Databricks e o stage do Snowflake
  baixam e cortam.
- `SparkFileSystem`: falha ou Ctrl-C na gravação devolve o arquivo anterior. Antes, o anterior
  era apagado antes da troca.
- ADLS Gen2 com namespace hierárquico: a pasta listada como blob (`hdi_isfolder=true`) não
  aparece mais como arquivo nem vira órfão no `audit lake`.
- `audit lake` não baixa mais os arquivos do lake de nuvem. Lê o rodapé do Parquet (os últimos
  64 KiB) e o cabeçalho do CSV por faixa. No Volume montado do Databricks lê o arquivo no lugar,
  sem o `stat`, que calculava o hash do arquivo inteiro. Lib com base anterior à 2.1 ainda
  baixa: rode `daedaluspy upgrade`.
- E2E-28 automatizado (AUD-14): `run`, `build`, `backfill`, `show`, `freshness`, `audit lake`,
  `lgpd subject`, `governance export` e `retention` rodam no lake local e no Azurite, com o mesmo
  resultado nos dois.
- CI: `setup-java` e `setup-node` fixados por SHA conferido, com a tag ao lado.
- `docs/clouds.md`: listagem, `stat`, `delete` e escrita atômica por provedor, regras da chave
  da máscara no `doctor`, leitura por faixa no `audit lake` e como rodar os testes de nuvem
  (Azurite, moto, emulador do GCS, Spark).

### Adicionado (governança e LGPD)
- `lgpd ropa`: registro das operações (art. 37) gerado do código, em HTML, Parquet e JSON, com os
  campos do modelo da ANPD; sai "INCOMPLETO" e com 3 quando falta algo.
- `lgpd subject`: onde um titular aparece, identificador só pelo stdin, sem valor nem token na
  saída; busca incompleta sai com 1. `--no-data` responde só pelo código.
- `retention`: plano por padrão e `--apply` para executar; `legal_hold` (art. 16) impede a ação;
  anonimizar é `***`, nunca HMAC. O job roda só pelo CLI; a lib declara o `Retention`.
- `audit lake`: órfãos, drift, retenção vencida, arquivo clear/model sem marcador de máscara e
  chaves de máscara misturadas, só por metadado e somente leitura.
- `governance export`: `gov_entity`, `gov_column`, `gov_lineage`, `gov_policy_finding`, `gov_run`,
  `gov_quality`, `gov_drift` e `gov_glossary` em Parquet, com `schema_version` e snapshot por dia.
- Glossário de negócio como código: `Term` em `governance/terms.py`, ligado na entidade
  (`self.term`, `Column(..., term=...)`).
- Políticas nativas GOV-01..06, LGPD-01..09 e GLO-01..03 no `check`, com arquivo e linha.
- `lgpd ropa`, `lgpd subject`, `retention`, `audit lake` e `governance export` usam o mesmo
  seletor do `ls`/`run` (`--select`/`--exclude`, `tier:`, `owner:`, `+X`, vírgula = interseção).
- `gov_lineage` sai do grafo do projeto (a mesma linhagem de `ls` e `lineage`); `gov_quality` lê o
  `ValidationReport` gravado em `run_results.json` (`validation`); `retention` registra o resultado
  por entidade no `run_results.json` (fase `retention`), que o `gov_run` lê.
- Agente de tratamento e encarregado em `governance/organization.py`; categorias de titulares
  (`self.subjects`), `best_interest` (art. 14) e `certified_by` como papel.

### Segurança
- Chave da máscara pelo cofre (`MaskKey.use(provider)`), identificador da chave no Parquet e
  aviso de rotação; erro do cofre não vaza mensagem.
- SEC-06: logger sem traceback e sem `str(e)`; e-mail só com tipo do erro e correlation id;
  limpeza de segredo, CPF, e-mail e telefone em todo registro.
- Política que quebra vira erro "política X falhou ao rodar: <tipo>", sem a mensagem da exceção.
- Mensagem de falha de step, de contrato e de erro interno passa por `scrub_text` antes de ir
  para a saída, o `run_results.json` e o controle arquivo a arquivo (CPF, e-mail, segredo).

### Segurança e governança (auditoria da 2.1.0: AUD-01, 02, 03, 09, 12, 13, 15, 17)
- **Máscara falha fechado (AUD-01).** O marcador "já mascarado" (`df.attrs` e o metadata
  `daedalus.masked` do Parquet) não decide mais nada: `apply_masks` confere cada valor. Parquet
  com metadata forjado e CPF aberto atribuído depois do `read` saem mascarados (pandas e Spark).
- **Token HMAC verificável (AUD-13).** Formato `h1:` + 64 hex do HMAC-SHA256 + 16 hex de um
  verificador derivado da chave. Só o token cujo verificador bate com a chave carregada passa
  sem remascarar; hash sem sal da origem, token forjado, token de outra chave e o formato
  anterior (64 hex sem `h1:`) são mascarados de novo, com aviso `MaskKeyRotation`. O Parquet
  grava `daedalus.mask_format=h1`; `audit lake` acusa partição no formato anterior (`LAKE-07`).
  **Incompatível:** clear/model gravados antes desta versão têm token de 64 hex, que não casa em
  join com o novo; regrave as partições (`backfill`) depois do `upgrade`.
- **Chave do cofre em produção (AUD-03).** Sem `MaskKey.use`, a chave vem do cofre de
  `SECRETS_PROVIDER`. `DATA_MASK_KEY` só vale com `DAEDALUS_ENV=dev|ci|test|local` (ou lake local
  sem `DAEDALUS_ENV`), com aviso; fora disso, sem cofre, `MaskKeyMissing` em quatro partes.
- **Scrub (AUD-02, AUD-17).** `redact.py` troca por `***` o token `h1` (inteiro ou cortado), hex
  de 64+, segredo pelo valor (tudo o que o `SecretProvider` e a `MaskKey` carregam) e valor com
  cara de chave depois de "segredo", "token", "chave"; não come mais nome de exceção
  (`MaskKeyMissing: ...` sai legível).
- **Nada pulado em silêncio (AUD-12).** `LGPD-09` lê cp1252/latin-1 e UTF-16/32 (BOM). Pasta ou
  arquivo sem permissão, arquivo acima de 5 MB, notebook inválido e código que não compila viram
  aviso "não conferido" com o caminho em `LGPD-07`/`LGPD-09`. Pasta que a descoberta não lista
  vira `DPY012` (aviso) e aviso no stderr.
- **Artefatos (AUD-15).** `daedaluspy/schemas/audit_lake.schema.json` (UX-27). Achado do
  `check --json` com `object` (CHK-09), na ordem `code, severity, object, column, message, fix,
  file, line`; `manifest.schema.json` exige esses campos.
- **Entidade sem dono (AUD-09, CRT-05).** GOV-01 (sem domínio do registro com
  `owner` e `steward`) e GOV-02 (`model` sem `certified_by`) são **aviso** no `check`, em qualquer
  `DAEDALUS_ENV`, com a correção: o primeiro check de um pipeline novo sem dado pessoal sai com 0.
  Quem grava cobra: `run`, `build` e `backfill` saem com 3 em quatro partes (`OWNER_MISSING`) antes
  de executar, se um alvo selecionado ou uma entidade que ele lê não tem dono; o `FlowBuilder.run`
  da lib gerada (o `main` de produção, sem o daedaluspy) para antes do `collect` com
  `OwnershipMissing` (saída 3), e o `save()` também cobra. `run --until`, `backfill --dry-run`,
  `run_until`, `run_file` e `PipelineData.for_test` não cobram (não gravam), então os testes
  gerados passam. A regra é uma só, `ownership_gaps()` em `governance/base.py`, usada pelo check,
  pelo CLI e pela lib. A LGPD não relaxa: o `lgpd ropa` sai INCOMPLETO com dado pessoal sem
  domínio com dono. Não há dono provisório: o `create-lib` não semeia domínio e o `create-data`
  gera `self.domain = None` e diz como declarar o dono.

### Alterado (auditoria da onda 3, rodada 6: o nome da saída no arquivo a arquivo)
- **Fora do raw, a saída de cada arquivo se chama `<filename>_<timestamp UTC>.<ext>` (decisão do
  dono do produto).** O nome do arquivo de origem pode ter dado pessoal, e nome de pessoa não tem
  padrão (`extrato_<nome>_<CPF>.csv`): nenhuma lista de bloqueio nem modo declarado na fonte
  fecha isso. Agora o nome de origem nunca sai do raw. A saída de cada arquivo de entrada (no
  `Source.each_file`, com alvo `SaveByFile` ou `MERGE`) se chama com o `filename` da entidade alvo
  e o instante da gravação, em UTC, compacto e com microssegundos
  (`item_nota_fiscal_20261218T101500123456Z.parquet`). O instante é tirado num ponto só
  (`FlowBuilder.output_instant()`), uma vez por arquivo, e vale para o `_arquivo`, as mensagens, a
  gravação e o `written_at` do controle; se o nome já existe na pasta ou no controle, soma 1 µs
  até ficar único. Cada tentativa ganha um nome novo. Na lib: `SaveByFile.output_name`,
  `parse_output_name` e `is_output_name`; `entidade.output_name(instante)` e
  `entidade.is_output_name(nome)`. Toda entidade `SaveByFile` fora do raw declara `filename` (o
  `create-data` gera); um pipeline que lê arquivos de origem com alvo sem `filename` dá
  `PipelineConfigError` em quatro partes.
- **Controle sem o nome de origem.** `_control/<pipeline>/arquivos.parquet` guarda a chave do
  arquivo de origem (HMAC-SHA256 do caminho no raw com a chave da máscara; sem a chave,
  `MaskKeyMissing` e nada é lido), a data, o etag, o nome da saída, o instante, o status, as
  linhas, o erro e a saída gravada; nenhuma coluna com o nome de origem. Só o arquivo que falhou
  volta (`nova tentativa`); outro etag volta como `alterado`; a saída antiga do mesmo arquivo de
  origem é apagada depois que a nova é gravada (`replaced_output`, AUD-39), e a tentativa que
  falha guarda a saída anterior para a próxima apagar. Antes de gravar a saída, o controle a
  registra como `pending` (FILE-07): se o processo cai entre a gravação da saída e a do controle,
  o próximo run apaga a saída sem confirmação (`removed_uncommitted`) e processa o arquivo de
  novo, sem deixar duas saídas do mesmo arquivo. Controle no formato anterior (2.0 ou
  prévia da 2.1) é descartado com aviso: o arquivo volta como novo, e a saída antiga é apagada
  quando a data e o etag a identificam.
- **`_arquivo` é o nome da saída, igual no pandas e no Spark (AUD-51).** Numa leitura inteira de
  arquivos do raw (`Source` de entidade `SaveByFile` do raw), cada arquivo de origem ganha um
  nome `<filename do alvo>_<timestamp UTC>.<ext>` guardado no controle do pipeline: o mesmo
  arquivo dá o mesmo `_arquivo` nos próximos runs. No Spark, o nome vem do
  `_metadata.file_path` mapeado pela lib, não do nome no storage.
- **`--file` e telas.** `run --file`, `show --file` e `path --file` aceitam o nome de origem (a
  lib lista o raw e acha o registro pela chave) ou o nome da saída; nome que não é nenhum dos
  dois sai com 2, sem repetir o que foi digitado. O `--file` fica nos `args` do
  `run_results.json` só se for nome de saída (senão, `***`). `path` de entidade do raw mostra
  `***.<ext>` e a saída de cada pipeline que já processou o arquivo; `path` de entidade fora do
  raw mostra `<filename>_<timestamp UTC>.<ext>` ou o caminho da saída do `--file`. As mensagens,
  o `run_results.json`, o `show`, o `test`, o `lgpd subject`, a `retention`, o `audit lake` e o
  `governance export` (`gov_run`, `gov_drift`) mostram o nome da saída ou `***`, nunca o de
  origem. O detector de CPF, e-mail e telefone no nome (`personal_in_name`) e o scrub continuam
  como defesa extra nas mensagens.
- **`audit lake`: `LAKE-13` (erro).** Objeto de entidade `SaveByFile` fora do raw cujo nome não
  é `<filename>_<timestamp UTC>.<ext>`: saída de antes da 2.1 (com o nome de origem, ou o
  `pii-...` de uma prévia) ou gravada sem a lib. É erro, não aviso: o nome fora do padrão pode
  ser o nome de origem com nome ou CPF do titular, aberto onde só pode haver dado mascarado. O
  `LAKE-12` (CPF, e-mail ou telefone no nome) continua e vem primeiro; o `LAKE-13` não repete o
  objeto. Os dois, e o órfão (`LAKE-02`), saem com o caminho `pasta/***.<ext>`.
- **Removido:** `FileNames` (`TOKEN`/`KEEP`), o parâmetro `file_names=` de `Source` e
  `Source.each_file`, `FileNamesNotDeclared`, `FILE_NAMES_DEFAULT`, a política `DPY013` e o nome
  seguro `pii-<12 letras>` (`source_file_name`, `token_file_name`, `safe_file_name`,
  `safe_object_path`, `file_name_token`, `token_path`). O `create-pipeline` não escreve mais
  `file_names`. Config com `file_names=` ou `from <lib>.pipeline import FileNames` não carrega:
  `FileNamesRemoved` em quatro partes (o parâmetro saiu; a saída agora é
  `<filename da entidade>_<timestamp UTC>.parquet`; apague o `file_names=` e o import; nada foi
  lido nem gravado), `DPY006` no `check` e saída 1 no `run`.
- **O `main` gerado não leva a exceção de origem no traceback (AUD-52).** `PipelineFailed` e
  `SourceReadError` são levantadas `from None`: o traceback que a plataforma guarda (Synapse,
  Databricks, Glue) não tem mais a cadeia com o texto da exceção de origem, que pode ter valor do
  raw. A exceção original fica em `.cause` e só sai, limpa e cortada, no stderr com `--verbose`.
- **Erro de step com dado do raw lido inteiro (AUD-53).** Como no arquivo a arquivo (AUD-37), um
  step que lê uma fonte do raw ou de serviço lida inteira grava só o tipo, a origem, a linha e a
  posição: `ValueError com dado do raw (clientes) (steps.py:12)`. O texto só com `--verbose`.
- **Erro de configuração não vira erro de leitura (AUD-54).** A conexão (cofre, variável de
  ambiente) e o controle são abertos fora do `try` da leitura: `ConfigError`, `MaskKeyMissing` e
  erro de acesso ao controle saem com a mensagem e a correção deles, não como `SourceReadError`.
- **Spark com `[ ]`, `{ }`, `*` e `?` no nome do arquivo (AUD-55).** O caminho de cada arquivo
  vai para o Spark com esses caracteres escapados (o Hadoop os lê como glob). No CSV com
  `multiLine`, que lista os arquivos de novo pelo glob, o schema vem do cabeçalho numa leitura
  sem `multiLine` e é passado à leitura com `multiLine` (`.schema(...)`), sem nova listagem; o
  tipo de cada coluna continua vindo do contrato.
- **Spark com `\` ou caractere de controle no nome do arquivo de origem (AUD-59).** O motor
  registra os caminhos do raw antes de consultar o storage; o erro do `exists` ou do `spark_uri`,
  que repete o caminho, sai com o nome escondido no terminal e no `run_results.json`.
- `scripts/e2e.sh`: o arquivo a arquivo confere o nome da saída (`<ts>` no lugar do timestamp),
  o controle sem o nome de origem, só o ruim tentado de novo, o alterado pelo etag com a saída
  antiga apagada, o `run --file` pelo nome de origem e pelo da saída, o `--file` inexistente
  (2), o `file_names=` recusado, o `LAKE-12`/`LAKE-13` e os canários: XML de origem com nome de
  pessoa e CPF (colado, com pontuação, `_`, espaço, `%20` e `[ ]`) e nada disso fora do raw
  (saída, controle, `run_results`, `path`, `show`, `audit lake`, export e a varredura do E2E-26).

### Corrigido (auditoria da onda 3, rodada 5)
- **Erro de tipo do contrato não grava o valor (AUD-44).** O `conform` usava o texto da exceção
  do pandas ("Unable to parse string \"<nome>\" at position 3"), que ia para o terminal, o
  `run_results.json`, a coluna `error` do controle e o `gov_quality`, inclusive com o nome de
  uma pessoa numa coluna `int` não pessoal. Agora a regra `tipo` diz a coluna, o tipo esperado,
  o encontrado, quantas linhas falharam e a posição das primeiras (`ItemNota.item: 1 de 1 linha
  não converte para int (tipo encontrado: str; linha 1, contando de 1, sem cabeçalho; o valor
  não é mostrado)`), sem amostra, no pandas e no Spark (que passa a contar o total de linhas no
  mesmo `collect`). O Parquet que recusa uma coluna na gravação (`ArrowInvalid`,
  `ArrowTypeError`) sai com a coluna e os tipos Python dela; o texto do pyarrow só com
  `--verbose`. Pelo mesmo motivo, a amostra das outras regras (`accepted`, `regex`, chave
  primária, `@check`) e a do `DataCheckFailed` mostram só número, data e booleano do contrato:
  texto sai `***`, como o dado pessoal e a coluna fora do contrato (`id_cliente=4 uf=***`; antes,
  `uf=<o que veio no raw>`). Para ver o valor, `daedaluspy show` ou `run --until` no terminal.
- **Erro de leitura não grava o nome original do arquivo de origem (AUD-45).** Arquivo que some
  entre a listagem e a leitura, Parquet corrompido no Spark e nome com `[ ]` (glob do Hadoop)
  gravavam o caminho do raw com o nome aberto. Agora toda exceção de leitura do arquivo a
  arquivo, do `stat`, do `Source` de entidade `SaveByFile` e do `collect` do Spark vira
  `SourceReadError` com o nome fora do raw (desde a rodada 6, o nome da saída). O texto do SDK,
  do sistema de arquivos ou do Spark entra com o nome original trocado em todas as formas (cru, NFC/NFD,
  `%XX`, `+`, glob escapado, `repr`); se sobrar uma palavra do nome original, a mensagem fecha
  (tipo e "rode com --verbose"). Texto de parser (pandas, lxml, pyarrow) nunca entra: só o tipo
  e a posição. `SourceNotFound` do `Source` cita o caminho com o nome do arquivo de origem como
  `***.<ext>`. O `show` e o `test` do CLI seguem a mesma regra.
- O log `daedalus.verbose` não propaga mais para o log raiz (AUD-46): um handler de arquivo ou
  `basicConfig(level=DEBUG)` da aplicação não recebe o texto das exceções. Só o `--verbose`
  (CLI e `main` gerado, que ganhou a opção) põe um handler, no stderr, e o tira no fim.
- `replaced_output` no `run_results.json` (AUD-39) traz a saída antiga pelo nome fora do raw,
  nunca pelo nome de origem (AUD-47).
- Detector de dado pessoal no nome (AUD-48): CPF com `--`, vírgula, travessão (`–`, `—`) ou
  caractere invisível (U+200B e outros de formatação) entre os blocos, e e-mail com `(at)`,
  `[at]` ou `(arroba)`. O `scrub_text` normaliza por NFKC antes de procurar (`＠` de largura
  cheia).
- `scripts/e2e.sh`: nome de pessoa numa coluna `int` (XML do arquivo a arquivo e CSV do raw no
  `show` e no `test`); a varredura de canários confere a saída, o `run_results`, o controle e o
  `gov_quality` desses casos.

### Corrigido (auditoria da onda 3, rodada 4)
- **Nome de pessoa no nome do arquivo de origem (AUD-36).** O nome seguro da rodada 3 era uma
  lista de bloqueio: o que o padrão não reconhecia saía aberto do raw, inclusive no `_arquivo`
  do clear (`Curriculo <nome>.xml`, CPF com `_` ou espaço entre os blocos, `contrato%20<CPF>`,
  e-mail com `%40`). A correção desta rodada (uma declaração na fonte de como o nome sai do raw)
  foi substituída na rodada 6: fora do raw o nome é sempre `<filename>_<timestamp UTC>.<ext>`, e
  o nome de origem nunca sai do raw. Onde só se mostra um caminho (`audit lake`, `retention`,
  `lgpd subject`, `show`, `path`), o arquivo de origem do raw e o órfão do raw saem `***.<ext>`.
- O detector de dado pessoal no nome (o `LAKE-12` e o scrub) procura no nome
  normalizado: `%XX` decodificado (até 3 vezes) e Unicode NFKC; CPF em blocos 3-3-3-2 colados ou
  separados por `.`, `-`, `_`, espaço ou `/`; e-mail com `%40`; telefone com `0` + operadora. O
  `scrub_text` confere também a forma decodificada de texto com `%`.
- **Erro de step no arquivo a arquivo não grava valor do arquivo de origem (AUD-37).** O que vai
  para o terminal, os `run_results.json`, a coluna `error` do controle e o `gov_run` é só o tipo,
  o arquivo (nome da saída), `steps.py:<linha>` e a posição do parser. O texto da exceção, limpo e
  cortado em 300 caracteres, sai só no stderr com `--verbose` (log `daedalus.verbose`).
  `DataCheckFailed` e erro de contrato continuam com a mensagem inteira.
- ANONYMIZE por linha em Parquet com lista, struct, bytes, data ou decimal fora do contrato
  (AUD-38): o valor vira nulo (texto continua `***`), e a partição grava. Se o formato ainda
  recusar a coluna, o `--apply` sai com 1 em quatro partes, sem gravar nada na partição.
- Reprocessar um arquivo não duplica a saída do arquivo a arquivo (AUD-39): o run reconhece o
  mesmo arquivo de origem e apaga a saída antiga depois de gravar a nova (`replaced_output` no
  `run_results.json`); o controle fica só com o registro novo. Desde a rodada 6 a chave do
  arquivo de origem é o HMAC do caminho no raw, e cada gravação tem um nome novo.
- Partição ilegível no plano da retenção (AUD-40) vira item "impossível" com o caminho, o tipo do
  erro e a correção; as outras partições seguem, e o `--apply` sai com 1 listando-a.
- O plano da retenção avisa quantas linhas não têm a data do `after` e por isso nunca vencem
  (AUD-41); o JSON grava `undated_rows`.
- `path --file` sem a chave da máscara sai com 1 em quatro partes (`MaskKeyMissing`), não como
  "erro interno" (AUD-42).
- `docs/clouds.md`: o comando manual do Azurite ganhou `--disableTelemetry` (AUD-43); um teste
  confere todo comando do Azurite da documentação e dos testes.
- `DatabricksVolume._mounted` não usa mais `assert` (some com `python -O`): o volume aberto pelo
  Files API e chamado como montado levanta `StorageError` em quatro partes.

### Corrigido (auditoria da onda 3, rodada 3)
- **O `main` gerado cobra o dono das fontes, como o CLI (AUD-31).** O `FlowBuilder.require_owner`
  olhava só o alvo: com a fonte sem dono, `daedaluspy run` saía com 3 e `python -m <pipeline>.main`
  saía com 0 e gravava. A regra agora é uma só, na base da lib (`governance/base.py`):
  `owner_scope(config)` lista o alvo e cada fonte de entidade (`Source` e `Source.each_file`) e
  `pipeline_ownership_gaps(config)` diz o que falta em cada uma (pelo `ownership_gaps` de sempre).
  O `FlowBuilder.run`, o `save()` e o portão do `run`, `build` e `backfill` usam as duas funções:
  no mesmo projeto, CLI e `main` saem com o mesmo código. `Source.service` não entra: o serviço
  não é entidade e não tem domínio; o contrato dele é o `model`. O `OwnershipMissing` lista cada
  entidade com o papel ("Pedido (fonte 'pedidos') sem dono: GOV-01 ...") e ganhou `missing`.
- Textos (AUD-32): a recusa do `lgpd subject` é montada por caso, sem "é não é", "é parece" nem
  dois "mas". CPF com dígito errado, e-mail fora do formato e dígitos que não formam CPF dizem o
  que está errado e pedem para conferir e mandar de novo; identificador bem formado sem
  `subject_key` do tipo diz qual tipo falta e como declarar. O plural vem de uma função só,
  `plural()` em `<lib>/tools/text.py` (arquivo base novo; o `upgrade` cria), usada pela lib e pelo
  CLI: "duplicada em 1 chave (2 de 3 linhas)", "1 regra ok em 1 linha", "amostra de 1 linha".
- A correção do `Source.service` sem `model=` sugere o modelo que o `create-service` gera
  (AUD-33): `model=ErpModel` (em `erp_models.py`), não `ErpServiceModel`. Os nomes do serviço saem
  de `ServiceNames` (`<lib>/tools/text.py`), a mesma regra do gerador; o `create-service` mostra o
  `Source.service(...)` pronto para o pipeline.
- E2E-28 (AUD-35): com `AZURITE_BLOB_BIN` definido, teste do Azurite pulado é falha. Sem o `node`
  no `PATH` ou sem o binário, o caso falha dizendo o que falta; o pytest roda com `-rs` e o caso
  exige `passed` sem `skipped`. Sem a variável, o caso continua "pulado" com o aviso.
- `OWNER_MISSING` continua fora do scrub, de propósito (aceito na auditoria): o texto só tem o que
  vem do código, e o scrub apagaria a caixa de grupo de exemplo da correção. Uma nota no código e
  um teste travam isso: com canários no ambiente e na linha de comando, as quatro partes são
  exatamente as montadas com nomes, `arquivo:linha` e a correção fixa.
- `freshness`: a tabela de texto mostra o horário de gravação em UTC com `Z`, como o JSON; o
  rodapé "medido em" converte o `--now` com fuso para UTC antes do `Z`.
- `docs serve`: Ctrl-C fecha o servidor e sai com 130, como todo comando interrompido (antes, 0).
- `FlowBuilder.run_until` e `run_file` não usam mais `assert` (que some com `python -O`) para
  devolver o dado: verificação explícita com `PipelineError`.

### Corrigido (auditoria da onda 3, rodada 2)
- `backfill --fail-fast` não diz mais "OK" para data que nunca rodou (AUD-21, BKF-02): as datas
  depois da parada saem como `não executada`, entram no `--dates` sugerido junto com as que
  falharam, e a mensagem diz quantas rodaram ("1 de 3 data(s) rodaram e gravaram") e quais não
  rodaram. No JSON, `dates` traz `OK`, `FALHOU` ou `não executada`, e `not_run_dates` e
  `retry_dates` acompanham `failed_dates`.
- `run`, `build`, `backfill` e `run --until`: o `corrigir` de um pipeline que falhou vem do tipo
  do erro (AUD-24), não é mais sempre `lineage --upstream`. Exceção no step mostra `onde` com
  `jobs/<pipeline>/steps.py:<linha>` e sugere `run --until <Step>`; fonte sem dado sugere rodar o
  pipeline que a grava (ou carregar o bruto, com o `path`); sem chave de máscara, configurar a
  chave e `doctor --connection`; contrato no save, `--until` no último step. `SourceNotFound` da
  lib ganhou o atributo `entity` (a classe da fonte).
- Erro de storage não é mais "erro interno" (AUD-25): `governance export --to lake:...` num
  container que não existe sai com 1 em quatro partes ("governance export não gravou em
  azure:governanca/gov: StorageContainerMissing: ...", `onde` com a tabela, "crie o container (ou
  corrija o destino) e dê à identidade em uso permissão para gravar nele; confira com daedaluspy
  doctor --connection", "Nada foi gravado no lake." ou quantas tabelas já foram). Qualquer outro
  comando com `StorageError` sai com o código `STORAGE` e a correção pelo tipo. A lib ganhou
  `StorageContainerMissing` (subclasse de `StorageError`).
- `create-pipeline` com fonte que não está na lib sai com 2 e não cria nada (AUD-26), como o
  `create-step --reads`: `--sources x=Pessao` mostra "Você quis dizer 'Pessoa'?" e a correção
  `--sources x=Pessoa:raw`; entidade em outra camada sugere o `:camada` certo; vale também no
  `--dry-run`. O alvo que ainda não existe continua aviso.
- Horários em UTC com `Z` (AUD-27): o `started_at` do pipeline no `run_results.json` era
  `datetime.now()` sem fuso e, no horário de Brasília, divergia três horas do `generated_at`.
  Agora `started_at`, o `processed_at` do controle arquivo a arquivo, o `applied_at` da retenção,
  o `now` e o `written_at` do `freshness.json` e o `generated_at` do `audit_lake.json` saem como
  `2026-12-20T17:53:57Z`. O schema do `run_results.json` confere o `started_at`. A lib ganhou
  `pipeline.base.utc_timestamp()`.
- Textos que enganavam (AUD-28): na chave primária duplicada, a linha `validate` mostrava
  "PedidoPessoa 0 linhas"; agora mostra "FALHOU: PedidoPessoa.primary_key (id) duplicada em 2
  chaves (4 de 5 linhas)", seguida das chaves duplicadas com as linhas de cada uma, e o erro em
  quatro partes traz essa primeira linha (antes, "FALHOU na validação do contrato:" vazio) e, em
  `onde`, o caminho do alvo que não foi gravado. No texto do `audit lake`, achado com coluna
  mostra `lib.Entidade.coluna`: dois LAKE-05 do mesmo arquivo não parecem mais repetidos. O rótulo
  do E2E-28 no `scripts/e2e.sh` lista o que o teste do Azurite cobre.

### Corrigido (auditoria da onda 3: CLI, geração e desenho)
- `daedaluspy test <Entidade|pipeline> --date D` e `test --select ... --date D` testam o **dado
  gravado** (AUD-04, TST-01..04 e 06): leitura pelo `read_data_by_*` (regra de coluna pessoal no
  valor aberto, dentro da leitura; demais regras e `@check` no DataFrame mascarado), cada regra
  com status, linhas que falharam e até 5 linhas de amostra mascarada; exit 0, 3 com regra
  `error` (aviso só com `--warn-error`), 1 com partição ausente e o caminho, 2 com entidade
  inexistente e "Você quis dizer"; `--sufix` para `SaveBySufix`; nada gravado no lake; resultado
  no `run_results.json`; `--json`. É o mesmo `Runner.test_entity` do `build`, e a leitura do
  `show`, do `test` e do `build` mora em `project/reader.py`. O pytest virou `test --unit`;
  `test` sem argumentos continua rodando o pytest.
- `--dry-run` em todos os `create-*` com a ação por arquivo e o diff; `create-lib --force`
  regrava só a base carimbada e preserva governança, entidades, README e setup.py (AUD-05).
- `mypy daedaluspy` limpo no mypy 2.5 e versões de lint fixadas (AUD-06).
- Erro de uso sai com 2 nas quatro partes; `check` com `SyntaxError` no código sai com 1 e
  aponta `arquivo:linha` (AUD-07).
- Saída segura em qualquer codificação (AUD-10, UX-12): com stdout em cp1252 ou ascii, `→` vira
  `->`, `←` vira `<-` e nada estoura `UnicodeEncodeError`; falha ao escrever a saída sai no
  formato de quatro partes, sem traceback. O `main` gerado troca o que falta por `?`.
- Ajuda em português em todo comando, subcomando e grupo (`uso:`, `argumentos`, `opções`,
  mensagens de erro do argparse), com bloco `Exemplos:` também em `docs`, `lgpd`, `governance`
  e `audit`; teste parseia cada exemplo. `-q`/`--quiet` em todo comando e antes dele: no texto,
  só os erros. O `main` gerado também fala português (AUD-16).
- `owner:` aceita o slug do papel (`owner:gerencia-de-relacionamento`); `ls` mostra o dono em
  slug (coluna `dono (owner:)`, `owner_slug` no JSON e no manifest) e a seleção vazia lista os slugs.
- Step inicial de fonte JSON devolve DataFrame (`pd.json_normalize`), XML plano usa
  `pd.read_xml`, ZIP e PDF nascem pedindo o parser; o teste gerado monta a fonte no formato do
  `read_data_by_*`. `create-service` recusa nome fora de PascalCase com "Você quis dizer".
  `.daedaluspy/` se tira do git sozinha (`.gitignore` com `*` dentro dela). A leitura sem máscara
  do APPEND/MERGE só roda dentro de `BaseEntity._write_combined`; chamada direta levanta
  `UnmaskedReadRefused` (AUD-19).
- Duplicações (AUD-18): um `entity_for` para `Source` e `Target`, uma `parse_date` e uma
  `load_project` para todos os comandos, um leitor de papel (`governance/roles.py`) no lugar das
  quatro `_role`, registro de grupo de comandos (`CommandGroup`) e `setup.py` por `string.Template`.

### Corrigido (integração da onda 3)
- `audit lake`: órfão (`LAKE-02`) é arquivo que nenhuma entidade do **projeto** grava, seja qual
  for o seletor; `--select tier:clear` não acusa mais o raw das entidades declaradas. Cada
  container é listado uma vez, mesmo com várias libs nele.
- `audit lake` e `governance export` sem `--date` dizem a data de referência usada ("hoje, UTC:
  sem --date") no texto e gravam `date_reference` e `date_reference_source` (`flag` ou
  `today_utc`) no JSON; `audit_lake.schema.json` exige os dois.
- `ls` num projeto só com a lib sai com 0, "nenhum nó no projeto" e o próximo comando; seleção
  explícita vazia continua saindo com 2.
- `retention --apply --dry-run`: o `--dry-run` vence. Mostra o que o `--apply` faria, não grava
  nada e sai com 0.
- Precedência dos códigos de saída num lugar só (`daedaluspy._validation.EXIT_PRECEDENCE`:
  130 > 2 > 1 > 3 > 4 > 0), usada pelos comandos e pelo runner; teste com dois problemas no
  mesmo comando (`run`, `build`, `test`, `freshness`).
- Freshness lê só metadado também no disco e no Volume montado (FRS-05): o contrato do storage
  ganha `last_modified(client, path)`, que no disco é o `os.stat` (o `stat` de lá lê o arquivo
  para o etag). `tests/test_metadata_only.py` prova AUD-02 e FRS-05 com um storage que conta os
  bytes lidos: o `audit lake` lê o rodapé do Parquet e a primeira faixa do CSV, nunca o arquivo
  inteiro, e o `freshness` só lista e lê o horário de gravação.

### Segurança (segunda auditoria da onda 3: AUD-20, 22, 23)
- **Coluna fora do contrato sai `***` (AUD-20).** Coluna que o `Columns` da entidade (ou a
  dataclass do serviço) não declara não tem como ser classificada; agora sai como `REDACT` em
  toda leitura pela lib: `read_data_by_*` (pandas e Spark, mascarada nos executores), `Source` de
  entidade e de serviço, amostra da validação e do `DataCheckFailed`, `test`/`build`, `show`
  (texto e `--json`) e `run --until`. Cada leitura avisa com `UndeclaredColumns` (um
  `UserWarning`; no CLI, `AVISO:` no stderr) que nomeia as colunas e diz como declarar
  (`Column("col", str, personal=Personal(...))` ou `Column("col", str)`). Valor nulo continua
  nulo. O marcador (`df.attrs["daedalus_masked"]` e `daedalus.masked`) traz a coluna como
  `redact`. A coluna `_arquivo` que a própria lib acrescenta (`LIB_COLUMNS`) continua aberta.
  `show --json` ganha `undeclared_columns`; o texto diz "colunas fora do contrato, ocultas: ...".
  **Incompatível:** `Source.service(...)` sem `model=` passa a ser `PipelineConfigError` (sem a
  dataclass não há contrato para mascarar). Quem precisa ver a coluna declara a coluna.
- **`lgpd subject` valida o identificador pelo tipo do `subject_key` (AUD-22).** O identificador
  (só pelo stdin) é classificado antes de qualquer leitura: CPF só com dígito verificador certo,
  e-mail só no formato `nome@dominio.tld`, o resto é texto livre (que só vale para `subject_key`
  que não é CPF nem e-mail, como matrícula). O tipo da coluna vem de `rules.cpf()`/`rules.email()`
  ou do nome. Cada entidade é pesquisada só no `subject_key` e nas colunas pessoais do mesmo tipo;
  a saída lista onde procurou (`Procurado (CPF) em: ...`) e o que pulou por ser de outro tipo.
  Identificador que não serve para nenhum `subject_key` do escopo sai com **2**
  (`SUBJECT_IDENTIFIER_INVALID`), em quatro partes, sem ecoar o valor e sem pesquisar ("um 'não
  encontrado' aqui seria falso"). "Titular não encontrado" só sai quando o identificador é válido
  e todas as entidades daquele tipo foram lidas. Projeto que declara o titular por e-mail acha o
  e-mail onde ele está. JSON ganha `identifier_kind`, `searched_in` e `skipped`. A busca mora no
  CLI (`daedaluspy.governance.subject`) e usa as máscaras e os tipos da lib do projeto.
- **`audit lake` confere o valor pelo rodapé, não só o marcador (AUD-23).** Parquet do
  clear/model com `daedalus.masked`, `daedalus.mask_key` e `daedalus.mask_format=h1` forjados e o
  CPF aberto passava sem achado. Agora o min e o max de cada row group de cada coluna pessoal
  marcada têm de ter a forma da máscara do contrato (`***` sempre vale; HMAC `h1:` + 80 hex, ou
  64 hex no formato anterior; PARTIAL nas formas do `partial_mask`): fora da forma é **`LAKE-10`**
  (erro, sai com 3). Coluna com valor e sem estatística é **`LAKE-11`** (erro: não verificável só
  por metadado). Com a chave da máscara carregada pelo `MaskKey` da lib, o verificador do token
  do min e do max também é conferido (pega hash sem sal no formato `h1:`); sem a chave, só a
  forma, e a saída diz qual dos dois valeu (`summary.token_verifier` no JSON: `k1:...` ou `null`).
  O achado nunca traz o valor. Continua só metadado: o rodapé é lido uma vez, por faixa na nuvem.
  Marcador ilegível vira `LAKE-05` em vez de derrubar o audit.

### Segurança (terceira auditoria da onda 3: AUD-29, 30, 34)
- **A anonimização da retenção falha fechado (AUD-29).** `Erasure.ANONYMIZE` só apagava as
  colunas pessoais declaradas e dizia "[feito]" com saída 0: telefone e CPF em colunas fora do
  contrato continuavam abertos no raw, o `cpf` repetido virava `cpf.1` aberto e o segundo
  `--apply` respondia "nada vencido". Agora, como a leitura (AUD-20), a anonimização apaga as
  colunas pessoais do contrato e **toda** coluna fora do contrato, inclusive a repetida que o
  leitor renomeia (texto vira `***`, o resto vira nulo; nunca HMAC). O CSV é lido como texto e
  regravado com o cabeçalho original (o `cpf` repetido continua `cpf`; nome de coluna com cara de
  dado pessoal, de CSV sem cabeçalho, vira `***`); a linha que fica volta igual, com zero à
  esquerda. Depois de gravar, o job relê a partição e confere: valor fora de `***`/nulo que
  sobrou é `RetentionError`, a partição fica `falhou`, o registro da retenção não é gravado e o
  `--apply` sai com 1. O plano e o resultado listam as colunas fora do contrato tratadas
  (`undeclared_columns` no JSON). Partição já anonimizada aparece como `já anonimizado` (status
  `já estava feito`) e não é regravada; a que ficou aberta por uma versão anterior volta como
  pendente. Arquivo não tabular (JSON, XML, PDF, ZIP) com `ANONYMIZE`, layout por sufixo sem
  `after` e coluna `after` ausente aparecem como `impossível`, com a correção (`then=Erasure.DELETE`),
  e fazem o `--apply` sair com 1 em quatro partes depois de processar as outras partições, em vez
  de "[não feito]" com 0. `legal_hold` continua vencendo. No CLI (`daedaluspy.governance.retention`):
  `anonymize_positions`, `anonymized_rows`, `is_anonymous_value` e `ALREADY`.
- **CPF no nome do arquivo de origem não sai mais do raw (AUD-30).** (O nome seguro `pii-` desta rodada foi
  substituído na rodada 6 pelo nome `<filename>_<timestamp UTC>`; ficam dele o scrub, o detector e
  o `LAKE-12`.) Com `nfe_<CPF>.xml` no raw,
  o arquivo a arquivo gravava `clear/.../nfe_<CPF>.parquet` e levava o CPF para o controle
  (`file`, `path`, `output_path`), o stdout/stderr, os dois `run_results.json`, o
  `audit_lake.json` e as tabelas `gov_run`/`gov_drift`. Agora o nome do arquivo de origem só sai
  do raw na **forma segura**: cada trecho com forma de CPF (com ou sem pontuação), e-mail ou
  telefone vira `pii-` + 12 letras do HMAC do trecho com a chave da máscara (rótulo próprio,
  sem dígito: o token nunca parece CPF nem telefone e nunca casa com o token de coluna); o resto do
  nome e a extensão ficam, e nome sem trecho pessoal não muda nem precisa de chave. Escolhemos
  trocar só o trecho (e não o nome inteiro) porque continua explícito de que arquivo se trata
  (`nfe_`, `contrato_`, a data) e o FILE-02 ("mesmo nome base") segue valendo para nome comum. O
  nome seguro vale para a saída e para todo `*_by_file` fora do raw (o nome original e o seguro
  levam ao mesmo objeto), para o controle (chave pelo caminho do raw com o nome seguro: o mesmo
  arquivo é reconhecido pelo etag, `já processado`, `alterado` e `nova tentativa` como antes), para
  a coluna `_arquivo` (pandas e Spark) e para mensagens e `reprocessar: --file`. `run --file`
  aceita o nome original ou o seguro; erro de nome inexistente lista e sugere só nomes seguros.
  **Sem a chave da máscara**, nome com trecho pessoal para o run com `MaskKeyMissing` (saída 1, em
  quatro partes) antes de ler qualquer arquivo. Onde só se mostra caminho (`audit lake`,
  `retention`, `lgpd subject`, `show`, `test`, `gov_drift`), o trecho sai `***`, sem chave. O scrub
  do CLI e do `run_results` passou a pegar CPF e telefone colados a `_` ou letra (`nfe_<CPF>.xml` →
  `nfe_***.xml`), e o `--file` digitado sai mascarado nos `args` do `run_results.json`. Controle
  da 2.0 com nome pessoal é descartado com aviso (o arquivo volta como novo), e o `audit lake`
  ganhou **`LAKE-12`** (erro): objeto fora do raw com dado pessoal no nome. Na lib:
  `safe_file_name`, `safe_object_path`, `file_name_token` (`masks.py`) e `personal_in_name`,
  `redact_file_name`, `shown_path` (`tools/logger/redact.py`). Limites: nome de pessoa no nome do
  arquivo não é reconhecido (o mesmo limite do scrub); para falhar fechado, 11 dígitos seguidos
  contam como CPF sem conferir o dígito verificador, e 10 dígitos com forma de DDD + telefone (um
  epoch, por exemplo) contam como telefone: esses nomes também ganham o `pii-`.
- **O scrub não apaga mais a posição do erro do parser (AUD-34).** "unclosed token: line 1, column
  37" virava "token=*** 1": "token:" seguido de `line`, `linha`, `column`, `coluna`, `position`,
  `offset`, `char` ou `byte` e de um número fica como está. Valor com cara de segredo depois de
  "token:" (inclusive `line1x9...` colado) continua saindo `***`.

### Corrigido (integração da rodada 2)
- O aviso de coluna fora do contrato (`UndeclaredColumns`) sai como `AVISO:` no stderr e no
  `warnings` do `--json` em **todo** comando do CLI, não só no `show`: `run`, `run --until`,
  `build`, `test` e `backfill` mostravam o aviso cru do Python (arquivo, linha e código da lib).
  O aviso que a lib levanta antes de uma exceção também não se perde.
- Portão de dono e coluna fora do contrato juntos: `run`, `build` e `backfill` saem com 3
  (`OWNER_MISSING`) sem ler nada; `run --until`, `test` e `show` rodam, ocultam a coluna e avisam
  as duas coisas; o `main` gerado sai com 3 sem dono e, com dono, grava o alvo sem a coluna.
  Erro de uso (2) continua vencendo a falta de dono (3).

## [2.0.0] - não publicada

Versão de fundação. Quebra compatibilidade com 1.x: a lib gerada passa a carregar
a própria base (contrato, governança, pipeline) e o CLI foi reescrito. Libs 1.x
continuam lendo e gravando nos mesmos caminhos (`SaveByDatetimeLegacy`), e
`daedaluspy upgrade --force` troca a base antiga pela nova.

### Adicionado
- Base da lib em arquivos `.py` reais (`daedaluspy/lib_template/`), copiados com o
  carimbo `# daedaluspy-template: <arquivo> v2.0.0`: `data/base.py` (`BaseEntity`,
  `Column` tipada, `rules`, `@check`, `SaveByDate`/`SaveByDatetime`/`SaveBySufix`/`SaveByFile`
  recebendo o valor), `data/storage.py` (`StorageProvider` com Template Method e
  providers local, Azure, AWS e GCS), `governance/` (`Personal`, `Category`,
  `LegalBasis`, `Retention`, `Freshness`, `@policy`, máscaras), `pipeline/base.py`
  (`PipelineConfig`, `Source`, `Target`, `ProcessStep`, `FlowBuilder`, `RunResult`).
- Dado pessoal sai sempre mascarado na leitura pela lib (HMAC-SHA256 padrão,
  `PARTIAL`, `REDACT`). Sem chave `DATA_MASK_KEY` a leitura falha. Colunas
  mascaradas ficam marcadas no metadado do Parquet (`daedalus.masked`).
- Pipeline com N fontes nomeadas, steps de uma responsabilidade e exatamente um
  alvo; `FlowBuilder.run()` grava `run_results.json`; `run_until()` para depuração.
- Comandos `create-step`, `check` (plano numerado e políticas `DPY001`-`DPY009`
  mais as `@policy` da lib), `run`, `test`, `doctor`, `path` e `upgrade`.
- `--json` em todos os comandos; códigos de saída `0` ok, `1` falha, `2` uso,
  `3` contrato ou política, `4` dado desatualizado.
- Registro de políticas em `daedaluspy/policies/` (`Policy(code, severity, run(manifest))`),
  escritas em Python.
- `AwsConfig.from_env` e `GcpConfig.from_env` na config gerada, com atalho
  `LAKE_LOCAL_ROOT` para lake local.
- Exemplo completo em `examples/vendas/` (lib `corp_data`, pipeline
  `vendas_venda_cliente_clear` com 7 steps, teste ponta a ponta).
- Teste que instala a lib gerada num venv sem `daedaluspy` e roda o pipeline.

### Alterado
- `cli.py` virou só o ponto de entrada; cada grupo de comandos mora em
  `daedaluspy/commands/<grupo>.py` e é registrado numa linha.
- Templates pequenos em `daedaluspy/templates/*.tmpl` com `string.Template`
  (variável faltando é erro, não texto vazio).
- `create-data` gera `Columns` tipadas, docstring com o caminho no lake e
  `tests/data/test_<entidade>.py`, que trava o caminho. Clear e model são sempre Parquet.
- `create-pipeline` aceita `--sources nome=Entidade[:camada]` e `--cloud local`; gera
  `config.py`, `steps.py`, `flowbuilder.py`, `main.py` e `tests/`, sem `base.py` próprio.
- Python mínimo 3.10. Dependências: `pandas>=1.5`, `pyarrow>=14.0.1`, `build>=1.0`.
- Mensagens e docstrings em português; API pública em inglês.

### Removido
- `daedaluspy/data_lib/` e `daedaluspy/data_pipeline/` (templates em strings Python).
- Leitura de dado pessoal em claro: não existe opção para isso.
- Módulo `data_quality` da lib gerada (substituído por `rules` e `@check` no contrato).

### Segurança
- Nomes validados como identificadores Python e pasta da lib e do pipeline
  resolvida dentro da base; `--force` obrigatório para sobrescrever; a escrita só
  começa depois de conferir todos os arquivos do comando.
- `install-library --test-import` usa `importlib.import_module` com nome validado.
- Serviço de API gerado usa `timeout` e `raise_for_status`; serviço de banco
  monta SQL com `psycopg2.sql`.
- `doctor` mostra só se a variável existe, nunca o valor.
- CI roda em Python 3.10 a 3.13 e `ruff check .` cobre o exemplo.

## [1.2.0] - não publicada

### Segurança
- `create-lib` não escreve mais `setup.py`, `README.md`, `requirements.txt` e
  `.gitignore` no diretório atual: tudo fica dentro da pasta da biblioteca.
- Nenhum gerador sobrescreve arquivos existentes sem `--force`.
- Nomes de biblioteca, entidade, serviço, sistema e colunas são validados como
  identificadores Python (bloqueia path traversal e injeção de código no código gerado).
- O template de serviço de banco monta SQL com `psycopg2.sql` (identificadores
  escapados, `LIMIT`/`OFFSET` como parâmetros).
- Removido `publish.py` (upload manual com token). Publicação só por GitHub
  Release com Trusted Publishing.
- Actions do CI fixadas por SHA, `permissions: contents: read`, Dependabot.

### Corrigido
- Comandos saem com código 1 em qualquer erro (antes imprimiam o erro e saíam com 0).
- `install-library` funcionava nunca (argumento `/dist/*.whl` literal).
- `build-wheel <lib>` funciona com a pasta criada por `create-lib`.
- `create-lib --dataname/--systemname` gerava arquivos só com comentário.
- `--columns nome:str,idade:int` gerava código inválido.
- `create-pipeline` gerava `flowbuilder.py` e `main.py` quebrados e um `config.py`
  com imports inexistentes.
- `--models` com JSON inválido era ignorado em silêncio.

### Alterado
- Padrão de nomes forçado para entidades: arquivo em snake_case e classe em PascalCase, seja qual for a forma digitada (`create-data PedidoVenda` ou `pedido_venda` geram `pedido_venda.py` com `class PedidoVenda`). O pipeline importa a entidade pelo mesmo padrão.
- `create-pipeline` detecta a biblioteca do diretório atual quando `--lib_name`
  não é informado e usa a entidade `dataname` da camada como destino.
- `--models` aceita `nome[:tipo]` além de JSON.
- Python mínimo 3.9; empacotamento só por `pyproject.toml`.
- Removido o subcomando `create-pipeline-project`, que não tinha implementação.
- Removidas referências a sistemas de clientes e nomes antigos do projeto.

### Adicionado
- `daedaluspy --version`.
- `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, templates de issue e PR.

## [1.1.1] e anteriores

Publicadas no PyPI sem changelog.
