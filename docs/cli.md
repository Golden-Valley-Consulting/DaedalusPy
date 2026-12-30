# CLI

Referência de todos os comandos. `daedaluspy <comando> --help` mostra cada opção, com exemplos.
Se você está começando, siga antes os [Primeiros passos](getting_started.md).

| Começar | Dia a dia | Governança |
| --- | --- | --- |
| [`create-lib`](#create-lib) | [`build`](#build) | [`governance export`](#governance-export) |
| [`create-domain`](#create-domain) | [`backfill`](#backfill) | [`privacy ropa`](#privacy-ropa) |
| [`discover`](#discover) | [`ls`](#ls) | [`privacy subject`](#privacy-subject) |
| [`create-data`](#create-data) | [`lineage`](#lineage) | [`privacy erase`](#privacy-erase) |
| [`create-pipeline`](#create-pipeline) | [`freshness`](#freshness) | [`privacy incident`](#privacy-incident) |
| [`create-step`](#create-step) | [`monitor`](#monitor) | [`privacy ripd`](#privacy-ripd) |
| [`check`](#check) | [`docs`](#docs) | [`retention`](#retention) |
| [`seed`](#seed) | [`doctor`](#doctor) | [`audit lake`](#audit-lake) |
| [`run`](#run) | [`create-service`](#create-service) | [`audit cloud`](#audit-cloud) |
| [`show`](#show) | [`build-wheel`](#build-wheel) | [`governance quality`](#governance-quality) |
| [`path`](#path) | [`install-library`](#install-library) | [`governance report`](#governance-report) |
| [`test`](#test) | [`upgrade`](#upgrade) | [`governance contract`](#governance-contract) |

## Regras comuns

- **Nada é sobrescrito sem `--force`.** Os comandos que geram código aceitam `--dry-run`, que mostra o
  diff e não grava.
- **`--json`** (ou `--format json`) põe só o JSON no stdout, com `schema_version`, `command`,
  `daedaluspy_version`, `invocation_id`, `generated_at`, `ok`, `exit_code`, `message`, `result`,
  `errors[]` e `warnings[]`. `data` é um apelido de `result` e vai sair numa versão futura.
- **`-q`** mostra só os erros. O código de saída não muda.
- **`--verbose`** (ou `DAEDALUSPY_DEBUG=1`) mostra o traceback de erro inesperado e o texto da exceção
  de um step.
- **`--project-dir`** (o mesmo que `--root`) aponta a pasta do projeto. O padrão é a pasta atual.
- **Nomes** precisam ser identificadores Python. Entidade: arquivo em snake_case e classe em
  PascalCase. Pipeline: `<sistema>_<dado>_<camada>`. Nome errado sugere o mais parecido.
- Avisos saem no stderr com `AVISO:`. Num terminal sem UTF-8, os símbolos caem para ASCII.

### Códigos de saída

| Código | Quando |
| --- | --- |
| `0` | Deu certo |
| `1` | Falha na execução: step, storage, partição ausente |
| `2` | Uso: argumento inválido, data mal formatada, nome desconhecido, seleção vazia |
| `3` | Contrato ou política: regra de dado, entidade sem dono, erro no `check` |
| `4` | Dado desatualizado (`freshness`) |
| `130` | Interrompido com Ctrl-C |

Quando vários valem ao mesmo tempo, a ordem é 130, 2, 1, 3, 4.

### Erros

Todo erro diz o que falhou, `onde`, como `corrigir` e o que não aconteceu. Se um pipeline falha, o
`corrigir` depende do tipo do erro:

| Erro | O que o `corrigir` sugere |
| --- | --- |
| Exceção no step | Corrigir o `steps.py` na linha indicada e conferir com `run --until <Step>` |
| Regra de negócio (`DataCheckFailed`) ou contrato no step | `run --until <Step>`, para ver o dado que chegou |
| Contrato na gravação | `run --until <último step>`, para ver o alvo antes de gravar |
| Fonte sem dado na data (`SourceNotFound`) | Rodar o pipeline que grava a fonte. Se nenhum grava, carregar o bruto ou usar `seed` |
| Sem chave de máscara (`MaskKeyMissing`) | Configurar a chave e conferir com `doctor --connection` |
| Cofre ou lake (`SecretError`, `StorageError`) | Criar o container, dar permissão ou rodar `doctor --connection` |
| Arquivo que falhou no arquivo a arquivo | `run --file <nome da saída>` para cada um |
| Entidade sem dono | Declarar o domínio: veja [Dono da entidade](governance.md#dono-da-entidade) |

A página [Solução de problemas](troubleshooting.md) explica os erros mais comuns.

## Começar

### `create-lib`

`create-lib <nome> [--dataname <Entidade>] [--systemname <Sistema>]`

Cria a lib em `./<nome>/`: a base carimbada, a pasta de serviços, os testes e o `setup.py`. Os
domínios nascem vazios, porque nenhum dono é inventado. Com `--force`, regrava só a base; os
arquivos da empresa ficam como estão.

### `create-domain`

`create-domain <nome> --owner <papel> --owner-contact <e-mail> --steward <papel> --steward-contact <e-mail> [--description <texto>] [--lib <lib>] [--dry-run]`

Acrescenta um domínio a `governance/domains.py`. As quatro opções de dono e steward são
obrigatórias. Use papéis e caixas de grupo, nunca o nome de uma pessoa. Domínio que já existe é
recusado: para mudar o dono, edite o arquivo.

### `discover`

`discover --cloud <nuvem> --container <nome> [--schema <schema>] [--prefix <pasta>] [--domain <nome>] [opções]`

Lê um lake ou banco que já existe e gera na lib o rascunho de cada entidade que falta. No lake ou banco, só lê.

```bash
daedaluspy discover --cloud tsql --container erp --schema dbo --domain vendas --dry-run
```

Cada pasta ou tabela sai com um destino:

| Destino | O que é |
| --- | --- |
| `rascunho` | A lib lê o dado onde ele está. O comando gera a entidade e o teste dela |
| `decidir` | A lib não lê: arquivo fora de `raw/`, `clear/` e `model/`, ou nome que ela não aceita. O motivo sai ao lado |
| `ok` | Uma entidade da lib já declara o dado |

| Opção | Padrão | O que faz |
| --- | --- | --- |
| `--cloud`, `--container`, `--schema`, `--lakehouse` | | Os mesmos do [`create-data`](#create-data) |
| `--prefix` | o container inteiro | No lake, só uma pasta |
| `--tier` | `raw` | A camada das tabelas. No lake, a camada vem da pasta |
| `--sample-rows` | `200` | Linhas lidas de cada conjunto |
| `--metadata-only` | | Não lê valor nenhum |

**Dado pessoal.** A coluna é marcada com `Personal(Category.TODO)` pelo nome, ou quando a amostra tem forma de CPF, e-mail ou
celular. Nenhum valor sai na tela, no JSON ou no código. É uma ajuda: a coluna que não foi marcada também precisa de revisão.
No Snowflake, no BigQuery, no Databricks e no Iceberg, só o nome é conferido, e a
tela avisa.

**Tipos.** Vêm do Parquet ou do banco. No CSV e no Excel vêm da amostra, e o que tem dúvida fica como texto. De XML saem colunas
de exemplo: troque-as pelas do arquivo.

**CSV.** O separador (`,`, `;`, tabulação ou `|`) e o encoding (UTF-8 ou cp1252, o do Windows) são reconhecidos e escritos na
entidade. Número com vírgula decimal fica como texto: converta no step.

**JSON.** Saem os campos do primeiro nível. Objeto ou lista dentro do registro fica fora do rascunho, e a tela diz qual. Com
dado pessoal, a lib recusa a leitura do JSON: traga o dado em CSV ou Parquet. JSON e Excel com mais de 32 MB não são abertos.

Depois, revise cada rascunho e rode `daedaluspy check`. Quem já tem arquivo na lib não muda sem `--force`. Para um banco,
veja também [Ler uma tabela que já existe](tables.md#ler-uma-tabela-que-já-existe).

### `create-data`

`create-data <Entidade> --tier <raw|clear|model> --cloud <nuvem> [opções]`

Cria `<lib>/data/<camada>/<entidade>.py` e o teste que trava o caminho dela no lake.

| Opção | Padrão | O que faz |
| --- | --- | --- |
| `--cloud` | obrigatório | `azure`, `aws`, `google`, `onelake`, `databricks` ou `snowflake`; em tabela, `sql`, `tsql`, `iceberg`, `unity`, `snowflake_db`, `bigquery`, `redshift`, `glue`, `synapse_sql` ou `fabric_warehouse` |
| `--domain` | nenhum | Domínio criado com `create-domain`. Sem ele, `run` e `build` saem com 3 até você apontar o dono |
| `--columns nome[:tipo] ...` | `id`, `name`, `created_at` | Tipos: `str`, `int`, `float`, `bool`, `date`, `datetime`, `decimal`. Sem tipo vira `str` |
| `--primary-key` | nenhuma | Colunas da chave |
| `--save-by` | `date` | `date`, `datetime`, `sufix`, `file` (só arquivo) ou `table` (só tabela: ela inteira) |
| `--extension` | `csv` na raw, `parquet` nas outras | Clear e model aceitam `parquet` e `delta`. Omita quando o `--cloud` é de tabela |
| `--container` | `datalake` | Container ou bucket. Obrigatório em `onelake` (workspace), `databricks` (`catalogo.schema.volume`), `snowflake` (`BANCO.SCHEMA.STAGE`), `sql`, `tsql`, `snowflake_db`, `redshift` e `synapse_sql` (banco), `iceberg` e `unity` (catálogo), `bigquery` (projeto), `glue` (bucket) e `fabric_warehouse` (Warehouse) |
| `--schema` | nenhum | Obrigatório quando o `--cloud` é de tabela: o schema, o namespace, o dataset (`bigquery`) ou o banco do Glue. Opcional em `onelake` com `--extension delta`: registra a tabela no lakehouse |
| `--lakehouse` | nenhum | Só no `onelake`, onde é obrigatório |
| `--path-prefix` | nome em snake_case | Pasta da entidade dentro da camada |
| `--lib` | a lib achada na pasta atual | Para projetos com mais de uma lib |

Colunas com nome de dado pessoal (`cpf`, `nome`, `email`, `telefone`...) saem marcadas com
`Personal(Category.TODO)`. Troque pela categoria certa: veja [Dado pessoal](personal_data.md). Exemplos em
Delta, Iceberg, SQL e as tabelas de cada plataforma estão em [Tabelas](tables.md).

### `create-pipeline`

`create-pipeline <sistema> <Dado> --tier <camada> [--sources nome=Entidade[:camada] ...]`

Cria a pasta `<sistema>_<dado>_<camada>/` com `base/`, `config.py`, `steps.py`, `flowbuilder.py`,
`main.py` e testes.

| Opção | Padrão | O que faz |
| --- | --- | --- |
| `--sources` | nenhuma | Cada fonte vira um atributo do config. Fonte que não existe na lib é erro |
| `--cloud` | `azure` | Onde o alvo grava, se ele ainda não existe na lib. O README gerado usa isso para montar as conexões. Com dois bancos, o config recebe um parâmetro por banco |
| `--entity-target`, `--entity-target-class` | o nome do dado | Para um alvo com outro nome |
| `--template-type` | `all` | `essential` não gera testes, README nem `requirements.txt` |
| `--output` | pasta atual | Onde criar |

O primeiro step já lê a primeira fonte e devolve um DataFrame. JSON e XML plano são convertidos em
tabela. Para ZIP e PDF, o step nasce com `NotImplementedError`, pedindo o seu parser.

### `create-step`

`create-step <pipeline> <Step> [--reads fonte ...] [--description <texto>] [--no-flow]`

Acrescenta a classe ao `steps.py`, cria o teste e encaixa o step no fim do `flowbuilder.py`. Com
`--no-flow`, o `flowbuilder.py` fica intacto.

### `check`

`check [<pipeline>] [--select ...] [--warn-error]`

Mostra o plano numerado de cada pipeline e confere as políticas. Não lê dado nem pede credencial.
Sai com 3 se houver erro. A lista completa das regras está em
[Governança](governance.md#políticas-nativas).

### `seed`

`seed <Entidade> --date <data> [--rows 10] [--seed 1] [--sufix <s>] [--force]`

Grava dado falso no lake local, no caminho que o `run` lê. As linhas respeitam os tipos, a chave e
as regras das colunas; a mesma semente gera sempre o mesmo dado. O comando só funciona
com lake local (`LAKE_LOCAL_ROOT`, ou entidade com `LocalStorageProvider`) e nunca grava na nuvem. Partição
que já existe só é trocada com `--force`. Entidade `clear` ou `model` com dado pessoal pede a
[chave da máscara](personal_data.md#a-chave).

O `seed` não gera XML, ZIP nem PDF, e não garante que a chave de uma entidade exista na outra.

### `run`

`run <pipeline|Entidade> --date <data> [--select ...] [--until <Step>] [--file <arquivo>] [--fail-fast]`

Roda os pipelines na ordem do grafo. Se um falha, os que dependem dele ficam `PULADO`. Entidade sem
dono, no alvo ou numa fonte, sai com 3 antes de ler qualquer dado.

- `--until <Step>` para depois do step e mostra uma amostra mascarada, sem gravar nada.
- `--file` reprocessa um arquivo: veja [Pipeline arquivo a arquivo](file_by_file.md).

### `show`

`show <Entidade|pipeline> --date <data> [--limit 10] [--columns a,b] [--file <arquivo>]`

Mostra uma amostra do dado gravado. Separe as colunas de `--columns` por vírgula ou espaço. Coluna pessoal e coluna fora do contrato saem como `***`, em
qualquer camada. Não existe opção para ver o valor aberto.

### `path`

`path <Entidade> --date <data> [--sufix <s>] [--file <nome>]`

Mostra o caminho da entidade no container. Com lake local, mostra também o caminho completo no disco.

### `test`

`test <Entidade|pipeline> --date <data> [--select ...] [--warn-error]`
`test --unit [<pipeline>]`

O primeiro testa o **dado gravado** contra as regras da entidade: sai com 3 se uma regra falha e com
1 se a partição não existe. O segundo testa o **código**, com pytest. Veja [Testes](tests.md).

## Dia a dia

### `build`

`build [<pipeline>] [--select ...] --date <data> [--fail-fast] [--warn-error]`

Faz `check`, `run` e o teste do alvo gravado, um nó por vez. Se o `check` tem erro, sai com 3 e nada
é gravado.

### `backfill`

`backfill <seleção> --from <data> --to <data> [--dates d1,d2] [--fail-fast] [--dry-run]`

Roda o pipeline uma vez por data. Uma data que falha não para as outras, e o fim mostra o comando
que reprocessa só as que falharam.

### `ls`

`ls [--select ...] [--resource-type entity|pipeline|service] [--output table|name]`

Lista entidades, pipelines e serviços com camada, dono, tags, layout e dado pessoal.

### `lineage`

`lineage [<nó>] [--upstream|--downstream] [--depth n] [--pii] [--format text|json|mermaid]`

Mostra de onde o dado vem e quem o usa, só pelo código. `--pii` mostra as colunas pessoais e as
finalidades no caminho.

Para enviar a linhagem de cada `run` a um catálogo, veja [Linhagem](lineage.md).

### `freshness`

`freshness [--select ...] [--warn-error] [--now <ISO>]`

Mede a idade da partição mais recente de cada entidade, só com metadado. Sai com 4 se alguma passou
do limite de erro. Veja [Frescor](governance.md#frescor).

### `monitor`

`monitor [--port 8090] [--host 127.0.0.1]`
`monitor --output <pasta>`
`monitor --check`
`monitor --collect [--publish [<lugar>]] [--env <nome>]`
`monitor --from <lugar> [--every <minutos>]`

Abre a página de governança do projeto: o que pede ação, execuções, qualidade, catálogo, linhagem, privacidade e
conformidade. `--collect` mede o ambiente e `--publish` envia os
resultados para o lugar cadastrado em `monitor_source.json`, em qualquer das seis nuvens. O monitor lê desse lugar; `--from` usa outro só desta vez, e `--every` atualiza sozinho. `--output` grava a página numa pasta. `--check` só mostra o que pede ação e sai com 3
se há problema crítico. Só `--collect` e o botão Atualizar leem o lake; `--publish` e `--from` usam a credencial do lugar. Veja [Monitor](governance.md#monitor).

### `docs`

`docs generate [--dry-run]`
`docs serve [--port 8080] [--host 127.0.0.1]`

`generate` grava um site em `.daedaluspy/docs/`: catálogo, linhagem, glossário, achados do `check` e
as últimas execuções. Ele abre direto do arquivo, sem servidor. `serve` publica o site só na sua máquina.

### `doctor`

`doctor [--connection]`

Confere Python, pacotes, variáveis de ambiente e a base das libs. Mostra só o nome das variáveis,
nunca o valor. Com `--connection`, testa o acesso ao lake e ao cofre: veja
[Nuvens](clouds.md#daedaluspy-doctor).

### `create-service`

`create-service <Nome> --type <api|database> [--models nome[:tipo] ...]`

Cria autenticação, serviço e modelo de uma integração. Veja
[Serviços](entities_and_services.md#serviços).

### `build-wheel`

`build-wheel <pasta_lib> [--install] [--python <python do venv>]`

Constrói o wheel da lib em `<pasta_lib>/dist/`. Veja [Wheel da lib](wheel_distribution.md).

### `install-library`

`install-library <pasta_lib> [--editable] [--force] [--test-import] [--python <python do venv>]`

Instala o wheel mais recente de `dist/`. Com `--editable`, instala a pasta.

### `upgrade`

`upgrade [<lib>] [--dry-run] [--force]`

Atualiza os arquivos base da lib e dos pipelines para a versão instalada. Arquivo base editado à mão
é recusado, com o diff. Veja [Atualização](upgrade.md).

## Governança

Nenhum destes comandos mostra valor pessoal, token de titular ou segredo.

### `governance export`

`governance export --to <pasta|lake:container/prefixo> [--date <data>] [--select ...] [--dry-run]`

Exporta as tabelas `gov_*` em Parquet para um painel. Veja
[Exportar para um painel](governance.md#exportar-para-um-painel).

### `governance quality`

`governance quality [--select ...] [--min <nota>]`

A nota de qualidade de cada entidade, de 0 a 100, pelas regras que já rodaram. Com `--min`, sai com 3 se alguma ficar abaixo. Veja
[Nota de qualidade](governance.md#nota-de-qualidade).

### `governance report`

`governance report [--date <data>] [--history <pasta>] [--min <nota>] [--output <pasta>] [--select ...]`

A página do comitê, em HTML e JSON. Veja [Relatório do comitê](governance.md#relatório-do-comitê).

### `governance contract`

`governance contract [--output <pasta>] [--check] [--select ...]`

O contrato de cada entidade no padrão aberto ODCS. Com `--check`, só compara e sai com 3 se ficou atrás do código. Veja
[Contrato no padrão ODCS](governance.md#contrato-no-padrão-odcs).

### `privacy ropa`

`privacy ropa [--select ...] [--output <pasta>]`

Gera o registro das operações a partir do código, com uma linha por lei. Sai com 3 enquanto faltar
alguma informação. O nome antigo do grupo, `lgpd`, continua valendo. Veja [ROPA](personal_data.md#registro-das-operações-ropa).

### `privacy subject`

`privacy subject [--from <data>] [--to <data>] [--select ...] [--no-data]`

Diz onde um titular aparece. O identificador entra só pelo stdin. Veja
[Achar um titular](personal_data.md#achar-um-titular).

### `privacy erase`

`privacy erase [--then <delete|anonymize>] [--keep <Entidade>=<motivo> ...] [--apply --request <protocolo>]`

Elimina um titular a pedido dele. O identificador entra só pelo stdin. Só altera o dado com `--apply`. Veja
[Eliminar um titular](personal_data.md#eliminar-um-titular).

### `privacy incident`

`privacy incident --id <código> --discovered <data e hora> --entities <Entidade> ... [--downstream] [--check]`

Registra um incidente com dado pessoal e controla os prazos de comunicação. Com `--check`, só confere e sai com 3 se
falta algo ou há prazo vencido. Veja [Registrar um incidente](personal_data.md#registrar-um-incidente).

### `privacy ripd`

`privacy ripd [--select ...] [--check]`

Gera o relatório de impacto de cada domínio com dado pessoal. Com `--check`, só confere e sai com 3 se falta algo. Veja
[Relatório de impacto (RIPD)](personal_data.md#relatório-de-impacto-ripd).

### `retention`

`retention --date <data> [--select ...] [--apply] [--dry-run]`

Mostra o que passou do prazo de guarda. Só apaga ou anonimiza com `--apply`. Veja
[Retenção](personal_data.md#retenção).

### `audit cloud`

`audit cloud [--select ...] [--prefix <pasta>] [--max-files <n>] [--date <data>] [--metadata-only] [--publish]`

Confere a nuvem inteira contra o código e diz, por entidade, se está conforme. Veja
[Auditar a nuvem](governance.md#auditar-a-nuvem).

### `audit lake`

`audit lake [--prefix <pasta>] [--max-files <n>] [--date <data>]`

Compara o lake com o código, só por metadado, e não grava nada nele. Veja
[Auditar o lake](governance.md#auditar-o-lake).

## Seletor

`--select` (`-s`) e `--exclude` aceitam vários valores e valem em `ls`,
`lineage`, `run`, `build`, `backfill`, `test`, `freshness`, `check`, `privacy ropa`,
`privacy subject`, `privacy ripd`, `retention`, `audit cloud`, `audit lake` e os comandos de `governance`.

| Forma | Seleciona |
| --- | --- |
| `VendaCliente` | o nó |
| `+VendaCliente` / `VendaCliente+` | o nó e tudo acima / abaixo dele |
| `2+VendaCliente` / `VendaCliente+1` | até 2 níveis acima / 1 abaixo |
| `tier:clear`, `tag:diario`, `owner:<papel>`, `domain:vendas`, `type:pipeline`, `lib:corp_data`, `layout:SaveByFile`, `pii:true` | por atributo |
| `"a b"` (espaço ou dois valores) | união |
| `"tier:clear,domain:vendas"` | interseção |

`owner:` aceita o domínio, o dono ou o steward, sem acento, em minúsculas e com hífen no lugar do
espaço: `Role("Gerência de relacionamento")` vira `owner:gerencia-de-relacionamento`. O `ls` mostra
essa forma.

Em `run`, `build` e `backfill`, selecionar uma entidade seleciona o pipeline que a grava. Seleção
vazia sai com 2.

## Artefatos em `.daedaluspy/`

| Arquivo | Quem grava | Conteúdo |
| --- | --- | --- |
| `manifest.json` | `ls`, `lineage`, `build`, `docs generate` | Entidades, pipelines, serviços, nós, arestas e achados do check. Sem caminho absoluto. |
| `run_results.json` | `run`, `build`, `backfill`, `test` | Um resultado por nó e fase, gravado sempre, inclusive em falha e Ctrl-C. |
| `pipelines/<nome>/run_results.json` | o próprio pipeline | Steps, linhas e arquivos de uma execução. |
| `pipelines/<nome>/history/*.json` | `run`, `build`, `backfill` | Uma cópia de cada execução do pipeline (`<início>_<data>_<invocação>.json`), para o painel e o `gov_run` terem o histórico. Guarda as 500 mais recentes por pipeline. |
| `discover.json` | `discover` | O inventário: cada pasta ou tabela, o destino e as colunas. Nunca um valor. |
| `freshness.json` | `freshness` | Status, partição e idade de cada entidade. |
| `audit_cloud.json` | `audit cloud` | O veredito de cada entidade e os achados. Nunca um valor. |
| `audit_lake.json` | `audit lake` | Achados da auditoria, só com metadado. |
| `retention.json` | `retention` | O plano de retenção e o que foi feito. |
| `quality.json` | `test`, `build` | A última medição de cada entidade, para a nota de qualidade. |
| `committee/` | `governance report` | O relatório do comitê, em HTML e JSON. |
| `erase/` | `privacy erase --apply` | O registro de cada eliminação: protocolo, partições e contagens. Nunca o titular. |
| `ropa/` | `privacy ropa` | O registro das operações, em HTML, Parquet e JSON. |
| `docs/` | `docs generate` | Site estático (`index.html`, `style.css`, `search.js`). |
| `.gitignore` | o primeiro comando que grava na pasta | `*`: a pasta se tira do git sozinha, como a `.pytest_cache/`, sem mexer no `.gitignore` do projeto. O `.gitignore` da lib também lista `.daedaluspy/`. |

Todo artefato começa com `metadata` (`schema_version`, `daedaluspy_version`,
`generated_at`, `invocation_id`, `command`). Os JSON Schemas ficam em
`daedaluspy/schemas/`. A pasta muda com `DAEDALUSPY_ARTIFACTS_DIR`; o
`run_results.json`, com `DAEDALUSPY_RUN_RESULTS_DIR`.

Todo horário gravado é UTC, com `Z` no fim (`2026-12-20T17:53:57Z`).

## Seções próprias no site de `docs generate`

Um pacote seu pode acrescentar uma seção ao site:

```python
from daedaluspy.project.docs import DocsContext, DocsSection, register_docs_section


def painel(ctx: DocsContext) -> str:
    return f"<p>{ctx.esc(len(ctx.manifest['entities']))} entidades</p>"  # escape todo texto vindo do código


register_docs_section(DocsSection("painel", "Painel", painel, order=60))
```
