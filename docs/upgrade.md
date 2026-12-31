# Atualização

O `daedaluspy upgrade` troca a base carimbada da lib e dos pipelines pela versão instalada.
Entidades, domínios, finalidades, políticas, `config.py` e `steps.py` são seus e ficam como estão.

## Passo a passo

```console
$ pip install -U daedaluspy
$ daedaluspy upgrade --dry-run
$ daedaluspy upgrade
$ daedaluspy check
$ daedaluspy test --unit
```

O `--dry-run` mostra o diff de cada arquivo sem gravar. Arquivo base editado à mão é recusado, e
nada é gravado. Revise o diff e só então use `--force`, que descarta a sua edição.

## Da 2.3 para a 2.4

O seu código não muda. O `upgrade` troca a base da lib e a dos pipelines. Para usar o step em SQL, instale o extra `step-sql` da sua lib. Veja
[Pipeline](pipeline_system.md).

## Da 2.2 para a 2.3

O seu código não muda. O `upgrade` troca a base da lib e a dos pipelines. Depois dele:

1. Aumente a versão da lib, gere o wheel e instale-o no cluster. No Synapse com Spark 3.5, a leitura do Key Vault por linked service só
   funciona com a base nova.
2. Para ler o CSV que o Excel em português exporta, declare o separador e o encoding na entidade. Veja
   [Leitura e escrita](entities_and_services.md#leitura-e-escrita).
3. O `check` pode acusar menos coisas: endereço `abfss://`, resposta de API aberta em memória num serviço da lib e o contato que a
   governança declara deixaram de ser erro.
4. O `check` pode acusar o que antes passava sem aviso: `governance/policies.py` que não carrega, e dado pessoal em projeto que fica dentro
   de uma pasta `tests` ou `governance`, ou numa lib que é submódulo git.
5. Se um teste criado pelo `create-step` antigo falha no import da fonte (`import PedidoVendaRaw`), troque por
   `import PedidoVenda as PedidoVendaRaw`. O `upgrade` não mexe nos seus testes.

## Da 2.1 para a 2.2

O padrão passou do pandas para o Polars. O `upgrade` mantém o que é seu em pandas: escreve `engine=Engine.PANDAS` no
`config.py` de cada pipeline, `engine="pandas"` nos `@check` das entidades e nos testes gerados, e põe o `polars` nos
`requirements.txt`. Depois dele:

1. Rode `daedaluspy check` e `daedaluspy test --unit`.
2. Onde o seu código chama `read_data_by_*`, `fake()` ou `mask()` direto, o resultado agora é Polars. Acrescente
   `.to_pandas()` se o resto espera pandas.
   O `upgrade` mostra como aviso o arquivo e a linha de cada chamada dessas que achou.
3. Data em texto que não é `AAAA-MM-DD` agora é erro, em vez de ser adivinhada (`01/07/2026` virava 7 de janeiro). Diga o
   formato na coluna: `Column("data", date, date_format="%d/%m/%Y")`.
4. CSV sem cabeçalho agora é erro: a primeira linha virava nome de coluna.
5. Pipeline com Spark passa a gravar direto dos nós: veja [Gravação direta dos nós](clouds.md#gravação-direta-dos-nós). A
   identidade do cluster precisa de escrita no container do alvo, e o wheel novo precisa estar instalado nele.

Para passar um pipeline para o Polars, troque `engine=Engine.PANDAS` por `engine=Engine.POLARS` no `config.py`, reescreva os
`execute()` e tire o `engine=Engine.PANDAS` dos testes.

## Da 2.0 para a 2.1

Leia a lista completa em "Como atualizar da 2.0", no [CHANGELOG](../CHANGELOG.md). O que mais
afeta quem já tem dado gravado:

### Regrave o dado mascarado

O token da máscara mudou de formato. A 2.1 não aceita o token da 2.0: ela mascara de novo na
leitura, e o join entre uma partição antiga e uma nova não casa. O `upgrade` não mexe no lake.

```bash
daedaluspy audit lake --date 2026-12-20
daedaluspy backfill VendaCliente --dates 2026-12-17,2026-12-18
daedaluspy audit lake --date 2026-12-20
```

O primeiro comando lista as partições antigas (`LAKE-07`). O segundo regrava as datas. No fim, o
`LAKE-07` não deve mais aparecer.

### Gere de novo os pipelines

O pipeline da 2.0 não carrega na 2.1, porque tudo passou a chegar por parâmetro. Gere-o de novo com
`create-pipeline` e `create-step`, e copie a regra de negócio de cada `execute`. A forma nova está em
[Pipelines](pipeline_system.md).

### Declare os donos

Entidade sem dono não grava mais. Crie o domínio com [`create-domain`](cli.md#create-domain) e aponte-o
em cada entidade. Veja [Dono da entidade](governance.md#dono-da-entidade).

### Declare as leis de privacidade

A LGPD deixou de ser fixa. O `upgrade` troca `LegalBasis.X` por `LGPD.X` nas finalidades. O resto é com você:

1. Em `governance/organization.py`, declare `laws=(LGPD,)` em `Organization(...)`. Sem isso, o `check`
   reprova toda entidade com dado pessoal (`PRIV-10`).
2. Em cada `Recipient(...)`, declare `country=`. Não há mais país padrão.
3. Nas entidades com `LegalHold`, troque `Art16.OBRIGACAO_LEGAL` por `LGPD.GUARDA_OBRIGACAO_LEGAL`. Os outros
   motivos também passaram a começar com `LGPD.GUARDA_`.

Os códigos `LGPD-01` a `LGPD-09` agora são `PRIV-01` a `PRIV-09`, e o comando `lgpd` se chama `privacy` (o nome
antigo continua valendo). Veja [Leis de privacidade](privacy_laws.md).

### Configure o cofre

Em produção, a chave da máscara vem do cofre de `SECRETS_PROVIDER`. A variável `DATA_MASK_KEY` só
vale em dev e CI.

### Confira os pipelines arquivo a arquivo

A saída agora se chama `<filename>_<timestamp UTC>.<ext>`. Toda entidade `SaveByFile` fora do raw
precisa declarar `filename`. Veja [Pipeline arquivo a arquivo](file_by_file.md).
