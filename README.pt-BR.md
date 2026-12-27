# DaedalusPy

[English](README.md) | **Português**

DaedalusPy é um gerador de código para engenharia de dados. Ele cria
**bibliotecas de dados corporativas** (ou **libs**: entidades tipadas com contrato de dados,
governança e serviços de integração) e **pipelines modulares** nas camadas do
medalhão (`raw`, `clear`, `model`), em Azure, Fabric, Databricks, AWS, Google Cloud ou Snowflake.
As tabelas são gravadas em Parquet, Delta, Iceberg, SQL ou T-SQL, ou direto no catálogo do Databricks (Unity Catalog),
do Snowflake, do BigQuery, do Redshift, do Glue, do Synapse e do Fabric.

O objetivo é padronizar como a empresa modela e integra dados: a biblioteca de
dados funciona como a linguagem de negócio comum, e os pipelines a consomem.
Configuração, contratos e políticas são escritos em Python, não em YAML.

O código gerado nunca importa `daedaluspy` em execução: a biblioteca leva a própria
base (`data/base/`, `governance/`) e cada pipeline leva a sua pasta `base/` (o pipeline é
sempre código separado da biblioteca). As duas bases têm um carimbo com a versão do
template, para que `daedaluspy upgrade` possa atualizá-las depois.

Dado pessoal sai sempre mascarado na leitura pela biblioteca (HMAC-SHA256 por
padrão, além de `PARTIAL` e `REDACT`). Não existe opção para ler em claro, e a
leitura de coluna com HMAC falha quando a chave (`DATA_MASK_KEY`) não está definida.
A empresa declara as leis que segue: LGPD, GDPR, CCPA ou outra.

> Status: beta (2.1). Veja o [CHANGELOG](CHANGELOG.md).

## Instalação

```bash
pip install daedaluspy pytest      # o pytest roda o daedaluspy test --unit
daedaluspy --version
```

Python 3.10 ou superior.

Este guia vale para a versão 2.1. Se o `daedaluspy --version` mostrar um número menor, rode
`pip install -U daedaluspy`.

## Início rápido

Rode numa pasta vazia. Não precisa de conta em nuvem nem de credencial:

```bash
# 1. Cria a biblioteca de dados e diz quem é o dono do dado
daedaluspy create-lib corp_data
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br

# 2. Descreve duas tabelas: os pedidos como chegam (raw) e as vendas tratadas (clear)
daedaluspy create-data PedidoVenda --tier raw --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal --primary-key id_pedido
daedaluspy create-data VendaCliente --tier clear --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal --primary-key id_pedido

# 3. Cria o pipeline que lê uma e grava a outra, e confere o projeto
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy check

# 4. Usa uma pasta local como lake, grava pedidos falsos e roda
export LAKE_LOCAL_ROOT=./lake
daedaluspy seed PedidoVenda --date 2026-12-18
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
daedaluspy show VendaCliente --date 2026-12-18
```

No PowerShell, use `$env:LAKE_LOCAL_ROOT = "./lake"` no lugar do `export`.

Depois, escreva a sua regra em `vendas_venda_cliente_clear/steps.py`. Os comandos que você mais vai usar:

```bash
daedaluspy create-step vendas_venda_cliente_clear RemoveCancelados   # acrescenta um step, com teste
daedaluspy test --unit                                               # testa o código (precisa do pytest)
daedaluspy test VendaCliente --date 2026-12-18                       # testa o dado gravado
daedaluspy docs generate                                             # site com catálogo e linhagem
daedaluspy build-wheel corp_data                                     # empacota a biblioteca
```

O `daedaluspy monitor` abre no navegador a página de governança: o que falhou e de quem é, qualidade, linhagem e privacidade.
Ela se atualiza sozinha.

O guia [Primeiros passos](docs/getting_started.md) explica cada etapa, inclusive a regra de negócio. Um
exemplo completo, com 7 steps e dado pessoal mascarado, está em [`examples/vendas/`](examples/vendas/).

## Comandos

| Começar | Dia a dia | Governança |
| --- | --- | --- |
| `create-lib`, `create-domain`, `create-data`, `create-pipeline`, `create-step` | `build`, `backfill` | `governance export` |
| `check` | `ls`, `lineage`, `freshness`, `monitor`, `docs` | `privacy ropa`, `privacy subject` |
| `seed`, `run`, `show`, `path` | `doctor`, `upgrade` | `retention` |
| `test` | `create-service`, `build-wheel`, `install-library` | `audit cloud`, `audit lake` |

O `daedaluspy --help` mostra os mesmos grupos, e a [referência do CLI](docs/cli.md) traz todas as opções.
Todo comando aceita `--json`. Códigos de saída: `0` ok, `1` falha, `2` uso, `3` contrato ou política
violados, `4` dado desatualizado.

## Estrutura gerada

```
corp_data/
  config/config.py, secrets.py        # conexões e cofres
  data/
    base/                             # base carimbada, um arquivo por tema: storage, clouds, tables,
                                      #   handlers, entity, columns, save_by
    raw/pedido_venda.py               # suas entidades
    clear/venda_cliente.py
    model/
  governance/
    types.py, masks.py                # base carimbada: leis (LGPD, GDPR, CCPA), finalidade, máscaras
    domains.py, purposes.py, policies.py, organization.py   # arquivos da empresa
  service/  tests/  tools/
  setup.py  README.md  requirements.txt

vendas_venda_cliente_clear/
  base/                               # base carimbada, um arquivo por tema: config (Source, Target), step, flow (FlowBuilder)...
  config.py                           # fontes e alvo
  steps.py                            # as suas regras de negócio
  flowbuilder.py                      # a ordem dos steps
  main.py                             # entrada de produção
  tests/
```

Os arquivos carimbados são atualizados pelo `daedaluspy upgrade`. Os outros são seus e nunca são gerados de novo.

## Garantias do CLI

- Nada é escrito fora da pasta de destino.
- Nenhum comando sobrescreve arquivo existente sem `--force`.
- Nomes de bibliotecas, entidades, serviços, sistemas e colunas precisam ser
  identificadores Python válidos.
- O padrão de nomes de entidade é forçado: arquivo em snake_case e classe em
  PascalCase (`create-data PedidoVenda` cria `pedido_venda.py` com `class PedidoVenda`).
- Qualquer erro sai com código diferente de zero, então o CLI é seguro em CI.

## Documentação

Comece pelo [índice da documentação](docs/README.md):

- [Primeiros passos](docs/getting_started.md), [conceitos](docs/concepts.md) e [solução de problemas](docs/troubleshooting.md)
- [Entidades e serviços](docs/entities_and_services.md), [pipelines](docs/pipeline_system.md) e [testes](docs/tests.md)
- [Tabelas e catálogos](docs/tables.md)
- [Dado pessoal](docs/personal_data.md), [leis de privacidade](docs/privacy_laws.md) e [governança](docs/governance.md)
- [Nuvens](docs/clouds.md), [wheel da lib](docs/wheel_distribution.md) e [atualização](docs/upgrade.md)
- [Referência do CLI](docs/cli.md)

## Contribuição

Veja [CONTRIBUTING.md](CONTRIBUTING.md) e o [Código de Conduta](CODE_OF_CONDUCT.md).
Para relatar uma vulnerabilidade, siga a [política de segurança](SECURITY.md); não abra issue pública.

## Licença

[MIT](LICENSE)
