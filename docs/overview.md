# Visão geral

Para que o DaedalusPy serve, quem usa cada parte e como usar em cada situação. Para pôr a mão na massa agora, vá para
[Primeiros passos](getting_started.md).

## O problema

Sem um padrão, cada time escreve o pipeline do seu jeito. O mesmo "cliente" tem três definições, a regra é copiada de um
notebook para outro, ninguém sabe quem responde pela tabela, e o CPF aparece onde não devia. Quando algo quebra, a
investigação começa do zero.

O DaedalusPy põe essas decisões no código, num lugar só, e confere se todos as seguem.

## Objetivos

| Objetivo | Como é atendido | Onde ver |
| --- | --- | --- |
| Linguagem de negócio única | Cada dado tem uma entidade na lib, com termo e definição | [Glossário](governance.md#glossário) |
| Padronizar | Os geradores criam sempre a mesma estrutura, e o `check` confere | [Boas práticas](best_practices.md) |
| Reusar | Entidades, regras, serviços e conexões vão no wheel da lib | [Wheel da lib](wheel_distribution.md) |
| Barrar dado ruim | O contrato é conferido antes de gravar. Se uma regra obrigatória falha, o alvo não muda | [Entidades e serviços](entities_and_services.md#contrato) |
| Governar pelo código | Toda entidade tem dono e steward. Sem dono, o pipeline não roda | [Governança](governance.md) |
| Proteger o dado pessoal | A leitura pela lib sai sempre mascarada | [Dado pessoal](personal_data.md) |
| Rodar em qualquer nuvem | A entidade diz onde o dado mora, e o cliente da nuvem chega por parâmetro | [Nuvens](clouds.md) |
| Atualizar sem reescrever | A base gerada tem carimbo de versão, e o `upgrade` troca só ela | [Atualização](upgrade.md) |

## Como as partes se encaixam

```mermaid
flowchart LR
    ORIG["Origem<br/>API, banco, arquivo"]
    subgraph EMP["Código da empresa"]
        LIB["Lib corporativa<br/>entidades, contratos,<br/>serviços, conexões, logger"]
        PIPE["Pipelines<br/>um por tabela"]
    end
    SCHED["Agendador<br/>da plataforma"]
    LAKE[("Lake ou catálogo<br/>raw, clear, model")]
    MON["Governança<br/>monitor, comitê, auditoria"]
    LIB -->|wheel| PIPE
    SCHED -->|uma tarefa por pipeline| PIPE
    ORIG --> PIPE
    PIPE -->|dado e log da execução| LAKE
    LAKE -->|resultados| MON
    LIB -->|donos e regras| MON
```

| Parte | O que tem | Precisa do `daedaluspy`? |
| --- | --- | --- |
| **Lib corporativa** | Entidades, contratos, donos, máscaras, serviços, conexões e logger | Para gerar e conferir. Para rodar, não |
| **Pipelines** | Fontes, steps e alvo. A ingestão é um pipeline da `raw` que usa um serviço da lib | Para gerar e conferir. Para rodar, não |
| **Agendador** | O da plataforma: Databricks, Synapse, Fabric, Airflow ou outro | Não |
| **Governança** | O monitor, as auditorias e os relatórios | Sim |

As partes podem ficar num repositório só ou em vários. Veja
[Lib, pipelines e monitor em repositórios separados](governance.md#lib-pipelines-e-monitor-em-repositórios-separados).

## Quem faz o quê

| Papel | Responsabilidade | Comandos do dia a dia |
| --- | --- | --- |
| **Mantenedor da lib** (plataforma ou arquitetura) | Domínios, entidades, serviços e versão da lib | `create-domain`, `create-data`, `create-service`, `build-wheel`, `upgrade` |
| **Engenheiro de dados** | A regra de negócio de cada pipeline e os testes dela | `create-pipeline`, `create-step`, `seed`, `run`, `show`, `test --unit` |
| **Operação** | O agendamento, as falhas e o reprocessamento | `monitor`, `backfill`, `doctor` |
| **Dono e steward do dado** | A definição, a qualidade e as decisões do domínio | `monitor`, `governance report`, `docs` |
| **Encarregado de dados** | Registros, titulares e incidentes | `privacy ropa`, `privacy subject`, `privacy erase`, `privacy incident`, `privacy ripd` |

## O que cada entrega faz

### Biblioteca de dados

**O que faz:** cria a base da lib: `config/`, `data/`, `governance/`, `service/`, `tools/` e `tests/`.

```bash
daedaluspy create-lib corp_data
```

| Opção | Para que serve |
| --- | --- |
| `--dataname <Entidade>` | Cria também uma entidade na `raw` |
| `--systemname <Nome>` | Cria também um serviço de API |

**Como funciona:** parte da lib é a **base carimbada**, que o `upgrade` atualiza. O resto é da empresa e nunca é regravado.

**Quando usar:** uma vez por empresa, ou por grande área com linguagem própria.

### Domínios

**O que faz:** registra uma área de negócio, com o dono e o steward.

```bash
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br
```

**Como funciona:** acrescenta o domínio a `governance/domains.py`. Use papéis e caixas de grupo, nunca o nome de uma pessoa.

**Quando usar:** antes da primeira entidade da área. Sem dono, `run` e `build` não rodam.

### Entidades

**O que faz:** descreve uma tabela: colunas, tipos, chave, regras, dono, formato e lugar.

```bash
daedaluspy create-data PedidoVenda --tier raw --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal --primary-key id_pedido
```

| Opção | Para que serve |
| --- | --- |
| `--tier` | A camada: `raw`, `clear` ou `model` |
| `--cloud` | Onde o dado mora: armazenamento, banco ou catálogo |
| `--columns` | As colunas, como `nome:tipo` |
| `--primary-key` | As colunas da chave |
| `--domain` | O domínio dono |
| `--extension` | O formato. Padrão: CSV na `raw` e Parquet na `clear` e na `model` |
| `--save-by` | Como grava: por data, data e hora, sufixo, arquivo ou tabela inteira |

**Como funciona:** gera uma classe Python e um teste que trava o caminho no lake. Coluna com nome de dado pessoal já sai
marcada para revisão.

**Quando usar:** para cada dado que entra ou é entregue. Se ele já existe num lake ou banco, comece pelo `discover`.

### Serviços

**O que faz:** cria a integração com uma API ou um banco.

```bash
daedaluspy create-service Erp --type api --models id_pedido:int cliente_id:int valor:decimal
```

| Opção | Para que serve |
| --- | --- |
| `--type` | `api` ou `database` |
| `--models` | Os campos que o serviço devolve |

**Como funciona:** gera a credencial, o cliente e o modelo. Você escreve o método que busca o dado, e o pipeline o usa como fonte.

**Quando usar:** para trazer dado de fora. A conexão fica na lib, e não no pipeline, para todos usarem a mesma.

### Pipelines e steps

**O que faz:** cria o fluxo de uma tabela e acrescenta as regras dele.

```bash
daedaluspy create-data VendaCliente --tier clear --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal --primary-key id_pedido
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy create-step vendas_venda_cliente_clear RemoveCancelados
```

| Opção | Para que serve |
| --- | --- |
| `--sources` | As fontes, como `nome=Entidade` |
| `--lib` | A lib, quando o projeto tem mais de uma |
| `--output` | A pasta de saída. No Synapse, por exemplo, `sparkJobsFiles` |
| `--reads` (no `create-step`) | As fontes que o step lê |

**Como funciona:** lê as fontes, roda os steps na ordem, confere o contrato, grava e registra a execução.

**Quando usar:** um por tabela gravada. Se dois pipelines precisam da mesma regra, a regra é da lib.

### Wheel

**O que faz:** empacota e instala a lib.

<!-- doc-test: exemplo instala no Python atual -->
```bash
daedaluspy build-wheel corp_data
daedaluspy install-library corp_data --editable --test-import
```

| Opção | Para que serve |
| --- | --- |
| `--install` (no `build-wheel`) | Instala o wheel depois de gerar |
| `--editable` | A mudança no código vale na hora |
| `--test-import` | Confere se a lib importa depois de instalada |
| `--python` | Instala em outro Python, como o de um ambiente virtual |

**Quando usar:** a cada versão da lib que vai para o cluster, o CI ou outro time.

## Casos de uso

Os exemplos usam a lib, o domínio, as entidades e o pipeline criados acima. Para rodar tudo no seu computador, sem nuvem, defina antes a
pasta que faz o papel do lake:

```bash
export LAKE_LOCAL_ROOT=./lake
```

No PowerShell, use `$env:LAKE_LOCAL_ROOT = "./lake"`.

### Tratar uma tabela e conferir o resultado

```bash
daedaluspy seed PedidoVenda --date 2026-12-18
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
daedaluspy show VendaCliente --date 2026-12-18
daedaluspy test VendaCliente --date 2026-12-18
```

O `seed` só grava dado falso, e só no lake local. O guia completo, com a regra de negócio, está em
[Primeiros passos](getting_started.md).

### Trazer dado de uma API ou de um banco

1. Crie o serviço e a entidade da `raw`, como acima.
2. Crie o pipeline de ingestão:

   ```bash
   daedaluspy create-pipeline erp PedidoVenda --tier raw
   ```

3. Escreva em `erp_service.py` o método que busca o dado.
4. No `config.py` do pipeline, declare o serviço como fonte, com `Source.service(...)`. Veja [Serviços](entities_and_services.md#serviços).

### Começar por um lake ou banco que já existe

```bash
daedaluspy discover --cloud azure --container datalake --domain vendas --dry-run
```

O `discover` só lê. Ele lista o que encontrou e, sem o `--dry-run`, escreve o rascunho de cada entidade. Revise as colunas marcadas
como dado pessoal antes de usar.

### Levar para produção

```bash
daedaluspy check
daedaluspy test --unit
daedaluspy build-wheel corp_data
```

Instale o wheel no cluster e agende uma tarefa por pipeline. O job monta as conexões com a lib e chama o `main` do pipeline: veja
[Execução](pipeline_system.md#execução) e [Instalar a lib no cluster](clouds.md#instalar-a-lib-no-cluster).

### Reprocessar um período

```bash
daedaluspy backfill vendas_venda_cliente_clear --from 2026-12-18 --to 2026-12-20 --dry-run
```

O `--dry-run` mostra o que vai rodar. Uma data que falha não para as outras.

### Saber o impacto de uma mudança

```bash
daedaluspy lineage PedidoVenda
daedaluspy docs generate
```

O primeiro mostra de onde o dado vem e quem o usa. O segundo gera um site com o catálogo, os steps e a linhagem.

### Acompanhar os dados em produção

<!-- doc-test: exemplo abre um servidor -->
```bash
daedaluspy monitor
```

A página mostra as falhas, o dono de cada uma, a qualidade, a linhagem e a privacidade. Para juntar vários ambientes ou nuvens,
veja [Monitor](governance.md#monitor).

### Prestar contas

```bash
daedaluspy governance report
daedaluspy governance contract
daedaluspy privacy ropa
```

São a página do comitê, o contrato de cada entidade no padrão aberto ODCS e o registro das operações de tratamento. Para atender um
titular, veja [Achar um titular](personal_data.md#achar-um-titular) e [Eliminar um titular](personal_data.md#eliminar-um-titular).

## O que ele não faz

- **Não agenda.** Quem dispara é o agendador da sua plataforma.
- **Não cria infraestrutura** nem dá permissão na nuvem. O `doctor` e o `audit cloud` só conferem.
- **Não substitui a revisão jurídica.** Ele registra as bases legais e os prazos que a empresa declarou.
- **Não corrige o dado na origem.** Ele barra o que quebra o contrato e diz onde.
- **Nem toda plataforma foi testada em conta real.** Os limites estão em [Tabelas](tables.md#limites) e em [Nuvens](clouds.md#limites-conhecidos).

Veja também: [Conceitos](concepts.md) | [Primeiros passos](getting_started.md) | [CLI](cli.md)
