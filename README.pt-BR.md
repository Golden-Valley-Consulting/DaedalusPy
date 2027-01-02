# DaedalusPy

[English](README.md) | **Português**

DaedalusPy é um framework de engenharia de dados que gera código. Ele acelera a construção de
**bibliotecas de dados corporativas** (ou **libs**) e de **pipelines modulares**, com foco em padronização,
governança, reuso e produtividade, numa nuvem só ou em várias.

Você descreve a tabela, o dono e as regras. Ele cria a estrutura, confere o padrão e deixa para o engenheiro de dados
o que importa: a regra de negócio. O código gerado é Python comum, é seu e **não depende do `daedaluspy` para rodar**.

> Status: beta. Veja o [CHANGELOG](CHANGELOG.md).

## Objetivos

| Objetivo | Como o DaedalusPy atende |
| --- | --- |
| **Uma linguagem de negócio única** | "Cliente" e "pedido" são definidos uma vez, na lib, e todo pipeline usa a mesma definição |
| **Padronizar** a modelagem, a transformação e a integração | Lib, entidade, serviço e pipeline nascem sempre com a mesma estrutura |
| **Reusar** em vez de copiar | Entidades, regras, serviços e conexões ficam na lib, que é distribuída como um wheel |
| **Barrar dado ruim** antes de gravar | O contrato da entidade é conferido em cada execução. Se uma regra obrigatória falha, o alvo não muda |
| **Governar pelo código** | Dono, glossário, finalidade e prazo de guarda ficam ao lado da coluna, e o `check` cobra |
| **Proteger o dado pessoal** | Ele sai sempre mascarado na leitura pela lib. Não existe opção para ler em claro |
| **Não ficar preso a uma nuvem** | O mesmo pipeline roda em Azure, Fabric, Databricks, AWS, Google Cloud, Snowflake ou no seu computador |

## Os três blocos

### 1. Biblioteca de dados corporativa

A lib centraliza as entidades, os donos, as regras, os serviços e as conexões da empresa. Trate-a, junto com o lake,
como uma camada estratégica: todo processo que depende de dado passa a falar a mesma língua, não importa onde o
dado está guardado.

Recomendamos que um time pequeno, próximo da plataforma, mantenha a lib e a publique para os outros times.

### 2. Pipelines modulares

Cada pipeline grava **uma** tabela e fica separado da lib. Ele lê fontes, passa por **steps** (cada um faz uma coisa) e grava
o alvo, nas camadas do medalhão:

```
origem  →  raw (como chegou)  →  clear (limpo e mascarado)  →  model (pronto para análise)
```

### 3. Governança e monitor

O que está no código vira catálogo, linhagem, nota de qualidade, relatório do comitê e registros de privacidade. O
`daedaluspy monitor` mostra tudo numa página: o que falhou, de quem é e como resolver.

## Para quem é

| Papel | O que ganha |
| --- | --- |
| Engenheiro de dados | Começa pela regra de negócio, e não pela estrutura. Testa no próprio computador, sem nuvem |
| Arquiteto ou time de plataforma | Um padrão que o CI consegue cobrar de todos os times |
| Governança e privacidade | Donos, linhagem e registros de LGPD, GDPR ou CCPA tirados do código que roda |
| Analytics e BI | Tabelas com contrato, descrição e responsável |

## Instalação

```bash
pip install daedaluspy pytest      # o pytest roda o daedaluspy test --unit
daedaluspy --version
```

Python 3.11 ou superior. Este guia vale para a versão 2.3. Se o `daedaluspy --version` mostrar um número menor, rode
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

## O que ele entrega

### 1. Biblioteca de dados

- **O que faz:** cria a lib com configuração, conexões, camadas, governança, serviços, logger e testes.
- **Como funciona:** gera a pasta `corp_data/`, um pacote Python que você versiona no git.
- **Quando usar:** uma vez por empresa, ou por grande área que tenha a própria linguagem de negócio.

```bash
daedaluspy create-lib corp_data
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br
```

### 2. Entidades

- **O que faz:** descreve uma tabela: colunas, tipos, chave, regras, dono e lugar no lake.
- **Como funciona:** gera uma classe Python por tabela e um teste que trava o caminho dela. O dado é conferido contra essa classe.
- **Quando usar:** sempre que um dado novo entrar. Se o lake ou o banco já existe, o `discover` lê e escreve o rascunho.

```bash
daedaluspy create-data Cliente --tier raw --cloud azure --domain vendas --columns id_cliente:int,nome:str,email:str --primary-key id_cliente
daedaluspy discover --cloud azure --container datalake --domain vendas --dry-run
```

### 3. Serviços

- **O que faz:** cria a integração com uma API ou um banco.
- **Como funciona:** gera a credencial, o cliente e o modelo dos campos. O pipeline usa o serviço como fonte.
- **Quando usar:** para trazer dado de um sistema externo, como ERP, CRM ou API pública.

```bash
daedaluspy create-service Erp --type api --models id_pedido:int cliente_id:int valor:decimal
```

### 4. Pipelines

- **O que faz:** cria o fluxo de uma tabela, com fontes, steps, alvo e testes.
- **Como funciona:** você escreve a regra em `steps.py`. O resto lê, valida, grava e registra a execução.
- **Quando usar:** um por tabela que você precisa ingerir, tratar ou entregar.

```bash
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy create-step vendas_venda_cliente_clear RemoveCancelados
```

### 5. Wheel da lib

- **O que faz:** empacota a lib para o cluster, o CI e os outros times.
- **Como funciona:** gera um `.whl` comum, que se instala com `pip` e não leva o `daedaluspy` junto.
- **Quando usar:** a cada versão da lib. No dia a dia de quem a desenvolve, instale em modo editável.

```bash
daedaluspy build-wheel corp_data
daedaluspy install-library corp_data --editable --test-import
```

### 6. Governança, privacidade e monitor

- **O que faz:** mostra a situação dos dados e gera os documentos que a área e a lei pedem.
- **Como funciona:** junta o que está no código com o que as execuções mediram. Nada é preenchido à mão duas vezes.
- **Quando usar:** no CI (`check`), na rotina da TI (`monitor`), no comitê (`governance report`) e quando um titular pede (`privacy`).

```bash
daedaluspy check
daedaluspy monitor
daedaluspy governance report
daedaluspy privacy ropa
```

As opções de cada comando e os casos de uso passo a passo estão na [Visão geral](docs/overview.md).

## Fluxo de trabalho

| Quem | Passos |
| --- | --- |
| **Mantém a lib** | Cria domínios, entidades e serviços → `check` e `test --unit` → aumenta a versão → `build-wheel` → publica o wheel |
| **Escreve pipelines** | Instala o wheel → `create-pipeline` → escreve os steps → `seed`, `run` e `show` no próprio computador → abre o PR |
| **Opera** | Instala o wheel no cluster → agenda uma tarefa por pipeline → acompanha pelo `monitor` |
| **Governa** | Lê o `monitor` → cobra o dono → leva o `governance report` ao comitê |

A lib, os pipelines e a governança podem ficar em repositórios diferentes. Quem agenda é a ferramenta que a empresa já usa.

## Boas práticas

- Gere a estrutura pelo CLI e escreva a regra de negócio nos seus arquivos. Não edite a base carimbada.
- Mantenha uma lib central, versionada e com dono.
- Um pipeline grava uma tabela, e um step faz uma coisa.
- Toda entidade tem domínio, descrição e chave.
- Rode `daedaluspy check` e `daedaluspy test --unit` em todo PR.

A lista completa está em [Boas práticas](docs/best_practices.md).

## O que ele não faz

- **Não agenda.** Use o agendador da sua plataforma: Databricks, Synapse, Fabric, Airflow ou outro.
- **Não cria a infraestrutura** nem dá permissões na nuvem.
- **Não substitui a revisão jurídica.** Ele registra as bases legais que a empresa declarou.
- **Nem toda plataforma foi testada em conta real.** O que foi, e o que não foi, está em [Tabelas](docs/tables.md#limites).

## Comandos

| Começar | Dia a dia | Governança |
| --- | --- | --- |
| `create-lib`, `create-domain`, `discover`, `create-data`, `create-pipeline`, `create-step` | `build`, `backfill` | `governance export`, `governance quality`, `governance report`, `governance contract` |
| `check` | `ls`, `lineage`, `freshness`, `monitor`, `docs` | `privacy ropa`, `privacy subject`, `privacy erase`, `privacy incident`, `privacy ripd` |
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

- [Visão geral](docs/overview.md): objetivos, papéis e casos de uso
- [Primeiros passos](docs/getting_started.md), [conceitos](docs/concepts.md) e [solução de problemas](docs/troubleshooting.md)
- [Entidades e serviços](docs/entities_and_services.md), [pipelines](docs/pipeline_system.md) e [testes](docs/tests.md)
- [Tabelas e catálogos](docs/tables.md)
- [Dado pessoal](docs/personal_data.md), [leis de privacidade](docs/privacy_laws.md) e [governança](docs/governance.md)
- [Nuvens](docs/clouds.md), [wheel da lib](docs/wheel_distribution.md) e [atualização](docs/upgrade.md)
- [Referência do CLI](docs/cli.md)
- [Guia para agentes de IA](docs/ai_agents.md): regras, fluxo e o texto para o `AGENTS.md` do projeto

## Contribuição

Veja [CONTRIBUTING.md](CONTRIBUTING.md) e o [Código de Conduta](CODE_OF_CONDUCT.md).
Para relatar uma vulnerabilidade, siga a [política de segurança](SECURITY.md); não abra issue pública.

## Licença

[MIT](LICENSE)
