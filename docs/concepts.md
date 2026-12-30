# Conceitos

O DaedalusPy gera código e confere se ele segue o padrão da empresa. Quem roda em produção
é o código gerado, que não importa o `daedaluspy`. Esta página explica as peças. Os objetivos e os casos de uso estão na
[Visão geral](overview.md).

## As três partes

```mermaid
flowchart LR
    CLI["daedaluspy (CLI)<br/>gera e confere"]
    LIB["Lib corporativa<br/>entidades, serviços, governança"]
    PIPE["Pipeline<br/>fontes, steps, alvo"]
    LAKE[("Lake")]
    CLI -->|create-lib, create-domain, create-data| LIB
    CLI -->|create-pipeline, create-step| PIPE
    PIPE -->|importa| LIB
    PIPE -->|lê e grava pelas entidades| LAKE
```

| Parte | O que é | Quem edita |
| --- | --- | --- |
| CLI (`daedaluspy`) | Gera arquivos, roda no dev e confere as regras | Ninguém: você instala |
| Lib corporativa (`corp_data`) | A linguagem comum da empresa: o que é um pedido, quem é o dono, o que é dado pessoal | O time de dados |
| Pipeline (`vendas_venda_cliente_clear`) | O fluxo de **uma** tabela. É sempre código separado da lib | Quem escreve a regra |

## As camadas

| Camada (`tier`) | O que guarda | Formato |
| --- | --- | --- |
| `raw` | O dado como chegou da origem | CSV, JSON, XLSX, XML, PDF, ZIP, Parquet ou tabela |
| `clear` | O dado limpo, no contrato, com o dado pessoal mascarado | Parquet ou [tabela](tables.md) |
| `model` | O dado pronto para análise, certificado por um responsável | Parquet ou [tabela](tables.md) |

Só pipelines da `clear` leem a `raw`.

## Na lib

| Nome | O que é |
| --- | --- |
| **Entidade** (`BaseEntity`) | Uma tabela: colunas, tipos, regras, dono e lugar no lake |
| **Coluna** (`Column`) | Nome, tipo e regras. `personal=` marca dado pessoal; `term=` e `definition=` formam o glossário |
| **`save_by`** | Como a entidade grava: por data, data e hora, sufixo, arquivo ou tabela inteira |
| **`storage_provider`** | Em qual nuvem e container, banco ou catálogo ela mora |
| **Domínio** (`Domain`) | A área responsável, com dono e steward. São papéis com caixa de grupo, nunca pessoas |
| **Steward** | O responsável técnico pelo dado. O dono é o responsável de negócio |
| **Partição** | O pedaço da tabela gravado para uma data |
| **Frescor** (`Freshness`) | A idade máxima aceitável do dado |
| **Linhagem** | De onde o dado vem e quem o usa |
| **Lei** (`PrivacyLaw`) | Uma lei de privacidade que a empresa segue: LGPD, GDPR, CCPA ou outra |
| **Finalidade** (`Purpose`) | Para que o dado pessoal é usado, com a base de cada lei |
| **Serviço** | A integração com uma API ou um banco |

## No pipeline

Todo pipeline tem os mesmos quatro arquivos e a pasta `base/`:

| Arquivo | O que guarda | Você edita? |
| --- | --- | --- |
| `config.py` | As fontes, o alvo e o que o pipeline recebe de fora | Sim, ao incluir uma fonte |
| `steps.py` | A regra de negócio, um step por coisa que ele faz | **Sim, é o seu trabalho** |
| `flowbuilder.py` | A ordem dos steps | Pouco: o `create-step` atualiza |
| `main.py` | A entrada usada em produção | Raramente |
| `base/` | As classes que os outros quatro usam, um arquivo por tema | Não: o `upgrade` atualiza |

| Nome | O que é |
| --- | --- |
| **Fonte** (`Source`) | De onde o pipeline lê: uma entidade ou um serviço |
| **Alvo** (`Target`) | A única entidade que o pipeline grava |
| **Step** (`ProcessStep`) | Uma transformação. Recebe `data` e devolve o alvo atualizado |
| **`data.target`** | O alvo montado até aquele step |
| **`data.read(fonte)`** | O DataFrame de uma fonte que o step recebeu |
| **Flow** (`FlowBuilder`) | Lê as fontes, roda os steps na ordem, valida e grava |

## O que acontece num `run`

```mermaid
flowchart LR
    A["Confere o dono"] --> B["Lê as fontes<br/>(dado pessoal mascarado)"]
    B --> C["Roda os steps<br/>na ordem"]
    C --> D["Valida o alvo<br/>contra o contrato"]
    D --> E["Grava"]
    E --> F["Registra o resultado<br/>no log"]
```

Se algo falha antes da gravação, **o alvo não muda** e o erro diz onde corrigir. Se só o log falha, o dado já foi
gravado e o `run` sai com 1 (`LogNotDelivered`).

## As regras que explicam o resto

- **Explícito vence implícito.** A entidade diz a nuvem, o container, o caminho e a forma de gravar.
- **Tudo entra por parâmetro.** O pipeline recebe o lake, a chave da máscara e o logger. Não há
  variável global nem data escondida: a data vem sempre de fora.
- **Dado pessoal sai sempre mascarado.** Não existe opção para ler aberto pela lib.
- **Toda entidade tem dono.** Sem dono, o `check` avisa e o `run` não roda.
- **Política é código Python.** Nada de YAML.

## Dois tipos de arquivo gerado

- **Base carimbada:** começa com `# daedaluspy-template: ...`. Não edite; quem atualiza é o
  [`daedaluspy upgrade`](upgrade.md).
- **Seus arquivos:** entidades, `domains.py`, `purposes.py`, `policies.py`, `config.py` e
  `steps.py`. O DaedalusPy gera uma vez e não regrava.
