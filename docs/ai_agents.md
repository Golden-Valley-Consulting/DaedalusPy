# Guia para agentes de IA

Instruções para um agente de IA (Claude Code, Codex, Copilot, Cursor ou outro) que cria ou mantém um projeto com o DaedalusPy.
Vale para a versão 2.4. Quem usa um agente pode copiar o [texto para o `AGENTS.md`](#texto-para-o-agentsmd-do-projeto).

## Regras que não têm exceção

1. **Gere com o CLI, não à mão.** Lib, domínio, entidade, serviço, pipeline e step nascem de um comando `create-*`. Depois,
   edite só os arquivos da empresa.
2. **Não edite a base carimbada.** É todo arquivo que começa com `# daedaluspy-template:`. Quem o atualiza é o `upgrade`.
3. **Trabalhe no lake local.** Defina `LAKE_LOCAL_ROOT` antes de `run`, `build` e `backfill`. Sem ela, e com credencial no
   ambiente, esses comandos gravam na nuvem.
4. **Não abra o dado por fora da lib.** Ler um arquivo do lake com Polars, pandas ou `cat` expõe o dado pessoal. Use `show`, que
   sai mascarado, ou `data.read(...)` dentro do step.
5. **Não invente informação da empresa.** Dono, steward, finalidade, base legal, prazo de guarda e definição de negócio vêm de
   uma pessoa. Se faltar, pergunte.
6. **Não contorne um erro.** Afrouxar a regra da coluna, apagar um teste ou tirar o `personal=` para o comando passar esconde o
   problema. Corrija a causa ou mostre o erro a quem pediu.
7. **Não invente comando nem opção.** Confira com `daedaluspy <comando> --help` ou na [referência do CLI](cli.md).

## O que pede autorização

Peça a uma pessoa antes de rodar, e diga o que vai mudar:

| Ação | Por quê |
| --- | --- |
| `run`, `build` ou `backfill` fora do lake local | Gravam no dado da empresa |
| `retention --apply` e `privacy erase --apply` | Apagam ou anonimizam, sem volta |
| Qualquer comando com `--force` | Troca arquivo ou dado que já existe. Rode antes com `--dry-run`, quando o comando tiver |
| `upgrade` | Muda a base da lib e dos pipelines. Mostre antes o `upgrade --dry-run` |
| `audit cloud`, `discover` e `doctor --connection` numa conta real | Não alteram o dado, mas acessam a conta da empresa e podem ter custo |
| `audit cloud --publish`, `monitor --collect --publish` e `governance export --to lake:...` | Gravam resultados num lugar que outras pessoas leem |
| `--verbose` sobre dado real | O texto da exceção pode ter um valor do dado |

Nunca peça, escreva em arquivo ou mostre uma chave, senha ou CPF. O `privacy subject` e o `privacy erase` leem o
identificador pelo stdin: deixe a pessoa rodar o comando.

## Antes de mudar algo

Rode da raiz do projeto, a pasta que contém a lib:

```console
$ daedaluspy --version
$ daedaluspy ls --json
$ daedaluspy check --json
$ daedaluspy lineage VendaCliente --json
```

- O `ls` diz o que já existe. **Reuse a entidade que já descreve o dado** em vez de criar outra parecida.
- O `check` mostra os erros que já estavam lá. Não os confunda com os seus.
- O `lineage` mostra quem usa a entidade que você vai mudar.
- Se o `--version` não existir, a instalação é antiga. Avise antes de atualizar.

## O fluxo completo

Este exemplo roda numa pasta vazia, sem nuvem nem credencial. Num projeto que já existe, comece pelo passo que falta.

**1. Defina o lake local.** Vale para a sessão. No PowerShell, use `$env:LAKE_LOCAL_ROOT = "./lake"`.

```bash
export LAKE_LOCAL_ROOT=./lake
```

**2. Crie a lib, o domínio e as entidades.** Os dados do dono vêm da empresa: os abaixo são só do exemplo.

```bash
daedaluspy create-lib corp_data
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br
daedaluspy create-data PedidoVenda --tier raw --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal,status:str --primary-key id_pedido
daedaluspy create-data VendaCliente --tier clear --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal,status:str --primary-key id_pedido
```

**3. Crie o pipeline e o step.** O nome do pipeline sai como `<sistema>_<dado>_<camada>`.

```bash
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy create-step vendas_venda_cliente_clear RemoveCancelados
```

**4. Escreva a regra** em `vendas_venda_cliente_clear/steps.py`. O `create-step` já pôs o step no `flowbuilder.py`.

<!-- doc-test: diff vendas_venda_cliente_clear/steps.py -->
```diff
     def execute(self, data: PipelineData) -> pl.DataFrame:
-        # Faça uma coisa só e devolva o alvo atualizado.
-        return data.target
+        return data.target.filter(pl.col("status") != "cancelado")
```

**5. Teste a regra**, e não só que o step roda. Troque o conteúdo de
`vendas_venda_cliente_clear/tests/test_remove_cancelados.py`:

<!-- doc-test: arquivo vendas_venda_cliente_clear/tests/test_remove_cancelados.py -->
```python
import polars as pl

from ..base import PipelineData
from ..steps import RemoveCancelados


def test_remove_cancelados():
    venda = pl.DataFrame({"id_pedido": [1, 2], "status": ["faturado", "cancelado"]})

    saida = RemoveCancelados().execute(PipelineData.for_test(target=venda))

    assert saida["id_pedido"].to_list() == [1]
```

**6. Confira, rode e veja o resultado.**

```bash
daedaluspy check
daedaluspy test --unit
daedaluspy seed PedidoVenda --date 2026-12-18
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18 --until RemoveCancelados
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
daedaluspy test VendaCliente --date 2026-12-18
daedaluspy show VendaCliente --date 2026-12-18
```

O `--until` mostra uma amostra mascarada e não grava nada. O `test --unit` testa o código; o `test` com `--date` testa o dado gravado.

## Qual arquivo editar

| Para | Edite | Comando que cria |
| --- | --- | --- |
| Mudar coluna, regra, chave, dono ou prazo | `<lib>/data/<camada>/<entidade>.py` | `create-data` |
| Registrar uma área e seus donos | `<lib>/governance/domains.py` | `create-domain` |
| Declarar as leis e as finalidades | `<lib>/governance/organization.py` e `purposes.py` | |
| Buscar dado de uma API ou de um banco | `<lib>/service/` | `create-service` |
| Mudar a regra de negócio | `<pipeline>/steps.py` | `create-step` |
| Mudar a ordem dos steps | `<pipeline>/flowbuilder.py` | |
| Acrescentar uma fonte | `<pipeline>/config.py`: veja [o passo a passo](pipeline_system.md#acrescentar-uma-fonte) | |

## Como escrever um step

- Ele faz uma coisa só, em até 20 linhas, e **devolve um DataFrame**, nunca `None` nem `LazyFrame`.
- Use o motor do `config.py`. O padrão é Polars: não devolva um DataFrame do pandas.
- Refira-se à coluna por `Entidade.Columns.<NOME>` quando a entidade está importada.
- Leia só as fontes recebidas no `__init__`. Para outra fonte, use `create-step ... --reads <fonte>`.
- O step também pode ser um `SELECT` num arquivo da pasta `sql/`, com a classe `SqlStep`. Veja
  [Step em SQL](pipeline_system.md#step-em-sql). Valor do Python entra como parâmetro: nunca monte o texto do SQL com ele.
- Dado pessoal chega mascarado. O token serve para `join` e contagem, e não para ler o valor.
- Conta com dinheiro usa `Decimal("0.9")`, e não `0.9`.
- Para barrar dado ruim, levante `DataCheckFailed`. Não descarte a linha em silêncio.
- A data vem de fora. Não use `datetime.now()` nem data fixa.

## Dado pessoal

O `create-data` marca as colunas de nome conhecido, como `cpf` e `email`, com `Personal(Category.TODO)`. O `check` sai com erro
até alguém completar. Uma coluna pessoal com outro nome não é reconhecida: marque-a.

A categoria você pode propor. A **finalidade, a base legal e o prazo de guarda** são decisão da empresa. Siga
[Dado pessoal](personal_data.md#passo-a-passo) e pergunte o que faltar.

## Como ler o resultado

Use `--json`: o stdout traz só o JSON. Decida pelo `exit_code`, e não pelo texto da mensagem.

| Código | O que aconteceu | O que fazer |
| --- | --- | --- |
| `0` | Deu certo | Leia `warnings` e siga |
| `1` | Falha na execução | Leia `errors[].where` e `errors[].fix` |
| `2` | Uso errado do comando | Corrija o argumento. Para nome desconhecido, rode `ls` |
| `3` | Contrato ou política | Corrija o dado, o step ou a declaração. Não afrouxe a regra |
| `4` | Dado atrasado (`freshness`) | Avise. Rodar de novo é decisão de quem opera |
| `130` | Interrompido | Confira o que chegou a ser gravado antes de repetir |

Cada item de `errors[]` tem `code`, `message`, `where`, `fix` e `not_done`. O `not_done` diz o que **não** foi feito:

<!-- doc-test: exemplo formato do erro -->
```json
{
  "code": "NODE_UNKNOWN",
  "kind": "uso",
  "message": "'NaoExiste' não é entidade, pipeline nem serviço do projeto. ...",
  "where": "--select",
  "fix": "daedaluspy ls (lista entidades e pipelines com tier, tags e dono)",
  "not_done": "Nada foi executado.",
  "exit_code": 2
}
```

O `fix` é uma sugestão. Se ele pede algo da [lista de autorização](#o-que-pede-autorização), pergunte antes. Se o mesmo erro
voltar depois de duas correções, pare e mostre o erro inteiro. Os casos comuns estão em
[Solução de problemas](troubleshooting.md).

## Erros comuns de agentes

| Erro | O certo |
| --- | --- |
| Criar a pasta do pipeline copiando outro | `create-pipeline` |
| Mudar um arquivo de `base/` para resolver um erro | Corrigir o `steps.py`, o `config.py` ou a entidade |
| Gravar com `write_parquet` dentro do step | Devolver o DataFrame: o pipeline valida e grava |
| Juntar vários alvos num pipeline | Um pipeline por tabela |
| Ler a `raw` num pipeline da `model` | Só a `clear` lê a `raw`. A `model` lê a `clear` |
| Criar um segundo `Cliente` | Reusar a entidade que o `ls` mostra |
| Usar dado real no teste | `Entidade.fake()` ou `seed` |
| Importar `daedaluspy` no pipeline | O código gerado não depende dele |
| Dizer que funciona só porque o `check` passou | O `check` não roda os steps: rode `test --unit` e `run` |

## Antes de dizer que terminou

1. `daedaluspy check` sai com 0, sem erro novo.
2. `daedaluspy test --unit` passa, com um teste para cada regra que você escreveu.
3. O `run` no lake local grava, e o `test` com `--date` passa no dado gravado.
4. Nenhum arquivo da base carimbada mudou.

No resumo, diga o que mudou, quais comandos rodou e o resultado de cada um. Diga também o que não testou, como o acesso à
nuvem, e o que ficou para uma pessoa decidir.

## Texto para o `AGENTS.md` do projeto

Copie para o `AGENTS.md` (ou `CLAUDE.md`) na raiz do projeto que usa o DaedalusPy:

```markdown
## DaedalusPy

Este projeto usa o DaedalusPy. Antes de mudar a lib ou um pipeline, leia
https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/ai_agents.md

- Crie lib, domínio, entidade, serviço, pipeline e step com `daedaluspy create-*`.
- Não edite arquivo que começa com `# daedaluspy-template:`.
- Rode com `LAKE_LOCAL_ROOT=./lake`. Gravar na nuvem, usar `--force` ou `--apply` só com autorização.
- Não leia arquivo do lake direto. Use `daedaluspy show`, que mascara o dado pessoal.
- Dono, finalidade, base legal e prazo de guarda: pergunte, não invente.
- Antes de terminar: `daedaluspy check`, `daedaluspy test --unit` e um `run` no lake local.
```

Veja também: [Conceitos](concepts.md) | [Pipelines](pipeline_system.md) | [CLI](cli.md) | [Boas práticas](best_practices.md)
