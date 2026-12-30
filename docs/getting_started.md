# Primeiros passos

Neste guia você cria uma lib de dados, monta um pipeline que calcula o valor total
dos pedidos e grava o resultado num lake local. Não precisa de nuvem nem de credencial. Para saber antes o que o DaedalusPy
resolve e quem usa cada parte, leia a [Visão geral](overview.md).

No fim você terá:

```
projeto/
  corp_data/                    # a lib: entidades, donos, regras
  vendas_venda_cliente_clear/   # o pipeline: fontes, steps, alvo
  lake/                         # o lake local
```

## 1. Instale

Crie uma pasta vazia e entre nela. Rode todos os comandos a partir dali, com Python 3.10 ou superior,
num ambiente virtual:

```console
$ python -m venv .venv
$ source .venv/bin/activate        # Windows: .venv\Scripts\activate
$ pip install daedaluspy pytest
$ daedaluspy --version
```

Este guia vale para a versão 2.4. Se o `--version` não existir ou mostrar um número menor, atualize:
`pip install --upgrade daedaluspy`.

## 2. Crie a lib e diga quem é o dono do dado

A **lib** guarda as tabelas da empresa. Cada tabela pertence a um **domínio**, com um dono (negócio)
e um steward (técnico). Use papéis e caixas de grupo, nunca o nome de uma pessoa.

```bash
daedaluspy create-lib corp_data
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br
```

O domínio fica em `corp_data/governance/domains.py`. Sem dono, o pipeline não roda.

## 3. Crie as duas entidades

Uma **entidade** descreve uma tabela: colunas, tipos, chave, dono e lugar no lake. Você vai criar
os pedidos como chegam da origem (`raw`) e as vendas já tratadas (`clear`).

```bash
daedaluspy create-data PedidoVenda --tier raw --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal,frete:decimal --primary-key id_pedido
daedaluspy create-data VendaCliente --tier clear --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor_total:decimal --primary-key id_pedido
```

O `--cloud azure` diz onde o dado mora em produção. No seu computador, a variável
`LAKE_LOCAL_ROOT` do passo 5 troca a nuvem por uma pasta.

## 4. Crie o pipeline e escreva a regra

Um **pipeline** lê fontes, passa por **steps** e grava um alvo. O gerador já cria o primeiro
step, que começa o alvo a partir da fonte. O segundo é a sua regra.

```bash
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy create-step vendas_venda_cliente_clear CalculaValorTotal
```

Em `vendas_venda_cliente_clear/steps.py`, escreva a regra no step `CalculaValorTotal`:

<!-- doc-test: diff vendas_venda_cliente_clear/steps.py -->
```diff
     def execute(self, data: PipelineData) -> pl.DataFrame:
-        # Faça uma coisa só e devolva o alvo atualizado.
-        return data.target
+        return data.target.with_columns(valor_total=pl.col("valor") + pl.col("frete"))
```

O `data.target` é o alvo montado até ali, um DataFrame do Polars. O step sempre devolve o
alvo atualizado.

Confira o projeto. O `check` não lê dado nem pede credencial:

```bash
daedaluspy check
```

Ele mostra os steps numerados e termina com `0 erro(s), 3 aviso(s)`. Os avisos pedem a
descrição das colunas, o termo de negócio e a idade máxima do dado. Pode ignorá-los agora: o pipeline
roda. O `check` não executa os steps; quem testa a regra é o passo 6.

## 5. Grave um dado de exemplo e rode

Aponte o lake para uma pasta local. O `seed` grava pedidos falsos no lugar certo, o `run` roda o
pipeline e o `show` mostra o resultado:

```bash
export LAKE_LOCAL_ROOT=./lake
daedaluspy seed PedidoVenda --date 2026-12-18 --rows 3
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
daedaluspy show VendaCliente --date 2026-12-18
```

No PowerShell, a primeira linha é `$env:LAKE_LOCAL_ROOT = "./lake"`.

A saída do `show` termina assim:

<!-- doc-test: saída daedaluspy show VendaCliente --date 2026-12-18 -->
```
id_pedido cliente_id valor_total
        1          2      567.49
        2          3     1776.35
        3          4      721.03
```

O arquivo está em `lake/datalake/clear/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet`.
O comando `daedaluspy path VendaCliente --date 2026-12-18` mostra esse caminho.

O `seed` só grava em lake local. Para usar o seu arquivo no lugar do dado falso, salve o CSV no
caminho que `daedaluspy path PedidoVenda --date 2026-12-18` mostra. O arquivo é separado por vírgula, tem
os nomes das colunas na primeira linha e usa ponto nos decimais (`10.50`).

## 6. Teste a regra e o dado

O `create-step` criou um teste que usa as colunas do alvo. A sua regra lê `valor` e
`frete`, que vêm dos pedidos, então monte a entrada com eles. Troque o conteúdo de
`vendas_venda_cliente_clear/tests/test_calcula_valor_total.py` por:

<!-- doc-test: arquivo vendas_venda_cliente_clear/tests/test_calcula_valor_total.py -->
```python
from decimal import Decimal

import polars as pl

from ..base import PipelineData
from ..steps import CalculaValorTotal


def test_calcula_valor_total():
    pedidos = pl.DataFrame({"valor": [Decimal("100.50")], "frete": [Decimal("10.50")]})

    saida = CalculaValorTotal().execute(PipelineData.for_test(target=pedidos))

    assert saida["valor_total"].to_list() == [Decimal("111.00")]
```

```bash
daedaluspy test --unit
daedaluspy test VendaCliente --date 2026-12-18
```

O primeiro comando testa o **código**, com pytest. O segundo testa o **dado gravado**,
contra as regras da entidade.

## 7. Veja a documentação do seu projeto

```bash
daedaluspy docs generate
```

Abra `.daedaluspy/docs/index.html` no navegador. O site traz o catálogo de entidades, os
steps, a linhagem e a última execução.

## Próximos passos

- [Conceitos](concepts.md): o que é cada peça e por que ela existe.
- [Dado pessoal](personal_data.md): quando a tabela tem CPF, nome ou e-mail.
- [Tabelas](tables.md): para gravar em Delta, Iceberg ou num banco SQL.
- [Pipelines](pipeline_system.md): mais de uma fonte, serviços, janelas de data e modos de gravação.
- [Nuvens](clouds.md): trocar o lake local pelo de produção.

Travou em algum passo? Veja [Solução de problemas](troubleshooting.md).
