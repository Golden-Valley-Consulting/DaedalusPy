# Testes

O DaedalusPy gera um teste para cada peça que cria, e cada teste roda sem nuvem
e sem credencial.

## O que é gerado

| Peça | Teste | O que trava |
| --- | --- | --- |
| Entidade (`create-data`) | `<lib>/tests/data/test_<entidade>.py` | O caminho no lake para um valor fixo do `save_by` e que `fake()` respeita o contrato (tipos e regras). |
| Pipeline (`create-pipeline`) | `<pipeline>/tests/test_steps.py` | O primeiro step monta o alvo a partir das fontes. |
| Step (`create-step`) | `<pipeline>/tests/test_<step>.py` | A saída do step para uma entrada montada no teste. |

## Como escrever o teste de um step

```python
from corp_data.data.clear.venda_cliente import VendaCliente

from vendas_venda_cliente_clear.base import PipelineData
from vendas_venda_cliente_clear.steps import RemovePedidosCancelados

V = VendaCliente.Columns


def test_remove_pedidos_cancelados():
    venda = VendaCliente.fake(rows=4, seed=1)
    venda.loc[0, V.STATUS] = "cancelado"
    data = PipelineData.for_test(target=venda)

    saida = RemovePedidosCancelados().execute(data)

    assert "cancelado" not in set(saida[V.STATUS])
    assert len(saida) == 3
```

- `PipelineData.for_test(target=...)` monta a entrada sem ler o lake.
- `Entidade.fake(rows, seed)` gera dados que respeitam tipos e regras de coluna.
  Regras de tabela (`@check`) podem pedir um ajuste no DataFrame do teste.
- O teste que o `create-step` gera começa com as colunas do **alvo**. Se a sua regra lê uma coluna que
  só existe na fonte, monte a entrada com ela, como no
  [passo 6 do guia](getting_started.md#6-teste-a-regra-e-o-dado).
- Fonte que o step lê: `PipelineData.for_test(target=...).add(fonte, df)`, com a mesma `Source`
  que o step recebe no `__init__` (`AdicionaCliente(clientes=fonte)`).
- Dado pessoal: monte a chave do teste com o `MaskConfig` (`EnvSource.DOTENV` e um `.env` de
  teste) e passe-a à leitura e à gravação para conferir a máscara; sem chave, a leitura falha.

## Como rodar

```bash
daedaluspy test --unit                               # todos os pipelines e libs a partir da pasta atual
daedaluspy test --unit vendas_venda_cliente_clear    # só um pipeline
```

O `--unit` roda o pytest com os caminhos da lib e do pipeline no `PYTHONPATH`. Se
nenhum teste for encontrado, ele sai com erro. Por compatibilidade, `daedaluspy test`
sem argumentos (ou só com o nome do pipeline, sem `--date`) também roda o pytest.

## Teste do dado gravado

Os testes acima testam **código**. Para testar o **dado que já está no lake**, passe a
entidade (ou um seletor) e a data:

```bash
daedaluspy test VendaCliente --date 2026-12-18                     # regras de uma entidade
daedaluspy test --select tier:raw --date 2026-12-18 --json         # várias entidades
daedaluspy test --select owner:vendas --date 2026-12-18 --warn-error
```

Cada regra mostra o status, quantas linhas falharam e até 5 linhas de amostra, com texto e dado pessoal como
`***`. Nada é gravado no lake: o resultado vai para `.daedaluspy/run_results.json`. É o mesmo teste que o
`build` faz no alvo de cada pipeline. Os códigos de saída estão em [CLI](cli.md#códigos-de-saída).

Para um teste ponta a ponta, use um lake local:

```bash
export LAKE_LOCAL_ROOT=./lake
daedaluspy seed PedidoVenda --date 2026-12-18    # dado falso, só no lake local
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
```

Se alguma entidade tem dado pessoal, defina também a [chave da máscara](personal_data.md#a-chave).

O exemplo em [`examples/vendas/`](../examples/vendas/) tem um teste por step e o
roteiro do teste ponta a ponta.

## Boas práticas

- Um teste por step, com entrada pequena e asserção sobre a regra de negócio.
- Não apague o teste gerado da entidade: ele é a trava do caminho no lake.
- Simule os serviços externos; nunca use credencial real em teste.
- Rode `daedaluspy check` e `daedaluspy test --unit` no CI do projeto.

Veja também: [Pipelines](pipeline_system.md) | [Entidades e serviços](entities_and_services.md)
