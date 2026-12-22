# Exemplo: vendas por cliente e itens de NF-e

Uma lib de dados (`corp_data`) e dois pipelines gerados pelo CLI do DaedalusPy e
depois preenchidos à mão: `vendas_venda_cliente_clear` (por data) e
`fiscal_item_nota_fiscal_clear` (arquivo a arquivo). O roteiro da geração está em
[`gerar_esqueleto.sh`](gerar_esqueleto.sh).

| O quê | Onde |
|---|---|
| `PedidoVenda` (raw, CSV): itens de pedido como chegam do ERP | `corp_data/data/raw/pedido_venda.py` |
| `Cliente` (raw, CSV): CPF, nome e e-mail são dado pessoal | `corp_data/data/raw/cliente.py` |
| `VendaCliente` (clear, Parquet): uma linha por item válido | `corp_data/data/clear/venda_cliente.py` |
| `MeuerpService`: serviço fake do ERP (região de cada UF), sem rede | `corp_data/service/api/meuerp/` |
| `NotaFiscalXml` (raw, XML, `SaveByFile`): um arquivo por NF-e, como chega da SEFAZ | `corp_data/data/raw/nota_fiscal_xml.py` |
| `ItemNotaFiscal` (clear, Parquet, `SaveByFile`): uma linha por item, um Parquet por XML | `corp_data/data/clear/item_nota_fiscal.py` |
| Domínios `VENDAS` e `FISCAL`; finalidades `FATURAMENTO`, `ATENDIMENTO` e `ESCRITURACAO_FISCAL` | `corp_data/governance/` |
| Pipeline com 7 steps | `sparkJobsFiles/vendas_venda_cliente_clear/` |
| Pipeline arquivo a arquivo com 2 steps | `sparkJobsFiles/fiscal_item_nota_fiscal_clear/` |

```
vendas_venda_cliente_clear → VendaCliente (clear)
  1  CriaVendaPorItem            lê pedidos
  2  RemovePedidosCancelados
  3  RemoveItensDuplicados
  4  AdicionaCliente             lê clientes
  5  AdicionaRegiao              lê regioes
  6  CalculaValorLiquido
  7  PedidoSemCliente
```

## Rodar

Da pasta `examples/vendas/`, com o DaedalusPy instalado:

```bash
export LAKE_LOCAL_ROOT=./lake                    # lake em disco: datalake/raw, datalake/clear...
export DATA_MASK_KEY=troque-por-uma-chave-longa  # sem a chave, ler dado pessoal falha (fail closed)

daedaluspy check                                  # plano e políticas, sem dado nem credencial
daedaluspy test --unit                            # testes das entidades e dos steps (pytest)
daedaluspy path VendaCliente --date 2026-12-18
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
daedaluspy test VendaCliente --date 2026-12-18     # regras no dado gravado, sem gravar nada
```

O `run` precisa dos arquivos raw do dia no lake. O teste de ponta a ponta
(`tests/test_example_vendas.py` na raiz do repositório) grava esses arquivos com
`PedidoVenda(...).write_data_by_date(df, client)` e `Cliente(...)`, roda o pipeline e
confere o resultado.

## Arquivo a arquivo: NF-e

```
fiscal_item_nota_fiscal_clear → ItemNotaFiscal (clear)
  1  CriaItensDaNota             lê notas
  2  ConfereTotalDoItem
```

A fonte `notas` é `Source.each_file(NotaFiscalXml)`: o pipeline roda uma vez por XML da
data e grava `clear/fiscal/item_nota_fiscal/AAAA/MM/AAAA.MM.DD/item_nota_fiscal_<timestamp UTC>.parquet`
(o `filename` do `ItemNotaFiscal` mais o instante em que a lib começou aquele XML, em UTC e
com microssegundos, como `item_nota_fiscal_20261218T101500123456Z.parquet`). O nome com que
o XML chegou fica só no raw: o sistema que entrega o XML pode pôr no nome o CPF ou o nome do
destinatário. Tudo o que sai do raw (saída, controle, `run_results.json`, mensagens e telas)
usa o nome da saída. O Flow declara `stop_on_file_error = False` (um XML ruim não para os
outros) e `reprocess_changed_files = True` (XML corrigido, com outro etag, roda de novo e a
saída antiga dele é apagada).

```bash
daedaluspy run fiscal_item_nota_fiscal_clear --date 2026-12-18                        # só o que é novo ou falhou
daedaluspy run fiscal_item_nota_fiscal_clear --date 2026-12-18 --file nfe_000123.xml  # força um arquivo (nome no raw ou nome da saída)
daedaluspy path ItemNotaFiscal --date 2026-12-18 --file nfe_000123.xml               # o caminho da saída desse XML
daedaluspy show ItemNotaFiscal --date 2026-12-18                                      # CPF sai como ***
```

O controle fica em `_control/fiscal_item_nota_fiscal_clear/arquivos.parquet`. O XML
é lido com `defusedxml` (sem entidade externa nem bomba de expansão). O teste de
ponta a ponta é `tests/test_example_nfe.py` na raiz do repositório.

## Dado pessoal

- Toda leitura pela lib devolve CPF, nome e e-mail mascarados (HMAC-SHA256 com a
  chave de `DATA_MASK_KEY`). Não existe opção de ler aberto. O `show` troca até o
  token por `***`.
- A máscara da lib não substitui o controle de acesso do storage: o raw (CSV do ERP,
  XML da NF-e) guarda o dado aberto, e só o RBAC do container impede quem tem
  credencial de lê-lo sem a lib.
- O raw guarda o dado como chegou da origem; a clear grava `nome_cliente` já
  mascarado e marca a coluna nos metadados do Parquet.
- Amostras de erro (`PedidoSemCliente`, `--until`) mostram `***` no lugar do dado pessoal.

## Produção

Em produção nada importa `daedaluspy`: instale o wheel da lib
(`daedaluspy build-wheel corp_data`), monte no notebook do Synapse ou do Databricks o lake, o
serviço do ERP, a chave da máscara (`MaskConfig`) e o logger, e chame
`main(date_reference, lake=..., meuerp=..., mask_key=..., logger=...)` de
`vendas_venda_cliente_clear/main.py`. O exemplo completo está no
[README do pipeline](sparkJobsFiles/vendas_venda_cliente_clear/README.md).
