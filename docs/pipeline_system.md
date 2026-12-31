# Pipelines

Um pipeline lê **N fontes nomeadas**, passa por **steps** que fazem uma coisa
cada, na ordem, e grava **exatamente um alvo**. Tudo é declarado em Python, e a
base (`PipelineConfig`, `Source`, `Target`, `ProcessStep`, `FlowBuilder`) fica na pasta
`base/` do próprio pipeline: o pipeline é sempre código separado da lib. A lib
entra só com entidades, serviços, governança e config. O pipeline não importa `daedaluspy` em
execução.

## Nome e estrutura

O nome segue `<sistema>_<dado>_<camada>`, em snake_case:
`vendas_venda_cliente_clear`.

```bash
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda clientes=Cliente:raw
```

```
vendas_venda_cliente_clear/
  __init__.py
  base/            # base carimbada, um arquivo por tema (o upgrade atualiza):
    errors.py      #   erros do pipeline
    config.py      #   PipelineConfig, Source, Target, Window
    engines.py     #   Polars, pandas e Spark
    data.py        #   PipelineData
    step.py        #   ProcessStep, StepResult
    cli.py         #   argumentos do main
    each_file.py   #   arquivo a arquivo
    flow.py        #   FlowBuilder, RunResult
  config.py        # PipelineConfig: fontes, alvo, os clientes que eles usam e o logger
  steps.py         # um ProcessStep por coisa que o pipeline faz
  flowbuilder.py   # FlowBuilder: o config e a ordem dos steps
  main.py          # main(data, clientes, chave, logger): quem chama monta e passa
  tests/           # um teste por step
  README.md  requirements.txt  .gitignore
```

Nada no pipeline é variável global, valor fixo ou dicionário de fontes: tudo o que ele usa
(o cliente do lake, os serviços, a chave da máscara, o logger) chega por parâmetro, e cada
fonte é um objeto num atributo do config.

## `config.py`: o que entra e o que sai

```python
class VendaClienteConfig(PipelineConfig):
    """Monta VendaCliente (clear) a partir dos pedidos, dos clientes e das regiões do ERP."""

    def __init__(
        self,
        lake: Any,
        meuerp: MeuerpService,
        mask_key: Optional[MaskKey],
        logger: Logger,
        lineage: Optional[Lineage] = None,
    ) -> None:
        super().__init__(
            name="vendas_venda_cliente_clear",
            tags=("vendas", "clear"),
            engine=Engine.POLARS,
            logger=logger,
            success_message="Success: Processamento de VendaCliente no vendas.",
            error_message="Error: Processamento de VendaCliente no vendas.",
            mask_key=mask_key,
            lineage=lineage,
        )
        self.pedidos = Source(PedidoVenda, client=lake)
        self.clientes = Source(Cliente, client=lake)
        self.regioes = Source.service(MeuerpService.listar_regioes, client=meuerp, model=MeuerpModel)
        self.target = Target(VendaCliente, client=lake, mode=WriteMode.OVERWRITE_PARTITION)
```

- `Source(Entidade, client=lake, window=..., columns=..., optional=...)` lê a entidade da lib
  pelo cliente recebido. `window` aceita `Window.day()` (padrão), `Window.days(n)` e
  `Window.latest()`. O nome da fonte é o nome do atributo (`pedidos`).
- `Source.service(Servico.metodo, client=servico, model=Modelo)` chama um método de um serviço da
  lib; com o método da instância (`meuerp.listar_regioes`) o `client` sai dela. A dataclass do
  modelo vira o schema e é obrigatória (sem ela, `PipelineConfigError`, citando o `<Nome>Model`
  do `create-service`). Campo fora da dataclass sai como `***`, com aviso.
  É assim que se faz a ingestão: um pipeline `--tier raw` cuja fonte é o serviço da lib. O método que
  tem o parâmetro `date_reference` recebe a data do run.
- `Source.each_file(Entidade, client=lake)` roda o pipeline uma vez por arquivo de uma entidade
  `SaveByFile`. O nome de origem não sai do raw: a saída ganha outro nome, que aparece na coluna
  `_arquivo`.
  Veja [Pipeline arquivo a arquivo](file_by_file.md).
- `Target(Entidade, client=lake, mode=...)` com `WriteMode.OVERWRITE`, `OVERWRITE_PARTITION`
  (padrão), `APPEND` ou `MERGE` (casa pela `primary_key`).
- `logger` é o `Logger` da lib (`tools/logger/`): no fim de cada run ele recebe o resultado,
  com `success_message` ou `error_message` e o `invocation_id` do run como `correlation_id`.
  Log que não chega ao destino é `LogNotDelivered` (saída 1).
- `lineage` é opcional: com o `Lineage` da lib, cada run avisa o início e o fim a um catálogo, no
  padrão OpenLineage. Veja [Linhagem](lineage.md).
- O config é validado no `__init__`: nome fora de `<sistema>_<dado>_<camada>`, fonte sem
  entidade, alvo ausente ou modo inválido levantam `PipelineConfigError` na hora.

- `engine` diz em que DataFrame os steps trabalham: `Engine.POLARS` (padrão), `Engine.PANDAS`, `Engine.SPARK`
  ou `Engine.SQL`, que roda dentro do Snowflake ou do Redshift. Veja [Motores](clouds.md#motores-polars-pandas-e-spark).

Dado pessoal chega aos steps **já mascarado**: a leitura passa pela entidade, que aplica as
máscaras do contrato com a chave que o config recebeu. Não existe opção de leitura em claro;
sem a chave, ler uma coluna com HMAC falha com `MaskKeyMissing`.

## `steps.py`: um step, uma coisa

```python
class RemovePedidosCancelados(ProcessStep):
    """Tira os pedidos cancelados."""

    def execute(self, data: PipelineData) -> pl.DataFrame:
        venda = data.target
        cancelado = venda[V.STATUS] == "cancelado"
        self.add_metric("itens_cancelados", int(cancelado.sum()))  # vai para o resumo do run e para o log
        return venda.filter(~cancelado)


class AdicionaCliente(ProcessStep):
    """Junta nome e UF do cliente (o nome já chega mascarado pela lib)."""

    def __init__(self, clientes: Source) -> None:
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data: PipelineData) -> pl.DataFrame:
        clientes = data.read(self.clientes).select(C.ID_CLIENTE, C.NOME, C.UF)
        return data.target.join(clientes, left_on=V.CLIENTE_ID, right_on=C.ID_CLIENTE, how="left")
```

- Existe um tipo só de step: `ProcessStep`. O step recebe no `__init__` as fontes que lê
  (`super().__init__(reads=[...])`) e implementa `execute(data) -> DataFrame`, que devolve o
  novo alvo.
- `data.read(self.clientes)` só funciona para fontes que o step recebeu; `data.target` é o alvo
  montado até ali.
- `self.add_metric("nome", número)` registra uma métrica do step: ela vai para o `RunSummary`
  do run, para o `run_results.json` e para o log.
- O primeiro step (`Cria<Alvo>`) começa o alvo a partir das fontes.
- Para barrar dado ruim, levante `DataCheckFailed` dentro do step.
- `ProcessStep.run()` confere as fontes, mede tempo e linhas e devolve um
  `StepResult`. Não sobrescreva `run()`.
- A política `DPY009` avisa quando `execute()` passa de 20 linhas.

Para acrescentar um step com teste e já encaixado no fluxo:

```bash
daedaluspy create-step vendas_venda_cliente_clear CalculaValorLiquido --reads pedidos
```

## Acrescentar uma fonte

1. Crie a entidade com `create-data`, se ela ainda não existe.
2. No `config.py`, importe a entidade e declare a fonte: `self.clientes = Source(Cliente, client=lake)`.
3. Na entidade do alvo, declare as colunas novas. Se a coluna é pessoal na fonte, ela também precisa de
   `personal=` no alvo.
4. Crie o step que lê a fonte. O comando já passa a fonte no `flowbuilder.py`:

   ```bash
   daedaluspy create-step vendas_venda_cliente_clear AdicionaCliente --reads clientes
   ```

5. Escreva o `execute`. Para usar os atalhos `V` e `C` dos exemplos, importe as entidades no começo do
   `steps.py` e escreva `V = VendaCliente.Columns` e `C = Cliente.Columns`.
6. Rode `check`, `test --unit` e `run`.

## `flowbuilder.py`: a ordem

```python
class VendaClienteFlow(FlowBuilder):
    """Monta VendaCliente a partir das fontes de VendaClienteConfig."""

    def __init__(self, config: VendaClienteConfig, run_results_dir: Optional[Union[str, Path]] = None) -> None:
        super().__init__(
            config=config,
            steps=[
                CriaVendaPorItem(pedidos=config.pedidos),
                RemovePedidosCancelados(),
                AdicionaCliente(clientes=config.clientes),
                CalculaValorLiquido(),
            ],
            run_results_dir=run_results_dir,
        )
```

`run(date_reference)` confere o dono do alvo e das fontes, lê as fontes (`collect()`), roda cada
step, valida o alvo contra o contrato, grava (`save()`) e entrega o resultado ao logger. Se um step
ou o contrato falham, nada é gravado e o erro sobe. Entidade sem dono para antes de ler qualquer
dado, com `OwnershipMissing` (saída 3): veja [Dono da entidade](governance.md#dono-da-entidade).

O `run()` devolve o `RunResult`: `result.summary` (`RunSummary`) traz os steps no total, com
sucesso e com falha, as linhas lidas e gravadas, os arquivos e as métricas dos steps;
`result.format()` mostra o run como o terminal. `flow.get_summary()` e `flow.get_results()`
devolvem o mesmo do último run. Para depurar sem gravar, use `flow.run_until(step, data)` ou
`flow.run_file(nome, data)`: os dois devolvem o `PipelineData`.

## Execução

No dev, o CLI monta o lake, a chave e o logger e chama o pipeline:

```bash
export LAKE_LOCAL_ROOT=./lake DATA_MASK_KEY=<pelo menos 16 caracteres>
daedaluspy check vendas_venda_cliente_clear                     # plano numerado e políticas
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18     # roda e grava run_results.json
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18 --until AdicionaCliente
```

Em produção nada importa `daedaluspy`: o notebook (Synapse, Databricks, Fabric) ou o job
monta os clientes com as configs da lib e chama o `main`:

```python
from corp_data.config.config import AzureConfig, EnvSource, MaskConfig
from corp_data.service.api.meuerp.meuerp_service import MeuerpService
from corp_data.tools.logger import BlobStorageDestination, Logger
from vendas_venda_cliente_clear.main import main

azure = AzureConfig(env_source=EnvSource.SPARK, spark_session=spark)            # AZURE_APP_* do Spark
lake = azure.container_client(account_url="https://<conta>.blob.core.windows.net", container="datalake")
mask_key = MaskConfig(env_source=EnvSource.SPARK, spark_session=spark).mask_key()
logger = Logger([BlobStorageDestination(lake, prefix="logs/vendas_venda_cliente_clear")])
result = main("2026-12-18", lake=lake, meuerp=MeuerpService(), mask_key=mask_key, logger=logger)
```

- A chave da máscara sai do `MaskConfig`, no padrão das outras configs: `EnvSource.SPARK` no
  cluster, `EnvSource.DOTENV` (com `env_file_path=".env"`) no dev e nos testes, e
  `EnvSource.VAULT` (com `secret_provider=cofre`) para ler do cofre. O engenheiro não precisa
  saber o nome do segredo.
- `python -m vendas_venda_cliente_clear.main` não roda nada: sem os clientes, ele explica como
  chamar e sai com 2. No job que recebe a data na linha de comando, use o flow já montado:
  `VendaClienteFlow(config, run_results_dir=...).cli(["--date", "2026-12-18"])`.
- `run_results.json` é gravado na pasta que o flow recebe (no CLI, `.daedaluspy/` ou
  `DAEDALUSPY_RUN_RESULTS_DIR`), também quando o run falha. Ele traz status, tempo, linhas e
  métricas por step e o caminho do alvo. No CLI o log de cada run vai para o lake em
  `logs/<pipeline>/AAAA/MM/AAAA.MM.DD/`.
- `--until` para depois do step indicado e mostra uma amostra com o dado pessoal
  e as colunas fora do contrato ocultas (`***`, com aviso de como declarar). Não
  grava nada e não cobra o dono: só avisa que `run` e `build` sairão com 3.
- Códigos de saída do `daedaluspy run` e do `flow.cli(...)`: `0` ok, `1` falha, `2` uso errado
  (sem `--date`, step inexistente), `3` contrato violado ou entidade sem dono (alvo ou fonte de
  entidade, a mesma regra nos dois), `130` Ctrl-C.

## Testes

Cada step tem um teste em `tests/` que monta a entrada com
`PipelineData.for_test(target=...).add(fonte, frame)` e confere a saída. O
`Entidade.fake(rows)` gera dados que respeitam tipos e regras de coluna; regras
de tabela (`@check`) podem pedir ajuste do DataFrame no teste.

```python
def test_adiciona_cliente():
    clientes = Source(Cliente)
    data = PipelineData.for_test(target=VendaCliente.fake(rows=3, seed=1)).add(clientes, Cliente.fake(rows=3, seed=2))
    result = AdicionaCliente(clientes=clientes).run(data)
    assert result.success
```

```bash
daedaluspy test --unit vendas_venda_cliente_clear          # testes dos steps (pytest)
daedaluspy test vendas_venda_cliente_clear --date 2026-12-18  # regras do alvo no dado gravado
```

Veja [Testes](tests.md) e o exemplo completo em
[`examples/vendas/`](../examples/vendas/).

## Nuvens

O cliente do lake que o config recebe define a nuvem. As configs da lib montam o cliente:
`AzureConfig(...).container_client(...)`, `AzureConfig.from_env(os.environ, "datalake",
secrets=cofre)`, `AzureConfig.from_spark(spark, "datalake", conta)`, e as mesmas fábricas em
`AWSConfig`, `GoogleConfig`, `OneLakeConfig`, `DatabricksConfig`, `SnowflakeConfig` e
`LocalConfig.from_env(os.environ, "datalake")` (pasta de `LAKE_LOCAL_ROOT`). A entidade declara o
provider (`AzureStorageProvider`, `AWSStorageProvider`, `GoogleStorageProvider`) e todos aceitam
o cliente local para testes. Veja [Nuvens](clouds.md).

## Referências

- [CLI](cli.md)
- [Entidades e serviços](entities_and_services.md)
- [Testes](tests.md)
- [Boas práticas](best_practices.md)

## Step em SQL

Para quem prefere SQL, o step é um `SELECT` num arquivo da pasta `sql/` do pipeline:

```sql
-- sql/soma_por_tipo.sql
SELECT tipo, SUM(valor) AS total
FROM {vendas} v
GROUP BY tipo
```

```python
class SomaPorTipo(SqlStep):
    """Uma linha por tipo."""

    sql = "soma_por_tipo.sql"
```

No flowbuilder, use `SomaPorTipo(vendas=config.vendas)`. O nome entre chaves é esse, e a fonte já vem na data do run. `{alvo}` é o
resultado do step anterior. O mesmo arquivo roda em qualquer motor do config:

| Motor | Onde o SQL roda | Dado pessoal |
| --- | --- | --- |
| `Engine.POLARS`, `Engine.PANDAS` | Na memória do step | Mascarado na leitura |
| `Engine.SPARK` | No cluster | Mascarado na leitura |
| `Engine.SQL` | Dentro do Snowflake ou do Redshift | Recusado |

Com `Engine.SQL`, o resultado vai para uma tabela temporária, o contrato é conferido em SQL, e só então a parte da tabela é trocada.

- As fontes e o alvo usam o mesmo `client=`, e todos os steps são em SQL. Tire o step em Python que o `create-pipeline` gerou e
  o teste dele, em `tests/test_steps.py`.
- O tipo de cada coluna precisa bater com o contrato. Texto para número ou data, número para `bool` e data com fuso são recusados:
  converta no `SELECT`, com `CAST`.
- A coluna da fonte também: `Engine.SQL` recusa a tabela em que o tipo gravado não bate com o contrato, e lê `NaN` como nulo.
- Decimal com mais casas do que o contrato é arredondado pelo banco, e o centavo pode diferir do Polars. Use `ROUND` no `SELECT`.
- Valem `not_null`, `unique`, `ge`, `le`, `between`, `accepted`, a chave primária e o `min_rows`. Outra regra ou `@check` para o
  pipeline antes de rodar; ela nunca é pulada.
- As funções de data e de texto mudam de um banco para outro. O teste do step roda no Polars, então confira o SQL também no banco.
- A lib conta as linhas de cada step, o que custa uma consulta a mais.

### Valores do Python

O que não for `Source` entra no SQL como valor. `{data_run}` já existe e é a data do run.

```python
SomaPorTipo(vendas=config.vendas, minimo=10, tipos=["a", "b"])
```

```sql
WHERE valor >= {minimo} AND tipo IN {tipos} AND dia = {data_run}
```

Não ponha aspas em volta das chaves e não monte o texto com f-string. O valor vira sempre um literal: um texto como `x' OR '1'='1` é
comparado como texto e nunca vira comando. Valem texto, número, `bool`, data e lista deles. São recusados `None`, data com fuso, lista
vazia e texto com barra invertida, quebra de linha ou `${`.

No teste do step, `{data_run}` vem de `PipelineData.for_test(date_reference=...)`.

### Proteção do SQL

O SQL é lido e conferido antes de rodar, no `daedaluspy check` e de novo no run. O que não está na lista do permitido é recusado:

| Recusado | Por quê |
| --- | --- |
| Tabela que não é fonte do step | Foge da máscara, do contrato e da linhagem |
| Arquivo, stage ou função no `FROM` | Lê dado de fora do pipeline |
| `INSERT`, `DELETE`, `SELECT INTO`, `FOR UPDATE`, sequência | Muda ou trava o banco |
| Função desconhecida, de sistema ou de IA | Pode chamar outro programa, mandar dado para fora ou gerar custo |
| `WITH RECURSIVE` | Pode não terminar |
| Caractere invisível | Esconde o que o texto faz |

Também são recusados `PIVOT`, `AT TIME ZONE`, `FETCH FIRST` (use `LIMIT`) e o comando `TABLE nome`. Comentário não chega ao motor, e o
hint em comentário (`/*+ ... */`) sai junto; no Spark, ele é recusado. Se uma função é sua e só calcula, declare no step: `functions = ("minha_funcao",)`. Essa linha
aparece na revisão do código. A lib confere o nome, não o que a função faz.

Instale o leitor de SQL com `pip install <sua_lib>[step-sql]`. Sem ele, o step não roda.

A proteção não troca a permissão do banco nem limita o tempo e o custo da consulta. Dê ao usuário do pipeline leitura só nas fontes e
escrita só no alvo, e configure o tempo máximo de consulta no banco.
