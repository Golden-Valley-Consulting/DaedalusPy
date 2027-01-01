# Entidades e serviços

A lib de dados é a linguagem de negócio da empresa. Uma **entidade** diz
onde um dado mora no lake, qual é o contrato dele (colunas, tipos, regras) e
quem responde por ele. Um **serviço** encapsula a integração com um sistema
externo (API ou banco). Os pipelines usam os dois.

## Entidades

```bash
daedaluspy create-data Cliente --tier raw --cloud azure \
  --columns id_cliente:int cpf:str nome:str email:str uf:str data_cadastro:date \
  --primary-key id_cliente --domain vendas
```

Gera `<lib>/data/raw/cliente.py` e `<lib>/tests/data/test_cliente.py`. Depois de
preenchido, o exemplo de `examples/vendas/` fica assim:

```python
class Cliente(BaseEntity):
    """Cadastro de clientes do ERP.

    Grava por data (SaveByDate) no container datalake:
        raw/meuerp/cliente/AAAA/MM/AAAA.MM.DD/cliente.csv
        exemplo 2026-12-18: raw/meuerp/cliente/2026/12/2026.12.18/cliente.csv
    """

    class Columns:
        ID_CLIENTE = Column("id_cliente", int, nullable=False)
        CPF = Column(
            "cpf", str, nullable=False, rules=[rules.cpf()],
            personal=Personal(Category.IDENTIFIER, purposes=[Purposes.FATURAMENTO]),
        )
        NOME = Column("nome", str, personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.ATENDIMENTO]))
        UF = Column("uf", str, rules=[rules.regex(r"^[A-Z]{2}$")])
        DATA_CADASTRO = Column("data_cadastro", date)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "meuerp/cliente"
        self.filename = "cliente"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)

        # Contrato e governança
        self.primary_key = (self.Columns.ID_CLIENTE,)
        self.domain = Domains.VENDAS
        self.version = 1
        self.subject_key = self.Columns.CPF
        self.retention = Retention(years=5, after=self.Columns.DATA_CADASTRO)
```

### Configuração explícita

Os atributos do `__init__` dizem tudo o que a entidade faz, sem mágica:
`data_layer`, `path_prefix`, `filename`, `file_handler`, `storage_provider` e
`save_by`. O `save_by` recebe o valor (`SaveByDate(date_reference)`,
`SaveByDatetime(date_reference)`, `SaveBySufix(path_sufix)`, `SaveByFile(date_reference)`, ou `SaveByTable()` para a tabela inteira), nunca lê o relógio
por conta própria. A docstring mostra o caminho real, e o teste gerado trava esse
caminho: se alguém mudar o layout, o teste quebra.

Entidade `SaveByFile` fora do raw precisa de `filename`: veja
[O nome do arquivo de saída](file_by_file.md#o-nome-do-arquivo-de-saída).

### Leitura e escrita

Os métodos dizem como a entidade grava:

- `read_data_by_date()`, `read_data_by_datetime()`, `read_data_by_sufix()`,
  `read_data_by_file(nome)`
- `write_data_by_date(df)`, `write_data_by_datetime(df)`, `write_data_by_sufix(df)`,
  `write_data_by_file(df, nome)`
- Em tabela inteira (`SaveByTable()`): `read_data_by_table()` e `write_data_by_table(df)`
- Fora do raw, o `nome` do `*_by_file` é o nome da saída (`<filename>_<timestamp UTC>.<ext>`,
  o que o `run_results.json` e o `show` mostram); `write_data_by_file` com outro nome levanta
  `OutputNameRequired` e não grava. No raw, é o nome de origem.
- `path_by_date()` e afins devolvem o caminho; `uri_by_date(client)` a URI completa.
- `list_files_by_date()` lista os arquivos da partição.

A leitura devolve um DataFrame do **Polars**. Para usar o pandas, chame `.to_pandas()`. A escrita aceita os dois.

Na escrita, o DataFrame é conformado ao contrato (`conform`) e validado
(`validate`); regra com severidade `error` levanta `ContractError` e nada é
gravado. A `raw` aceita CSV, JSON, XLSX, ZIP, XML, PDF, Parquet e tabela; `clear` e `model`
gravam em Parquet ou em tabela, com as colunas pessoais já mascaradas. Para gravar em Delta, Iceberg,
SQL ou T-SQL, veja [Tabelas](tables.md).

O CSV é lido com vírgula e UTF-8. Para outro formato, diga na entidade. Este é o que o Excel em português exporta:

```python
self.file_handler = HandlerFactory.get_file_handler("csv", separator=";", encoding="cp1252")
```

O `encoding` pode ser `utf-8`, `cp1252` ou `latin-1`. O arquivo é lido e gravado no formato declarado.

Valor que não converte para o tipo da coluna é erro, e nada é gravado. A mensagem diz a coluna, os tipos e
as linhas, nunca o valor. Para ver o dado, use `daedaluspy show` ou `run --until`.

### Contrato

- `Column(nome, tipo, nullable=..., rules=[...], personal=..., references=..., default=...)`.
  Tipos: `str`, `int`, `float`, `bool`, `date`, `datetime`, `Decimal(precisao, escala)`.
- `rules`: `not_null`, `unique`, `ge`, `le`, `between`, `accepted`, `regex`,
  `email`, `cpf` e `identifier` (documento de outro país). Cada regra aceita `severity="error"` ou `"warn"`.
- `@check()` em um método da entidade cria uma regra de tabela
  (ex.: valor líquido não passa do bruto). O método recebe o DataFrame do Polars e devolve as linhas que falham:
  `return df.filter(pl.col("valor_liquido") > pl.col("valor_bruto"))`. Se a regra olha uma linha por vez, declare
  `@check(each_row=True)`: o Spark a confere em cada nó. Regra escrita em pandas pede `@check(engine="pandas")`.
  A regra roda antes da máscara. No `APPEND` e no `MERGE` em arquivo, as linhas que já estavam lá só têm o valor mascarado: com
  `each_row=True` a regra recebe só as linhas novas, abertas. Sem isso ela recebe o alvo inteiro e roda mais de uma vez: com as linhas
  novas abertas e com todas mascaradas, para achar a mesma pessoa em duas linhas (dezenas de vezes, se usa várias colunas de máscaras
  diferentes). A regra de formato (o CPF tem 11 dígitos) pede
  `each_row=True`: sem isso, ela acusa a linha já mascarada. A que procura repetido entre cargas pede a máscara `HMAC`: com `PARTIAL` ou
  `REDACT`, pessoas diferentes podem ficar iguais, e sai só um aviso (o `rules.unique()` recusa).
  Quando linhas já gravadas ficaram com a mesma máscara e a falha está só nelas, numa regra que usa essa coluna, ela fica no relatório
  como alerta, e a carga entra. Se nenhuma máscara se repete entre as gravadas, a mesma falha recusa a carga. O
  `daedaluspy test` lê só o valor mascarado e mostra essa falha com a severidade da regra.
  Não misture formato e repetido no mesmo `@check`. Para cruzar duas colunas pessoais, use `HMAC` nas duas: sem isso, a
  repetição pode passar sem ser vista, e o aviso nem sempre sai. A regra que exige que a pessoa já exista em outra linha, ou que o grupo tenha uma pessoa só, também é recusada, porque o valor aberto não é igual ao
  mascarado. A que usa coluna pessoal de data ou número é recusada com
  erro. Coluna pessoal que vem de outra entidade do lake já chega mascarada ao alvo, e a regra só vê o token.
  Ao ler um arquivo que já está no raw também: ali, só as `rules` da coluna conferem o valor aberto, por exemplo `rules.regex(...)`.
  O resultado sai em `daedaluspy test --select <Entidade> --date AAAA-MM-DD`; o `run` não para por ela. Se a entidade existe em mais de
  uma camada, use o nome que o `daedaluspy ls` mostra, como `corp_data.raw.Cliente`.
- `primary_key`, `version`, `domain`, `freshness` e `classification` completam o contrato.
- Data em texto é lida como `AAAA-MM-DD` (com ou sem hora). Outro formato pede `date_format` na coluna, por exemplo
  `Column("nascimento", date, date_format="%d/%m/%Y")`; sem ele, a leitura para com erro e não adivinha.
- `Entidade.fake(rows, seed)` gera um DataFrame do Polars que respeita tipos e regras de coluna (`engine="pandas"` muda);
  `Entidade.sample()` cria uma instância de exemplo; `describe()` e `schema()`
  expõem o contrato.

### Dado pessoal

Marque a coluna com `personal=Personal(...)`. A leitura pela lib sempre devolve o valor mascarado, e
não existe opção de leitura em claro. Categorias, máscaras, chave e retenção estão em
[Dado pessoal](personal_data.md), e a escolha das leis em [Leis de privacidade](privacy_laws.md).

Coluna que o `Columns` não declara também sai como `***`, com o aviso `UndeclaredColumns`: a lib não
sabe se ela é pessoal. Declare a coluna para ver o valor.

### Dono

`self.domain` aponta o domínio que responde pela entidade. Crie o domínio com `create-domain` e passe
`--domain` no `create-data`. Sem dono, `run` e `build` saem com 3: veja
[Dono da entidade](governance.md#dono-da-entidade).

## Serviços

```bash
daedaluspy create-service Salesforce --type api --models id:int nome:str
daedaluspy create-service Erp --type database
```

Gera em `<lib>/service/<tipo>/<nome>/` (para `create-service Erp`):

- `erp_auth.py`: `ErpAuth`, a credencial. No banco, ela vem de uma config:
  `ErpAuth.from_config(DatabaseConfig(...))`. Veja [Configs das conexões](clouds.md#configs-das-conexões).
- `erp_service.py`: `ErpService`, a classe do serviço. A versão API usa `requests` com
  `timeout` e `raise_for_status()`. A versão banco monta SQL com `psycopg2.sql`
  (identificadores escapados, valores como parâmetros).
- `erp_models.py`: `ErpModel`, a dataclass do modelo.

No pipeline, um serviço entra como fonte com
`Source.service(ErpService.metodo, client=erp, model=ErpModel)`; a dataclass do modelo vira o
schema da fonte. `model` é obrigatório: sem ele o `FlowBuilder` recusa a fonte
(`PipelineConfigError`), porque sem contrato não há como mascarar. A correção da mensagem
cita o modelo que o `create-service` gerou (`model=ErpModel`, em `erp_models.py`). Campo que o serviço devolve
e a dataclass não declara sai como `***`, com o aviso `UndeclaredColumns`.

Veja também: [CLI](cli.md) | [Pipelines](pipeline_system.md) | [Testes](tests.md)
