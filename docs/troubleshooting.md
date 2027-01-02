# Solução de problemas

Todo erro do CLI diz o que falhou, onde, como corrigir e o que não aconteceu. Comece pela
linha `corrigir`. Rode o comando de novo com `--verbose` para ver mais detalhes, e use
`daedaluspy doctor` para conferir o ambiente.

## O Python fecha sem mensagem de erro

O processador não tem AVX2 (em geral, é de antes de 2013), e o Polars padrão precisa dele. Antes de fechar, aparece o
aviso `Missing required CPU features`. Instale a versão compatível:

```console
pip install "polars[rtcompat]"
```

## No primeiro `run`

### `GOV-01 ... sem domínio (dono e steward)`, saída 3

A entidade não tem dono. Vale para o alvo e para cada fonte.

1. Crie o domínio com [`create-domain`](cli.md#create-domain).
2. Entidade nova: passe `--domain <nome>` no `create-data`.
3. Entidade que já existe: importe `Domains` de `<lib>.governance.domains` e troque
   `self.domain = None` por `self.domain = Domains.<NOME>`.

### `SourceNotFound: dado não encontrado em ...`

O arquivo da fonte não existe naquela data. Confira três coisas:

1. **A data.** `--date 2026-12-18` lê só a partição desse dia.
2. **O arquivo.** Com lake local, a mensagem mostra o caminho completo no disco. Para testar sem
   dado real, use `daedaluspy seed <Entidade> --date 2026-12-18`.
3. **Quem grava.** Se outro pipeline produz a fonte, rode-o antes.

Se a falta é esperada, declare `optional=True` na fonte.

### `coluna '...' do contrato não veio no DataFrame`

O último step devolveu um alvo sem uma coluna que a entidade declara. Crie a coluna num step, ou
tire-a do contrato. Para ver o alvo antes de gravar:

```bash
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18 --until CalculaValorLiquido
```

## Dentro de um step

Quando o step lê a `raw`, um serviço ou arquivo a arquivo, o texto da exceção pode ter um valor do dado.
Por isso o erro mostra só o tipo e a linha do `steps.py`. **Rode com `--verbose` para ver o texto no terminal.**

O log dos nós do Spark não passa pela lib, e a tarefa que falha escreve nele o valor que não converteu. Restrinja quem lê o log do
cluster que trata dado pessoal.

| Aparece | Causa comum | O que fazer |
| --- | --- | --- |
| `ColumnNotFoundError`, ou `KeyError` no pandas | Nome de coluna errado, ou coluna que ainda não existe nesse step | A mensagem lista as colunas que existem. Use `Entidade.Columns.<NOME>` no lugar do texto |
| `TypeError` numa conta | Valor `Decimal` com número `float` | Use `Decimal("0.9")`, do módulo `decimal`, no lugar de `0.9` |
| `execute() devolveu DataFrame do pandas, e o motor do config é polars` | O step devolveu o DataFrame de outra biblioteca | Escreva o step em Polars, ou declare `engine=Engine.PANDAS` no `config.py` |
| `execute() devolveu LazyFrame` | Faltou executar a consulta do Polars | Termine o step com `.collect()` |
| `execute() devolveu NoneType` | O `execute()` terminou sem `return` | Devolva o DataFrame no fim do step que o `onde` indica |
| `SchemaError` num `join` (`ValueError` num `merge` do pandas) | Os dois lados têm tipos diferentes, em geral porque o id é pessoal em uma entidade só | Marque a coluna como pessoal nas duas: veja [Máscaras](personal_data.md#máscaras) |
| `join` sem linhas, sem erro | O id é texto (CPF, por exemplo) e é pessoal em uma entidade só | Marque a coluna como pessoal nas duas |
| `UnknownSource` | O step leu uma fonte que não recebeu | Passe a fonte no `__init__` do step e no `flowbuilder.py` |

Valor que não converte para o tipo da coluna (`10,5` numa coluna `decimal`) é problema do arquivo de
origem: corrija o arquivo, não o step. A mensagem diz a coluna e a linha.

## Com Spark

| Aparece | O que fazer |
| --- | --- |
| `DriverCheck: o @check ... recebe o alvo inteiro` | Se a regra olha uma linha por vez, declare `@check(each_row=True)`: veja [Regras no Spark](clouds.md#gravação-direta-dos-nós) |
| `DriverCheck: a sessão do Spark não tem o Delta` | Suba a sessão com o pacote `io.delta:delta-spark` |
| `O Spark não gravou ...` | Dê à identidade do cluster permissão de escrita no container do alvo |
| `ModuleNotFoundError` da sua lib num nó | Instale o wheel da lib no cluster: veja [Nuvens](clouds.md#instalar-a-lib-no-cluster) |

## Em produção

O `main` levanta `PipelineFailed` sem o erro original, porque o texto dele pode ter dado. Para ver a causa no
notebook, use `erro.cause`, ou rode o flow com `VendaClienteFlow(config).cli(["--date", "2026-12-18", "--verbose"])`.
Não grave esse texto em log.

## Colunas com `***`

- **Coluna pessoal:** é o esperado. Os comandos do CLI nunca mostram dado pessoal.
- **Outra coluna:** ela não está no contrato da entidade. Declare-a em `Columns`.

## Dado pessoal no `check`

| Aparece | O que fazer |
| --- | --- |
| `PRIV-01 ... Category.TODO` | Diga a categoria e a finalidade da coluna: veja [Dado pessoal](personal_data.md#passo-a-passo) |
| `PRIV-10 ... nenhuma lei de privacidade declarada` | Declare `laws=(LGPD,)` em `governance/organization.py`: veja [Leis de privacidade](privacy_laws.md) |
| `PRIV-10` numa finalidade | Falta a base de uma das leis da entidade. Acrescente-a em `legal_basis`, ou limite a entidade com `self.laws` |

## Tabelas

| Aparece | O que fazer |
| --- | --- |
| `TableSchemaError` | A tabela tem coluna a mais, de outro tipo, ou não foi criada pela lib. Ajuste a entidade ou a tabela: a lib nunca apaga nem converte coluna |
| `--cloud sql pede --schema` | Passe o schema do banco, ou o namespace do catálogo Iceberg |
| Falta `deltalake`, `pyiceberg`, `sqlalchemy` ou `pyodbc` | Instale o pacote do formato: veja [Tabelas](tables.md#1-instale-o-pacote-do-formato) |

## Chave da máscara

### `MaskKeyMissing`

Defina `DATA_MASK_KEY` com pelo menos 16 caracteres, no dev. Em produção, configure o cofre: veja
[A chave](personal_data.md#a-chave). O `daedaluspy doctor` mostra de onde a chave vem.

### Defini `DATA_MASK_KEY` e ela é ignorada

Fora de dev, a variável não vale. Dev é `DAEDALUS_ENV` igual a `dev`, `ci`, `test` ou `local`, ou
`LAKE_LOCAL_ROOT` definida sem `DAEDALUS_ENV`.

### `MaskKeyRotation`, ou o join entre datas antigas e novas não casa

As partições foram mascaradas com outra chave ou pela versão 2.0. Regrave-as com `backfill`:
veja [Atualização](upgrade.md).

## Testes e ambiente

| Aparece | O que fazer |
| --- | --- |
| `pytest não está instalado` | `pip install pytest` |
| O teste gerado falha depois que escrevi a regra | Ele monta a entrada com as colunas do alvo. Se a regra lê colunas da fonte, monte a entrada com elas: veja [Testes](tests.md) |
| O `doctor` falha por falta de `azure-storage-blob`, com lake local | As entidades declaram Azure. Para trabalhar só com lake local, pode ignorar. Para usar a nuvem, instale `corp_data[azure]` |
| `python -m <pipeline>.main` sai com 2 | É o esperado: o `main` recebe tudo pronto. No dev, use `daedaluspy run` |
| Comando que "não existe" | Confira `daedaluspy --version`. As versões 1.x não têm `check`, `run`, `seed` nem `test` |

## Nuvem

| Aparece | O que fazer |
| --- | --- |
| `StorageClientError` | O cliente é de outra nuvem ou de outro container. Confira o `storage_provider` da entidade |
| `StoragePermissionError` | Falta um papel na identidade. A mensagem diz qual; os papéis mínimos estão em [Nuvens](clouds.md) |
| `SecretConfigError` | Defina `SECRETS_PROVIDER` e a variável do cofre: veja [Segredos](clouds.md#segredos) |

`daedaluspy doctor --connection` testa o acesso de verdade.

## Não achei meu erro

Abra uma [issue](https://github.com/Golden-Valley-Consulting/DaedalusPy/issues) com o comando, a
saída e o `daedaluspy --version`. Antes de colar, tire qualquer dado pessoal ou segredo. Para
vulnerabilidade, siga a [política de segurança](../SECURITY.md).
