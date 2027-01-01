# Governança

A governança é código na lib: donos, finalidades, glossário e políticas ficam ao lado das
entidades, e o `check` confere tudo sem ler dado.

## Dono da entidade

Crie o domínio uma vez e passe o nome dele em cada entidade nova:

```bash
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados de vendas" --steward-contact eng-dados@empresa.com.br --description "Pedidos, faturamento e clientes."
daedaluspy create-data VendaMes --tier model --cloud azure --domain vendas
```

O primeiro comando acrescenta isto a `<lib>/governance/domains.py`, que é seu e pode ser editado:

```python
VENDAS = Domain(
    "vendas",
    description="Pedidos, faturamento e clientes.",
    owner=Role("Gerência comercial", contact="dados-vendas@empresa.com.br"),
    steward=Role("Engenharia de dados de vendas", contact="eng-dados@empresa.com.br"),
)
```

O segundo aponta o domínio na entidade. Numa entidade que já existe, escreva você:

```python
self.domain = Domains.VENDAS
self.certified_by = Domains.VENDAS.steward   # só na camada model
```

Use papéis com caixa de grupo, nunca nomes de pessoas.

| Comando | Sem dono |
| --- | --- |
| `check` | Avisa (`GOV-01` e `GOV-02`) e sai com 0 |
| `run`, `build`, `backfill` e o `main` em produção | Saem com 3 antes de ler qualquer dado |
| `run --until`, `backfill --dry-run` | Só avisam, porque não gravam |

São cobrados o alvo do pipeline e cada fonte que é entidade. Fonte de serviço não tem dono: o
contrato dela é o `model`.

## Glossário

O termo de negócio mora na coluna:

```python
VALOR_LIQUIDO = Column(
    "valor_liquido",
    Decimal(14, 2),
    description="Valor bruto menos desconto",
    term="Valor líquido",
    definition="Valor bruto do item menos o desconto concedido, em reais.",
)
```

O `docs generate` junta os termos na seção "Glossário de negócio" do site.

## Políticas da empresa

Escreva regras próprias em `<lib>/governance/policies.py`. A função recebe a entidade e devolve
a mensagem do problema, ou nada quando está tudo certo:

```python
@policy("ACME-01", severity="error")
def model_tem_frescor(entity):
    if entity.tier == "model" and entity.freshness is None:
        return "entidade model sem freshness"
```

O `check` roda essas políticas junto com as nativas. Se a função levantar uma exceção, isso
vira um achado de erro.

## Políticas nativas

O `check` sai com 3 quando há erro. Com `--warn-error`, aviso também conta como erro.

### Projeto e pipeline

| Código | Severidade | Confere |
| --- | --- | --- |
| `DPY001` | erro | Arquivos base da lib e dos pipelines existem e estão como o DaedalusPy os gerou. Versão antiga ou sem carimbo é aviso |
| `DPY002` | erro | Toda entidade importa e passa na validação da declaração |
| `DPY003` | erro | Arquivo da entidade em snake_case e classe em PascalCase |
| `DPY004` | aviso | Entidade declara `save_by` e `Columns` tipadas |
| `DPY005` | aviso | A docstring da entidade mostra o caminho que ela grava de verdade |
| `DPY006` | erro | `config.py` e `flowbuilder.py` importam e passam na validação |
| `DPY007` | aviso | A pasta do pipeline tem o mesmo nome do `name` do config |
| `DPY008` | aviso | Todo step de `steps.py` está no `FlowBuilder` |
| `DPY009` | aviso | `execute()` tem até 20 linhas |
| `DPY010` | erro | O grafo de entidades e pipelines não tem ciclo |
| `DPY011` | erro | Cada entidade é gravada por um pipeline só |
| `DPY012` | aviso | Toda pasta do projeto pôde ser lida |

### Governança e glossário

| Código | Severidade | Confere |
| --- | --- | --- |
| `GOV-01` | aviso; o `run` sai com 3 | Entidade tem domínio, com dono e steward |
| `GOV-02` | aviso; o `run` sai com 3 | Entidade `model` declara `certified_by` |
| `GOV-03` | erro | Só pipeline `clear` lê `raw` |
| `GOV-04` | aviso | Coluna de `clear` e `model` tem `description` |
| `GOV-05` | aviso | Entidade `clear` e `model` tem `freshness` |
| `GOV-06` | aviso | Não há outra entidade com nome ou colunas muito parecidas |
| `GLO-01` | aviso | Entidade de `clear` e `model` tem docstring, e cada coluna tem `term` |
| `GLO-02` | erro | O mesmo termo tem uma definição só |
| `GLO-03` | erro | Todo termo tem definição, e toda definição tem termo |

### Privacidade

As regras valem para as leis que a empresa declara: veja [Leis de privacidade](privacy_laws.md).

| Código | Severidade | Confere |
| --- | --- | --- |
| `PRIV-01` | erro | Coluna pessoal tem categoria e finalidade |
| `PRIV-02` | erro | Consentimento tem `ConsentRef`; legítimo interesse tem teste de balanceamento; venda ou compartilhamento (CCPA) tem `opt_out` |
| `PRIV-03` | erro | Dado sensível usa só base que a lei aceita para ele |
| `PRIV-04` | erro | Dado de crianças e adolescentes declara `best_interest`, quando a lei trata deles |
| `PRIV-05` | erro | Entidade com dado pessoal declara `subject_key`, e id pessoal é pessoal em toda entidade que aponta para ele |
| `PRIV-06` | erro | Entidade com dado pessoal declara `retention` |
| `PRIV-07` | erro | Nenhum código lê o lake por fora da entidade |
| `PRIV-08` | erro | Finalidade e marca `personal` seguem na linhagem |
| `PRIV-09` | erro | Não há CPF, e-mail, telefone ou documento declarado com `rules.identifier` real em código, notebooks e exemplos. Documento sem `valid=` é só aviso. A caixa de grupo declarada em `governance/` não conta |
| `PRIV-10` | erro | A empresa declara as leis, e toda finalidade tem base em cada lei da entidade |

Em `PRIV-07` e `PRIV-09`, arquivo que não pôde ser lido vira aviso "não conferido".

## Frescor

```python
from corp_data.governance import Freshness

# no __init__ da entidade
self.freshness = Freshness(warn_after_hours=26, error_after_hours=48)
```

```bash
daedaluspy freshness --select tier:clear
```

Mede a idade da partição mais recente e sai com 4 se alguma venceu. Lê só metadado.

## Auditar a nuvem

O `check` olha o código. O `audit cloud` abre cada container, banco e catálogo em que as entidades moram e diz, por
entidade, se o que está lá é o que o código declara:

```bash
daedaluspy audit cloud
```

```text
corp_data.raw.Cliente         conforme
corp_data.clear.VendaCliente  não conforme  (1 erro(s), 0 aviso(s))
corp_data.model.Receita       não verificado
```

- **conforme**: nenhum erro. **não conforme**: algum erro. **não verificado**: não deu para abrir, ler ou terminar. O que
  não foi lido nunca conta como conforme.
- Um container sem acesso não para os outros: vira `CLOUD-01` e a auditoria segue.
- Sai com 3 quando há erro ou entidade não verificada, e grava `.daedaluspy/audit_cloud.json`.

Ele faz tudo que o [`audit lake`](#auditar-o-lake) faz, e mais:

| Código | Severidade | O que achou |
| --- | --- | --- |
| `CLOUD-01` | erro | Container, banco ou catálogo que não abre ou não lista |
| `CLOUD-02` | aviso | Arquivo fora de `raw/`, `clear/` e `model/` |
| `CLOUD-03` | aviso | Tabela, no schema das entidades, que nenhuma entidade declara |
| `CLOUD-04` | erro | Valor pessoal sem a forma da máscara, no clear ou no model |
| `CLOUD-05` | aviso | Descrição ou marca de dado pessoal do catálogo diferente do código |
| `CLOUD-06` | aviso | Lib de antes desta versão: tabela sem entidade e catálogo não conferidos |

O `CLOUD-04` lê os valores, e só das colunas pessoais do clear e do model, em Parquet e em tabela. Eles passam pela memória
de quem roda; só a contagem sai. Isso custa leitura: numa base grande, use `--select`, `--prefix` ou `--max-files`, ou
`--metadata-only` para não ler valor nenhum. O que `--max-files` deixou de fora sai "não verificado".

A identidade precisa só de leitura e listagem. Com `--publish`, também de gravação em `_control/audit/`: o resultado de cada
container fica nele mesmo, com a data, o commit e as versões, como trilha de auditoria.

### Rodar sozinho, na nuvem

A auditoria roda onde o código do projeto está: no CI, num job ou num notebook. No GitHub Actions, todo dia, com a
identidade federada do Azure (sem segredo guardado):

```yaml
on:
  schedule: [{cron: "0 9 * * *"}]
permissions: {id-token: write, contents: read}
jobs:
  audit:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: azure/login@v2
        with: {client-id: "${{ vars.AZURE_CLIENT_ID }}", tenant-id: "${{ vars.AZURE_TENANT_ID }}", subscription-id: "${{ vars.AZURE_SUBSCRIPTION_ID }}"}
      - run: pip install daedaluspy -e "./corp_data[azure]"
      - run: daedaluspy audit cloud --publish
        env: {AZURE_STORAGE_ACCOUNT_NAME: corplake, SECRETS_PROVIDER: keyvault, AZURE_KEY_VAULT_URL: "https://cofre-dados.vault.azure.net/"}
```

O job fica vermelho (saída 3) no dia em que a nuvem deixar de bater com o código. As variáveis de cada nuvem estão em
[Nuvens](clouds.md). Sem a chave da máscara, a auditoria confere só a forma dos tokens.

## Auditar o lake

O `audit lake` é a versão barata: compara os arquivos e as tabelas com o código só pelo metadado, sem ler valor do
contrato e sem gravar.

```bash
daedaluspy audit lake --prefix clear/venda_cliente
```

| Código | Severidade | O que achou |
| --- | --- | --- |
| `LAKE-01` | aviso | Entidade sem partição, ou com a última velha demais |
| `LAKE-02` | erro | Arquivo que nenhuma entidade grava (órfão) |
| `LAKE-03` | erro | Coluna faltando, sobrando ou com outro tipo |
| `LAKE-04` | aviso | Dado além do prazo de retenção, ou regravado depois dela |
| `LAKE-05` | erro | Coluna pessoal sem o marcador de máscara: gravada sem a lib |
| `LAKE-06` | aviso | Tokens de chaves diferentes na mesma entidade, ou de uma chave que não é a atual |
| `LAKE-07` | aviso | Token no formato da 2.0, ou sem identificador da chave |
| `LAKE-08` | aviso | Formato que não dá para conferir só por metadado, como a máscara dos valores de uma tabela |
| `LAKE-09` | aviso | Auditoria parcial: chegou ao `--max-files` |
| `LAKE-10` | erro | Coluna marcada como mascarada, mas com valor fora da forma da máscara |
| `LAKE-11` | erro | Coluna marcada como mascarada, sem estatística para conferir |
| `LAKE-12` | erro | CPF, e-mail ou telefone no nome de um arquivo fora do raw |
| `LAKE-13` | erro | Saída arquivo a arquivo com nome fora do padrão |
| `LAKE-14` | erro | Arquivo ou tabela que não dá para ler, ou linha de tabela sem valor na coluna de partição; a auditoria segue nos outros |
| `LAKE-15` | erro ou aviso | Parte do Spark que a lista `_partes.json` cita e não existe (erro), ou que sobrou fora dela (aviso) |

- Sai com 3 quando há erro, e grava `.daedaluspy/audit_lake.json`.
- Nomes de arquivo que podem ter dado pessoal aparecem como `pasta/***.<ext>`.
- Com a chave da máscara disponível, confere também se o token é dela. Sem a chave, confere só a forma.
- A conferência do `LAKE-10` usa o menor e o maior valor da coluna. Em colunas `PARTIAL`, um valor
  aberto que fique entre os dois não aparece; o `audit cloud` confere todos. A leitura pela lib mascara de qualquer jeito.
- `--prefix` que não acha nada sai com 2.

O custo de leitura em cada nuvem está em [Contrato de storage](storage_contract.md#auditoria-do-lake-na-nuvem).

## Nota de qualidade

```bash
daedaluspy governance quality
```

Dá uma nota de 0 a 100 a cada entidade, com as regras que já rodaram no `run`, no `build` e no `test`. Não lê o lake.

1. Cada regra vale a parte das linhas que passaram: 100 linhas com 5 falhas valem 95.
2. A nota da dimensão é a média das regras dela.
3. A nota da entidade é a média das dimensões que têm regra.

| Dimensão | De onde vem |
| --- | --- |
| Completude | `not_null`, chave preenchida, coluna ausente, `min_rows` |
| Unicidade | `unique` e a chave primária |
| Validade | Tipo, faixa, lista de valores, formato, CPF e e-mail |
| Consistência | Os métodos `@check` da entidade |
| Atualidade | O último `daedaluspy freshness`: em dia 100, aviso 50, atrasado 0 |

Dimensão sem regra não entra na conta. Regra obrigatória que falha **reprova** a entidade, com qualquer nota. Com `--min 95`, o
comando sai com 3 se alguma entidade ficar abaixo, reprovada ou sem medição.

## Monitor

```bash
daedaluspy monitor
```

Abre em `http://127.0.0.1:8090` a página que a TI usa para governar os dados. Ela confere os resultados a cada 15 segundos.

Cada tela tem os gráficos em cima e a lista embaixo. Clique num gráfico para filtrar a lista; clique de novo para soltar.
O ambiente, o domínio, a nuvem e o período, no alto, valem para a tela inteira.

| Tela | O que mostra |
| --- | --- |
| Visão geral | O que pede ação, de quem é e o comando que resolve |
| Governança | Os indicadores por área e por domínio, contra a meta |
| Ambientes | Os ambientes e as nuvens lado a lado |
| Execuções | Cada pipeline por data do dado, com o erro, a duração e as linhas |
| Qualidade | A nota de cada entidade por dimensão e a idade do dado |
| Catálogo | Entidades, colunas, donos e glossário, com busca |
| Linhagem | De onde o dado vem e para onde vai |
| Privacidade | Dado pessoal, incidentes, relatórios de impacto, eliminações e guarda |
| Conformidade | O resultado do `check` e das auditorias, e a data de cada medição |

- Uma falha fica na lista até a **mesma data** ser refeita. O sucesso do dia seguinte não a esconde.
- A qualidade é medida em toda entidade de tabela, inclusive a bruta. Arquivo JSON, XML, PDF ou ZIP não tem coluna para medir.
- O monitor não roda pipeline nem altera o lake.
- Não mostra quem tem acesso a cada storage.
- **Não tem senha.** Por padrão só abre no próprio computador. Com `--host 0.0.0.0`, quem alcança a porta vê a página, e o
  botão de atualizar some; ponha atrás do login da empresa.

### Como os dados chegam

1. **Medir.** Cada ambiente mede a si mesmo, com a própria identidade: as execuções gravadas no lake, a atualização, a qualidade
   da partição nova, a nuvem contra o código e os prazos de guarda.
2. **Publicar.** Só os resultados vão para um lugar comum. Nenhuma linha do lake nem exemplo de valor é enviado.
3. **Mostrar.** O monitor busca os ambientes nesse lugar. Ele precisa de leitura só ali, e não em cada lake.

### Cadastrar o lugar na nuvem

Abra `daedaluspy monitor` e clique em **Fonte**. Escolha a nuvem, preencha os campos, clique em **Testar** e depois em **Salvar e
usar**. O lugar pode ficar numa nuvem diferente da do lake.

| Nuvem | Campos | Quem abre o monitor | O job de cada ambiente |
| --- | --- | --- | --- |
| `azure` | `account`, `container` | Storage Blob Data Reader | Storage Blob Data Contributor |
| `onelake` | `workspace`, `lakehouse` | Viewer no workspace, com acesso ao item | Contributor no workspace |
| `aws` | `region`, `bucket` | `s3:ListBucket` e `s3:GetObject` | os mesmos e `s3:PutObject` |
| `google` | `project`, `bucket` | Storage Object Viewer | Storage Object User |
| `databricks` | `host`, `volume` | READ VOLUME | READ VOLUME e WRITE VOLUME |
| `snowflake` | `account`, `stage` | READ no stage | READ e WRITE no stage |

O cadastro fica em `monitor_source.json`, na raiz do projeto. Ele não tem segredo: envie para o git, e todos os ambientes usam o
mesmo. Também dá para escrever o arquivo à mão:

```json
{"cloud": "azure", "account": "corplake", "container": "governanca", "folder": "monitor", "every": 15}
```

`folder` e `every` são opcionais. `every` é o intervalo da busca, em minutos. Quem entra na nuvem é a identidade de quem roda: a
gerenciada, no job; a do seu login (`az login`, por exemplo), no seu computador.

No agendador de cada ambiente, depois dos pipelines:

```bash
daedaluspy monitor --collect --publish --env prod
```

Não precisa ser a máquina que rodou os pipelines: veja a seção seguinte.

Na máquina da TI:

```bash
daedaluspy monitor
```

Com o cadastro, o monitor nunca mostra os dados do computador. Se a nuvem não responde, a página avisa e mantém a última cópia que
buscou. Com `LAKE_LOCAL_ROOT` definida, `--publish` recusa: resultado de lake simulado não vai para o lugar de verdade.

Para usar outro lugar só uma vez, passe uma pasta ou `<nuvem>:<container>/<pasta>` em `--from` ou `--publish`. Nesse caso a conta é
a do ambiente que roda.

O botão **Atualizar** faz o mesmo na hora, e **Automático** escolhe o intervalo, de 5 minutos a um dia. Com um lugar cadastrado,
eles buscam o que foi publicado. Sem ele, medem o ambiente deste computador.

> Medir lê o lake: numa nuvem paga, isso gera leitura cobrada. A qualidade só é relida quando há partição nova ou regravada. No
> automático, a auditoria da nuvem e a guarda são medidas uma vez por dia.

### Lib, pipelines e monitor em repositórios separados

É o caso comum em Databricks, Synapse e funções serverless. O pipeline roda só com o wheel da lib, sem o DaedalusPy, e o disco
some no fim. O que liga os três é o lake:

| Repositório | O que tem | Depende de |
| --- | --- | --- |
| Lib corporativa | Entidades, contratos, donos e máscaras | Nada do DaedalusPy |
| Pipelines, um por time | Os steps e o job | O wheel da lib |
| Governança | `monitor_source.json` e a cópia dos outros dois | O DaedalusPy |

**No job do pipeline**, passe um logger que grava no lake, na pasta `logs/<nome do pipeline>`:

```python
logger = Logger([StorageDestination(VendaCliente.sample().storage_provider, lake, prefix="logs/vendas_venda_cliente_clear")])
main(data, lake=lake, mask_key=mask_key, logger=logger)
```

Cada execução fica registrada ali, também quando falha.

**No job de governança**, coloque o código da lib e dos pipelines lado a lado e rode o comando da raiz:

```text
governanca/
  monitor_source.json
  repo-lib/corp_data/
  repo-vendas/vendas_venda_cliente_clear/
  repo-fiscal/fiscal_item_nota_fiscal_clear/
```

- O `--collect` lê `logs/<pipeline>/` no lake do alvo e das fontes. Na primeira vez, busca os últimos 90 dias; depois, só o que é
  novo. São no máximo 90 execuções por pipeline a cada leitura.
- O job pode ser descartável: a data da última leitura vai junto com a publicação.
- Só a lib instalada não basta para o monitor. Ele precisa do código dela, para apontar o arquivo e a linha.
- No Databricks, rode a coleta num job de lá: a tabela do Unity Catalog é lida pelo Spark do próprio job, sem SQL warehouse. Para publicar
  no Azure sem senha, crie um volume externo do Unity Catalog sobre o container do cadastro e passe-o em `--publish`, como
  `databricks:main.governanca.externo/monitor`.
- Pipeline que grava só em banco ou catálogo tem o registro lido no lake das fontes. Se nenhuma fonte é arquivo, a execução não
  aparece.

### Metas e cores

A cor vem da meta, e não do gosto: verde atingiu a **meta**, âmbar está entre a meta e a **tolerância**, vermelho está abaixo da
tolerância e cinza não foi medido. O azul mostra quantidade. O amarelo da marca marca o que você escolheu.

As áreas seguem o DAMA-DMBOK, com a privacidade à parte. O DAMA-DMBOK não fixa números: estas metas são o padrão do DaedalusPy.

| Indicador | Área | O que conta | Meta (%) | Tolerância (%) |
| --- | --- | --- | --- | --- |
| `dono` | Governança de dados | Dono definido: entidades com um papel responsável | 100 | 90 |
| `steward` | Governança de dados | Steward definido: entidades com quem cuida do dia a dia | 90 | 70 |
| `dominio` | Arquitetura de dados | Domínio definido: entidades ligadas a um domínio de negócio | 100 | 90 |
| `origem` | Arquitetura de dados | Origem conhecida: entidades tratadas e de modelo com o pipeline que as grava | 100 | 90 |
| `chave` | Modelagem e desenho | Chave primária: entidades de tabela com chave primária declarada | 95 | 80 |
| `regras` | Modelagem e desenho | Regra de contrato: entidades de tabela com pelo menos uma regra em coluna | 90 | 70 |
| `carga` | Armazenamento e operações | Carga sem falha aberta: pipelines que já rodaram e não têm data por refazer | 100 | 95 |
| `prazo` | Armazenamento e operações | Dado no prazo: entidades com prazo de atualização medidas dentro dele | 95 | 85 |
| `classificacao` | Segurança de dados | Classificação definida: entidades com o nível de sigilo declarado | 100 | 90 |
| `nuvem` | Segurança de dados | Nuvem conforme: entidades auditadas em que a nuvem é igual ao código | 100 | 95 |
| `ligacoes` | Integração e interoperabilidade | Entrada e saída declaradas: pipelines com fontes e destino no código | 100 | 90 |
| `descricao` | Metadados | Entidade descrita: entidades com descrição de negócio | 100 | 90 |
| `colunas` | Metadados | Colunas descritas: entidades de tabela com todas as colunas descritas | 90 | 70 |
| `termos` | Metadados | Ligada ao glossário: entidades de tabela com alguma coluna ligada a um termo de negócio | 80 | 50 |
| `medida` | Qualidade de dados | Qualidade medida: entidades de tabela com nota de qualidade | 95 | 80 |
| `aprovada` | Qualidade de dados | Aprovada no contrato: entidades medidas sem regra obrigatória quebrada | 95 | 85 |
| `base_legal` | Privacidade | Base legal: entidades com dado pessoal e base legal declarada | 100 | 90 |
| `finalidade` | Privacidade | Finalidade: entidades com dado pessoal e finalidade declarada | 100 | 90 |
| `guarda` | Privacidade | Prazo de guarda: entidades com dado pessoal e prazo de guarda | 100 | 90 |
| `nota` | Qualidade de dados | Nota de qualidade: nota média das regras, por dimensão | 95 | 85 |

Para mudar, crie `monitor_targets.json` na raiz do projeto, com a meta e a tolerância:

```json
{"dono": [100, 90], "nota": [98, 90]}
```

O que o monitor não mede aparece como não medido, com o motivo: documentos e conteúdo, dados mestres e de referência, e BI. A
**acurácia** também fica de fora, porque exige comparar o dado com uma fonte de verdade.

### Publicar a página ou avisar

```bash
daedaluspy monitor --output ./monitor
daedaluspy monitor --check
```

O primeiro grava um retrato, que não se atualiza. O segundo sai com 3 se há problema crítico. Os dois usam o lugar cadastrado, se houver.

## Relatório do comitê

```bash
daedaluspy governance report
```

Gera uma página em `.daedaluspy/committee/` para a reunião: o que precisa de decisão, a situação de cada domínio e a nota de cada
entidade. Junta o `check`, a nota de qualidade, o último `audit lake`, os incidentes e os relatórios de impacto.

Para mostrar a evolução, exporte a cada reunião e passe a pasta em `--history`:

```bash
daedaluspy governance export --to ./gov
daedaluspy governance report --history ./gov
```

A comparação usa o último export anterior à data do relatório. Para o PDF, abra a página no navegador e imprima.

## Contrato no padrão ODCS

```bash
daedaluspy governance contract
```

Escreve o contrato de cada entidade em `contracts/<lib>/<camada>/<entidade>.odcs.yaml`, no
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/) 3.1.0. Outras ferramentas de catálogo e
qualidade leem esse formato. Ele leva colunas, tipos, chaves, referências, regras, dono, prazo de guarda e a marca de dado pessoal.

O código continua sendo a fonte: não edite o YAML. Versione a pasta e ponha `daedaluspy governance contract --check` no CI. Ele sai
com 3 se o contrato ficou atrás do código, e a mudança aparece no diff do PR.

Regra que o padrão não conhece, como CPF e `@check`, sai como `custom`. O contrato não tem a conta nem o host do banco, porque eles
não estão no código.

## Exportar para um painel

```bash
daedaluspy governance export --to ./gov
```

Grava nove tabelas em Parquet, em `<tabela>/snapshot_date=<data>/`. Com
`--to lake:<container>/<prefixo>`, grava no lake.

| Tabela | Conteúdo |
| --- | --- |
| `gov_entity`, `gov_column` | O catálogo |
| `gov_lineage` | O grafo do projeto |
| `gov_policy_finding` | Os achados do `check` |
| `gov_run`, `gov_quality` | As execuções e as regras do dado gravado |
| `gov_quality_score` | A [nota de qualidade](#nota-de-qualidade) de cada entidade e dimensão |
| `gov_drift` | Os achados do `audit lake`: rode-o antes |
| `gov_glossary` | O glossário |

Exportar de novo no mesmo dia sobrescreve.

Veja também: [Dado pessoal](personal_data.md) | [Leis de privacidade](privacy_laws.md) | [CLI](cli.md)
