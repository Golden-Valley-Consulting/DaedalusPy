# Dado pessoal

Marque a coluna como dado pessoal e a lib faz o resto: toda leitura devolve o valor
mascarado, na lib e no pipeline. Não existe opção para ler aberto.

Este guia usa a LGPD. Para GDPR, CCPA ou outra lei, os passos são os mesmos: veja
[Leis de privacidade](privacy_laws.md).

> Isto é desenho técnico, não parecer jurídico. Leis, bases legais, finalidades e prazos são
> validados pelo encarregado (DPO).

## Passo a passo

Você precisa de uma lib com o domínio `vendas`: são os dois primeiros comandos dos
[Primeiros passos](getting_started.md).

### 1. Crie a entidade

```bash
daedaluspy create-data Cliente --tier raw --cloud azure --domain vendas --columns id_cliente:int,cpf:str,nome:str,email:str,data_cadastro:date --primary-key id_cliente
```

O gerador reconhece nomes comuns de dado pessoal (`cpf`, `nome`, `email`, `telefone`,
`endereco`, `nascimento`, `ssn`, `nif`, `passport`) e marca a coluna com `Personal(Category.TODO)`. O `check` sai com
erro até você completar os passos abaixo. Coluna pessoal com outro nome não é reconhecida: marque à mão.

### 2. Diga qual lei a empresa segue

Uma vez por empresa, em `corp_data/governance/organization.py`:

<!-- doc-test: diff corp_data/governance/organization.py -->
```diff
     """A empresa que trata os dados."""
 
-    ORGANIZATION: Optional[Organization] = None
+    ORGANIZATION: Optional[Organization] = Organization(
+        "Empresa Exemplo Ltda.",
+        tax_id="00.000.000/0001-00",
+        country="BR",
+        laws=(LGPD,),
+        dpo=Role("Encarregado de dados (DPO)", contact="dpo@empresa.com.br"),
+        contact=Role("Atendimento ao titular", contact="privacidade@empresa.com.br"),
+    )
```

Nenhuma lei vale por padrão. Sem `laws`, o `check` reprova toda entidade com dado pessoal (`PRIV-10`).

### 3. Declare a finalidade

Em `corp_data/governance/purposes.py`:

<!-- doc-test: diff corp_data/governance/purposes.py -->
```diff
 class Purposes:
     """Registro único de finalidades da empresa."""
+
+    FATURAMENTO = Purpose("Emitir nota fiscal e cobrar o cliente", legal_basis=LGPD.CONTRATO)
```

### 4. Complete a entidade

Em `corp_data/data/raw/cliente.py`, diga a categoria e a finalidade de cada coluna, quem é o
titular e por quanto tempo guardar:

<!-- doc-test: diff corp_data/data/raw/cliente.py -->
```diff
     SaveByDate,
+    rules,
 )
-from corp_data.governance import Category, Personal
+from corp_data.governance import Category, Personal, Retention, Subjects
 from corp_data.governance.domains import Domains
+from corp_data.governance.purposes import Purposes
```

<!-- doc-test: diff corp_data/data/raw/cliente.py -->
```diff
-        # Privacidade: troque Category.TODO pela categoria certa e declare purposes=[...]
         ID_CLIENTE = Column("id_cliente", int, nullable=False)
-        CPF = Column("cpf", str, personal=Personal(Category.TODO))
-        NOME = Column("nome", str, personal=Personal(Category.TODO))
-        EMAIL = Column("email", str, personal=Personal(Category.TODO))
+        CPF = Column("cpf", str, rules=[rules.cpf()], personal=Personal(Category.IDENTIFIER, purposes=[Purposes.FATURAMENTO]))
+        NOME = Column("nome", str, personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO]))
+        EMAIL = Column("email", str, personal=Personal(Category.CONTACT, purposes=[Purposes.FATURAMENTO]))
```

<!-- doc-test: diff corp_data/data/raw/cliente.py -->
```diff
         self.subject_key = self.Columns.CPF
-        self.retention = None  # prazo de guarda, ex.: Retention(years=5, after=self.Columns.<DATA>)
+        self.subjects = Subjects.CUSTOMERS
+        self.retention = Retention(years=5, after=self.Columns.DATA_CADASTRO)
```

### 5. Defina a chave da máscara e confira

```bash
export DATA_MASK_KEY=uma-chave-de-dev-com-mais-de-16
daedaluspy check
```

O `check` termina com `0 erro(s)`. A chave precisa de pelo menos 16 caracteres. Sem ela, ler uma
coluna mascarada por HMAC falha com `MaskKeyMissing`. Em produção, a chave vem do cofre: veja
[A chave](#a-chave).

### 6. Veja a máscara

```bash
export LAKE_LOCAL_ROOT=./lake
daedaluspy seed Cliente --date 2026-12-18
daedaluspy show Cliente --date 2026-12-18
```

O `show` esconde todo valor pessoal com `***`. Na leitura pela lib, `cpf`, `nome` e `email` saem como
token (`h1:...`), que ainda serve para join e contagem.

### Entidade sem CPF

O titular pode ser achado por um id. Na entidade dona do id, marque o id como pessoal e aponte o
`subject_key` para ele. Nas outras entidades que têm dado pessoal, marque a coluna do id do mesmo jeito:

```python
    # em Cliente
    ID_CLIENTE = Column("id_cliente", int, personal=Personal(Category.IDENTIFIER, purposes=[Purposes.FATURAMENTO]))

        # no __init__
        self.subject_key = self.Columns.ID_CLIENTE
```

Há outra forma, quando `Cliente` tem o CPF e o id não é marcado como pessoal em nenhuma entidade: nas
outras, declare de quem é o id com `references=Cliente.Columns.ID_CLIENTE`. Não misture as duas. Id
pessoal numa entidade e aberto em outra é erro no `check` (`PRIV-05`), porque a busca do titular não acharia as linhas.

### Dado de crianças e adolescentes

Declare quem são os titulares e como o tratamento protege o menor. Sem isso, o `check` acusa `PRIV-04`:

```python
from corp_data.governance import Subjects

        # no __init__
        self.subjects = (Subjects.STUDENTS, Subjects.MINORS)
        self.best_interest = "Só o necessário para a matrícula; revisado pelo encarregado"
```

## Categorias

| Categoria | Exemplos |
| --- | --- |
| `IDENTIFIER` | CPF, RG, matrícula |
| `GOVERNMENT_ID`, `ACCOUNT_ACCESS` | Passaporte ou SSN; conta ou cartão com senha |
| `IDENTIFICATION` | Nome |
| `CONTACT` | E-mail, telefone, endereço |
| `FINANCIAL`, `BEHAVIORAL` | Renda, hábitos |
| `LOCATION`, `PRECISE_LOCATION` | Cidade; coordenada do aparelho |
| `COMMUNICATIONS`, `CITIZENSHIP`, `NEURAL` | Conteúdo de mensagem, situação migratória, atividade cerebral |
| `SENSITIVE_*` | Dado sensível: saúde, biometria, genética, raça, religião, política, sindicato, vida sexual |

Toda coluna `SENSITIVE_*` sai com `REDACT`. Outras categorias dependem da lei: a CCPA trata
`GOVERNMENT_ID` como sensível, e a LGPD não. Basta uma das leis da finalidade considerar a coluna
sensível para ela sair com `REDACT`.

## Máscaras

| Máscara | O que sai | Quando usar |
| --- | --- | --- |
| `HMAC` (padrão) | Um token fixo por valor | Join e contagem continuam funcionando |
| `PARTIAL` | Parte do valor real: `***.456.789-**` no CPF, `m***@empresa.com.br` no e-mail | Conferência visual |
| `REDACT` (padrão do dado sensível) | `***` | O valor não é necessário |

Para trocar o padrão, importe `Mask` de `corp_data.governance`:
`Personal(Category.CONTACT, purposes=[...], mask=Mask.PARTIAL)`. Dado sensível não aceita `PARTIAL`, e a
coluna do `subject_key` precisa ser `HMAC`, senão o titular não é achado.

O que saber sobre a máscara:

- **Join pede a marca nos dois lados.** Se `id_cliente` é pessoal em `Cliente`, marque também a coluna
  `cliente_id` das entidades que fazem join com ela. Só um lado mascarado não
  casa: com id numérico o `merge` falha, e com texto (CPF) ele devolve zero linhas, sem erro.
- **O raw guarda o dado aberto.** A máscara age na leitura pela lib. Quem tem acesso direto ao
  storage lê o valor real, então restrinja o acesso ao raw à identidade da ingestão.
- **HMAC é pseudonimização, não anonimização.** Quem tem a chave consegue confirmar um valor.
- **Coluna não declarada sai `***`.** A lib não sabe se é dado pessoal, então esconde e avisa
  com `UndeclaredColumns`. Declare a coluna para ver o valor.
- **A lib confere cada valor.** Um arquivo que diz já estar mascarado não basta: em toda leitura e
  gravação, o que estiver aberto é mascarado.
- **O token começa com `h1:`** e traz um verificador da chave. Token de outra chave, ou no formato
  da 2.0, é mascarado de novo. Veja [Atualização](upgrade.md).

## A chave

A chave chega por parâmetro, montada pelo `MaskConfig`. Quem escreve o pipeline não precisa
saber o nome do segredo. Escolha uma das três formas:

```python
from corp_data.config.config import EnvSource, MaskConfig

mask_key = MaskConfig(env_source=EnvSource.VAULT, secret_provider=cofre).mask_key()   # produção
mask_key = MaskConfig(env_source=EnvSource.SPARK, spark_session=spark).mask_key()     # variável do Spark
mask_key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=".env").mask_key()   # dev e testes
```

O `cofre` é o `SecretProvider` da sua nuvem ([Segredos](clouds.md#segredos)) e o `spark` é a sessão do notebook. A
chave entra em toda leitura e gravação, junto com a conexão do [lake](clouds.md#provedores):

```python
Cliente(date_reference).read_data_by_date(lake, mask_key)
```

O `EnvSource.DOTENV` precisa do pacote `python-dotenv`. No CLI, a variável `DATA_MASK_KEY` só
vale em dev e CI (`DAEDALUS_ENV=dev|ci|test|local`, ou `LAKE_LOCAL_ROOT` definida sem
`DAEDALUS_ENV`). Fora disso, configure o cofre em `SECRETS_PROVIDER`: veja
[Segredos](clouds.md#segredos).

## Registro das operações (ROPA)

```bash
daedaluspy privacy ropa
```

Gera a partir do código o registro que a LGPD (art. 37) e a GDPR (Art. 30) pedem, em HTML, Parquet e
JSON, em `.daedaluspy/ropa/`. Com mais de uma lei, traz uma linha por lei. Sai `INCOMPLETO`, com
código 3, enquanto faltar algo, e lista o que falta. Ele precisa de:

- `Company.ORGANIZATION` em `governance/organization.py` (a empresa, as leis e o encarregado);
- `self.subjects` na entidade (as categorias de titulares);
- `country=` em cada `Recipient(...)` das finalidades (o país de quem recebe o dado);
- o domínio da entidade, com dono;
- qualquer erro `PRIV-*` do `check`.

## Achar um titular

<!-- doc-test: exemplo precisa do CPF do titular -->
```bash
printf '%s' "$CPF" | daedaluspy privacy subject --from 2026-01-01 --to 2026-12-31
```

Mostra em quais entidades, colunas e partições o titular aparece, sem exibir valor nem token.

- O identificador entra **só pelo stdin**. Passado como argumento, ele é recusado e não é ecoado.
- Ele é validado antes da busca: CPF com dígito verificador, e-mail no formato certo, o formato do
  `rules.identifier` da coluna, ou texto livre para chaves como matrícula. Identificador inválido sai com 2 e nada é pesquisado.
- Pelo menos uma entidade precisa ter o `subject_key` daquele tipo. Se nenhuma tem um e-mail como chave, a
  busca por e-mail é recusada com 2. Havendo uma, as outras são pesquisadas também nas colunas
  pessoais do mesmo tipo.
- Busca incompleta sai com 1. "Titular não encontrado" só aparece quando tudo foi lido.
- `--no-data` responde só pelo código, sem ler o lake.

## Eliminar um titular

<!-- doc-test: exemplo precisa do CPF do titular -->
```bash
printf '%s' "$CPF" | daedaluspy privacy erase                                    # mostra o plano
printf '%s' "$CPF" | daedaluspy privacy erase --apply --request SAC-2026-0142    # executa
```

> `--apply` não tem volta. Leia o plano antes, e rode fora da janela de carga.

Atende ao pedido de eliminação (LGPD, art. 18, VI; GDPR, Art. 17). Ele acha o titular como o `privacy subject` e tira só as
linhas dele, em todas as entidades.

- **A ação** é a do `Retention(then=...)` da entidade. Sem retenção, é apagar. `--then` troca a de todas.
- **O que fica.** Nem todo dado pode ser eliminado: a obrigação legal, por exemplo, pode exigir a guarda. O plano mostra a base
  legal de cada entidade, e a decisão é do encarregado. Use `--keep NotaFiscal="guarda fiscal"`, ou `legal_hold` na
  entidade. O motivo vai para o registro.
- **O que não dá para tratar** sai como `impossível`, com o motivo: tabela criada por outro sistema, por exemplo, é só leitura na
  lib. A entidade que ela referencia espera junto, para o titular continuar localizável.
- **A conferência.** Depois de gravar, o comando procura de novo. Se o titular ainda aparece, ou se algo não pôde ser lido, sai com 1.
- **O registro** fica em `.daedaluspy/erase/` e em `_control/erase/` no lake, com protocolo e contagens. Nunca o titular.
  `.daedaluspy/` não vai para o git: guarde o arquivo no processo do pedido.

O comando não alcança o sistema de origem, os backups, as cópias fora do lake nem as versões que o storage guarda (soft delete,
versionamento). Elimine lá também: se a origem ainda tem o titular, a próxima carga o traz de volta.

## Registrar um incidente

```bash
daedaluspy privacy incident --id INC-2026-01 --discovered 2026-12-20T14:30 --entities Cliente --downstream
```

Cria `privacy/incidents/INC-2026-01.json` e o `.md` para leitura. Do código saem as colunas, os titulares, as finalidades e quem
consome o dado. `--downstream` inclui as entidades alimentadas pelas que você citou.

1. Preencha `respostas` no JSON: o que houve, a causa, as medidas e se há risco relevante.
2. Rode de novo só com `--id`. O comando atualiza o `.md` e diz o que falta. Suas respostas nunca são apagadas.
3. Versione os dois arquivos no git. A LGPD pede que o registro seja guardado por pelo menos 5 anos.

| Lei | Prazo que o comando controla |
| --- | --- |
| LGPD | 3 dias úteis para comunicar a ANPD e os titulares (Resolução CD/ANPD nº 15/2024) |
| GDPR | 72 horas para comunicar a autoridade (Art. 33) |
| Outras | Sem data: confira na lei |

O prazo não desconta feriado e não aplica o prazo em dobro do agente de pequeno porte. Por isso pode sair mais curto que o da
lei, nunca mais longo. Ele só para com a comunicação feita ou com `risco_relevante` igual a `false`. `--check` confere todos os
registros sem gravar e sai com 3 se algo falta ou venceu: serve para uma rotina diária.

## Relatório de impacto (RIPD)

```bash
daedaluspy privacy ripd
```

Gera um relatório por domínio em `privacy/ripd/` (LGPD, art. 38; GDPR, Art. 35), em JSON e Markdown. O código preenche o que é
tratado e os pontos de atenção: dado sensível, menores, transferência internacional, compartilhamento e falta de prazo de guarda.

A equipe preenche `respostas`: a necessidade, os riscos com probabilidade e impacto, as medidas e o parecer do encarregado. Ao
aprovar, copie `versao_do_tratamento` para `versao_aprovada`. Se o tratamento mudar no código depois disso, o relatório volta
para `REVISAR`. `--check` no CI avisa na hora: sai com 3.

> O incidente e o RIPD são rascunhos técnicos, não parecer jurídico. Não escreva dado pessoal nas respostas: CPF, e-mail e
> telefone são recusados.

## Retenção

<!-- doc-test: exemplo não tem volta -->
```bash
daedaluspy retention --date 2026-12-20            # mostra o plano; não mexe no dado
daedaluspy retention --date 2026-12-20 --apply    # apaga ou anonimiza o que venceu
```

> `--apply` não tem volta. Leia o plano antes.

Na entidade, `Retention(years=5, after=coluna, then=Erasure.ANONYMIZE)` define o prazo, a data
que inicia a contagem e a ação (`Retention`, `Erasure` e `LegalHold` vêm de `corp_data.governance`). Sem `then`, a ação é apagar. Sem `after`, vale a data da partição.

- `ANONYMIZE` troca por `***` as colunas pessoais **e toda coluna fora do contrato**. Os tipos que
  não aceitam texto viram nulo.
- `legal_hold` impede a ação enquanto houver um motivo legal para guardar, por exemplo
  `legal_hold=LegalHold(LGPD.GUARDA_OBRIGACAO_LEGAL, "Norma ou processo")`.
- Em tabela (Delta e Iceberg), a retenção apaga também as versões antigas: veja [Tabelas](tables.md#garantias).
- Depois de gravar, a lib relê a partição. Se sobrou valor aberto, sai com 1 e não registra a partição.
- Partição ou formato que não dá para tratar aparece como "impossível" no plano, com a correção.
- Linha sem data na coluna `after` nunca vence. O plano avisa quantas são.
- `--dry-run` mostra o plano e não grava nenhum arquivo.

## O que o `check` cobra

Os códigos `PRIV-01` a `PRIV-10` estão em [Governança](governance.md#privacidade).

Veja também: [Leis de privacidade](privacy_laws.md) | [Governança](governance.md) | [Entidades e serviços](entities_and_services.md)
