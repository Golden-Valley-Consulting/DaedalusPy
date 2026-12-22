# Leis de privacidade

A empresa declara as leis que segue, e a lib cobra o que cada uma pede. Nenhuma vale por padrão.
Já vêm prontas `LGPD` (Brasil), `GDPR` (Europa) e `CCPA` (Califórnia). Qualquer outra você
declara em poucas linhas.

> Isto é desenho técnico, não parecer jurídico. O encarregado (DPO) valida as leis, as bases e os prazos.

Se você ainda não marcou nenhuma coluna como pessoal, comece por [Dado pessoal](personal_data.md).

## Seguir mais de uma lei

O exemplo é uma empresa que atende clientes no Brasil e na Europa.

### 1. Declare as leis

Em `corp_data/governance/organization.py`:

<!-- doc-test: diff corp_data/governance/organization.py -->
```diff
     """A empresa que trata os dados."""
 
-    ORGANIZATION: Optional[Organization] = None
+    ORGANIZATION: Optional[Organization] = Organization(
+        "Empresa Exemplo Ltda.",
+        tax_id="00.000.000/0001-00",
+        country="BR",
+        laws=(LGPD, GDPR),
+        dpo=Role("Encarregado de dados (DPO)", contact="dpo@empresa.com.br"),
+        contact=Role("Atendimento ao titular", contact="privacidade@empresa.com.br"),
+    )
```

### 2. Dê uma base por lei a cada finalidade

Em `corp_data/governance/purposes.py`:

<!-- doc-test: diff corp_data/governance/purposes.py -->
```diff
 class Purposes:
     """Registro único de finalidades da empresa."""
+
+    FATURAMENTO = Purpose(
+        "Emitir nota fiscal e cobrar o cliente",
+        legal_basis=(LGPD.CONTRATO, GDPR.CONTRACT),
+        shared_with=[Recipient("Plataforma de cobrança", reason="emitir a cobrança", country="US")],
+    )
```

O editor completa as bases quando você digita `LGPD.` ou `GDPR.`. Finalidade sem base em uma das leis
da entidade é erro no `check` (`PRIV-10`).

`country` é o país de quem recebe o dado. Cada lei diz se isso é transferência internacional, e o
registro das operações mostra a resposta.

### 3. Use a finalidade na entidade

A marca na coluna é a mesma, com uma lei ou com várias:

```bash
daedaluspy create-data ClienteEuropa --tier raw --cloud azure --domain vendas --columns id_cliente:int,nif:str,nome:str,data_cadastro:date --primary-key id_cliente
```

<!-- doc-test: diff corp_data/data/raw/cliente_europa.py -->
```diff
     SaveByDate,
+    rules,
 )
-from corp_data.governance import Category, Personal
+from corp_data.governance import Category, Personal, Retention, Subjects
 from corp_data.governance.domains import Domains
+from corp_data.governance.purposes import Purposes
```

<!-- doc-test: diff corp_data/data/raw/cliente_europa.py -->
```diff
-        # Privacidade: troque Category.TODO pela categoria certa e declare purposes=[...]
         ID_CLIENTE = Column("id_cliente", int, nullable=False)
-        NIF = Column("nif", str, personal=Personal(Category.TODO))
-        NOME = Column("nome", str, personal=Personal(Category.TODO))
+        NIF = Column("nif", str, rules=[rules.identifier("nif", r"[1-9]\d{8}")],
+                     personal=Personal(Category.IDENTIFIER, purposes=[Purposes.FATURAMENTO]))
+        NOME = Column("nome", str, personal=Personal(Category.IDENTIFICATION, purposes=[Purposes.FATURAMENTO]))
```

<!-- doc-test: diff corp_data/data/raw/cliente_europa.py -->
```diff
-        self.subject_key = None  # coluna que identifica o titular, ex.: self.Columns.CPF
-        self.retention = None  # prazo de guarda, ex.: Retention(years=5, after=self.Columns.<DATA>)
+        self.subject_key = self.Columns.NIF
+        self.subjects = Subjects.CUSTOMERS
+        self.retention = Retention(years=5, after=self.Columns.DATA_CADASTRO)
```

### 4. Confira e gere o registro

```bash
export DATA_MASK_KEY=uma-chave-de-dev-com-mais-de-16
daedaluspy check
daedaluspy privacy ropa
```

O registro das operações sai em `.daedaluspy/ropa/`, com uma linha por lei: a base, o artigo e se há
transferência internacional.

## Documento de outro país

A lib já conhece o CPF (`rules.cpf()`) e o e-mail (`rules.email()`). Para qualquer outro documento, use
`rules.identifier(nome, formato)`, como o NIF acima. A mesma regra serve para:

- validar o valor na gravação;
- gerar dado falso no `seed` e no `fake()`;
- achar o titular no `privacy subject`;
- achar valor real esquecido em código, notebook ou exemplo (`PRIV-09`);
- esconder o valor nas mensagens de erro do pipeline.

O formato é uma expressão regular sem `^` nem `$`: a regra já confere o valor inteiro. Se o documento
tem dígito verificador, passe em `valid=` a função que o confere. Sem ela, o `PRIV-09` só avisa.

```python
rules.identifier("nif", r"[1-9]\d{8}", valid=nif_valido)   # nif_valido(texto) -> bool
```

> O pipeline esconde o documento (`***`) quando a coluna está no alvo ou numa das fontes. O `Logger`
> usado fora do pipeline não conhece o formato: não ponha o valor na mensagem.

## Declarar outra lei

Escreva uma classe em `organization.py`, antes de `Company`. Este exemplo é a lei do Canadá:

<!-- doc-test: diff corp_data/governance/organization.py -->
```diff
+class PIPEDA(PrivacyLaw):
+    """Canadá."""
+
+    title = "Personal Information Protection and Electronic Documents Act"
+    territory = ("CA",)
+    CONSENT = LegalBasis("Consent", article="Principle 3", sensitive_article="Principle 3", requires=[Evidence.CONSENT])
+
+
 class Company:
     """A empresa que trata os dados."""
```

Inclua a lei em `laws`, dentro da classe `Company` (o texto no topo do arquivo é só exemplo):

<!-- doc-test: diff corp_data/governance/organization.py -->
```diff
-        laws=(LGPD, GDPR),
+        laws=(LGPD, GDPR, PIPEDA),
```

E use a base dela nas finalidades, com o import em `purposes.py`:

<!-- doc-test: diff corp_data/governance/purposes.py -->
```diff
+from .organization import PIPEDA
 from .types import CCPA, GDPR, LGPD, ConsentRef, Purpose, Recipient  # noqa: F401  (usados nas finalidades abaixo)
```

<!-- doc-test: diff corp_data/governance/purposes.py -->
```diff
         shared_with=[Recipient("Plataforma de cobrança", reason="emitir a cobrança", country="US")],
     )
+    OFERTAS = Purpose(
+        "Enviar ofertas por e-mail",
+        legal_basis=(LGPD.CONSENTIMENTO, GDPR.CONSENT, PIPEDA.CONSENT),
+        consent=ConsentRef("Consentimento", purpose_code="ofertas"),
+    )
```

| Atributo da lei | O que diz |
| --- | --- |
| `title` | O nome da lei. Obrigatório |
| `territory` | Países entre os quais o dado circula sem ser transferência internacional |
| `LegalBasis(...)` | Uma base. `article` vale para dado comum e `sensitive_article` para dado sensível. Declare pelo menos uma |
| `requires=[...]` | O que a base exige na finalidade: `Evidence.CONSENT`, `BALANCING_TEST` ou `OPT_OUT` |
| `sensitive` | As categorias que a lei trata como sensíveis. Sem ele, valem as `SENSITIVE_*` |
| `sensitive_adds_to_basis` | `True` quando o dado sensível pede uma base comum e mais uma do dado sensível, como na GDPR e na CCPA |
| `HoldReason(...)` | Um motivo que a lei aceita para guardar além do prazo |
| `record_article`, `minors_article`, `dpo_article` | Onde a lei trata do registro, de crianças e do encarregado |

Se a lei é parecida com uma pronta, herde dela e troque só o que muda. As bases vêm junto:

```python
class UKGDPR(GDPR):
    """Reino Unido."""

    title = "UK GDPR"
    territory = ("GB",)
```

A lei nova é outra lei para o `check`. Inclua `UKGDPR` em `laws`, importe-a em `purposes.py` e use a base com o
nome dela: `UKGDPR.CONTRACT`, e não `GDPR.CONTRACT`.

## Entidade que segue só parte das leis

Por padrão, a entidade segue todas as leis da empresa. `ClienteEuropa` só tem titulares europeus, então
diga isso no `__init__`:

<!-- doc-test: diff corp_data/data/raw/cliente_europa.py -->
```diff
-from corp_data.governance import Category, Personal, Retention, Subjects
+from corp_data.governance import GDPR, Category, Personal, Retention, Subjects
```

<!-- doc-test: diff corp_data/data/raw/cliente_europa.py -->
```diff
         self.subject_key = self.Columns.NIF
+        self.laws = (GDPR,)
```

```bash
daedaluspy check
```

Só entra em `self.laws` uma lei que a empresa declarou. Sem essa linha, o `check` pediria uma base da
`PIPEDA` para a finalidade `FATURAMENTO`.

## O que cada base exige

| Base | Declare na finalidade |
| --- | --- |
| Consentimento (`LGPD.CONSENTIMENTO`, `GDPR.CONSENT`) | `consent=ConsentRef("Consentimento", purpose_code="ofertas")`: a entidade que guarda o aceite. O `check` não confere se ela existe |
| Legítimo interesse (`LGPD.LEGITIMO_INTERESSE`, `GDPR.LEGITIMATE_INTERESTS`) | `balancing_test="<onde está o teste>"` |
| Venda ou compartilhamento (`CCPA.SALE_OR_SHARING`) e outros usos de dado sensível (`CCPA.SENSITIVE_WITH_RIGHT_TO_LIMIT`) | `opt_out="<onde o titular pede para sair ou limitar>"` |

A CCPA não tem base legal. No lugar dela, a finalidade aponta o *business purpose*, como `CCPA.SERVICES`.

## Dado sensível

- Cada lei tem a sua lista. Na LGPD e na GDPR são as categorias `SENSITIVE_*`. A CCPA inclui também
  `GOVERNMENT_ID` (o SSN, por exemplo), `PRECISE_LOCATION`, `COMMUNICATIONS` e outras, e deixa de fora a
  opinião política.
- A coluna sensível sai com `REDACT` (`***`). Se ela é a chave do titular, use `mask=Mask.HMAC`, senão a
  busca do titular não funciona.
- Na GDPR, some a condição do Art. 9 à base do Art. 6:
  `legal_basis=(GDPR.CONTRACT, GDPR.HEALTH_CARE)`.
- Na CCPA também são duas, quando a primeira não vale para dado sensível:
  `legal_basis=(CCPA.ADVERTISING, CCPA.SENSITIVE_WITH_RIGHT_TO_LIMIT)`, com `opt_out=`. `CCPA.SERVICES` e
  `CCPA.SECURITY` valem sozinhas.
- Base que a lei não aceita para dado sensível é erro no `check` (`PRIV-03`).

## Guardar além do prazo

```python
from corp_data.governance import GDPR, LegalHold, Retention

        # no __init__ da entidade
        self.retention = Retention(years=5, legal_hold=LegalHold(GDPR.HOLD_LEGAL_CLAIMS, "Processo 123"))
```

Enquanto houver `legal_hold`, a retenção não toca na entidade. A lei do motivo precisa estar
em `laws`. Os motivos de cada lei aparecem ao
digitar `LGPD.GUARDA_`, `GDPR.HOLD_` ou `CCPA.HOLD_`.

## Limites

- A lista de categorias é fixa. Dado sobre condenações (GDPR, Art. 10) não tem categoria própria.
- As mensagens do `check` e o registro das operações saem em português.

Os códigos `PRIV-01` a `PRIV-10` estão em [Governança](governance.md#privacidade).

Veja também: [Dado pessoal](personal_data.md) | [Governança](governance.md)
