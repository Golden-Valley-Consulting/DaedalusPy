# Pipeline arquivo a arquivo

Use quando a origem manda vários arquivos por dia e cada um deve ser processado sozinho: notas
fiscais em XML, extratos, PDFs. Se um arquivo falha, os outros seguem.

## Criar

Crie antes o domínio `fiscal` com [`create-domain`](cli.md#create-domain). A fonte grava por arquivo
(`--save-by file`). O `create-pipeline` percebe isso e gera o pipeline
arquivo a arquivo:

```bash
daedaluspy create-data NotaFiscalXml --tier raw --cloud azure --extension xml --save-by file --domain fiscal
daedaluspy create-data ItemNotaFiscal --tier clear --cloud azure --save-by file --columns chave_nfe:str,item:int,valor:decimal --domain fiscal
daedaluspy create-pipeline fiscal ItemNotaFiscal --tier clear --sources notas=NotaFiscalXml
```

No `config.py`, a fonte é `Source.each_file(NotaFiscalXml, client=lake)`. No `flowbuilder.py`, duas
decisões são obrigatórias:

```python
super().__init__(
    config=config,
    steps=[CriaItemNotaFiscal(notas=config.notas)],
    stop_on_file_error=False,       # True: para no primeiro arquivo que falhar
    reprocess_changed_files=True,   # arquivo já processado que mudou roda de novo
    run_results_dir=run_results_dir,
)
```

O step gerado para XML lê com `xml.etree.ElementTree` e serve para XML plano, uma linha por elemento. Se o
arquivo tem níveis aninhados, troque o corpo do step pela sua leitura.
Cada arquivo grava o próprio Parquet. Se o alvo não grava por arquivo, use `WriteMode.MERGE`.

## Rodar e reprocessar

```bash
daedaluspy run fiscal_item_nota_fiscal_clear --date 2026-12-18
daedaluspy run fiscal_item_nota_fiscal_clear --date 2026-12-18 --file nfe_002.xml
```

O primeiro comando processa só o que ainda não foi processado. Cada arquivo aparece como `novo`,
`já processado`, `alterado`, `nova tentativa` ou `forçado`. Se algum falhou, o fim da saída mostra o
comando `--file` de cada um. O nome de saída muda a cada tentativa: use o do último `run`, ou o nome de
origem, que não muda.

O pipeline precisa da [chave da máscara](personal_data.md#a-chave), mesmo sem coluna pessoal: ela
identifica cada arquivo no controle.

## O nome do arquivo de saída

O nome que a origem dá ao arquivo pode ter dado pessoal, como `extrato_<nome>_<CPF>.csv`. Por isso
ele não sai do raw. Fora do raw, o arquivo se chama `<filename da entidade>_<instante UTC>.<ext>`:

| No raw | Fora do raw |
| --- | --- |
| `nfe_002.xml` | `item_nota_fiscal_20261218T101500123456Z.parquet` |
| `extrato_<nome>_<CPF>.csv` | `item_nota_fiscal_20261218T101500123458Z.parquet` |

- Toda entidade `SaveByFile` fora do raw declara `self.filename`. O `create-data` já gera.
- A coluna `_arquivo`, os relatórios e as mensagens usam o nome da saída.
- `run --file`, `show --file` e `path --file` aceitam o nome de origem ou o da saída.
- No código, grave com `entidade.output_name(instante)`. Outro nome levanta `OutputNameRequired`.
- Quando um arquivo é processado de novo, a saída anterior dele é apagada depois que a nova é gravada.

## O controle

O pipeline guarda o que já processou em `_control/<pipeline>/arquivos.parquet`, no lake. O arquivo
de origem aparece ali só por uma chave HMAC do caminho, nunca pelo nome. Se o processo cair no meio
de uma gravação, a próxima execução apaga a saída incompleta e processa o arquivo de novo.

Se a saída antiga não puder ser apagada (arquivo aberto, falta de permissão), o run falha e avisa que o alvo está com linhas repetidas.
O controle guarda o caminho dela, e a próxima execução tenta de novo.

Com `WriteMode.MERGE`, a partição tem as linhas de todos os arquivos. A linha que saiu de um arquivo corrigido na origem continua no
alvo: o MERGE só troca as chaves que chegaram.

## Mensagens de erro

O step lê o arquivo de origem aberto, e o texto de uma exceção pode trazer um valor dele. Por isso
o erro mostra só o tipo, o arquivo de saída e a linha do `steps.py`. O texto sai no terminal com
`--verbose` e nunca é gravado. `DataCheckFailed` mostra a mensagem inteira, porque quem a escreveu
foi você: não ponha valor do dado nela.

## Limites

- Um pipeline tem no máximo uma fonte `Source.each_file`.
- Não rode o mesmo pipeline duas vezes ao mesmo tempo para a mesma data: os dois processariam os mesmos arquivos. No agendador, limite a uma
  execução por vez.
- Projeto vindo da 2.0 tem saídas com o nome de origem. Veja
  [Atualização](upgrade.md#confira-os-pipelines-arquivo-a-arquivo).

O exemplo completo é o
[pipeline de NF-e](../examples/vendas/sparkJobsFiles/fiscal_item_nota_fiscal_clear/), em `examples/vendas/`.
