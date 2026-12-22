# Boas práticas

Use esta página como lista de revisão. O `daedaluspy check` confere parte dela sozinho.

## Entidades

- Uma entidade por arquivo: `pedido_venda.py` com `class PedidoVenda`.
- Declare o tipo de cada coluna e a `primary_key`.
- Na `clear` e na `model`, preencha `description`, `term` e `definition`. É o catálogo da empresa.
- Grave `clear` e `model` em Parquet ou em tabela, nunca em CSV ou JSON.
- Marque todo dado pessoal, inclusive o que o gerador não reconheceu pelo nome.
- Passe a data para o `save_by`. Nunca use `datetime.now()` dentro da entidade.
- Mantenha o teste gerado: ele quebra se alguém mudar o caminho no lake sem querer.

## Pipelines

- Um pipeline grava uma tabela.
- Um step faz uma coisa. Se o nome dele precisa de "e", divida em dois.
- Refira-se às colunas por `Entidade.Columns.<NOME>`. O erro de digitação aparece no editor.
- Receba lake, serviços, chave e logger por parâmetro. Nada de variável global ou valor fixo.
- Para barrar dado ruim, levante `DataCheckFailed` no step. Não ignore a linha em silêncio.
- Não edite os arquivos da pasta `base/`. O `upgrade` recusa arquivo base alterado.

## Governança

- Declare as leis de privacidade da empresa antes da primeira entidade com dado pessoal.
- Crie o domínio antes das entidades e passe `--domain` no `create-data`.
- Use papéis e caixas de grupo. Nome de pessoa não entra no código.
- Transforme a regra da empresa em `@policy`, para o `check` cobrar de todos.

## Segurança

- Segredo vem do cofre em produção. Variável de ambiente com segredo é só para dev.
- Dê à identidade do job o menor papel possível: veja [Nuvens](clouds.md).
- Restrinja o acesso ao raw. Lá o dado pessoal está aberto.
- Não use dado real em teste. `Entidade.fake()` gera dado que respeita o contrato.

## No CI

```bash
daedaluspy check --warn-error
daedaluspy test --unit
```

O `--warn-error` também barra coluna sem descrição e entidade sem frescor. Comece sem ele se o
projeto ainda tem muitos avisos.

Veja também: [Conceitos](concepts.md) | [Governança](governance.md) | [Testes](tests.md)
