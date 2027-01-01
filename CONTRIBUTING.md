# Como contribuir

Obrigado pelo interesse no DaedalusPy! Este guia explica como preparar o
ambiente, propor mudanças e publicar versões.

## Antes de começar

- Leia o [Código de Conduta](CODE_OF_CONDUCT.md).
- Para vulnerabilidades, **não abra issue**: siga a [política de segurança](SECURITY.md).
- Para mudanças grandes, abra uma issue antes para alinharmos a proposta.

## Ambiente de desenvolvimento

```bash
git clone https://github.com/Golden-Valley-Consulting/DaedalusPy.git
cd DaedalusPy
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev,cloud-tests]" -c constraints-lint.txt
pre-commit install
make ci   # antes de cada push: ruff, mypy, testes em paralelo e scripts/e2e.sh, o que o CI exige
```

Python 3.10 ou superior, em Linux, macOS ou Windows. No Windows, rode o `make ci` no Git Bash
ou no WSL. Use `pathlib.Path` e `sys.executable` no código e nos testes, nunca um caminho fixo da sua
máquina.

A organização dos testes, os emuladores de nuvem e o roteiro ponta a ponta estão em
[Testes do projeto](docs/project_tests.md).

## Segredos e dependências

- O `pre-commit install` liga o gitleaks: um commit com segredo é barrado na sua máquina. O CI varre o
  histórico de novo, e `tests/test_no_secrets.py` recusa qualquer texto com formato de credencial.
- Valor fictício com formato de token real também gera alerta público. Monte-o em partes no teste:
  `"dapi" + "0123456789abcdef" * 2`.
- Se um segredo real chegou a um commit, **revogue-o primeiro**. Apagar o commit não basta.
- O CI só instala o que está travado por hash em `.github/requirements` e `.github/azurite`. Mudou uma dependência
  do `pyproject.toml`? Rode `python scripts/lock_requirements.py` (precisa do [uv](https://docs.astral.sh/uv/)).

## Documentação

As páginas de `docs/` são testadas em `tests/test_docs.py`:

- todo link e toda âncora precisam existir;
- todo comando `daedaluspy` num bloco `bash` precisa ser aceito pelo CLI;
- `docs/getting_started.md` roda inteiro, do primeiro ao último passo.

Num guia testado, um comentário antes do bloco diz o que ele faz: `<!-- doc-test: arquivo <caminho> -->`
grava o arquivo inteiro, `<!-- doc-test: diff <caminho> -->` aplica o diff, e
`<!-- doc-test: saída <comando> -->` confere a saída. Comando que o leitor não roda no guia vai num bloco
`console`.

## Fluxo de contribuição

1. Crie um branch a partir de `main` (`feat/...`, `fix/...`, `docs/...`).
2. Faça commits pequenos no padrão [Conventional Commits](https://www.conventionalcommits.org/pt-br/)
   (`feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `chore:`).
3. Adicione ou ajuste testes. O CI exige todos os testes verdes, cobertura mínima de 85% e o `scripts/e2e.sh` passando.
4. Atualize a documentação e o [CHANGELOG](CHANGELOG.md) (seção *Unreleased*).
5. Abra um Pull Request para `main` preenchendo o template.

## Controle da `main`

Ninguém envia commit direto para a `main`. Todo PR precisa de:

- **CI aprovado**: lint, testes em cada Python e sistema, emuladores de nuvem e `scripts/e2e.sh`;
- **Segurança aprovada**: nenhum segredo no histórico (gitleaks), nenhuma dependência com falha conhecida
  (pip-audit) e workflows sem brecha (actionlint e zizmor);
- **CodeQL** sem alerta de erro nem de severidade alta;
- aprovação de quem está em [CODEOWNERS](.github/CODEOWNERS), dada depois do último commit, e conversas resolvidas.

Quem administra o repositório pode dispensar só a aprovação, no próprio PR, porque o GitHub não deixa o autor
aprovar o que escreveu. As verificações valem para todos. Tag `v*` não muda nem é apagada depois de criada.

As regras estão em [.github/rulesets](.github/rulesets). Depois de mudar um arquivo, importe-o em
*Settings > Rules > Rulesets > New ruleset > Import a ruleset* e apague a regra antiga: o GitHub não lê a pasta sozinho.

A organização só aceita as actions do próprio GitHub, `pypa/gh-action-pypi-publish` e `ossf/scorecard-action`. Um
workflow com outra action nem inicia: libere-a antes em *Settings > Actions > General* da organização.

Para rodar o CI, a segurança ou o CodeQL de novo sem um commit, use *Actions > (workflow) > Run workflow*.

## Regras para o código gerado

O DaedalusPy gera código que vai rodar em ambientes de dados de terceiros, então:

- Todo nome que vira arquivo ou código passa por `daedaluspy/_validation.py`.
- Nenhum gerador sobrescreve arquivo existente sem `--force`.
- Erro falha alto: exceção ou código de saída diferente de zero, nunca arquivo vazio.
- Nada de segredo em template: credenciais vêm de variável de ambiente ou cofre.
- SQL nunca é montada concatenando texto; use parâmetros e `psycopg2.sql`.

## Publicação de versões

A publicação no PyPI é feita **somente** pelo workflow
`.github/workflows/python-publish.yml`, com Trusted Publishing (sem token):

1. Atualize `version` em `pyproject.toml` e mova as notas de *Unreleased* para a
   nova versão no `CHANGELOG.md`.
2. Faça o merge na `main` com o CI verde.
3. Crie uma GitHub Release com a tag `vX.Y.Z` (igual à versão do `pyproject.toml`).
4. O workflow confere que o commit da tag está na `main`, constrói, valida e publica. O ambiente `pypi` pede aprovação.
