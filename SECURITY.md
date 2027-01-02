# Política de segurança

## Versões suportadas

Correções de segurança são feitas apenas na versão mais recente publicada no PyPI.

| Versão | Suporte |
| ------ | ------- |
| A mais recente no PyPI | Sim |
| As anteriores | Não |

## Como reportar uma vulnerabilidade

**Não abra issue pública para vulnerabilidades.**

Use o reporte privado do GitHub: aba **Security** do repositório, botão
**Report a vulnerability** (GitHub Private Vulnerability Reporting).
Se não for possível, escreva para contato@goldenvalleyc.com com o assunto
`[SECURITY] DaedalusPy`.

Inclua, se puder:

- versão do DaedalusPy e do Python;
- comando ou trecho de código que mostra o problema;
- impacto esperado (por exemplo: o código gerado permite SQL injection).

## O que esperar

- Confirmação de recebimento em até 5 dias úteis.
- Avaliação inicial e severidade em até 10 dias úteis.
- Correção, release e aviso público (GitHub Security Advisory) assim que a
  correção estiver disponível. Damos crédito a quem reportou, se desejar.

## Escopo

Estão no escopo o CLI `daedaluspy` e o **código que ele gera** (templates de
entidades, serviços, logger e pipelines). Vulnerabilidades no código que você
escreveu dentro dos arquivos gerados estão fora do escopo.
