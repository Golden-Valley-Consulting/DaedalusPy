"""
Governança e privacidade do lado do DaedalusPy (ferramenta de dev e CI).

Lê o código do projeto (manifest) e, quando o comando pede, o lake pelas entidades
da lib: glossário (``glossary``), registro das operações (``ropa``), busca de titular
(``subject``), retenção (``retention``), exportação para o painel (``export``) e
auditoria do lake (``audit``). Nada aqui é importado pela lib gerada.

Isto é desenho técnico, não parecer jurídico: bases, prazos e finalidades são
validados pelo encarregado (DPO) da empresa.
"""
