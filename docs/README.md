# Documentação do DaedalusPy

O DaedalusPy gera o código da lib de dados e dos pipelines da empresa e confere se todos seguem o mesmo padrão. O objetivo é ter
uma linguagem de negócio única, dado com dono e contrato, e pipelines que rodam em qualquer nuvem.

Comece pelo que você quer fazer.

## Estou começando

| Quero | Página |
| --- | --- |
| Saber para que serve, quem usa e em quais situações | [Visão geral](overview.md) |
| Rodar meu primeiro pipeline, do zero | [Primeiros passos](getting_started.md) |
| Entender as peças e os nomes | [Conceitos](concepts.md) |
| Entender um erro | [Solução de problemas](troubleshooting.md) |
| Usar um agente de IA no projeto | [Guia para agentes de IA](ai_agents.md) |

## Estou construindo

| Quero | Página |
| --- | --- |
| Criar uma entidade ou um serviço | [Entidades e serviços](entities_and_services.md) |
| Montar um pipeline | [Pipelines](pipeline_system.md) |
| Processar um arquivo por vez (XML, PDF, extratos) | [Pipeline arquivo a arquivo](file_by_file.md) |
| Gravar em tabela: Unity Catalog, Snowflake, BigQuery, Redshift, Glue, Synapse, Fabric, Delta, Iceberg ou SQL | [Tabelas](tables.md) |
| Marcar e mascarar dado pessoal | [Dado pessoal](personal_data.md) |
| Seguir LGPD, GDPR, CCPA ou outra lei | [Leis de privacidade](privacy_laws.md) |
| Testar steps e o dado gravado | [Testes](tests.md) |
| Conferir se o projeto segue o padrão | [Boas práticas](best_practices.md) |

## Vou levar para produção

| Quero | Página |
| --- | --- |
| Conectar em Azure, Fabric, Databricks, AWS, GCP ou Snowflake | [Nuvens](clouds.md) |
| Gerar e instalar o wheel da lib | [Wheel da lib](wheel_distribution.md) |
| Definir donos e políticas, auditar a nuvem, alimentar um painel | [Governança](governance.md) |
| Acompanhar falhas, qualidade e donos numa página | [Monitor](governance.md#monitor) |
| Mostrar a linhagem no DataHub, no OpenMetadata ou no Marquez | [Linhagem](lineage.md) |
| Atualizar um projeto para uma versão nova | [Atualização](upgrade.md) |

## Referência

| Quero | Página |
| --- | --- |
| Todos os comandos, opções e códigos de saída | [CLI](cli.md) |
| O que cada provedor de storage garante | [Contrato de storage](storage_contract.md) |
| O que mudou em cada versão | [CHANGELOG](../CHANGELOG.md) |
| Contribuir com o DaedalusPy | [CONTRIBUTING](../CONTRIBUTING.md) e [testes do projeto](project_tests.md) |

Um projeto completo, com 7 steps, dado pessoal e NF-e, está em [`examples/vendas/`](../examples/vendas/README.md).
