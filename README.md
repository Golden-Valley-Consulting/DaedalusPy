# DaedalusPy

**English** | [Português](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/README.pt-BR.md)

DaedalusPy is a data engineering framework that generates code. It speeds up the construction of
**corporate data libraries** and **modular pipelines**, with a focus on standardization, governance, reuse and
productivity, on a single cloud or several.

You describe the table, its owner and its rules. DaedalusPy creates the structure, checks the standard and leaves the data
engineer with what matters: the business rule. The generated code is plain Python, it is yours, and it
**does not need `daedaluspy` to run**.

> Status: beta. See the [CHANGELOG](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/CHANGELOG.md).

## Goals

| Goal | How DaedalusPy meets it |
| --- | --- |
| **A single business language** | "Customer" and "order" are defined once, in the library, and every pipeline uses that definition |
| **Standardize** modeling, transformation and integration | Libraries, entities, services and pipelines always start with the same structure |
| **Reuse** instead of copying | Entities, rules, services and connections live in the library, which is distributed as a wheel |
| **Stop bad data** before it is written | The entity contract is checked on every run. If a required rule fails, the target does not change |
| **Govern through code** | Owner, glossary, purpose and retention sit next to the column, and `check` enforces them |
| **Protect personal data** | It is always masked when read through the library. There is no option to read it in the clear |
| **Avoid cloud lock-in** | The same pipeline runs on Azure, Fabric, Databricks, AWS, Google Cloud, Snowflake or your own computer |

## The three building blocks

### 1. Corporate data library

The library centralizes the company's entities, owners, rules, services and connections. Treat it, together with the
lake, as a strategic layer: every process that depends on data speaks the same language, wherever the data is stored.

We recommend that a small team, close to the platform, maintains the library and publishes it to the other teams.

### 2. Modular pipelines

Each pipeline writes **one** table and is kept separate from the library. It reads sources, goes through **steps** (each one
does a single thing) and writes the target, following the medallion layers:

```
origin  →  raw (as received)  →  clear (clean and masked)  →  model (ready for analysis)
```

### 3. Governance and monitor

What is in the code becomes a catalog, lineage, a quality score, a committee report and privacy records.
`daedaluspy monitor` shows it all on one page: what failed, who owns it and how to fix it.

## Who it is for

| Role | What they get |
| --- | --- |
| Data engineer | Starts from the business rule, not from the structure. Tests on their own computer, with no cloud |
| Architect or platform team | A standard that CI can enforce on every team |
| Governance and privacy | Owners, lineage and LGPD, GDPR or CCPA records taken from the code that runs |
| Analytics and BI | Tables with a contract, a description and someone responsible |

## Installation

```bash
pip install daedaluspy pytest      # pytest runs daedaluspy test --unit
daedaluspy --version
```

Python 3.11 or newer. This guide covers version 2.3. If `daedaluspy --version` shows an older number, run
`pip install -U daedaluspy`.

## Quick start

Run this in an empty folder. It needs no cloud account and no credentials:

```bash
# 1. Create a data library and say who owns the data
daedaluspy create-lib corp_data
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br

# 2. Describe two tables: the orders as received (raw) and the sales, treated (clear)
daedaluspy create-data PedidoVenda --tier raw --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal --primary-key id_pedido
daedaluspy create-data VendaCliente --tier clear --cloud azure --domain vendas --columns id_pedido:int,cliente_id:int,valor:decimal --primary-key id_pedido

# 3. Create the pipeline that reads one and writes the other, and check the project
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy check

# 4. Use a local folder as the lake, write fake orders and run
export LAKE_LOCAL_ROOT=./lake
daedaluspy seed PedidoVenda --date 2026-12-18
daedaluspy run vendas_venda_cliente_clear --date 2026-12-18
daedaluspy show VendaCliente --date 2026-12-18
```

On PowerShell, use `$env:LAKE_LOCAL_ROOT = "./lake"` instead of `export`.

Next, write your business rule in `vendas_venda_cliente_clear/steps.py`. The commands you will use the most:

```bash
daedaluspy create-step vendas_venda_cliente_clear RemoveCancelados   # add a step, with its test
daedaluspy test --unit                                               # test the code (needs pytest)
daedaluspy test VendaCliente --date 2026-12-18                       # test the written data
daedaluspy docs generate                                             # catalog and lineage site
daedaluspy build-wheel corp_data                                     # package the library
```

`daedaluspy monitor` opens the governance page in the browser: what failed and who owns it, quality, lineage and privacy.
It refreshes on its own.

The [tutorial](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/getting_started.md) (in Portuguese) goes through each step, including the business
rule. A complete example, with 7 steps and masked personal data, lives in [`examples/vendas/`](https://github.com/Golden-Valley-Consulting/DaedalusPy/tree/main/examples/vendas).

## What it delivers

### 1. Data library

- **What it does:** creates the library with configuration, connections, layers, governance, services, logger and tests.
- **How it works:** generates the `corp_data/` folder, a Python package that you version in git.
- **When to use it:** once per company, or per large area that has its own business language.

```bash
daedaluspy create-lib corp_data
daedaluspy create-domain vendas --owner "Gerência comercial" --owner-contact dados-vendas@empresa.com.br --steward "Engenharia de dados" --steward-contact eng-dados@empresa.com.br
```

### 2. Entities

- **What it does:** describes a table: columns, types, key, rules, owner and place in the lake.
- **How it works:** generates one Python class per table and a test that locks its path. Data is checked against that class.
- **When to use it:** whenever new data comes in. If the lake or database already exists, `discover` reads it and writes the draft.

```bash
daedaluspy create-data Cliente --tier raw --cloud azure --domain vendas --columns id_cliente:int,nome:str,email:str --primary-key id_cliente
daedaluspy discover --cloud azure --container datalake --domain vendas --dry-run
```

### 3. Services

- **What it does:** creates the integration with an API or a database.
- **How it works:** generates the credential, the client and the model of the fields. The pipeline uses the service as a source.
- **When to use it:** to bring in data from an external system, such as an ERP, a CRM or a public API.

```bash
daedaluspy create-service Erp --type api --models id_pedido:int cliente_id:int valor:decimal
```

### 4. Pipelines

- **What it does:** creates the flow of one table, with sources, steps, target and tests.
- **How it works:** you write the rule in `steps.py`. The rest reads, validates, writes and logs the run.
- **When to use it:** one for each table you need to ingest, treat or deliver.

```bash
daedaluspy create-pipeline vendas VendaCliente --tier clear --sources pedidos=PedidoVenda
daedaluspy create-step vendas_venda_cliente_clear RemoveCancelados
```

### 5. Library wheel

- **What it does:** packages the library for the cluster, CI and the other teams.
- **How it works:** builds an ordinary `.whl`, installed with `pip`, that does not bring `daedaluspy` along.
- **When to use it:** on every version of the library. While developing it, install in editable mode.

```bash
daedaluspy build-wheel corp_data
daedaluspy install-library corp_data --editable --test-import
```

### 6. Governance, privacy and monitor

- **What it does:** shows the state of the data and generates the documents that the business and the law ask for.
- **How it works:** combines what is in the code with what the runs measured. Nothing is filled in by hand twice.
- **When to use it:** in CI (`check`), in the IT routine (`monitor`), in the committee (`governance report`) and when a data subject asks (`privacy`).

```bash
daedaluspy check
daedaluspy monitor
daedaluspy governance report
daedaluspy privacy ropa
```

The options of each command and step-by-step use cases are in the [overview](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/overview.md) (in Portuguese).

## Workflow

| Who | Steps |
| --- | --- |
| **Maintains the library** | Creates domains, entities and services → `check` and `test --unit` → bumps the version → `build-wheel` → publishes the wheel |
| **Writes pipelines** | Installs the wheel → `create-pipeline` → writes the steps → `seed`, `run` and `show` on their own computer → opens the PR |
| **Operates** | Installs the wheel on the cluster → schedules one task per pipeline → follows it on `monitor` |
| **Governs** | Reads `monitor` → follows up with the owner → takes `governance report` to the committee |

The library, the pipelines and governance can live in different repositories. Scheduling is done by the tool the company already uses.

## Best practices

- Generate the structure with the CLI and write the business rule in your own files. Do not edit the stamped base.
- Keep one central library, versioned and with an owner.
- A pipeline writes one table, and a step does one thing.
- Every entity has a domain, a description and a key.
- Run `daedaluspy check` and `daedaluspy test --unit` on every PR.

The full list is in [best practices](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/best_practices.md) (in Portuguese).

## What it does not do

- **It does not schedule.** Use your platform's scheduler: Databricks, Synapse, Fabric, Airflow or another.
- **It does not create infrastructure** or grant cloud permissions.
- **It does not replace legal review.** It records the legal bases the company declared.
- **Not every platform was tested on a real account.** What was, and what was not, is in [Tables](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/tables.md#limites) (in Portuguese).

## Commands

| Getting started | Day to day | Governance |
| --- | --- | --- |
| `create-lib`, `create-domain`, `discover`, `create-data`, `create-pipeline`, `create-step` | `build`, `backfill` | `governance export`, `governance quality`, `governance report`, `governance contract` |
| `check` | `ls`, `lineage`, `freshness`, `monitor`, `docs` | `privacy ropa`, `privacy subject`, `privacy erase`, `privacy incident`, `privacy ripd` |
| `seed`, `run`, `show`, `path` | `doctor`, `upgrade` | `retention` |
| `test` | `create-service`, `build-wheel`, `install-library` | `audit cloud`, `audit lake` |

`daedaluspy --help` lists them in the same groups, and the [CLI reference](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/cli.md) has every option.
Every command accepts `--json`. Exit codes: `0` ok, `1` failure, `2` usage, `3` contract or policy
violated, `4` stale data.

## Generated layout

```
corp_data/
  config/config.py, secrets.py        # connections and vaults
  data/
    base/                             # stamped base, one file per theme: storage, clouds, tables,
                                      #   handlers, entity, columns, save_by
    raw/pedido_venda.py               # your entities
    clear/venda_cliente.py
    model/
  governance/
    types.py, masks.py                # stamped base: laws (LGPD, GDPR, CCPA), purpose, masks
    domains.py, purposes.py, policies.py, organization.py   # the company's own files
  service/  tests/  tools/
  setup.py  README.md  requirements.txt

vendas_venda_cliente_clear/
  base/                               # stamped base, one file per theme: config (Source, Target), step, flow (FlowBuilder)...
  config.py                           # sources and target
  steps.py                            # your business rules
  flowbuilder.py                      # the order of the steps
  main.py                             # production entry point
  tests/
```

Stamped files are updated by `daedaluspy upgrade`. Everything else is yours and is never regenerated.

## CLI guarantees

- Nothing is written outside the target folder.
- No command overwrites an existing file unless you pass `--force`.
- Names of libraries, entities, services, systems and columns must be valid
  Python identifiers.
- Entity naming is enforced: the file is snake_case and the class is PascalCase
  (`create-data PedidoVenda` creates `pedido_venda.py` with `class PedidoVenda`).
- Any error exits with a non-zero code, so the CLI is safe to use in CI.

## Documentation

The guides are in Portuguese. Start at the [documentation index](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/README.md):

- [Overview](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/overview.md): goals, roles and use cases
- [Tutorial](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/getting_started.md), [concepts](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/concepts.md) and [troubleshooting](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/troubleshooting.md)
- [Entities and services](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/entities_and_services.md), [pipelines](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/pipeline_system.md) and [tests](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/tests.md)
- [Tables and catalogs](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/tables.md)
- [Personal data](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/personal_data.md), [privacy laws](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/privacy_laws.md) and [governance](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/governance.md)
- [Clouds](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/clouds.md), [wheels](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/wheel_distribution.md) and [upgrading](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/upgrade.md)
- [CLI reference](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/cli.md)
- [Guide for AI agents](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/ai_agents.md): rules, workflow and the text for your project's `AGENTS.md`

## Contributing

See [CONTRIBUTING.md](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/CONTRIBUTING.md) and the [Code of Conduct](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/CODE_OF_CONDUCT.md).
To report a vulnerability, follow the [security policy](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/SECURITY.md); do not open a public issue.

## License

[MIT](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/LICENSE)
