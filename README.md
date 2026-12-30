# DaedalusPy

**English** | [Português](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/README.pt-BR.md)

DaedalusPy is a code generation toolkit for data engineering. It scaffolds
**corporate data libraries** (typed entities with data contracts, governance,
integration services) and **modular pipelines** following the medallion layers
(`raw`, `clear`, `model`), on Azure, Fabric, Databricks, AWS, Google Cloud or Snowflake.
Tables are written as Parquet, Delta, Iceberg, SQL or T-SQL, or straight into the catalog of Databricks (Unity Catalog),
Snowflake, BigQuery, Redshift, Glue, Synapse and Fabric.

The goal is to standardize how data is modeled and integrated across a company:
the data library works as a shared business language, and pipelines consume it.
Configuration, contracts and policies are written in Python, not YAML.

Generated code never imports `daedaluspy` at runtime: the library you generate
carries its own base (`data/base/`, `governance/`), and each pipeline carries its
own `base/` folder (pipelines are always code separate from the library). Both are stamped
with the template version so `daedaluspy upgrade` can update them later.

Personal data is always masked when read through the library (HMAC-SHA256 by
default, plus `PARTIAL` and `REDACT`). There is no option to read it in the clear,
and reading an HMAC column fails when the key (`DATA_MASK_KEY`) is missing.
The company declares the laws it follows: LGPD, GDPR, CCPA or any other.

> Status: beta. See the [CHANGELOG](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/CHANGELOG.md).

## Installation

```bash
pip install daedaluspy pytest      # pytest runs daedaluspy test --unit
daedaluspy --version
```

Python 3.10 or newer.

This guide covers version 2.1. If `daedaluspy --version` shows an older number, run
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

- [Tutorial](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/getting_started.md), [concepts](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/concepts.md) and [troubleshooting](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/troubleshooting.md)
- [Entities and services](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/entities_and_services.md), [pipelines](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/pipeline_system.md) and [tests](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/tests.md)
- [Tables and catalogs](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/tables.md)
- [Personal data](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/personal_data.md), [privacy laws](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/privacy_laws.md) and [governance](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/governance.md)
- [Clouds](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/clouds.md), [wheels](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/wheel_distribution.md) and [upgrading](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/upgrade.md)
- [CLI reference](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/docs/cli.md)

## Contributing

See [CONTRIBUTING.md](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/CONTRIBUTING.md) and the [Code of Conduct](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/CODE_OF_CONDUCT.md).
To report a vulnerability, follow the [security policy](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/SECURITY.md); do not open a public issue.

## License

[MIT](https://github.com/Golden-Valley-Consulting/DaedalusPy/blob/main/LICENSE)
