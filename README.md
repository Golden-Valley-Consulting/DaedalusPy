# DaedalusPy

**English** | [Português](README.pt-BR.md)

DaedalusPy is a code generation toolkit for data engineering. It scaffolds
**corporate data libraries** (typed entities with data contracts, governance,
integration services) and **modular pipelines** following the medallion layers
(`raw`, `clear`, `model`), on Azure, Fabric, Databricks, AWS, Google Cloud or Snowflake.
Tables are written as Parquet, Delta, Iceberg, SQL or T-SQL.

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

> Status: beta (2.1). See the [CHANGELOG](CHANGELOG.md).

## Installation

```bash
pip install daedaluspy pytest      # pytest runs daedaluspy test --unit
daedaluspy --version
```

Python 3.10 or newer.

This guide covers version 2.1. If `daedaluspy --version` shows an older number, 2.1 is not on
PyPI yet: install from source, as described in [CONTRIBUTING.md](CONTRIBUTING.md).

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

The [tutorial](docs/getting_started.md) (in Portuguese) goes through each step, including the business
rule. A complete example, with 7 steps and masked personal data, lives in [`examples/vendas/`](examples/vendas/).

## Commands

| Getting started | Day to day | Governance |
| --- | --- | --- |
| `create-lib`, `create-domain`, `create-data`, `create-pipeline`, `create-step` | `build`, `backfill` | `governance export` |
| `check` | `ls`, `lineage`, `freshness`, `docs` | `privacy ropa`, `privacy subject` |
| `seed`, `run`, `show`, `path` | `doctor`, `upgrade` | `retention` |
| `test` | `create-service`, `build-wheel`, `install-library` | `audit lake` |

`daedaluspy --help` lists them in the same groups, and the [CLI reference](docs/cli.md) has every option.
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

The guides are in Portuguese. Start at the [documentation index](docs/README.md):

- [Tutorial](docs/getting_started.md), [concepts](docs/concepts.md) and [troubleshooting](docs/troubleshooting.md)
- [Entities and services](docs/entities_and_services.md), [pipelines](docs/pipeline_system.md) and [tests](docs/tests.md)
- [Delta, Iceberg, SQL and T-SQL tables](docs/tables.md)
- [Personal data](docs/personal_data.md), [privacy laws](docs/privacy_laws.md) and [governance](docs/governance.md)
- [Clouds](docs/clouds.md), [wheels](docs/wheel_distribution.md) and [upgrading](docs/upgrade.md)
- [CLI reference](docs/cli.md)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md).
To report a vulnerability, follow the [security policy](SECURITY.md); do not open a public issue.

## License

[MIT](LICENSE)
