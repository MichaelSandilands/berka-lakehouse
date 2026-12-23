# berka-lakehouse

[![CI](https://github.com/MichaelSandilands/berka-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/MichaelSandilands/berka-lakehouse/actions/workflows/ci.yml)

Berka's Czech bank data as a lakehouse: bronze, silver and gold layers in Delta Lake, built
with Spark and governed in Unity Catalog on Databricks. Built lab by lab in Phase 3 of a data
engineering curriculum.

## What it shows so far

- Spark transformations as a typed Python library, tested on a local Spark with pytest
- ruff, mypy strict, coverage and pre-commit on every change
- CI on every pull request, with Java, and every action pinned to a full commit
- Raw data kept out of Git and checked by SHA-256

## How to check it

Needs Linux, uv, and Java 17, 21 or 25.

    uv sync --locked
    uv run ruff check && uv run ruff format --check && uv run mypy && uv run pytest --cov

## The data

Put Berka's eight `.asc` files in `data/raw/`, then check them:

    sha256sum -c data/raw.sha256

**Berka:** the Czech bank financial dataset from the PKDD'99 Discovery Challenge, taken from
https://github.com/jlacko/berka-dataset. That repository states no licence, so the files are
not copied here.

## Layout

    src/berka_lakehouse/   the library
    tests/                 tests, run on a local Spark
    lab/                   the lab notebooks, each in three editor versions
    data/raw.sha256        checksums of the raw files
    .github/workflows/     the CI workflow

## Running on Azure

The same code runs on a serverless Azure Databricks workspace in North Europe, reading a data
lake that nobody can open with a key.

```mermaid
flowchart LR
    laptop["Laptop: tests on local Spark"] -->|"pull request, CI"| github["GitHub"]
    laptop -->|"lake-files upload, az login"| landing
    github -->|"Git folder"| workspace
    subgraph lakehouse_rg["rg-berka-lakehouse (kept)"]
        landing["ADLS Gen2: landing/berka/raw"]
        managed["ADLS Gen2: lakehouse"]
        vault["Key Vault"]
    end
    subgraph compute_rg["rg-berka-compute (deleted after use)"]
        workspace["Serverless workspace"]
        connector["Access Connector: managed identity"]
    end
    workspace -->|"Unity Catalog, as the connector"| landing
    workspace -->|"Unity Catalog, as the connector"| managed
    connector -.->|"Storage Blob Data Contributor"| landing
```

| Layer | Schema | What it guarantees |
| :--- | :--- | :--- |
| Landing | `berka.landing.files`, an external volume on `landing/berka/raw` | Berka's files, unchanged; checked against `data/raw.sha256` before use. |
| Bronze | `berka.bronze` | Every row of every file, as text, with where and when it was loaded; append-only. |
| Silver | `berka.silver` | Real types, English codes, one row per key; rule-breaking rows quarantined. |
| Gold | `berka.gold` | Reporting tables reconciled with silver; the only schema analysts can read. |

Who sees what is in [docs/governance.md](docs/governance.md) and [docs/access.md](docs/access.md):
analysts read gold only, see two regions, and never see birth dates or genders. That was
proved with a second identity, `analyst`, which could read gold, couldn't write it, couldn't
read silver, and could run the one refresh procedure it was given.

![Lineage of berka.gold.loan_book](docs/img/lineage.png)

**What it cost.** EUR <amount> over <days> days, from Cost Management, nearly all of it
serverless compute. The workspace and its connector were deleted afterwards; the storage
account and key vault cost cents a month.

## Licence

The code is MIT. See [LICENSE](LICENSE). The data is not covered by it.
