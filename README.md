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

## Licence

The code is MIT. See [LICENSE](LICENSE). The data is not covered by it.
