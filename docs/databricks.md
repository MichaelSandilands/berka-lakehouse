# Running on Databricks

Tests and CI run on local Spark. The same package also runs on Databricks, through
Databricks Connect, against a Databricks Free Edition workspace.

## Two environments

`.venv` holds local Spark and Delta Lake (the `local` dependency group, installed by
default). `.venv-databricks` holds Databricks Connect (the `databricks` group). They can't
share one environment, because both install `pyspark`, so `pyproject.toml` declares them as
conflicting. `scripts/on-databricks` runs any command in the Databricks one:

    scripts/on-databricks python

## Signing in

The Databricks CLI signs in through the browser and keeps its token in the desktop keyring:

    databricks auth login --host https://<workspace>.cloud.databricks.com --profile free

Code then connects with `DatabricksSession.builder.profile("free").serverless().getOrCreate()`.
No token is ever written to a file.

## Data

Berka's raw files are uploaded, unchanged, to the volume `berka.landing.files`:

    for f in data/raw/*.asc; do
        databricks fs cp "$f" "dbfs:/Volumes/berka/landing/files/$(basename "$f")" --overwrite
    done

Free Edition runs on AWS in eu-west-1 (Ireland), for non-commercial use, with a daily quota.

