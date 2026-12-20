# Table formats: Delta Lake and Apache Iceberg

Both add a metadata layer to Parquet files, so a folder of files behaves like a database
table: each change is a commit, readers see whole versions only, old versions can be read,
and writes are checked against a schema.

**Delta Lake** records versions in `_delta_log/`, one JSON file per commit. Each commit
adds and removes data files; replaying the log gives any version. Writing the next numbered
file makes a commit current.

**Apache Iceberg** records versions in a tree: a table metadata file points to a manifest
list for each snapshot, which points to manifests listing data files. A catalog holds the
pointer to the current metadata file, and a commit swaps that pointer.

**UniForm** writes Iceberg metadata for a Delta table, over the same Parquet files, so
Iceberg engines can read it. It needs column mapping, no deletion vectors, and a catalog
(Unity Catalog on Databricks; a Hive Metastore elsewhere). On my laptop, with path-based
tables, the setting was accepted but no Iceberg metadata was written.

**For this project:** Delta Lake, because the platform is Databricks and Unity Catalog. If
another engine needs to read a table, UniForm on Databricks makes it readable as Iceberg.
