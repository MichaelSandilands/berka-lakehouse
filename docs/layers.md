# Layers

## Bronze

`berka.bronze` holds Berka's eight files exactly as they arrived: one table per file, every
column as text. Nothing is parsed, so nothing is lost or changed on the way in.

Every row has four more columns:

| Column | Holds |
| :--- | :--- |
| `_source_file` | The file the row came from |
| `_source_modified` | When that file was last changed |
| `_loaded_at` | When the row was loaded |
| `_run_id` | The run that loaded it |

`load_bronze` uses Auto Loader with a checkpoint per table, so each file is loaded once,
however often it runs. A column a file has but the schema doesn't is kept in `_rescued_data`.
The tables are append-only (`delta.appendOnly`): corrections arrive as new rows.
