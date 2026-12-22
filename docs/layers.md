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

## Silver

`berka.silver` holds six tables built from bronze: `account`, `client`, `disp`, `district`,
`loan` and `trans`. Each has real types (money as `DECIMAL(15,2)`), Berka's codes in English,
one row per key (the latest load wins), and `_source_file` and `_loaded_at` from bronze.

The tables are declared first, with `NOT NULL` columns and `CHECK` constraints, and rebuilt
by overwriting rows by name, so the rules stay. Before writing, each row is checked against
`RULES`: a `warn` rule is counted, a `drop` rule sends the row to the table's `_quarantine`
table with the rules it broke, and a `fail` rule stops the build.

`client.birth_date` and `client.gender` are personal data, decoded from the birth number,
which silver drops.

Silver was reconciled with Phase 1: every table's row count, the credit and debit split,
the loan statuses and the gender split all match. `loan` was also built as a declarative
pipeline with the same rules; the two tables hold the same 682 rows.

## Gold

`berka.gold` holds three tables built from silver, and it is the only layer readers get.

| Table | One row per | Holds |
| :--- | :--- | :--- |
| `loan_book` | loan | the loan, its account's district and region, the owner's birth date and gender |
| `loan_portfolio` | district with loans | loans, money lent, bad loans and their share |
| `monthly_volumes` | month and direction | transactions and money |

The tables are declared first, with comments, and rebuilt by overwriting rows by name, so
their grants, masks and filters stay. Gold was reconciled with silver: 682 loans and
103,261,740.00 lent, 76 of them bad, and 405,083 credits and 651,237 debits.
