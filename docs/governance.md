# Governance

Who may read Berka's lakehouse, and what each reader sees.

## Groups

| Group | Who | May read | Sees personal data | Sees rows |
| :--- | :--- | :--- | :--- | :--- |
| `analysts` | the team that reads reports | `berka.gold` only | no | north and south Moravia only |
| `privacy_approved` | people cleared for personal data | (no grants of its own) | yes | every region |

Both are account groups, made with `scripts/group`. Access is given to groups, never to
people.

## Grants

- `USE CATALOG` on `berka`, and `USE SCHEMA` and `SELECT` on `berka.gold`, to `analysts`.
- `EXECUTE` on `berka.gold.refresh_monthly_volumes` to `analysts`.
- Nothing on `landing`, `bronze` or `silver`.

## Personal data in gold

| Column | Protected by | Readers outside `privacy_approved` see |
| :--- | :--- | :--- |
| `loan_book.birth_date` | the table mask `birth_date_mask` | `NULL` |
| `loan_book.gender` | the policy `hide_pii_text`, on columns tagged `pii` | `(hidden)` |

`loan_book` also has the row filter `moravia_only`: outside `privacy_approved`, only loans
in north and south Moravia. Masked and filtered tables can't be time-travelled.

## The procedure

`berka.gold.refresh_monthly_volumes` rebuilds `monthly_volumes` from `silver.trans` with its
owner's rights (`SQL SECURITY DEFINER`). Analysts may run it; they can't write to gold or
read silver themselves.

## How it was proved

On Free Edition, I left `privacy_approved` and read `loan_book`: 246
Moravian loans, with birth dates `NULL` and genders `(hidden)`. Back in the group, all 682
loans, unmasked. I am the only user, so the refusals of reads and writes are proved in
Lab 10, with a second identity.
