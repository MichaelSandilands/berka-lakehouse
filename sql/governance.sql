-- Who may read berka, and what each reader sees: Lab 07's governance, as one file.
-- Run after the gold tables exist, the groups `analysts` and `privacy_approved` exist, and the
-- governed tag `pii` exists. Every statement can run again safely.

GRANT USE CATALOG ON CATALOG berka TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA berka.gold TO `analysts`;

-- Birth dates: a table mask.
CREATE OR REPLACE FUNCTION berka.gold.birth_date_mask(birth_date DATE) RETURNS DATE
    COMMENT 'Birth dates for privacy_approved only'
    RETURN CASE WHEN is_account_group_member('privacy_approved') THEN birth_date END;
ALTER TABLE berka.gold.loan_book ALTER COLUMN birth_date SET MASK berka.gold.birth_date_mask;

-- Rows: north and south Moravia only, outside privacy_approved.
CREATE OR REPLACE FUNCTION berka.gold.moravia_only(region STRING) RETURNS BOOLEAN
    COMMENT 'Moravian loans, or every loan for privacy_approved'
    RETURN is_account_group_member('privacy_approved') OR region IN ('north Moravia', 'south Moravia');
ALTER TABLE berka.gold.loan_book SET ROW FILTER berka.gold.moravia_only ON (region);

-- Text tagged pii: one policy for the whole schema.
CREATE OR REPLACE FUNCTION berka.gold.text_mask(value STRING) RETURNS STRING
    COMMENT 'Text for privacy_approved only'
    RETURN CASE WHEN is_account_group_member('privacy_approved') THEN value ELSE '(hidden)' END;
ALTER TABLE berka.gold.loan_book ALTER COLUMN gender SET TAGS ('pii');
CREATE OR REPLACE POLICY hide_pii_text ON SCHEMA berka.gold
    COMMENT 'Masks every text column tagged pii'
    COLUMN MASK berka.gold.text_mask TO `account users`
    FOR TABLES MATCH COLUMNS has_tag('pii') AS c ON COLUMN c;

-- One refresh analysts may run, with its owner's rights.
CREATE OR REPLACE PROCEDURE berka.gold.refresh_monthly_volumes() LANGUAGE SQL SQL SECURITY DEFINER
    COMMENT 'Rebuilds gold.monthly_volumes from silver.trans'
    AS BEGIN INSERT OVERWRITE berka.gold.monthly_volumes SELECT trunc(trans_date, 'MM') AS month, direction, count(*) AS transactions, sum(amount) AS amount FROM berka.silver.trans GROUP BY ALL; END;
GRANT EXECUTE ON PROCEDURE berka.gold.refresh_monthly_volumes TO `analysts`;
