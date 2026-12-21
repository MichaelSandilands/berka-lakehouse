-- Silver loans as a Lakeflow Spark Declarative Pipeline.
-- The same columns and rules as silver_loan() and RULES["loan"] in the package,
-- written as one SQL statement with expectations.
CREATE OR REFRESH MATERIALIZED VIEW loan (
  CONSTRAINT loan_id_present EXPECT (loan_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT amount_positive EXPECT (amount > 0) ON VIOLATION DROP ROW,
  CONSTRAINT known_status EXPECT (loan_status IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT equal_payments EXPECT (amount = monthly_payment * duration_months)
)
COMMENT 'Silver loans, built by a declarative pipeline from berka.bronze.loan'
AS SELECT
  try_cast(loan_id AS INT) AS loan_id,
  try_cast(account_id AS INT) AS account_id,
  try_to_date(concat('19', `date`), 'yyyyMMdd') AS granted_on,
  try_cast(amount AS DECIMAL(15, 2)) AS amount,
  try_cast(duration AS INT) AS duration_months,
  try_cast(payments AS DECIMAL(15, 2)) AS monthly_payment,
  CASE status
    WHEN 'A' THEN 'finished, paid'
    WHEN 'B' THEN 'finished, not paid'
    WHEN 'C' THEN 'running, on track'
    WHEN 'D' THEN 'running, in debt'
  END AS loan_status,
  _source_file,
  _loaded_at
FROM berka.bronze.loan
