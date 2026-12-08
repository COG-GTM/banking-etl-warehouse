-- Replay of Talend job Load_FactTransaction
--   tMSSqlInput (sample.dbo.transaction_db)   -> tUnite mergeOrder 1
--   tFileInputExcel (transaction_excel.xlsx)   -> tUnite mergeOrder 2   (Sheet1, HEADER=1, typed cells)
--   tFileInputDelimited (transaction_csv.csv)  -> tUnite mergeOrder 3   (HEADER=1, ',' / '\n', date "dd-MM-yyyy HH:mm:ss")
--   tUnite -> tUniqRow (key transaction_id, UNIQUE output keeps the FIRST row seen per key)
--          -> tMap (1:1) -> tMSSqlOutput (context.namaTabelFakta = "FactTransaction", TABLE_ACTION=TRUNCATE,
--             INSERT, batch 10000, DIE_ON_ERROR=false)
-- tUnite emits the inputs in mergeOrder, each in its own file/result order, so "first seen" = lowest
-- (merge_order, src_row). Rows the target rejects (FK violations against DimAccount/DimBranch) are
-- statement-level errors: SQL Server skips that row, the rest of the batch commits, Talend logs and continues.
-- The cursor below inserts row by row with TRY/CATCH to reproduce exactly that and records each reject.
USE DWH;
GO
SET NOCOUNT ON;
TRUNCATE TABLE dbo.FactTransaction;

-- Dates stay DATETIME2(7) (source precision) until the single CAST to DATETIME at INSERT, so they are rounded
-- to the 1/300 s tick once, like the Databricks loader (CONTRACT 4209ac3), never .002 first and then .003.
DECLARE @united TABLE (
    merge_order INT, src_row INT, transaction_id INT, account_id INT, transaction_date DATETIME2(7),
    amount INT, transaction_type VARCHAR(4000), branch_id INT
);

INSERT INTO @united
SELECT 1, ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), t.transaction_id, t.account_id, t.transaction_date,
       t.amount, t.transaction_type, t.branch_id
FROM sample.dbo.transaction_db AS t;

INSERT INTO @united
SELECT 2, e.src_row, e.transaction_id, e.account_id, e.transaction_date, e.amount, e.transaction_type, e.branch_id
FROM talend_stage.dbo.transaction_excel AS e;

-- CSV text -> Talend types: id_Integer via Integer.parseInt, id_Date via pattern dd-MM-yyyy HH:mm:ss (style 105);
-- empty field -> NULL. Conversion is per row (TRY_CONVERT): a row with a non-empty value that does not convert goes
-- to tFileInputDelimited's REJECT flow (DIE_ON_ERROR=false) and never reaches tUnite; the rest of the file loads.
DECLARE @csv TABLE (
    src_row INT, raw_transaction_id VARCHAR(4000), transaction_id INT, account_id INT, transaction_date DATETIME2(7),
    amount INT, transaction_type VARCHAR(4000), branch_id INT, bad_field VARCHAR(100)
);
INSERT INTO @csv
SELECT c.src_row, c.raw_id, c.transaction_id, c.account_id, c.transaction_date, c.amount, c.transaction_type,
       c.branch_id,
       CASE WHEN c.transaction_id IS NULL THEN 'transaction_id'
            WHEN c.account_id IS NULL AND c.raw_account IS NOT NULL THEN 'account_id'
            WHEN c.transaction_date IS NULL AND c.raw_date IS NOT NULL THEN 'transaction_date'
            WHEN c.amount IS NULL AND c.raw_amount IS NOT NULL THEN 'amount'
            WHEN c.branch_id IS NULL AND c.raw_branch IS NOT NULL THEN 'branch_id' END
FROM talend_stage.dbo.transaction_csv_raw AS r
CROSS APPLY (SELECT NULLIF(r.account_id, '') AS raw_account, NULLIF(r.transaction_date, '') AS raw_date,
                    NULLIF(r.amount, '') AS raw_amount, NULLIF(r.branch_id, '') AS raw_branch) AS n
CROSS APPLY (SELECT r.src_row, r.transaction_id AS raw_id, n.raw_account, n.raw_date, n.raw_amount, n.raw_branch,
                    TRY_CONVERT(INT, r.transaction_id) AS transaction_id, TRY_CONVERT(INT, n.raw_account) AS account_id,
                    TRY_CONVERT(DATETIME2(7), n.raw_date, 105) AS transaction_date,
                    TRY_CONVERT(INT, n.raw_amount) AS amount, r.transaction_type,
                    TRY_CONVERT(INT, n.raw_branch) AS branch_id) AS c
WHERE LEN(r.transaction_id) > 0;   -- REMOVE_EMPTY_ROW=true

INSERT INTO talend_stage.dbo.talend_rejects
SELECT 'Load_FactTransaction', 'tFileInputDelimited_1', LEFT(raw_transaction_id, 100), NULL,
       'unparseable ' + bad_field + ' (CSV row ' + CAST(src_row AS VARCHAR(10)) + ')'
FROM @csv WHERE bad_field IS NOT NULL;

INSERT INTO @united
SELECT 3, src_row, transaction_id, account_id, transaction_date, amount, transaction_type, branch_id
FROM @csv WHERE bad_field IS NULL;

DECLARE @id INT, @acct INT, @dt DATETIME2(7), @amt INT, @type VARCHAR(4000), @branch INT;
DECLARE uniq CURSOR LOCAL FAST_FORWARD FOR
    SELECT transaction_id, account_id, transaction_date, amount, transaction_type, branch_id
    FROM (
        SELECT u.*, ROW_NUMBER() OVER (PARTITION BY u.transaction_id ORDER BY u.merge_order, u.src_row) AS rn
        FROM @united AS u
    ) AS x
    WHERE x.rn = 1
    ORDER BY merge_order, src_row;
OPEN uniq;
FETCH NEXT FROM uniq INTO @id, @acct, @dt, @amt, @type, @branch;
WHILE @@FETCH_STATUS = 0
BEGIN
    BEGIN TRY
        INSERT INTO dbo.FactTransaction (TransactionID, AccountID, TransactionDate, Amount, TransactionType, BranchID)
        VALUES (@id, @acct, CAST(@dt AS DATETIME), CAST(@amt AS MONEY), @type, @branch);
    END TRY
    BEGIN CATCH
        INSERT INTO talend_stage.dbo.talend_rejects
        VALUES ('Load_FactTransaction', 'FactTransaction', CAST(@id AS VARCHAR(100)), ERROR_NUMBER(), ERROR_MESSAGE());
    END CATCH;
    FETCH NEXT FROM uniq INTO @id, @acct, @dt, @amt, @type, @branch;
END;
CLOSE uniq;
DEALLOCATE uniq;
GO
