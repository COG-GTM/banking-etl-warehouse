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

DECLARE @united TABLE (
    merge_order INT, src_row INT, transaction_id INT, account_id INT, transaction_date DATETIME2(0),
    amount INT, transaction_type VARCHAR(4000), branch_id INT
);

INSERT INTO @united
SELECT 1, ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), t.transaction_id, t.account_id, t.transaction_date,
       t.amount, t.transaction_type, t.branch_id
FROM sample.dbo.transaction_db AS t;

INSERT INTO @united
SELECT 2, e.src_row, e.transaction_id, e.account_id, e.transaction_date, e.amount, e.transaction_type, e.branch_id
FROM talend_stage.dbo.transaction_excel AS e;

-- CSV text -> Talend types: id_Integer via Integer.parseInt, id_Date via pattern dd-MM-yyyy HH:mm:ss (style 105).
INSERT INTO @united
SELECT 3, ROW_NUMBER() OVER (ORDER BY (SELECT NULL)),
       CAST(r.transaction_id AS INT), CAST(r.account_id AS INT),
       CONVERT(DATETIME2(0), r.transaction_date, 105),
       CAST(r.amount AS INT), r.transaction_type, CAST(r.branch_id AS INT)
FROM talend_stage.dbo.transaction_csv_raw AS r
WHERE LEN(r.transaction_id) > 0;   -- REMOVE_EMPTY_ROW=true

DECLARE @id INT, @acct INT, @dt DATETIME2(0), @amt INT, @type VARCHAR(4000), @branch INT;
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
