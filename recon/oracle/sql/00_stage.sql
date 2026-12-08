-- Kestrel Bank T-SQL oracle: staging area for the two flat-file sources of Load_FactTransaction.
-- Kept in its own database so DWH holds exactly what 01_create_tables.sql defines.
IF DB_ID('talend_stage') IS NULL CREATE DATABASE talend_stage;
GO
USE talend_stage;
GO
DROP TABLE IF EXISTS dbo.transaction_csv_raw;
DROP TABLE IF EXISTS dbo.transaction_excel;
DROP TABLE IF EXISTS dbo.talend_rejects;
DROP VIEW IF EXISTS dbo.transaction_csv_load;
GO
-- tFileInputDelimited reads every field as text first (CSV_OPTION=false, TRIMALL=false, no enclosure handling).
-- src_row is the file row order: BULK INSERT goes through transaction_csv_load and the IDENTITY numbers rows
-- as they are read, so tUniqRow's "first seen" within the file is stable.
CREATE TABLE dbo.transaction_csv_raw (
    src_row INT IDENTITY(1,1) NOT NULL,
    transaction_id VARCHAR(4000), account_id VARCHAR(4000), transaction_date VARCHAR(4000),
    amount VARCHAR(4000), transaction_type VARCHAR(4000), branch_id VARCHAR(4000)
);
GO
CREATE VIEW dbo.transaction_csv_load AS
SELECT transaction_id, account_id, transaction_date, amount, transaction_type, branch_id FROM dbo.transaction_csv_raw;
GO
-- tFileInputExcel hands typed cells to the flow (numeric -> Integer, date cell -> java.util.Date);
-- oracle.py reads Sheet1 with openpyxl and inserts the typed values here with their sheet row number.
CREATE TABLE dbo.transaction_excel (
    src_row INT NOT NULL, transaction_id INT, account_id INT, transaction_date DATETIME2(0),
    amount INT, transaction_type VARCHAR(4000), branch_id INT
);
-- tMSSqlOutput DIE_ON_ERROR=false: rows the target rejects are skipped and logged, the job continues.
CREATE TABLE dbo.talend_rejects (
    job VARCHAR(100), target_table VARCHAR(100), key_value VARCHAR(100),
    error_number INT, error_message NVARCHAR(4000)
);
GO
