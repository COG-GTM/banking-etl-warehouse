-- Replay of Talend job Load_DimAccount (tMSSqlInput -> tMap -> tMSSqlOutput)
-- tMSSqlInput  : SELECT account_id, customer_id, account_type, balance, date_opened, status FROM sample.dbo.account
--                balance is read as id_Integer, date_opened (DATETIME2) as id_Date
-- tMap         : 1:1 copy, no expressions
-- tMSSqlOutput : context.namaTabelTujuan = "DimAccount", CREATE_IF_NOT_EXISTS, INSERT.
--                Integer -> MONEY column; java.util.Date bound to a DATE column keeps only the date part.
USE DWH;
GO
SET NOCOUNT ON;
INSERT INTO dbo.DimAccount (AccountID, CustomerID, AccountType, Balance, DateOpened, Status)
SELECT a.account_id, a.customer_id, a.account_type,
       CAST(a.balance AS MONEY),
       CAST(a.date_opened AS DATE),
       a.status
FROM sample.dbo.account AS a;
GO
