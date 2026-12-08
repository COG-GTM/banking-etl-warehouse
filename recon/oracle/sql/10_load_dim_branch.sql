-- Replay of Talend job Load_DimBranch (tMSSqlInput -> tMap -> tMSSqlOutput)
-- tMSSqlInput  : SELECT branch_id, branch_name, branch_location FROM sample.dbo.branch (no trim)
-- tMap         : 1:1 copy, no expressions
-- tMSSqlOutput : table context.namaTabel = "DimBranch", CREATE_IF_NOT_EXISTS (table already exists), INSERT
USE DWH;
GO
SET NOCOUNT ON;
INSERT INTO dbo.DimBranch (BranchID, BranchName, BranchLocation)
SELECT b.branch_id, b.branch_name, b.branch_location
FROM sample.dbo.branch AS b;
GO
