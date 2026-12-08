-- Replay of Talend job Load_DimCustomer (main tMSSqlInput customer + lookups city, state -> tMap -> tMSSqlOutput)
-- tMap lookups row2 (city) and row3 (state): UNIQUE_MATCH, LOAD_ONCE, no innerJoin flag => LEFT OUTER JOIN
--   row2.city_id  = row1.city_id
--   row3.state_id = row2.state_id
-- tMap expressions:
--   CustomerName = StringHandling.UPCASE(row1.customer_name)
--   Address      = StringHandling.UPCASE(row1.address)
--   Age          = row1.age            (id_String -> INT target column, implicit conversion on insert)
--   Gender       = StringHandling.UPCASE(row1.gender)
--   Email        = row1.email          (unchanged)
--   CityName     = row2.city_name, StateName = row3.state_name
-- UNIQUE_MATCH returns one lookup row per key; city.city_id and state.state_id are primary keys in sample.bak,
-- so a plain LEFT JOIN is exact.
-- tMSSqlOutput : table "DimCustomer", CREATE_IF_NOT_EXISTS, INSERT (columns bound by name), DIE_ON_ERROR=false.
-- A row the target rejects (Age that does not convert to INT, value too long, duplicate CustomerID) is skipped and
-- logged while the rest commit, so rows are inserted one by one with TRY/CATCH and each reject is recorded
-- (same pattern as 13_load_fact_transaction.sql).
-- StringHandling.UPCASE is Java String.toUpperCase(); sources are plain ASCII, so UPPER() is identical.
USE DWH;
GO
SET NOCOUNT ON;
DECLARE @id INT, @name VARCHAR(8000), @addr VARCHAR(MAX), @city VARCHAR(8000), @state VARCHAR(8000),
        @age VARCHAR(8000), @gender VARCHAR(8000), @email VARCHAR(8000);
DECLARE src CURSOR LOCAL FAST_FORWARD FOR
    SELECT c.customer_id, UPPER(c.customer_name), UPPER(c.address), ci.city_name, st.state_name,
           c.age, UPPER(c.gender), c.email
    FROM sample.dbo.customer AS c
    LEFT JOIN sample.dbo.city  AS ci ON ci.city_id  = c.city_id
    LEFT JOIN sample.dbo.state AS st ON st.state_id = ci.state_id
    ORDER BY c.customer_id;
OPEN src;
FETCH NEXT FROM src INTO @id, @name, @addr, @city, @state, @age, @gender, @email;
WHILE @@FETCH_STATUS = 0
BEGIN
    BEGIN TRY
        INSERT INTO dbo.DimCustomer (CustomerID, CustomerName, Address, CityName, StateName, Age, Gender, Email)
        VALUES (@id, @name, @addr, @city, @state, @age, @gender, @email);
    END TRY
    BEGIN CATCH
        INSERT INTO talend_stage.dbo.talend_rejects
        VALUES ('Load_DimCustomer', 'DimCustomer', CAST(@id AS VARCHAR(100)), ERROR_NUMBER(), ERROR_MESSAGE());
    END CATCH;
    FETCH NEXT FROM src INTO @id, @name, @addr, @city, @state, @age, @gender, @email;
END;
CLOSE src;
DEALLOCATE src;
GO
