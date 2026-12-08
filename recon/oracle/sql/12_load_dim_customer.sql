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
-- tMSSqlOutput : table "DimCustomer", CREATE_IF_NOT_EXISTS, INSERT (columns bound by name).
-- StringHandling.UPCASE is Java String.toUpperCase(); sources are plain ASCII, so UPPER() is identical.
USE DWH;
GO
SET NOCOUNT ON;
INSERT INTO dbo.DimCustomer (CustomerID, CustomerName, Address, CityName, StateName, Age, Gender, Email)
SELECT c.customer_id,
       UPPER(c.customer_name),
       UPPER(c.address),
       ci.city_name,
       st.state_name,
       c.age,
       UPPER(c.gender),
       c.email
FROM sample.dbo.customer AS c
LEFT JOIN sample.dbo.city  AS ci ON ci.city_id  = c.city_id
LEFT JOIN sample.dbo.state AS st ON st.state_id = ci.state_id;
GO
