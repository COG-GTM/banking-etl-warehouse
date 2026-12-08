# Kestrel Bank — T-SQL oracle (the BEFORE system, running)

`run_oracle.sh` rebuilds the legacy Kestrel Bank warehouse on **SQL Server 2022** (`mcr.microsoft.com/mssql/server:2022-latest`) from the repository's own inputs and exports every table and stored-procedure result as typed JSON. The Databricks port is reconciled against these files.

```bash
recon/oracle/run_oracle.sh all      # extract + replay (default)
recon/oracle/run_oracle.sh extract  # restore sample.bak, write data_sources/extracted/*.csv
recon/oracle/run_oracle.sh replay   # restore, create DWH, replay Talend, run procs, write output/*.json
```
Needs Docker and Python 3 (a venv with `pymssql`/`openpyxl` is created in `recon/oracle/.venv`). The container is disposable (`ORACLE_CONTAINER`, `ORACLE_PORT` override the defaults `kestrel_oracle_mssql` / `14333`). The SA password is generated per run and never written to disk. The repository is mounted read-only at `/repo`.

## Steps (each one is timed in `output/oracle_run.json`)
1. **startup** – start the container and wait for `SELECT 1`.
2. **restore** – `RESTORE DATABASE sample FROM DISK='/repo/data_sources/sample.bak' WITH MOVE ...`.
3. **extract** (extract/all) – each source table → `data_sources/extracted/<table>.csv`, DATE as `yyyy-MM-dd`, DATETIME as `yyyy-MM-dd HH:mm:ss.SSS`, DATETIME2 as `yyyy-MM-dd HH:mm:ss.fffffff` (`CONVERT(varchar, x, 121)`), everything else `CAST(col AS VARCHAR(MAX))`; ordered by primary key.
4. **create_tables** – `sql_scripts/01_create_tables.sql` unchanged (creates `DWH` and the star schema with its PK/FK constraints).
5. **stage** – `sql/00_stage.sql` creates `talend_stage`; `transaction_csv.csv` is bulk loaded as text (`FIRSTROW=2`) and `transaction_excel.xlsx` is read with openpyxl from typed cells (header row skipped).
6. **talend_load** – one script per Talend job (`sql/1*_load_*.sql`), rows and rejects recorded.
7. **canonical_fixtures** – edge-case values hashed by Python and by `HASHBYTES` (`output/canonical_fixtures.json`).
8. **proc_batch** – each `CREATE PROCEDURE` from `sql_scripts/02_create_procedures.sql` as its own batch (the file has a `PRINT` before each `CREATE PROCEDURE`, so it can't run as one batch).
9. **proc_exec** – `sp_DailyTransaction` over `MIN..MAX(CAST(TransactionDate AS DATE))` of `FactTransaction`, then `sp_BalancePerCustomer` once per distinct `DimCustomer.CustomerName`.

`output/oracle_run.log` is the full console log of the same run.

## Talend replay rules (from the `.item` XML inside `talend_jobs/*.zip`)
| Job | Talend design | Replay |
|---|---|---|
| `Load_DimBranch` | `tMSSqlInput` `branch` → `tMap` 1:1 → `tMSSqlOutput` `DimBranch` | `INSERT ... SELECT branch_id, branch_name, branch_location` |
| `Load_DimAccount` | `account` → `tMap` 1:1 → `DimAccount` | `balance` → MONEY, `date_opened` → DATE |
| `Load_DimCustomer` | `customer` + `tMap` lookups `city` (on `city_id`) and `state` (on `city.state_id`), unique match, no inner join → `tMap` with `StringHandling.UPCASE` on name, address, gender | `LEFT JOIN city`, `LEFT JOIN state`, `UPPER(...)` on the same three columns |
| `Load_FactTransaction` | `tUnite` of `transaction_db` (merge order 1), `transaction_excel.xlsx` (2, `Sheet1`, `HEADER=1`), `transaction_csv.csv` (3, `HEADER=1`, `,`, date pattern `dd-MM-yyyy HH:mm:ss`, `REMOVE_EMPTY_ROW`) → `tUniqRow` on `transaction_id` → `tMap` 1:1 → `tMSSqlOutput` (`TRUNCATE`, insert, batch 10000, `DIE_ON_ERROR=false`) | Union with `(merge_order, source_row)`; keep the first row per `transaction_id` (Excel wins over CSV for ids 14 and 15); CSV dates parsed with style 105; row-by-row insert with `TRY/CATCH`, so FK violations skip the row and are logged to `talend_rejects` like Talend's reject flow |

Result: `FactTransaction` 22 rows; transactions 23, 24 and 25 reference accounts 22/23 that are not in `DimAccount` and are rejected (`output/talend_rejects.json`).

## Output format
Every table/procedure result file has `columns` (name + SQL Server type), `row_count`, typed `rows`, `table_checksum`, `column_checksums`, `row_hashes` and `tsql_hashbytes`. Hashes follow `databricks/CONTRACT.md` → *Canonical row hash*. Python computes them from the typed values, and SQL Server recomputes them with `HASHBYTES('SHA2_256')` over UTF-8 text. The run fails if the two disagree.
`talend_rejects.json` is `{name, row_count, rows[{job, target_table, key_value, error_number, error_message}]}`. `extract`-only runs write `oracle_extract_run.{json,log}` and leave the replay record untouched.
`sp_BalancePerCustomer.json` holds the union of all calls plus `calls[]` with each customer's parameters, rows and checksum.
