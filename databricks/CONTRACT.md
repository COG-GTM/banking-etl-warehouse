# Kestrel Bank — Talend/SQL Server → Databricks migration contract

Frozen interface shared by every worker on this integration branch. Change it only in the foundation PR.

## Naming
- Catalog: `migration_demo` (service principal cannot create catalogs).
- Run prefix: `KESTREL_SCHEMA_PREFIX` env var / `prefix` job parameter. This run: `kestrel_fs_1796750899_`.
- Schemas: `<prefix>bronze`, `<prefix>silver`, `<prefix>gold`, `<prefix>recon`.
- Worker scratch schema for live tests: `<prefix>scr_<ticket_key_lower>` (e.g. `kestrel_fs_1796750899_scr_mba_3992`). Never write to another worker's scratch schema.
- Helpers: `kestrel_etl.config` (`schema(layer, prefix=None)`, `table(layer, name, prefix=None)`).

## Layers
| Layer | Tables | Owner |
|---|---|---|
| bronze | `customer`, `city`, `state`, `account`, `branch`, `transaction_db` (from `data_sources/sample.bak`), `transaction_csv`, `transaction_excel` — every source column as STRING plus `_row_number` (1-based source row order, BIGINT), `_source` and `_ingested_at` | foundation |
| silver | typed, cleansed copies (one module per Talend job) | job workers |
| gold | `dim_branch`, `dim_account`, `dim_customer`, `fact_transaction` — same column names/order as `sql_scripts/01_create_tables.sql` | job workers |
| gold | `rpt_daily_transaction`, `rpt_balance_per_customer` + UC SQL functions `sp_daily_transaction`, `sp_balance_per_customer` | proc workers |
| recon | `dq_results`, `recon_*` | DQ / recon workers |

Bronze is append-only ingestion history: every row of one ingestion batch of a table shares one non-null `_ingested_at`; silver/gold loaders read only the latest batch (`_ingested_at = max(_ingested_at)`). An empty source fails ingestion instead of writing an empty batch, so the latest batch always reflects the current input.

Bronze date text: `transaction_excel` stores date/time cells as `yyyy-MM-dd HH:mm:ss` decoded from the workbook (never an Excel serial number); SQL Server sources store `DATE` as `yyyy-MM-dd` (no time) `DATETIME` as `yyyy-MM-dd HH:mm:ss.SSS` and `DATETIME2` (e.g. `transaction_db.transaction_date`) as `CONVERT(varchar, x, 121)` text `yyyy-MM-dd HH:mm:ss.fffffff`; loaders writing a gold TIMESTAMP that SQL Server stores as `DATETIME` apply the same 1/300 s rounding, storing the millisecond value SQL Server displays (last digit .xx0/.xx3/.xx7, e.g. the second tick is `.007`, never `.006`); CSV dates stay exactly as in the file (`dd-MM-yyyy HH:mm:ss`).

Proc ports must reproduce SQL Server default collation `SQL_Latin1_General_CP1_CI_AS`: case-insensitive `LIKE` and `=` (e.g. `Status = 'active'`, `TransactionType = 'Deposit'`), trailing spaces ignored in `=`.

Gold column types: INT → INT, MONEY → DECIMAL(19,4), DATE → DATE, DATETIME → TIMESTAMP, VARCHAR(n) → STRING.

## Code layout (`databricks/`)
- `src/kestrel_etl/config.py`, `src/kestrel_etl/utils.py`, `src/kestrel_etl/bronze/` — foundation
- `src/kestrel_etl/jobs/load_dim_branch.py`, `load_dim_account.py`, `load_dim_customer.py`, `load_fact_transaction.py` — one per Talend job; each exposes `run(spark, prefix) -> dict` (row counts) and `transform(...) -> DataFrame` pure functions for local tests
- `src/kestrel_etl/procs/daily_transaction.py`, `balance_per_customer.py` — `run(spark, prefix, **params) -> DataFrame`
- `src/kestrel_etl/dq/checks.py`
- `src/kestrel_etl/recon/` — Databricks-side canonical row hashing
- `entrypoints/<task>.py` — `spark_python_task` files (bootstrap `sys.path` from `inspect.currentframe().f_code.co_filename`)
- `tests/` — local pytest (pyspark==4.0.1, delta-spark==4.0.0)
- `recon/` (repo root) — T-SQL oracle harness (SQL Server 2022 container) and comparison/report tooling
- `dashboard/` (repo root) — Kestrel-branded reconciliation dashboard

## Canonical row hash (both engines must produce identical strings)
Per column, canonical text: NULL → `\N`; INT → decimal digits; DECIMAL/MONEY → fixed 4 decimals (`1500000.0000`); DATE → `yyyy-MM-dd`; TIMESTAMP/DATETIME → `yyyy-MM-dd HH:mm:ss.SSS` (milliseconds, wall-clock value with no timezone conversion: run Spark with `spark.sql.session.timeZone=UTC`); STRING → value as-is (no trim) with `\` → `\\`, `|` → `\|`, LF → `\n`, CR → `\r` escaped, so a literal `\N` or `|` can't collide with NULL or the delimiter. Escape in one pass (equivalently: `\` first, then `|`, LF, CR) so a real newline and the literal text `\n` hash differently.
Timestamps are hashed as stored in each engine: SQL Server `DATETIME` rounds to .000/.003/.007 s, so the Databricks load must produce the same stored value (the source data is whole seconds); shared parity fixtures must include `.003`/`.007` and real-newline vs literal `\n` cases.
Row string = canonical columns joined with `|` in DDL order. Row hash = lowercase hex SHA-256 of the UTF-8 row string.
Table checksum = SHA-256 of the row hashes sorted ascending and joined with `\n`. Column hash = same, over the single canonical column.

## Sources (foundation, MBA-4024)
Extracts of `data_sources/sample.bak` (SQL Server 2022, `recon/oracle/run_oracle.sh extract`) live in `data_sources/extracted/<table>.csv`: header row, UTF-8, `,`-separated, RFC 4180 quoting, value = exact source text: DATE → `yyyy-MM-dd`, DATETIME → `yyyy-MM-dd HH:mm:ss.SSS`, DATETIME2 → `yyyy-MM-dd HH:mm:ss.fffffff` (both `CONVERT(varchar, x, 121)`; the source DATETIME2(0) columns are cast to DATETIME2(7) first so the text always has 7 fractional digits), everything else `CAST(col AS VARCHAR(MAX))`, SQL NULL → empty field (the source has no NULLs and no empty strings). Types are also in `data_sources/extracted/_source_types.json`.

| Table | Rows | Source columns (SQL Server type) |
|---|---|---|
| `customer` | 20 | `customer_id` INT, `customer_name` VARCHAR(50), `address` VARCHAR(MAX), `city_id` INT, `age` VARCHAR(3), `gender` VARCHAR(10), `email` VARCHAR(50) |
| `city` | 52 | `city_id` INT, `city_name` VARCHAR(50), `state_id` INT |
| `state` | 9 | `state_id` INT, `state_name` VARCHAR(50) |
| `account` | 21 | `account_id` INT, `customer_id` INT, `account_type` VARCHAR(10), `balance` INT, `date_opened` DATETIME2 (text `yyyy-MM-dd HH:mm:ss.fffffff`), `status` VARCHAR(10) |
| `branch` | 5 | `branch_id` INT, `branch_name` VARCHAR(50), `branch_location` VARCHAR(50) |
| `transaction_db` | 10 | `transaction_id` INT, `account_id` INT, `transaction_date` DATETIME2 (text `yyyy-MM-dd HH:mm:ss.fffffff`), `amount` INT, `transaction_type` VARCHAR(50), `branch_id` INT |
| `transaction_csv` | 12 | `data_sources/transaction_csv.csv` as-is: `transaction_id`, `account_id`, `transaction_date` (`dd-MM-yyyy HH:mm:ss`), `amount`, `transaction_type`, `branch_id` |
| `transaction_excel` | 7 | `data_sources/transaction_excel.xlsx` `Sheet1`, header row 1; typed cells → text: integers as digits, date/time cells `yyyy-MM-dd HH:mm:ss` (never Excel serials) |

## Bronze (foundation)
- `kestrel_etl.bronze.run(spark, prefix=None, source=None, catalog=None) -> {table: batch_rows}` appends one batch to `<catalog>.<prefix>bronze.<table>` (Delta, append-only) for the 8 tables above, in source column order, every column STRING; empty field → NULL. Extra columns: `_source` STRING (`sample.bak:dbo.<table>`, `transaction_csv.csv`, `transaction_excel.xlsx`) and `_ingested_at` TIMESTAMP (one non-null UTC value per table per run, microsecond precision). A source with no data rows raises `ValueError`; every selected source is read and checked before any table is written, so a failed run writes no batch at all. `kestrel_etl.utils.latest_batch(spark, full_name)` returns the rows with `_ingested_at = max(_ingested_at)`.
- Source files on Databricks: **workspace files**. `databricks/` and `data_sources/` (without `sample.bak`) are imported side by side, e.g. `/Workspace/Users/<service principal application id>/kestrel_fs_1796750899_/mba_4024/{databricks,data_sources}`; bronze reads `<root>/data_sources` relative to the installed `kestrel_etl` package. Override with `KESTREL_SOURCE_DIR` or `entrypoints/bronze.py --source-dir`. Files are read with plain Python (`csv`, `openpyxl`), so the job environment needs `openpyxl` (`environments[].spec.dependencies`).
- Shared bronze is written only by the foundation run; wave-2 workers read it (or seed their scratch schema with `bronze.run(spark, "<prefix>scr_<ticket>_")`-style prefixes from the same files).

## Pipeline entrypoint (foundation)
`entrypoints/run_pipeline.py [--prefix P] [--catalog C] [--stages a,b] [--job-id {{job.id}} --run-id {{job.run_id}} --task-run-id {{task.run_id}} --task-key {{task.name}}]` runs, in order: `bronze` (`kestrel_etl.bronze`), `load_dim_branch`, `load_dim_account`, `load_dim_customer`, `load_fact_transaction` (`kestrel_etl.jobs.<name>`), `daily_transaction`, `balance_per_customer` (`kestrel_etl.procs.<name>`), `dq` (`kestrel_etl.dq.checks`, else `kestrel_etl.dq`), `recon` (`kestrel_etl.recon.reconcile`, else `kestrel_etl.recon`). Each stage calls `module.run(spark, prefix)`; a module that is not on the branch yet is reported `missing`, a stage that raises is `failed` and later stages are `skipped` (the task exits 1 after the summary); `--strict` (set on every `databricks.yml` task) also fails on a missing module. Overall `status`: `succeeded`, `incomplete` (some stage missing) or `failed`. stdout is one JSON document: `stages[]`, `row_counts` (`"<layer>.<table>": rows` for every table in the run's schemas; a table that cannot be counted maps to the string `"error: <ExceptionType>"`, and if listing fails `row_counts` is `{"error": "..."}`), `run_context` (job/run/task-run ids, `run_page_url`). `databricks.yml` defines the 9-task DAG (each task = `run_pipeline.py --stages <task>`) and a single-task variant.

## T-SQL oracle (foundation, `recon/oracle/`)
`recon/oracle/run_oracle.sh [extract|replay|all]` produces `recon/oracle/output/`: `DimBranch.json`, `DimAccount.json`, `DimCustomer.json`, `FactTransaction.json`, `sp_DailyTransaction.json`, `sp_BalancePerCustomer.json`, `talend_rejects.json`, `canonical_fixtures.json`, `summary.json`, and the run record `oracle_run.json` + `oracle_run.log` (`replay`/`all`; `extract` only rewrites `data_sources/extracted/` and records itself in `oracle_extract_run.{json,log}`). `talend_rejects.json` is `{name, row_count, rows[{job, target_table, key_value, error_number, error_message}]}`. Each table/procedure result file: `columns[{name,type}]`, `row_count`, `rows` (typed JSON: ints, MONEY/DECIMAL as 4-decimal strings, DATE `yyyy-MM-dd`, DATETIME `yyyy-MM-dd HH:mm:ss.SSS`), `table_checksum`, `column_checksums`, `row_hashes` (canonical hash above) and `tsql_hashbytes` (the same checksum computed inside SQL Server with `HASHBYTES('SHA2_256')`). Expected gold counts: DimBranch 5, DimAccount 21, DimCustomer 20, FactTransaction 22 (25 unique transaction ids; 23, 24, 25 are rejected by `FK_FactTransaction_DimAccount` and skipped, as Talend does with `DIE_ON_ERROR=false`). Replay rules: `recon/oracle/README.md`.

## Live validation (no `bundle deploy`)
```bash
unset DATABRICKS_TOKEN; export DATABRICKS_AUTH_TYPE=oauth-m2m   # + DATABRICKS_HOST / DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET
ROOT=/Workspace/Users/$DATABRICKS_CLIENT_ID/kestrel_fs_1796750899_/<ticket_key_lower>   # SP home: private to the SP
databricks workspace mkdirs $ROOT
databricks workspace import-dir --overwrite databricks $ROOT/databricks          # without __pycache__
databricks workspace import-dir --overwrite <copy of data_sources without sample.bak> $ROOT/data_sources
databricks jobs submit --json @submit.json      # then: databricks jobs get-run-output <task_run_id>
```
`submit.json`: one task `{"task_key": "...", "environment_key": "default", "spark_python_task": {"python_file": "<absolute $ROOT>/databricks/entrypoints/run_pipeline.py", "parameters": ["--stages", "<stage>", "--prefix", "<prefix>", "--strict", "--run-id", "{{job.run_id}}", "--task-run-id", "{{task.run_id}}"]}}` (the CLI does not expand shell variables inside the JSON file: write the absolute workspace path; `--strict` makes a missing stage fail the task instead of reporting `incomplete`) plus top-level `"environments": [{"environment_key": "default", "spec": {"client": "2", "dependencies": ["openpyxl"]}}]`. Serverless only (no `new_cluster`). Only one submit may seed a given schema at a time; scratch runs use `--prefix kestrel_fs_1796750899_scr_<ticket>_`-style prefixes or their own stage modules against `<prefix>scr_<ticket>`. Keep `$ROOT` in the submitting identity's own home folder (not `/Workspace/Shared`): the run executes whatever file is there as that identity. On Databricks, `run_pipeline.py` refuses any catalog other than `migration_demo` and any prefix not starting with `kestrel_fs_`, so job-parameter overrides cannot redirect writes elsewhere.
