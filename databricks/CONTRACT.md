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
| bronze | `customer`, `city`, `state`, `account`, `branch`, `transaction_db` (from `data_sources/sample.bak`), `transaction_csv`, `transaction_excel` — every source column as STRING plus `_source` and `_ingested_at` | foundation |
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
