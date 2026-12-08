# Kestrel Bank — reconciliation (FS Demo 6)

Independent proof that the Databricks gold layer equals the legacy SQL Server warehouse, using the
`databricks/CONTRACT.md` canonical row hash on **three** engines that must agree byte for byte:

| Engine | Code | Role |
|---|---|---|
| SQL Server 2022 `HASHBYTES('SHA2_256')` | `recon/tsql.py` | legacy oracle, hashes computed inside T-SQL |
| Python (`hashlib`) | `databricks/src/kestrel_etl/recon/canonical.py` | reference; re-hashes the oracle export and must equal T-SQL |
| Spark (`sha2`, Spark Connect safe) | `databricks/src/kestrel_etl/recon/hashing.py` | Databricks side, `kestrel_etl.recon.run(spark, prefix)` |

Objects: `dim_branch`, `dim_account`, `dim_customer`, `fact_transaction` (tables) and
`rpt_daily_transaction` (`sp_DailyTransaction` over all dates), `rpt_balance_per_customer`
(`sp_BalancePerCustomer @customer_name=''`) (procs). Specs (columns in DDL order, types, business key):
`databricks/src/kestrel_etl/recon/spec.py`. Gold column names are matched case/underscore-insensitively
(`BranchID` = `branch_id`).

## Flow

1. **BEFORE** — SQL Server oracle export in `recon/oracle/output/`. The foundation harness (MBA-4024) owns it;
   until it lands, `recon/oracle_fallback.py` reproduces it in `mcr.microsoft.com/mssql/server:2022-latest`:
   restore `data_sources/sample.bak`, run `sql_scripts/01_create_tables.sql` and each procedure of
   `02_create_procedures.sql` as its own batch, replay the four Talend jobs as T-SQL (customer upper-casing and
   city/state lookups; fact = SQL Server ∪ Excel ∪ CSV, first occurrence per `transaction_id`, FK-violating rows
   skipped like `tMSSqlOutput DIE_ON_ERROR=false`), EXEC both procs, export.
   ```bash
   export MSSQL_SA_PASSWORD=<pick one>   # never commit it
   python recon/oracle_fallback.py --start-container --build --export
   ```
2. **AFTER** — Databricks task `databricks/entrypoints/recon.py --prefix <prefix> --run-id {{job.run_id}}`
   hashes `<prefix>gold.*`, overwrites `migration_demo.<prefix>recon.recon_results` and prints the JSON between
   `KESTREL_RECON_JSON_BEGIN` / `KESTREL_RECON_JSON_END` (row strings are dropped above 900 kB to stay under the
   job-output limit). `--gold-schema/--recon-schema` point it at a scratch schema.
   Local stand-in (OSS Spark 4.0.1 + Delta 4.0.0): `python recon/local_spark_run.py --out ... --runs-out ...`.
3. **Compare + report**
   ```bash
   python recon/report.py --databricks-json <recon JSON, job stdout, or `databricks jobs get-run-output` JSON> \
       [--runs runs.json | --fetch-run <run_id> ...] [--host $DATABRICKS_HOST] [--commit-sha <deployed SHA>] \
       --out-dir recon/sample
   ```
   `commit_sha` is taken from `--commit-sha`, else the recon JSON (entrypoint `--commit-sha`), else local `git HEAD`.
   An object counts as `match` only if row count, table checksum and every column hash match (a gold column that
   Spark cannot resolve has `null` hash and fails the object).
   `compare.load_source` raises `SourceEnginesDisagree` unless Python == T-SQL for every object; then each object
   is compared on row count, table checksum, per-column hash and, on mismatch, differing business keys.

## Oracle export format (`recon/oracle/output/`)

* `<name>.json` — `{name, kind: table|proc, source_object, engine, columns: [{name, type}], row_count, rows: [{col: value}]}`;
  values are JSON scalars (DECIMAL as 4-dp string, DATE `yyyy-MM-dd`, DATETIME `yyyy-MM-dd HH:mm:ss.fff`, NULL `null`).
* `tsql_metrics.json` — `{generated_at, sqlserver_version, tables: {<name>: {row_count, checksum, columns: {col: hash}, rows: {key: row_string}}}}`
  computed by SQL Server.
* `oracle_run.json` — `{engine, version, container_id, started_at, finished_at, steps: [{name, status, started_at, finished_at, duration_s, rows?}]}`.

## `reconciliation.json` (consumed by the dashboard)

```jsonc
{
  "generated_at": "2026-12-08T17:40:00+00:00",   // ISO-8601 UTC
  "commit_sha": "4b97…",                          // git HEAD of the code that produced it
  "databricks_run_ids": ["123456789"],            // numeric Databricks run ids only (local runs excluded)
  "overall_status": "pass",                       // pass | fail (any mismatch) | incomplete (any missing, no mismatch)
  "summary": {"match": 6, "mismatch": 0, "missing": 0},
  "target_engine": {"engine", "spark_version", "catalog", "gold_schema", "generated_at"},
  "legacy": {                                     // BEFORE panel (from oracle_run.json)
    "engine": "SQL Server 2022 (mcr.microsoft.com/mssql/server:2022-latest)",
    "version": "...", "container_id": "b9fa627c7665", "started_at": "...", "finished_at": "...",
    "steps": [{"name", "status", "started_at", "finished_at", "duration_s", "rows"}]
  },
  "databricks": {                                 // AFTER panel
    "workspace_host": "https://<workspace>.cloud.databricks.com",
    "runs": [{"run_id", "run_url", "task", "status", "started_at", "duration_s"}]  // + optional task_run_id, note
  },
  "tables": [{
    "name": "fact_transaction", "kind": "table",  // table | proc
    "source_object": "dbo.FactTransaction", "target_object": "migration_demo.<prefix>gold.fact_transaction",
    "source_rows": 22, "target_rows": 22,
    "source_checksum": "<sha256>", "target_checksum": "<sha256>",
    "row_count_match": true, "checksum_match": true,
    "tsql_verified": true,                        // Python re-hash == SQL Server HASHBYTES
    "status": "match",                            // match | mismatch | missing
    "columns": [{"name": "Amount", "source_hash": "<sha256>", "target_hash": "<sha256>", "status": "match"}],
    "diffs": {}                                   // on mismatch: {available, missing_in_target[], extra_in_target[],
                                                  //   changed[{key, source, target}], counts{}}; first 25 keys each
  }]
}
```

`run_url` is `<workspace_host>/jobs/runs/<run_id>` unless the Jobs API returned `run_page_url`.

## Tests

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 MSSQL_SA_PASSWORD=...   # SQL Server tests skip without it
pytest databricks/tests recon/tests
```
`databricks/tests/tricky_values.py` holds the shared parity fixture (NULL, MONEY extremes and negatives, DATETIME
`.997`/`.003`/`.007`, unicode/emoji, leading/trailing spaces, `|`, `\`, literal `\N`, real newline vs literal `\n`).

## Sample (`recon/sample/`)

Local run: SQL Server 2022 container oracle vs `local_spark_run.py` (gold loaded with contract types from the
oracle export, hashed by the same `kestrel_etl.recon.run` code that runs on Databricks). It proves the three
hash implementations agree; the live Databricks run (gold produced by the migrated jobs) replaces
`databricks_recon_local.json` once the service principal can authenticate.
