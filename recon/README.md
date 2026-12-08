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
(union of one `sp_BalancePerCustomer` call per `SELECT DISTINCT CustomerName FROM DimCustomer`, each row compared
with its call's parameter as `ParamCustomerName`, from the export's `calls`) (procs). Specs (columns in DDL order, types, business key):
`databricks/src/kestrel_etl/recon/spec.py`. Gold column names are matched case/underscore-insensitively
(`BranchID` = `branch_id`).

## Flow

1. **BEFORE** — SQL Server oracle export in `recon/oracle/output/`, produced by the foundation harness (MBA-4024,
   `recon/oracle/run_oracle.sh all`, see `recon/oracle/README.md`) in `mcr.microsoft.com/mssql/server:2022-latest`:
   original load replayed as T-SQL, both procedures EXECuted, every object hashed in T-SQL with
   `HASHBYTES('SHA2_256')` and by the Python canonicaliser. `compare.load_source` re-hashes every export in Python
   and checks it against the export's `table_checksum`, `column_checksums` and `tsql_hashbytes.table_checksum`.
2. **AFTER** — Databricks task `databricks/entrypoints/recon.py --prefix <prefix> --run-id {{job.run_id}}`
   hashes `<prefix>gold.*`, overwrites `migration_demo.<prefix>recon.recon_results` and prints the JSON between
   `KESTREL_RECON_JSON_BEGIN` / `KESTREL_RECON_JSON_END` (per-key row hashes are dropped above 900 kB to stay under the
   job-output limit). `--gold-schema/--recon-schema` point it at a scratch schema.
   Local stand-in (OSS Spark 4.0.1 + Delta 4.0.0): `python recon/local_spark_run.py --out ... --runs-out ...`.
   **One command** (`recon/run_after.sh [local|databricks]`, the pipeline end to end + report):
   * `local`: `KESTREL_SPARK_MODE=local run_pipeline.py --prefix kestrel_fs_1796750899_ --strict` in a fresh temp
     warehouse (deleted afterwards). `reconciliation.json` gets `databricks.execution = {"mode": "local-oss-spark",
     "label": "Databricks runtime pending credential; executed on open-source Spark/Delta (the Databricks runtime
     engine)"}` and the AFTER panel prints that label. Run ids are `local-<started_at>`.
   * `databricks`: OAuth M2M (`DATABRICKS_AUTH_TYPE=oauth-m2m`, `DATABRICKS_TOKEN` unset), `workspace mkdirs` +
     `workspace import-dir` of `databricks/{src,entrypoints}` + `data_sources/` to
     `/Workspace/Users/<sp userName>/kestrel_fs_1796750899_/<ts>/` (no `bundle deploy`), one `jobs submit --no-wait` (run id printed, then `jobs get-run` polled) of a
     serverless `spark_python_task` (environment client `2` + `openpyxl`) running `run_pipeline.py --strict
     --run-id {{job.run_id}}`, then `jobs get-run-output` on the task run and `report.py --fetch-run <run_id> --host
     $DATABRICKS_HOST`. Mode `databricks-serverless`, label `Databricks serverless (workspace <host>)`. Not yet run
     live (service principal returns `invalid_client`); the parsing is unit-tested with a fake `get-run-output`.
   Both save the run_pipeline summary to `recon/sample/after_run_summary.json`, write
   `recon/sample/{fsdemo6-reconciliation-report.html,reconciliation.json}` and copy `reconciliation.json` to
   `dashboard/reconciliation.json` (git-ignored, what `dashboard/index.html` loads by default). From a
   run_pipeline summary the AFTER block gets one run entry per stage (`task` = stage, status, started_at,
   duration_s; `run_url` = `run_context.run_page_url`) and `databricks.row_counts` = the pipeline's row counts.
3. **Compare + report**
   ```bash
   python recon/report.py --databricks-json <recon JSON, recon.py or run_pipeline.py stdout (recon payload under stages[stage=recon].result), or `databricks jobs get-run-output` JSON> \
       [--runs runs.json | --fetch-run <run_id> ...] [--host $DATABRICKS_HOST] [--commit-sha <deployed SHA>] \
       --out-dir recon/sample
   ```
   `commit_sha` is taken from `--commit-sha`, else the recon JSON (entrypoint `--commit-sha`), else local `git HEAD`.
   An object counts as `match` only if row count, table checksum and every column hash match (a gold column that
   Spark cannot resolve has `null` hash and fails the object).
   `compare.load_source` raises `SourceEnginesDisagree` unless Python == T-SQL for every object; then each object
   is compared on row count, table checksum, per-column hash and, on mismatch, differing business keys.

## Oracle export format (`recon/oracle/output/`, owned by MBA-4024)

Read by `compare.py` (full schema in `recon/oracle/README.md`):

* `<DimBranch|DimAccount|DimCustomer|FactTransaction|sp_DailyTransaction|sp_BalancePerCustomer>.json` —
  `{name, source, columns: [{name, type}], row_count, rows, table_checksum, column_checksums: {col: hash},
  tsql_hashbytes: {table_checksum, matches_python_canonicalizer}}`. Procedure exports map to
  `rpt_daily_transaction` / `rpt_balance_per_customer`.
* `oracle_run.json` — `{engine, container: {id, name, image}, started_at, ended_at, status,
  steps: [{name, kind, status, started_at, ended_at, duration_s, rows?}]}`; mapped to the `legacy` block below
  (`container_id` = first 12 chars, `finished_at` = `ended_at`).

## `reconciliation.json` (consumed by the dashboard)

```jsonc
{
  "generated_at": "2026-12-08T17:40:00+00:00",   // ISO-8601 UTC
  "commit_sha": "4b97…",                          // git HEAD of the code that produced it
  "commit_sha_source": "databricks_output",       // argument | databricks_output | report_checkout (unverified fallback)
  "databricks_run_ids": ["123456789"],            // numeric Databricks run ids only (local runs excluded)
  "overall_status": "pass",                       // pass | fail (any mismatch) | incomplete (any missing, no mismatch)
  "summary": {"match": 6, "mismatch": 0, "missing": 0},
  "target_engine": {"engine", "spark_version", "catalog", "gold_schema", "generated_at"},
  "legacy": {                                     // BEFORE panel (from oracle_run.json)
    "engine": "SQL Server 2022 (mcr.microsoft.com/mssql/server:2022-latest)",
    "version": "...", "container_id": "b9fa627c7665", "started_at": "...", "finished_at": "...",
    "steps": [{"name", "status", "started_at", "finished_at", "duration_s", "rows"}]  // parameterised EXECs grouped: {..., "calls"}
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
    "type_mismatches": [],                        // [{name, expected, target_type}]: gold column of the wrong type family,
                                                  //   or a DECIMAL that is not DECIMAL(19,4) (expected "DECIMAL(19,4)")
    "diffs": {}                                   // on mismatch: {available, missing_in_target[], extra_in_target[],
                                                  //   changed[{key, source, source_hash, target_hash}], counts{}}; first 25 keys each
  }]
}
```

`run_url` is `<workspace_host>/jobs/runs/<run_id>` unless the Jobs API returned `run_page_url`.

## Tests

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 MSSQL_SA_PASSWORD=<pick one>   # never commit it
# T-SQL parity tests (skipped without MSSQL_SA_PASSWORD) need any SQL Server 2022 on $KESTREL_MSSQL_PORT (14332):
docker run -d --name kestrel-mssql-recon -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD -p 14332:1433 \
    mcr.microsoft.com/mssql/server:2022-latest
pytest databricks/tests recon/tests
```
`databricks/tests/tricky_values.py` holds the shared parity fixture (NULL, MONEY extremes and negatives, DATETIME
`.997`/`.003`/`.007`, unicode/emoji, leading/trailing spaces, `|`, `\`, literal `\N`, real newline vs literal `\n`).

## Sample (`recon/sample/`)

`after_run_summary.json`, `fsdemo6-reconciliation-report.html`, `reconciliation.json`: `recon/run_after.sh local`
(Databricks runtime pending credential; executed on open-source Spark/Delta (the Databricks runtime engine));
`recon/run_after.sh databricks` overwrites them with real run ids once the service principal authenticates.
`databricks_recon_local.json` / `mismatch_demo/`: SQL Server 2022 container oracle vs `local_spark_run.py` (gold loaded with contract types from the
oracle export, hashed by the same `kestrel_etl.recon.run` code that runs on Databricks). It proves the three
hash implementations agree; the live Databricks run (gold produced by the migrated jobs) replaces
`databricks_recon_local.json` once the service principal can authenticate.
