# Kestrel Bank · Reconciliation dashboard

Static, Kestrel Bank-branded page that presents the SQL Server → Databricks reconciliation results
(`reconciliation.json`, written by the reconciliation engine `recon/compare.py`, ticket MBA-4032) for a
non-technical audience:

- overall verdict and KPI tiles
- **Before / After** run panels: the legacy SQL Server 2022 container run (engine, container, timestamps,
  restore → create tables → 4 Talend-replay loads → 2 procs) and the Databricks runs (clickable run URLs,
  status, duration)
- one card per table / stored-procedure output, **side by side**: "Legacy · SQL Server 2022 (T-SQL)" vs
  "Databricks · Unity Catalog" row counts and checksums with a match badge between them
- the column-hash match matrix, a drill-down for any mismatch, and the commit SHA / run IDs footer

Plain HTML/CSS/JS: no build step, no external CDN, works offline.

## Run it

```bash
cd dashboard
python -m http.server 8000 --bind 127.0.0.1
```

`--bind 127.0.0.1` keeps a live report off the network. `http.server` has no authentication: anyone who can
reach the port can download `reconciliation.json`, so only drop the bind for the bundled samples, or put the
page behind an authenticated server. Loopback alone doesn't stop DNS rebinding, because `http.server` doesn't check
the `Host` header, so a web page you visit could read the report. Stop the server once you've finished viewing a live
report, or serve it from a server that validates `Host`.

Then open:

| URL | Shows |
|---|---|
| http://localhost:8000/ | `./reconciliation.json` next to `index.html` (copy the engine's output here; it is git-ignored) |
| http://localhost:8000/?data=sample/reconciliation.json | all-match sample (6/6 reconciled) |
| http://localhost:8000/?data=sample/reconciliation-diff.json | one-mismatch sample (5/6, `fact_transaction.TransactionDate` drill-down) |

`?data=` takes a relative path or same-origin URL; reports from another origin are refused so a shared
link can't swap in someone else's verdict.
Opening `index.html` straight from disk (`file://`) won't work because browsers block `fetch` there; use a web server.

## Input schema

```json
{
  "generated_at": "2026-12-08T17:45:00Z",
  "commit_sha": "…",
  "commit_sha_source": "argument",
  "databricks_run_ids": [123, 456],
  "overall_status": "MATCH",
  "legacy": {
    "engine": "SQL Server 2022 (mcr.microsoft.com/mssql/server:2022-latest)",
    "container_id": "3f9c2a7be41d",
    "started_at": "2026-12-08T17:30:04Z", "finished_at": "2026-12-08T17:31:52Z",
    "steps": [{ "name": "Talend replay · Load_DimBranch", "rows": 5, "duration_s": 0.8, "status": "SUCCESS" }]
  },
  "databricks": {
    "workspace_host": "https://<workspace>.cloud.databricks.com",
    "execution": { "mode": "databricks-serverless", "label": "Executed on Databricks serverless · Unity Catalog" },
    "row_counts": { "dim_branch": 5, "fact_transaction": 36 },
    "runs": [{ "run_id": 123, "run_url": "https://<workspace>.cloud.databricks.com/jobs/runs/123",
               "task": "recon_hash", "status": "SUCCESS", "started_at": "2026-12-08T17:40:40Z", "duration_s": 121 }]
  },
  "tables": [
    {
      "name": "fact_transaction", "kind": "table",
      "source_rows": 36, "target_rows": 36,
      "source_checksum": "…", "target_checksum": "…",
      "status": "MATCH",
      "columns": [{ "name": "Amount", "source_hash": "…", "target_hash": "…", "status": "MATCH" }],
      "diffs": []
    }
  ]
}
```

- `kind` is `"table"` or `"proc"`; `status` is `"MATCH"`, `"DIFF"`/`"mismatch"` or `"missing"` (tables and columns,
  case-insensitive). `missing` means no comparison was possible: the object gets a grey MISSING badge, the column a
  grey `?` chip, and its drill-down shows only `diffs.reason`; its rows are left out of "Rows compared".
- A column `status` of `"type_mismatch"` means the hashes match but the Databricks column type differs: it gets an
  amber `≠` chip and is listed as "type differs (values equal)", not as different values.
- `commit_sha_source` (optional) says where `commit_sha` came from; `"report_checkout"` is labelled
  "Commit (report checkout)" in the footer.
- Checksums and column hashes follow the canonical row hash in `databricks/CONTRACT.md`.
- `databricks_run_ids` may be a list or a `{task: run_id}` object; if absent, the footer uses `databricks.runs[].run_id`.
- `sample: true` marks fixtures; the verdict banner then shows "Sample data · not a live run".
- `legacy` and `databricks` are optional; each run panel is shown only when its object is present.
- `legacy.steps[].rows` is a number, `null` (no count; shown as —) or a `{table: count}` map (e.g. the restore step); a map shows its total with a
  per-table breakdown.
- `databricks.execution` (optional) says where the AFTER pipeline ran. Its `label` is shown as a banner in the header
  and in the AFTER panel: amber for `mode: "local-oss-spark"`, green for `"databricks-serverless"` (any other mode
  is amber). Without a `label`, the banner falls back to the local Spark/Delta text, "Executed on Databricks
  serverless", or `Execution mode: <mode>` for any other mode. Without `execution`, no banner is shown. Locally, `runs[]` holds one entry per pipeline stage with
  `run_id` `local-<ts>` and no `run_url`, so the ID is shown as plain text.
- `databricks.row_counts` (optional) is a `{table: count}` map, shown as a total with a per-table breakdown.
  Only `http(s)` run URLs become links.
- A column tick means the column holds the same canonical values on both platforms, duplicates included (timestamps to
  the millisecond, per the contract); which row holds each value is covered by the whole-object checksum.
- `diffs` is shown as-is under "Differences to review": a list of objects renders as a table, a list of
  strings as bullets, an object as labelled sections.

`sample/reconciliation-local.json` is the all-match report as produced by a local OSS Spark/Delta run
(`execution.mode: "local-oss-spark"`). The files in `sample/` are illustrative fixtures (hashes, container ID, workspace host and run IDs are
placeholders, not output of a live run).

## Smoke test

```bash
cd dashboard/tests
npm install
npx playwright install chromium
npx playwright test
```

Playwright starts `python3 -m http.server` on port 8765 (override with `DASHBOARD_PORT`) and checks: the
all-match sample, the one-mismatch sample and its drill-down link, the Before/After run panels, keyboard
access to full checksums, hostile report content (rendered as text, `javascript:` run URLs dropped),
cross-origin `?data=` refusal, malformed JSON and a missing file.
Full-page screenshots of each case are written to `tests/test-results/`.
