# Kestrel Bank · Reconciliation dashboard

Static, Kestrel Bank-branded page that presents the SQL Server → Databricks reconciliation results
(`reconciliation.json`, produced by the reconciliation engine in `recon/`) for a non-technical audience:
overall verdict, KPI tiles, one card per table / stored-procedure output (row counts and checksums on
both platforms), the column-hash match matrix, a drill-down for any mismatch, and the Databricks run IDs
and commit SHA the results came from.

Plain HTML/CSS/JS: no build step, no external CDN, works offline.

## Run it

```bash
cd dashboard
python -m http.server 8000
```

Then open:

| URL | Shows |
|---|---|
| http://localhost:8000/ | `./reconciliation.json` next to `index.html` (copy the engine's output here) |
| http://localhost:8000/?data=sample/reconciliation.json | all-match sample (6/6 reconciled) |
| http://localhost:8000/?data=sample/reconciliation-diff.json | one-mismatch sample (5/6, `fact_transaction.TransactionDate` drill-down) |

`?data=` takes any URL the browser can fetch from the page (relative path or same-origin URL).
Opening `index.html` straight from disk (`file://`) won't work because browsers block `fetch` there; use a web server.

## Input schema

```json
{
  "generated_at": "2026-12-08T17:45:00Z",
  "commit_sha": "…",
  "databricks_run_ids": [123, 456],
  "overall_status": "MATCH",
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

- `kind` is `"table"` or `"proc"`; `status` is `"MATCH"` or `"DIFF"` (tables and columns).
- Checksums and column hashes follow the canonical row hash in `databricks/CONTRACT.md`.
- `databricks_run_ids` may be a list or a `{task: run_id}` object.
- `diffs` is shown as-is under "Differences to review": a list of objects renders as a table, a list of
  strings as bullets, an object as labelled sections.

The files in `sample/` are illustrative fixtures (hashes are placeholders, not output of a live run).

## Smoke test

```bash
cd dashboard/tests
npm install
npx playwright install chromium
npx playwright test
```

Playwright starts `python3 -m http.server` on port 8765 (override with `DASHBOARD_PORT`) and checks the
all-match sample, the one-mismatch sample (including the diff drill-down) and the missing-file message.
Full-page screenshots of each case are written to `tests/test-results/`.
