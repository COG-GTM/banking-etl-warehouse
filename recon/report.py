"""Render the FS Demo 6 reconciliation: fsdemo6-reconciliation-report.html (self-contained) + reconciliation.json.

    python recon/report.py --databricks-json recon/sample/databricks_recon_local.json \
        --runs recon/sample/databricks_runs_local.json --out-dir recon/sample
"""
import argparse
import json
import os
import sys
from html import escape

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import compare  # noqa: E402

GREEN, DARK = "#1B5E50", "#123F36"
HTML_NAME, JSON_NAME = "fsdemo6-reconciliation-report.html", "reconciliation.json"
BADGE = {"match": ("MATCH", "#1B7F4B"), "mismatch": ("DIFF", "#B3261E"), "missing": ("MISSING", "#8A6D00"),
         "pass": ("PASS", "#1B7F4B"), "fail": ("FAIL", "#B3261E"), "incomplete": ("INCOMPLETE", "#8A6D00")}

CSS = f"""
*{{box-sizing:border-box}}body{{margin:0;font:14px/1.45 -apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif;
color:#1d2b27;background:#f3f6f5}}header{{background:{DARK};color:#fff;padding:18px 32px;display:flex;align-items:center;
gap:16px}}.mark{{width:44px;height:44px;border-radius:10px;background:{GREEN};display:flex;align-items:center;
justify-content:center;font:700 26px Georgia,serif;color:#fff;border:2px solid #fff3}}header h1{{font-size:20px;margin:0}}
header .sub{{opacity:.75;font-size:13px}}main{{padding:24px 32px;max-width:1400px;margin:auto}}
.verdict{{display:flex;align-items:center;gap:18px;background:#fff;border-left:6px solid var(--c);padding:16px 20px;
border-radius:8px;box-shadow:0 1px 3px #0001;margin-bottom:20px}}.verdict .big{{font-size:28px;font-weight:700;color:var(--c)}}
.badge{{display:inline-block;padding:2px 8px;border-radius:10px;color:#fff;font-size:11px;font-weight:700;letter-spacing:.4px}}
.panels{{display:grid;grid-template-columns:1fr 1fr;gap:20px;margin-bottom:24px}}.panel{{background:#fff;border-radius:8px;
box-shadow:0 1px 3px #0001;overflow-x:auto}}.panel h2{{margin:0;padding:10px 16px;font-size:15px;color:#fff}}
.exec{{margin:0 0 10px;padding:10px 12px;border-radius:6px;font-weight:700;background:#e8f1ee;color:{DARK};border-left:5px solid {GREEN}}}.exec-local-oss-spark{{background:#fff4e0;color:#7a4a00;border-left-color:#d98e04}}.legacy h2{{background:#5b6770}}.dbx h2{{background:{GREEN}}}.panel .body{{padding:12px 16px}}dl{{display:grid;
grid-template-columns:120px 1fr;gap:2px 10px;margin:0 0 10px}}dt{{color:#5b6770}}dd{{margin:0;word-break:break-all}}
table{{border-collapse:collapse;width:100%;background:#fff}}th,td{{padding:6px 8px;border-bottom:1px solid #e3e9e7;
text-align:left;vertical-align:top}}th{{background:#eef3f1;color:{DARK};font-size:12px;text-transform:uppercase;
letter-spacing:.3px}}.mono{{font-family:SFMono-Regular,Consolas,monospace;font-size:12px}}.num{{text-align:right}}
.card{{background:#fff;border-radius:8px;box-shadow:0 1px 3px #0001;margin-bottom:20px;overflow-x:auto}}
.card h2{{margin:0;padding:12px 16px;font-size:16px;color:{DARK};border-bottom:2px solid {GREEN}}}
th.side-l,td.side-l{{background:#f6f7f8}}th.side-r,td.side-r{{background:#eef6f3}}.ok{{color:#1B7F4B;font-weight:700}}
.bad{{color:#B3261E;font-weight:700}}details{{border-top:1px solid #e3e9e7}}summary{{cursor:pointer;padding:10px 16px;
font-weight:600;color:{DARK}}}.note{{color:#5b6770;font-size:12px}}a{{color:{GREEN}}}footer{{color:#5b6770;font-size:12px;
padding:8px 32px 24px;max-width:1400px;margin:auto}}@media(max-width:900px){{.panels{{grid-template-columns:1fr}}}}
"""


def _badge(status):
    label, color = BADGE.get(status, (str(status).upper(), "#5b6770"))
    return f'<span class="badge" style="background:{color}">{label}</span>'


def _h(value, short=False):
    if value is None:
        return '<span class="note">—</span>'
    text = str(value)
    return f'<span class="mono" title="{escape(text)}">{escape(text[:16] + "…" if short and len(text) > 16 else text)}</span>'


def _legacy_panel(legacy):
    steps = "".join(
        f"<tr><td>{escape(str(s.get('name')))}</td><td>{_badge('match' if s.get('status') in ('ok', 'succeeded') else 'mismatch')}</td>"
        f"<td class='num'>{escape(str(sum(s['rows'].values()) if isinstance(s.get('rows'), dict) else s.get('rows') or ''))}</td><td class='num'>{escape(str(s.get('duration_s', '')))}</td></tr>"
        for s in legacy.get("steps", []))
    return f"""<section class="panel legacy"><h2>BEFORE — Legacy: {escape(legacy['engine'])}</h2><div class="body"><dl>
<dt>Version</dt><dd>{escape(legacy.get('version') or '—')}</dd><dt>Container</dt><dd class="mono">
{escape(legacy.get('container_id') or '—')}</dd><dt>Started</dt><dd>{escape(legacy.get('started_at') or '—')}</dd>
<dt>Finished</dt><dd>{escape(legacy.get('finished_at') or '—')}</dd></dl>
<table><tr><th>Step (original load + procs)</th><th>Status</th><th class="num">Rows</th><th class="num">Secs</th></tr>
{steps or '<tr><td colspan=4 class="note">oracle_run.json not found</td></tr>'}</table></div></section>"""


def _dbx_panel(dbx):
    rows = []
    for r in dbx.get("runs", []):
        run_id, url = escape(str(r["run_id"])), str(r.get("run_url") or "")
        link = f'<a href="{escape(url)}">{run_id}</a>' if url.startswith(("https://", "http://")) else run_id
        note = f"<div class=note>{escape(r['note'])}</div>" if r.get("note") else ""
        ok = "match" if r.get("status") in ("SUCCESS", "SUCCEEDED", "ok") else "mismatch"
        rows.append(f"<tr><td class='mono'>{link}</td><td>{escape(str(r.get('task') or ''))}{note}</td>"
                    f"<td>{_badge(ok)} <span class='note'>{escape(str(r.get('status') or ''))}</span></td>"
                    f"<td>{escape(str(r.get('started_at') or ''))}</td>"
                    f"<td class='num'>{escape(str(r.get('duration_s') or ''))}</td></tr>")
    rows = "".join(rows)
    execution = dbx.get("execution") or {}
    counts = dbx.get("row_counts") if isinstance(dbx.get("row_counts"), dict) else {}
    counts = "".join(f"<tr><td class='mono'>{escape(str(k))}</td><td class='num'>{escape(str(v))}</td></tr>"
                     for k, v in counts.items())
    counts = (f"<details><summary>Pipeline row counts ({escape(str(len(dbx['row_counts'])))} tables)</summary>"
              f"<table><tr><th>Table</th><th class='num'>Rows</th></tr>{counts}</table></details>") if counts else ""
    return f"""<section class="panel dbx"><h2>AFTER — Databricks pipeline runs</h2><div class="body">
<div class="exec exec-{escape(execution.get('mode') or 'unknown')}">{escape(execution.get('label') or '')}</div><dl>
<dt>Workspace</dt><dd class="mono">{escape(dbx.get('workspace_host') or '—')}</dd></dl>
<table><tr><th>Run ID</th><th>Task</th><th>Status</th><th>Started (UTC)</th><th class="num">Secs</th></tr>
{rows or '<tr><td colspan=5 class="note">no Databricks runs recorded</td></tr>'}</table>{counts}</div></section>"""


def _diffs(diffs):
    if not diffs:
        return ""
    types = "".join(f"<p class='note bad' style='padding:0 16px'>Column {escape(m['name'])}: Databricks type "
                    f"{escape(str(m['target_type']))}, contract type {escape(m['expected'])}</p>"
                    for m in diffs.get("type_mismatches", []))
    if types:
        return types + _diffs({k: v for k, v in diffs.items() if k != "type_mismatches"})
    if not diffs.get("available"):
        return f"<p class='note' style='padding:0 16px'>{escape(diffs.get('reason', ''))}</p>"
    items = [f"<li>Missing in Databricks: {', '.join(map(escape, diffs['missing_in_target'])) or '—'}</li>",
             f"<li>Extra in Databricks: {', '.join(map(escape, diffs['extra_in_target'])) or '—'}</li>"]
    items += [f"<li>Key <b class='mono'>{escape(c['key'])}</b><br><span class='mono'>legacy&nbsp;&nbsp;&nbsp;: "
              f"{escape(c['source'])}</span><br><span class='mono'>databricks row hash: {escape(c['target_hash'])} "
              f"(legacy {escape(c['source_hash'])})</span></li>"
              for c in diffs["changed"]]
    return f"<div style='padding:0 16px 12px'><b class='bad'>Differing keys</b> {escape(json.dumps(diffs['counts']))}<ul>{''.join(items)}</ul></div>"


def render_html(doc):
    label, color = BADGE.get(doc["overall_status"], ("?", "#5b6770"))
    s = doc.get("summary", {})
    overview = "".join(
        f"<tr><td><b>{escape(t['name'])}</b><div class='note mono'>{escape(t.get('source_object') or '')}</div></td>"
        f"<td>{escape(t['kind'])}</td><td class='num side-l'>{escape(str(t['source_rows'])) if t['source_rows'] is not None else '—'}</td>"
        f"<td class='num side-r'>{escape(str(t['target_rows'])) if t['target_rows'] is not None else '—'}</td>"
        f"<td class='side-l'>{_h(t['source_checksum'], True)}</td><td class='side-r'>{_h(t['target_checksum'], True)}</td>"
        f"<td>{sum(c['status'] == 'match' for c in t['columns'])}/{len(t['columns'])}</td>"
        f"<td>{'<span class=ok>✔</span>' if t.get('tsql_verified') else '<span class=bad>✘</span>'}</td>"
        f"<td>{_badge(t['status'])}</td></tr>" for t in doc["tables"])
    matrices = "".join(
        f"<details{' open' if t['status'] != 'match' else ''}><summary>{_badge(t['status'])} {escape(t['name'])} — "
        f"column-hash matrix</summary><table><tr><th>Column</th><th class='side-l'>Legacy SHA-256</th>"
        f"<th class='side-r'>Databricks SHA-256</th><th>Status</th></tr>"
        + "".join(f"<tr><td>{escape(c['name'])}</td><td class='side-l'>{_h(c['source_hash'])}</td>"
                  f"<td class='side-r'>{_h(c['target_hash'])}</td><td>{_badge(c['status'])}</td></tr>" for c in t["columns"])
        + f"<tr><td><b>table checksum</b></td><td class='side-l'>{_h(t['source_checksum'])}</td>"
          f"<td class='side-r'>{_h(t['target_checksum'])}</td>"
          f"<td>{_badge('match' if t['checksum_match'] else 'mismatch' if t['source_checksum'] and t['target_checksum'] else 'missing')}</td></tr></table>"
        + _diffs(t.get("diffs")) + "</details>" for t in doc["tables"])
    run_ids = ", ".join(doc["databricks_run_ids"]) or "none (live run pending)"
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kestrel Bank — FS Demo 6 reconciliation</title><style>{CSS}</style></head><body>
<header><div class="mark">K</div><div><h1>Kestrel Bank · Data Migration Reconciliation</h1>
<div class="sub">FS Demo 6 — SQL Server oracle (BEFORE) vs Databricks gold (AFTER) · CONTRACT.md canonical SHA-256</div></div></header>
<main><div class="verdict" style="--c:{color}"><div class="big">{label}</div><div>
<b>{s.get('match', 0)}</b> match · <b>{s.get('mismatch', 0)}</b> diff · <b>{s.get('missing', 0)}</b> missing of
{len(doc['tables'])} tables / procedures<div class="note">Generated {escape(doc['generated_at'])} · commit
<span class="mono">{escape(doc.get('commit_sha') or '—')}</span> ({escape(doc.get('commit_sha_source') or '—')}) · Databricks run IDs: {escape(run_ids)}</div></div></div>
<div class="panels">{_legacy_panel(doc['legacy'])}{_dbx_panel(doc['databricks'])}</div>
<div class="card"><h2>Legacy vs Databricks — row counts and checksums</h2><table><tr><th>Object</th><th>Kind</th>
<th class="num side-l">Legacy rows</th><th class="num side-r">Databricks rows</th><th class="side-l">Legacy checksum</th>
<th class="side-r">Databricks checksum</th><th>Columns</th><th title="Python re-hash == SQL Server HASHBYTES">T-SQL ✓</th>
<th>Status</th></tr>{overview}</table></div>
<div class="card"><h2>Column-hash matrix</h2>{matrices}</div>
<p class="note">Canonical form per CONTRACT.md: NULL → <span class="mono">\\N</span>; INT digits; DECIMAL/MONEY 4 dp; DATE
yyyy-MM-dd; DATETIME yyyy-MM-dd HH:mm:ss.SSS (UTC wall clock); strings as-is with <span class="mono">\\ | LF CR</span> escaped. Row = columns joined by <span class="mono">|</span>; checksum =
SHA-256 of sorted row SHA-256s joined by newline. Legacy hashes are computed twice (Python and T-SQL HASHBYTES) and must agree.</p>
</main><footer>Kestrel Bank (fictional) · Kestrel Financial Group · reconciliation.json is the machine-readable twin of this page.</footer>
</body></html>"""


def write(doc, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, JSON_NAME), "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1)
    with open(os.path.join(out_dir, HTML_NAME), "w", encoding="utf-8") as fh:
        fh.write(render_html(doc))
    return os.path.join(out_dir, HTML_NAME), os.path.join(out_dir, JSON_NAME)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--databricks-json", required=True)
    p.add_argument("--oracle-dir", default=compare.ORACLE_DIR)
    p.add_argument("--runs", default=None, help="JSON list of Databricks runs (run_id, task, status, ...)")
    p.add_argument("--fetch-run", action="append", default=[], help="Databricks run id to describe via the CLI")
    p.add_argument("--host", default=None)
    p.add_argument("--out-dir", default=os.path.join(HERE, "sample"))
    p.add_argument("--commit-sha", default=None, help="SHA of the code that produced the Databricks run")
    args = p.parse_args(argv)
    runs = compare._load_json(args.runs) if args.runs else []
    for rid in args.fetch_run:
        runs.extend(compare.fetch_run(rid))
    doc = compare.reconcile(compare.load_target(args.databricks_json), oracle_dir=args.oracle_dir, host=args.host,
                            runs=runs, commit_sha=args.commit_sha)
    html_path, json_path = write(doc, args.out_dir)
    print(doc["overall_status"], html_path, json_path)
    return 0 if doc["overall_status"] == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
