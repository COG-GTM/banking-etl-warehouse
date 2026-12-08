// @ts-check
const { test, expect } = require('@playwright/test');

async function open(page, data, testInfo) {
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.message));
  await page.goto(data ? `/index.html?data=${encodeURIComponent(data)}` : '/index.html');
  await expect(page.locator('body')).toHaveAttribute('data-ready', /true|error/);
  await page.screenshot({ path: testInfo.outputPath('dashboard.png'), fullPage: true });
  return errors;
}

test('all-match sample shows a green 6/6 verdict', async ({ page }, testInfo) => {
  const errors = await open(page, 'sample/reconciliation.json', testInfo);
  await expect(page.getByTestId('title')).toHaveText('Kestrel Bank · Data Platform Migration');
  await expect(page.getByTestId('verdict')).toHaveClass(/\bok\b/);
  await expect(page.getByTestId('verdict-headline')).toHaveText('6/6 objects reconciled');
  await expect(page.getByTestId('kpi-objects-value')).toHaveText('6');
  await expect(page.getByTestId('kpi-rows-value')).toHaveText('95');
  await expect(page.getByTestId('kpi-checksums-value')).toHaveText('6/6');
  await expect(page.getByTestId('kpi-columns-value')).toHaveText('30/30');
  await expect(page.getByTestId('card')).toHaveCount(6);
  await expect(page.locator('[data-testid="card"][data-status="DIFF"]')).toHaveCount(0);
  const card = page.locator('[data-testid="card"][data-name="dim_customer"]');
  await expect(card.getByTestId('side-source')).toContainText('Legacy · SQL Server 2022 (T-SQL)');
  await expect(card.getByTestId('side-target')).toContainText('Databricks · Unity Catalog');
  await expect(card.getByTestId('source-rows')).toHaveText('20');
  await expect(card.getByTestId('target-rows')).toHaveText('20');
  await expect(page.locator('[data-testid="match-badge"].ok')).toHaveCount(6);
  await expect(page.getByTestId('matrix-row')).toHaveCount(6);
  await expect(page.locator('[data-testid="matrix-cell"][data-status="MATCH"]')).toHaveCount(30);
  await expect(page.locator('#diff-section')).toBeHidden();
  await expect(page.getByTestId('sample-tag')).toHaveText('Sample data · not a live run');
  await expect(page.getByTestId('footer-run-ids')).toHaveText('812345678901234, 812345678902345, 812345678903456, 812345678905678');
  await expect(page.getByTestId('footer-commit')).toHaveText('473e030a1b2c3d4e5f60718293a4b5c6d7e8f901');
  expect(errors).toEqual([]);
});

test('one-mismatch sample flags fact_transaction and drills into the diff', async ({ page }, testInfo) => {
  const errors = await open(page, 'sample/reconciliation-diff.json', testInfo);
  await expect(page.getByTestId('verdict')).toHaveClass(/\bbad\b/);
  await expect(page.getByTestId('verdict-headline')).toHaveText('5/6 objects reconciled');
  await expect(page.getByTestId('kpi-checksums-value')).toHaveText('5/6');
  await expect(page.getByTestId('kpi-columns-value')).toHaveText('29/30');
  const bad = page.locator('[data-testid="card"][data-status="DIFF"]');
  await expect(bad).toHaveCount(1);
  await expect(bad).toHaveAttribute('data-name', 'fact_transaction');
  const badCell = page.locator('[data-testid="matrix-cell"][data-status="DIFF"]');
  await expect(badCell).toHaveCount(1);
  await expect(badCell).toContainText('TransactionDate');
  await expect(bad.getByTestId('match-badge')).toHaveClass(/\bbad\b/);
  await expect(page.locator('[data-testid="match-badge"].ok')).toHaveCount(5);
  const diff = page.locator('[data-testid="diff"][data-name="fact_transaction"]');
  await page.evaluate(() => window.scrollTo(0, 0));
  await expect(diff).not.toBeInViewport();
  await bad.getByRole('link', { name: 'view differences' }).click();
  await expect(page).toHaveURL(/#diff-obj-fact_transaction$/);
  await expect(diff).toBeInViewport();
  await expect(diff).toContainText('Columns with different values: TransactionDate.');
  await expect(diff.getByTestId('diff-rows')).toContainText('2024-01-22 10:45:00');
  await expect(diff.getByTestId('diff-rows')).toContainText('2024-01-22 03:45:00');
  expect(errors).toEqual([]);
});

test('BEFORE and AFTER run panels show the legacy container run and Databricks runs', async ({ page }, testInfo) => {
  await open(page, 'sample/reconciliation.json', testInfo);
  const before = page.getByTestId('run-before');
  await expect(before).toContainText('Before');
  await expect(before.getByTestId('legacy-engine')).toHaveText('SQL Server 2022 (mcr.microsoft.com/mssql/server:2022-latest)');
  await expect(before.getByTestId('legacy-container')).toHaveText('3f9c2a7be41d');
  await expect(before).toContainText('2026-12-08 17:30:04 UTC');
  await expect(before).toContainText('2026-12-08 17:31:52 UTC (1m 48s)');
  await expect(before.getByTestId('legacy-step')).toHaveCount(8);
  for (const step of ['Restore sample.bak', 'Create DWH tables', 'Load_DimBranch', 'Load_DimAccount', 'Load_DimCustomer', 'Load_FactTransaction', 'sp_DailyTransaction', 'sp_BalancePerCustomer']) {
    await expect(before.getByTestId('legacy-steps')).toContainText(step);
  }
  const after = page.getByTestId('run-after');
  await expect(after).toContainText('After');
  await expect(after.getByTestId('dbx-run')).toHaveCount(4);
  const link = after.getByRole('link', { name: '812345678905678' });
  await expect(link).toHaveAttribute('href', 'https://kestrel-demo.cloud.databricks.com/jobs/runs/812345678905678');
  await expect(link).toHaveAttribute('target', '_blank');
  await expect(after).toContainText('recon_hash');
  await expect(after).toContainText('2m 1s');
  await expect(after).toContainText('4/4');
});

test('AFTER panel and header label where the pipeline ran, in both modes', async ({ page }, testInfo) => {
  const localLabel = 'Databricks runtime pending credential; executed on open-source Spark/Delta (the Databricks runtime engine)';
  let errors = await open(page, 'sample/reconciliation-local.json', testInfo);
  const header = page.getByTestId('execution-header');
  await expect(header).toBeVisible();
  await expect(header).toHaveClass(/\blocal\b/);
  await expect(header).toHaveText('!' + localLabel);
  const after = page.getByTestId('run-after');
  await expect(after.getByTestId('execution-after')).toHaveClass(/\blocal\b/);
  await expect(after.getByTestId('execution-after')).toContainText(localLabel);
  expect(await header.evaluate((n) => getComputedStyle(n).backgroundColor)).toBe('rgb(255, 244, 214)');
  const stages = ['bronze', 'load_dim_branch', 'load_dim_account', 'load_dim_customer', 'load_fact_transaction', 'daily_transaction', 'balance_per_customer', 'dq', 'recon'];
  await expect(after.getByTestId('dbx-run')).toHaveCount(stages.length);
  for (const [i, s] of stages.entries()) await expect(after.getByTestId('dbx-run').nth(i).locator('td').first()).toHaveText(s);
  await expect(after.getByTestId('run-link')).toHaveCount(0);
  await expect(after.getByTestId('dbx-run').first()).toContainText('local-1796751190');
  await expect(after.getByTestId('dbx-run').first()).toContainText('31s');
  await expect(after).toContainText('9/9');
  await expect(after.getByTestId('dbx-row-counts')).toContainText('95');
  await expect(after.getByTestId('dbx-row-counts')).toContainText('fact_transaction 36');
  await expect(page.getByTestId('verdict-headline')).toHaveText('6/6 objects reconciled');
  expect(errors).toEqual([]);

  errors = await open(page, 'sample/reconciliation.json', testInfo);
  await expect(header).toHaveClass(/\blive\b/);
  await expect(header).toContainText('Executed on Databricks serverless · Unity Catalog');
  await expect(page.getByTestId('execution-after')).toHaveClass(/\blive\b/);
  await expect(page.getByTestId('run-link')).toHaveCount(4);
  expect(errors).toEqual([]);

  errors = await open(page, 'sample/reconciliation-diff.json', testInfo);
  await expect(header).toBeHidden();
  await expect(page.getByTestId('execution-after')).toHaveCount(0);
  await expect(page.getByTestId('run-link')).toHaveCount(4);
  expect(errors).toEqual([]);

  const report = JSON.parse(require('fs').readFileSync(require('path').join(__dirname, '..', 'sample', 'reconciliation-local.json'), 'utf8'));
  report.databricks.execution = { mode: 'databricks-classic' };
  await page.route('**/unlabelled.json', (route) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(report) }));
  errors = await open(page, 'unlabelled.json', testInfo);
  await expect(header).toHaveClass(/\blocal\b/);
  await expect(header).toHaveText('!Execution mode: databricks-classic');
  await expect(header).not.toContainText('open-source');
  expect(errors).toEqual([]);

  report.databricks.execution = { mode: 'local-oss-spark', label: 'LongExecutionLabel'.repeat(28) };
  await page.setViewportSize({ width: 400, height: 800 });
  errors = await open(page, 'unlabelled.json', testInfo);
  await expect(header).toContainText('LongExecutionLabel');
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(400);
  expect(errors).toEqual([]);
});

test('full checksum is reachable from the keyboard', async ({ page }, testInfo) => {
  await open(page, 'sample/reconciliation.json', testInfo);
  const hash = page.locator('[data-testid="card"][data-name="dim_branch"] [data-testid="side-target"] .hash');
  const full = await hash.getAttribute('data-tip');
  expect(full).toMatch(/^[0-9a-f]{64}$/);
  await expect(hash).toHaveAttribute('aria-label', full);
  await hash.focus();
  await expect(hash).toBeFocused();
  const tip = await hash.evaluate((n) => getComputedStyle(n, '::after').content);
  expect(tip).toContain(full);

  const last = page.locator('[data-testid="card"]').last().locator('[data-testid="side-target"] .hash');
  await last.focus();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(1360);

  const chip = page.locator('[data-testid="matrix-row"][data-name="dim_branch"] [data-testid="matrix-cell"]').first();
  await expect(page.getByTestId('matrix-focus')).toBeHidden();
  await chip.focus();
  await expect(page.getByTestId('matrix-focus')).toBeVisible();
  await expect(page.getByTestId('matrix-focus')).toContainText('dim_branch · BranchID');
  await page.setViewportSize({ width: 1360, height: 500 });
  await chip.blur();
  await chip.focus();
  await expect(chip).toBeInViewport();
  await expect(page.getByTestId('matrix-focus')).toBeInViewport({ ratio: 1 });
  const lowChip = page.locator('[data-testid="matrix-row"][data-name="sp_balance_per_customer"] [data-testid="matrix-cell"]').first();
  await lowChip.evaluate((n) => window.scrollBy(0, n.getBoundingClientRect().bottom - window.innerHeight + 10));
  await lowChip.focus();
  const [c, f] = [await lowChip.boundingBox(), await page.getByTestId('matrix-focus').boundingBox()];
  expect(c.y + c.height).toBeLessThanOrEqual(f.y);
  await expect(page.getByTestId('matrix-focus')).toHaveText(/source [0-9a-f]{64}\s+target [0-9a-f]{64}/);
  await lowChip.blur();
  await expect(page.getByTestId('matrix-focus')).toBeHidden();
});

test('hostile report content renders as text and unsafe links are dropped', async ({ page }, testInfo) => {
  const report = JSON.parse(require('fs').readFileSync(require('path').join(__dirname, '..', 'sample', 'reconciliation-diff.json'), 'utf8'));
  report.tables[0].name = '<img src=x onerror="window.__pwned=1">';
  report.tables[3].diffs = [{ key: '<script>window.__pwned=1</script>', column: 'Amount' }];
  report.databricks.runs[0].run_url = 'javascript:window.__pwned=1';
  report.databricks.runs[1].run_url = null;
  report.databricks.runs[1].status = 'TERMINATED';
  report.databricks.workspace_host = '';
  delete report.sample;
  delete report.legacy;
  await page.route('**/hostile.json', (route) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(report) }));
  const errors = await open(page, 'hostile.json', testInfo);
  await expect(page.locator('[data-testid="card"]').first()).toContainText('<img src=x');
  await expect(page.getByTestId('diffs')).toContainText('<script>window.__pwned=1</script>');
  await expect(page.locator('img')).toHaveCount(0);
  await expect(page.getByTestId('run-before')).toHaveCount(0);
  await expect(page.getByTestId('runs')).toHaveCSS('display', 'grid');
  await expect(page.getByTestId('run-link')).toHaveCount(2);
  await expect(page.getByTestId('dbx-host').locator('a')).toHaveCount(0);
  await expect(page.getByTestId('run-after')).toContainText('Succeeded3/4');
  await expect(page.getByTestId('sample-tag')).toHaveCount(0);
  await expect(page.getByTestId('run-after')).toContainText('812345678901234');
  expect(await page.evaluate(() => window.__pwned)).toBeUndefined();
  expect(errors).toEqual([]);
});

test('objects or columns that could not be compared are shown as not compared, not as differences', async ({ page }, testInfo) => {
  const report = JSON.parse(require('fs').readFileSync(require('path').join(__dirname, '..', 'sample', 'reconciliation.json'), 'utf8'));
  const branch = report.tables[0];
  Object.assign(branch, { status: 'missing', target_rows: null, target_checksum: null, diffs: { available: false, reason: 'not found on target (table absent)' } });
  branch.columns.forEach((c) => { c.status = 'missing'; c.target_hash = null; });
  const account = report.tables[1];
  account.status = 'mismatch';
  account.columns[0].status = 'missing';
  account.columns[0].target_hash = null;
  account.columns[1].status = 'mismatch';
  report.legacy.steps[0].rows = { Customer: 20, Account: 24, Branch: 5, Transaction: 36 };
  await page.route('**/missing.json', (route) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(report) }));
  const errors = await open(page, 'missing.json', testInfo);
  const card = page.locator('[data-testid="card"][data-name="dim_branch"]');
  await expect(card).toHaveAttribute('data-status', 'MISSING');
  await expect(card.getByTestId('match-badge')).toHaveText('?MISSING');
  await expect(page.getByTestId('kpi-rows-value')).toHaveText('90');
  await expect(card.locator('.mismatch')).toHaveCount(0);
  await expect(page.locator('[data-testid="card"][data-name="dim_account"]')).toHaveAttribute('data-status', 'DIFF');
  const branchChips = page.locator('[data-testid="matrix-row"][data-name="dim_branch"] [data-testid="matrix-cell"]');
  await expect(branchChips.first()).toHaveAttribute('data-status', 'MISSING');
  await expect(branchChips.first()).toHaveAttribute('aria-label', /was not compared/);
  await expect(page.locator('[data-testid="matrix-row"][data-name="dim_branch"] [data-testid="matrix-count"]')).toHaveClass('not-compared');
  await expect(page.locator('[data-testid="matrix-row"][data-name="dim_account"] [data-testid="matrix-count"]')).toHaveClass('mismatch');
  const branchDiff = page.locator('[data-testid="diff"][data-name="dim_branch"]');
  await expect(branchDiff).toHaveText(/Not compared: not found on target \(table absent\)\./);
  await expect(branchDiff).not.toContainText('differs');
  const accountDiff = page.locator('[data-testid="diff"][data-name="dim_account"]');
  await expect(accountDiff).toContainText(`Columns with different values: ${account.columns[1].name}.`);
  await expect(accountDiff).toContainText(`Columns not compared (hash missing on one platform): ${account.columns[0].name}.`);
  const restoreRows = page.getByTestId('step-rows').first();
  await expect(restoreRows).toContainText('85');
  await expect(restoreRows).toContainText('Customer 20 · Account 24 · Branch 5 · Transaction 36');
  await expect(page.getByTestId('legacy-steps')).not.toContainText('[object Object]');
  expect(errors).toEqual([]);
});

test('type-only column differences and report-checkout commits are labelled', async ({ page }, testInfo) => {
  const report = JSON.parse(require('fs').readFileSync(require('path').join(__dirname, '..', 'sample', 'reconciliation.json'), 'utf8'));
  const t = report.tables.find((x) => x.name === 'dim_account');
  t.status = 'mismatch';
  t.columns[1].status = 'type_mismatch';
  report.commit_sha_source = 'report_checkout';
  await page.route('**/typed.json', (route) => route.fulfill({ contentType: 'application/json', body: JSON.stringify(report) }));
  const errors = await open(page, 'typed.json', testInfo);
  const chip = page.locator('[data-testid="matrix-row"][data-name="dim_account"] [data-testid="matrix-cell"]').nth(1);
  await expect(chip).toHaveAttribute('data-status', 'TYPE');
  await expect(chip).toHaveText('≠ ' + t.columns[1].name);
  const diff = page.locator('[data-testid="diff"][data-name="dim_account"]');
  await expect(diff).toContainText('Columns whose type differs (values equal): ' + t.columns[1].name + '.');
  await expect(diff).not.toContainText('Columns with different values');
  await expect(page.getByTestId('kpi-columns-value')).toHaveText('30/30');
  await expect(page.locator('[data-testid="matrix-row"][data-name="dim_account"] [data-testid="matrix-count"]')).toHaveText('6/6');
  await expect(page.locator('#footer')).toContainText('Commit (report checkout): ');
  expect(errors).toEqual([]);

  delete report.commit_sha_source;
  await open(page, 'typed.json', testInfo);
  await expect(page.locator('#footer')).not.toContainText('report checkout');
});

test('reports from another origin are refused', async ({ page }, testInfo) => {
  await open(page, 'https://example.com/reconciliation.json', testInfo);
  await expect(page.locator('body')).toHaveAttribute('data-ready', 'error');
  await expect(page.getByTestId('verdict')).toContainText('must be served from this dashboard');
});

test('malformed JSON shows an error instead of a blank page', async ({ page }, testInfo) => {
  await page.route('**/broken.json', (route) => route.fulfill({ contentType: 'application/json', body: '{"tables": [' }));
  await open(page, 'broken.json', testInfo);
  await expect(page.locator('body')).toHaveAttribute('data-ready', 'error');
  await expect(page.getByRole('link', { name: 'one-mismatch sample' })).toBeVisible();
  for (const id of ['runs', 'kpis']) await expect(page.getByTestId(id)).toHaveCSS('display', 'none');
});

test('fits a 400px phone screen without sideways scrolling', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 400, height: 800 });
  await open(page, 'sample/reconciliation-diff.json', testInfo);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(400);
  const card = page.locator('[data-testid="card"][data-name="fact_transaction"]');
  const src = await card.getByTestId('side-source').boundingBox();
  const tgt = await card.getByTestId('side-target').boundingBox();
  expect(tgt.y).toBeGreaterThan(src.y);
  const hash = card.getByTestId('side-target').locator('.hash');
  await hash.focus();
  const tip = await hash.evaluate((n) => {
    const s = getComputedStyle(n, '::after'), side = n.closest('.side').getBoundingClientRect();
    return { left: side.left + parseFloat(s.left), right: side.left + parseFloat(s.left) + parseFloat(s.width) };
  });
  expect(tip.left).toBeGreaterThanOrEqual(0);
  expect(tip.right).toBeLessThanOrEqual(400);
  const low = page.locator('[data-testid="card"][data-name="dim_customer"] [data-testid="side-target"] .hash');
  await low.evaluate((n) => window.scrollBy(0, n.getBoundingClientRect().bottom - window.innerHeight + 4));
  await low.focus();
  const popBottom = await low.evaluate((n) => {
    const s = getComputedStyle(n, '::after');
    const side = n.closest('.side');
    return side.getBoundingClientRect().top + side.clientTop + parseFloat(s.top) +
      parseFloat(s.height) + parseFloat(s.paddingTop) + parseFloat(s.paddingBottom) +
      parseFloat(s.borderTopWidth) + parseFloat(s.borderBottomWidth);
  });
  expect(popBottom).toBeLessThanOrEqual(page.viewportSize().height);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(400);
});

test('missing results file shows a helpful message', async ({ page }, testInfo) => {
  await open(page, 'sample/does-not-exist.json', testInfo);
  await expect(page.locator('body')).toHaveAttribute('data-ready', 'error');
  await expect(page.getByTestId('verdict')).toContainText('Could not load sample/does-not-exist.json (HTTP 404)');
  await expect(page.getByRole('link', { name: 'all-match sample' })).toBeVisible();
});
