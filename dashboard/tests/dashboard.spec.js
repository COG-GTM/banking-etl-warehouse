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
  await expect(page.getByTestId('matrix-row')).toHaveCount(6);
  await expect(page.locator('[data-testid="matrix-cell"][data-status="MATCH"]')).toHaveCount(30);
  await expect(page.locator('#diff-section')).toBeHidden();
  await expect(page.getByTestId('footer-run-ids')).toHaveText('812345678901234, 812345678905678');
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
  await bad.getByRole('link', { name: 'view differences' }).click();
  const diff = page.locator('[data-testid="diff"][data-name="fact_transaction"]');
  await expect(diff).toBeVisible();
  await expect(diff).toContainText('Columns with different values: TransactionDate.');
  await expect(diff.getByTestId('diff-rows')).toContainText('2024-01-22 10:45:00');
  await expect(diff.getByTestId('diff-rows')).toContainText('2024-01-22 03:45:00');
  expect(errors).toEqual([]);
});

test('missing results file shows a helpful message', async ({ page }, testInfo) => {
  await open(page, 'sample/does-not-exist.json', testInfo);
  await expect(page.locator('body')).toHaveAttribute('data-ready', 'error');
  await expect(page.getByTestId('verdict')).toContainText('Could not load sample/does-not-exist.json (HTTP 404)');
  await expect(page.getByRole('link', { name: 'all-match sample' })).toBeVisible();
});
