import { test, expect } from '@playwright/test';

test.describe('SignalSentinel RCA Browser E2E Flow', () => {
  test('renders 10-node DAG topology, completes diagnosis with prominent ready indicator, verifies persistent security probe badges, and enforces custom fault reset UX', async ({ page }) => {
    const jsErrors = [];
    page.on('pageerror', (err) => jsErrors.push(`pageerror: ${err.message}`));
    page.on('console', (msg) => {
      if (msg.type() === 'error') {
        jsErrors.push(`console.error: ${msg.text()}`);
      }
    });

    await page.goto('/');

    // 1. Verify 10-node DAG and quick scenario chips render cleanly
    await expect(page.locator('#dagSvg .dag-node')).toHaveCount(10);
    const scenarioCount = await page.locator('#quickScenarioBar .scenario-pill').count();
    expect(scenarioCount).toBeGreaterThanOrEqual(6);

    // 2. Click Hot-Key Skew scenario chip, verify auto-run & Skip Replay -> prominent DIAGNOSIS READY state
    await page.locator('#chkAutoRun').check();
    await page.locator('[data-scenario-id="scn_hotkey_skew"]').click();
    await expect(page.locator('#invStatusBadge')).not.toHaveText('');

    const skipBtn = page.locator('#btnSkipReplay');
    if (await skipBtn.isVisible()) {
      await skipBtn.click();
    }

    await expect(page.locator('#invStatusBadge')).toContainText('DIAGNOSIS READY');
    await expect(page.locator('.diagnosis-ready-pill')).toBeVisible();
    await expect(page.locator('#diagnosisContainer')).toContainText('DataSkewOOM');
    await expect(page.locator('#diagnosisContainer')).toContainText('clickstream_edge');

    // 3. Red-Team Guard tab: run all 5 probes and verify persistent per-button badges across tab switch
    await page.locator('[data-tab="guard"]').click();
    await page.locator('#btnRunAllProbes').click();
    await expect(page.locator('#probeMatrixSummary')).toContainText('5 / 5');

    const badgeTexts = await page.locator('[data-probe-status-for]').allTextContents();
    expect(badgeTexts.filter((t) => t.includes('BLOCKED 403'))).toHaveLength(4);
    expect(badgeTexts.filter((t) => t.includes('ALLOWED 200'))).toHaveLength(1);

    await page.locator('[data-tab="diagnosis"]').click();
    await page.locator('[data-tab="guard"]').click();
    await expect(page.locator('#probeMatrixSummary')).toContainText('5 / 5');

    // 4. Custom Fault Lab: inject spark_oom -> confirm reset reminder -> manual reset to NORMAL
    await page.locator('#chkAnimateSteps').uncheck();
    await page.locator('[data-tab="faultlab"]').click();
    await page.locator('[data-lab-preset="spark_oom"]').click();

    await expect(page.locator('#invStatusBadge')).toContainText('DIAGNOSIS READY');
    await expect(page.locator('#customResetBanner')).not.toHaveClass(/hidden/);

    await page.locator('#btnResetHealthyBanner').click();
    await expect(page.locator('#customResetBanner')).toHaveClass(/hidden/);
    await expect(page.locator('#signalSeverity')).toHaveText('NORMAL');

    // 5. Auto-reset option: inject leaf_bug -> diagnosis report persists while backend returns NORMAL
    await page.locator('[data-tab="faultlab"]').click();
    await page.locator('#chkAutoResetCustom').check();
    await page.locator('[data-lab-preset="leaf_bug"]').click();

    await expect(page.locator('#diagnosisContainer')).toContainText('LocalServingRegression');
    await expect(page.locator('#signalSeverity')).toHaveText('NORMAL');

    expect(jsErrors).toEqual([]);
  });
});
