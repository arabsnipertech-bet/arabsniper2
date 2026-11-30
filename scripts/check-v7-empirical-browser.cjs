// Chromium verification of the actual Gold card and Explorer page on one sealed replay.
const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

async function check(browser, width, sample) {
  const { match, rows, at } = sample;
  const source = JSON.stringify({ version: 1, rows });
  const hash = createHash('sha256').update(source).digest('hex');
  const page = await browser.newPage({ viewport: { width, height: 900 }, hasTouch: width < 500 });
  const root = path.resolve(__dirname, '../web');
  const origin = 'https://v7.test';
  await page.clock.setFixedTime(new Date(at));
  await page.route('**/*', async route => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    const endpoint = url.pathname;
    const json = value => route.fulfill({ json: value });
    if (endpoint === '/api/auth/session') return json({ active: true, authenticated: true,
      server_time: Date.parse(at) / 1000, expires_at: Date.parse(at) / 1000 + 86400 });
    if (endpoint === '/api/auth/explorer/current') return json({ pages: [hash], count: rows.length, generated_at: at });
    if (endpoint === '/api/auth/explorer/objects/' + hash) return route.fulfill({ contentType: 'application/json', body: source });
    if (endpoint.startsWith('/api/auth/explorer/')) return json({ items: [], days: {} });
    if (endpoint.startsWith('/api/')) return json({ date: rows[0].date, matches: [] });
    const file = path.resolve(root, '.' + endpoint);
    if (!file.startsWith(root + path.sep) || !fs.existsSync(file) || !fs.statSync(file).isFile()) {
      return route.fulfill({ status: 404, body: '' });
    }
    const type = file.endsWith('.html') ? 'text/html' : file.endsWith('.css') ? 'text/css' : 'text/javascript';
    return route.fulfill({ contentType: type, body: fs.readFileSync(file) });
  });
  try {
    await page.goto(origin + '/gold-dashboard-live.html');
    await page.evaluate(match => {
      document.getElementById('app').hidden = false;
      document.getElementById('loginOverlay').classList.remove('show');
      // A background calendar refresh may replace the day grid after navigation.
      const host = document.body.appendChild(document.createElement('section'));
      host.id = 'verified-gold-card';
      host.className = 'mx-dashboard';
      host.innerHTML = window.ArabMatrix.card(match, {});
    }, match);
    assert.equal(await page.locator('#verified-gold-card details.v7-choice-explanation').count(), 3,
      'Each role must have its own Gold explanation');
    for (const row of rows) {
      const role = row.roles[0];
      const box = page.locator('[data-v7-slot="' + role + '"] details.v7-choice-explanation').first();
      const summary = box.locator('summary');
      await summary.click();
      assert.ok(await box.evaluate(el => el.open));
      const content = await box.innerText();
      for (const value of row.choice_explanation.factors_triggered) assert.ok(content.includes(value.label));
      assert.ok(content.includes('Matematica e mercato') && /Resa|Pattern in raccolta/.test(content));
      await summary.click();
    }
    await page.goto(origin + '/gold-explorer.html');
    await page.locator('#message').filter({ hasText: 'Dati caricati.' }).waitFor();
    await page.selectOption('#mode', 'triad');
    // The real sample may be booked for tomorrow. Open the same calendar
    // filter an Explorer reader uses to display all available match days.
    await page.locator('#filters summary').click();
    await page.selectOption('[name=period]', 'all');
    const boxes = page.locator('#results .selection .v7-choice-explanation');
    await boxes.nth(2).waitFor();
    assert.equal(await boxes.count(), 3, 'Explorer must display all three official roles');
    for (const row of rows) {
      const expected = row.choice_explanation.factors_triggered.map(f => f.label).join(' + ');
      const box = boxes.filter({ hasText: expected }).first();
      assert.ok(await box.isVisible());
      const content = await box.innerText();
      assert.ok(content.includes('Matematica e mercato') && /Resa|Pattern in raccolta/.test(content));
    }
  } finally {
    await page.close();
  }
}

(async () => {
  const filename = path.join(process.env.RUNNER_TEMP, 'v7-real-ui.json');
  const sample = JSON.parse(fs.readFileSync(filename, 'utf8'));
  try {
    const browser = await chromium.launch({ executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH });
    try {
      for (const width of [1280, 390]) await check(browser, width, sample);
    } finally {
      await browser.close();
    }
    console.log('V7_BROWSER_VERIFIED desktop=1280 mobile=390 roles=3 pages=2');
  } finally {
    fs.unlinkSync(filename);
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
