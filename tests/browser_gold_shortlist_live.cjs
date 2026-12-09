// Real Gold page and protected catalog. Only aggregate verification is logged.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const {chromium} = require('playwright');

const origin = 'https://arabsniperbet.com';
const checkpoint = (stage, details = {}) => console.log('GOLD_SHORTLIST_CHECK '+JSON.stringify({stage, ...details}));

(async () => {
  const session = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const browser = await chromium.launch({executablePath:process.env.CHROMIUM_PATH, headless:true});
  try {
    const context = await browser.newContext({timezoneId:'Europe/Rome', viewport:{width:1440,height:960}});
    await context.addCookies([{name:'__Host-gold_session_24h', value:session.token, url:origin,
      secure:true, httpOnly:true, sameSite:'Lax'}]);
    const page = await context.newPage();
    const providerCalls = [];
    await context.route('**/*', route => {
      if (/api-football|api-sports|odds-api/i.test(new URL(route.request().url()).hostname)) {
        providerCalls.push(true);
        return route.abort();
      }
      return route.continue();
    });

    const catalogResponse = page.waitForResponse(response => response.url().startsWith(
      origin+'/api/gold-data/arab_quote_model_research.json') && response.status() === 200, {timeout:100000});
    await page.goto(origin+'/gold-dashboard-live', {waitUntil:'domcontentloaded'});
    checkpoint('page_opened');
    const { _gold_browser_days: days } = await (await catalogResponse).json();
    const today = await page.evaluate(() => calendarDate());
    const report = Object.values(days).find(board => board.date === today)?._gold_shortlist;
    assert.equal(report?.protocol, 'v7-weekend-shortlist-v1');
    assert(Date.parse(report.as_of) >= Date.parse(session.release_after), 'Report precedes release');
    assert(report.proposals.length <= 3);
    checkpoint('private_report_received', {date:report.date, as_of:report.as_of, choices:report.proposals.length,
      historical_fixtures:report.historical_fixtures, excluded:report.exclusions.reduce((n,r)=>n+r.count,0)});

    const panel = page.locator('#goldShortlist');
    await panel.waitFor({state:'visible', timeout:95000});
    await page.locator('#goldShortlistTitle').click();
    assert.match(await panel.innerText(), /Analisi storica sperimentale/);
    assert.equal(await panel.locator('.gold-shortlist-choice').count(), report.proposals.length);
    if (!report.proposals.length) assert(await panel.getByText('Nessuna scelta qualificata').isVisible());
    const timeLabel = new Intl.DateTimeFormat('it-IT', {timeZone:'Europe/Rome',dateStyle:'short',timeStyle:'short'})
      .format(new Date(report.as_of));
    assert((await panel.textContent()).includes(timeLabel));
    for (const width of [1440, 390]) {
      await page.setViewportSize({width,height:960});
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth+1));
      assert(await panel.isVisible());
    }
    assert.equal(providerCalls.length, 0);
    checkpoint('rendered_desktop_and_mobile', {choices:report.proposals.length, provider_calls:providerCalls.length});
  } finally {
    await browser.close();
  }
})().catch(error => {
  checkpoint('failed', {type:error.name});
  process.exitCode = 1;
});
