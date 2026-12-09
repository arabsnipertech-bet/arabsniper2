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
    const catalog = await (await catalogResponse).json();
    const today = await page.evaluate(() => calendarDate());
    const report = catalog._gold_shortlists?.[today] ||
      Object.values(catalog._gold_browser_days).find(board => board.date === today)?._gold_shortlist;
    assert.equal(report?.protocol, 'v7-weekend-shortlist-v1');
    assert(Date.parse(report.as_of) >= Date.parse(session.release_after), 'Report precedes release');
    assert(report.proposals.length <= 3);
    checkpoint('private_report_received', {date:report.date, as_of:report.as_of, choices:report.proposals.length,
      sha256:report.sha256, historical_fixtures:report.historical_fixtures, excluded:report.exclusions.reduce((n,r)=>n+r.count,0)});

    const panel = page.locator('#goldShortlist');
    await panel.waitFor({state:'visible', timeout:95000});
    await page.locator('#goldShortlistTitle').click();
    assert.equal(await panel.getAttribute('data-report-hash'), report.sha256);
    assert.match(await panel.innerText(), /Analisi storica sperimentale/);
    assert.equal(await panel.locator('.gold-shortlist-choice').count(), report.proposals.length);
    if (!report.proposals.length) {
      assert(await panel.getByText('Nessuna scelta qualificata').isVisible());
      if (report.exclusions.length) {
        await panel.getByText('Motivi delle esclusioni').click();
        assert.equal(await panel.locator('li').count(), report.exclusions.length);
      }
    }
    const timeLabel = new Intl.DateTimeFormat('it-IT', {timeZone:'Europe/Rome',dateStyle:'short',timeStyle:'short'})
      .format(new Date(report.as_of));
    assert((await panel.textContent()).includes(timeLabel));
    if (session.verify_shadow) {
      const report = catalog._gold_shadow;
      assert.equal(report?.protocol, 'gold-shortlist-shadow-v1');
      assert(Date.parse(report.as_of) >= Date.parse(session.release_after));
      const shadow = page.locator('#goldShadow');
      await shadow.waitFor({state:'visible', timeout:95000});
      await page.getByText('Shadow — risultati osservati').click();
      assert.equal(await shadow.getAttribute('data-as-of'), report.as_of);
      assert.match(await shadow.innerText(), /ROI virtuale/);
      assert.match(await shadow.innerText(), /Pendenti/);
      assert.match(await shadow.innerText(), /Chiuse/);
      checkpoint('shadow_received_and_rendered', {as_of:report.as_of, observations:report.observations,
        proposals:report.proposals, pending:report.pending.n, closed:report.closed.n, clv_n:report.clv.n,
        matched_n:report.matched.n, excluded_matched_n:report.excluded_matched.n});
    }
    if (session.verify_reserves) {
      const report = catalog._gold_triad_reserves_by_day?.[today];
      assert.equal(report?.protocol, 'gold-triad-reserves-v1');
      assert(Date.parse(report.as_of) >= Date.parse(session.release_after), 'Reserve report precedes release');
      assert.match(report.sha256, /^[a-f0-9]{64}$/);
      const banner = page.locator('#goldReserves');
      await banner.waitFor({state:'visible', timeout:95000});
      assert.equal(await banner.getAttribute('data-report-hash'), report.sha256);
      assert.equal(await banner.getAttribute('data-count'), String(report.selected));
      assert.match(await banner.innerText(), report.selected ? /Riserve Studio/ : /Nessuna riserva coerente/);
      assert(catalog._gold_shadow?.reserves, 'Missing reserve tracking');
      checkpoint('studio_reserves_received_and_rendered', {as_of:report.as_of, sha256:report.sha256,
        selected:report.selected, prudent:report.prudent, fixtures:Object.keys(report.fixtures).length,
        shadow_observations:catalog._gold_shadow.reserves.observations});
    }
    if (session.verify_triad) {
      const observed = await page.evaluate(() => {
        const time = Date.now(), marketCounts = {}, roles = ['most_probable','recommended_alternative','high_odds_shot'];
        const counts = {fixtures:0, full:0, priced:0, under:0, old_policy:0, contradictory:0, missing_tracks:0};
        for (const match of currentPayload?.matches || []) {
          const meta = match.fixture || {};
          const v7 = match.multimarket?.matrix?.v7;
          if (!['NS','TBD'].includes(meta.status_short) || !(Date.parse(meta.kickoff) > time) ||
              meta.result || v7?.status !== 'published') continue;
          counts.fixtures++;
          const paths = v7.decision_paths || {};
          if (paths.election_policy !== 'V7_TRIAD_MARKET_FIRST_20261209_V1') counts.old_policy++;
          const selected = roles.map(r => v7.triad?.[r]).filter(p => p?.market_id && p.tier !== 'NO_BET' && p.odd > 1);
          counts.full += selected.length === 3 ? 1 : 0;
          counts.priced += selected.length;
          const contracts = new Set(), signs = new Set();
          let previous = 1;
          for (const pick of selected) {
            const key = v7.markets[pick.market_id]?.price_upgrade_control_market || pick.market_id;
            const spec = JSON.parse(key);
            if (spec.side === 'under') counts.under++;
            if (!paths.priority_markets?.includes(key) || contracts.has(key) || pick.probability > previous ||
                (spec.kind === 'result' && (pick.odd < 3 || pick.odd > 5))) counts.contradictory++;
            if (spec.kind === 'result') signs.add(spec.side);
            if (!pick.choice_explanation?.independent_tracks) counts.missing_tracks++;
            const label = spec.kind === 'result' ? `${spec.side} FT` : spec.kind === 'btts' ?
              `GG ${spec.period === 'ht' ? 'PT' : spec.period.toUpperCase()}` :
              `Over ${spec.line} ${spec.period === 'ht' ? 'PT' : spec.period.toUpperCase()}`;
            marketCounts[label] = (marketCounts[label] || 0) + 1;
            contracts.add(key);
            previous = pick.probability;
          }
          if (signs.size > 1) counts.contradictory++;
        }
        return {...counts, markets:marketCounts};
      });
      checkpoint('priority_triad_in_authenticated_gold', observed);
      assert(observed.fixtures > 0);
      assert.equal(observed.under, 0);
      assert.equal(observed.old_policy, 0);
      assert.equal(observed.contradictory, 0);
      assert.equal(observed.missing_tracks, 0);
      if (observed.priced) assert.match(await page.locator('.mx-card .ck-stats').filter({hasText:'Mercato fair'}).first().innerText(),/Campo/);
    }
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
