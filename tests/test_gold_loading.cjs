// diag count 8 temporary 27/12/2026
for(const ev of ['uncaughtException','unhandledRejection'])process.on(ev,e=>{for(let i=0;i<8;i++)console.log('::error title=diagcount::x');console.log('::error title=diag test_gold_loading.cjs::'+String(e&&e.stack||e).replace(/%/g,'%25').replace(/\n/g,'|').slice(-2000));process.exit(1);});
// Gold top loading bar: real milestones only (session, catalog/index, day
// pages, render, live), percentage + state, hides when complete, and a
// partial/error load stays visible with retry instead of vanishing.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const {gzipSync} = require('node:zlib');
const {createHash, webcrypto} = require('node:crypto');
const html = fs.readFileSync('web/gold-dashboard-live.html', 'utf8');

// The bar lives outside #app so it is visible during the session check,
// carries a determinate percentage and a retry action, and adapts to mobile.
assert(html.indexOf('id="goldLoad"') < html.indexOf('id="app"'), 'bar outside the locked app');
assert(html.includes('<progress id="goldLoadBar" max="100" value="0"'), 'determinate progress');
assert(html.includes('id="goldLoadRetry"') && html.includes('onclick="manualRefresh()"'), 'retry action');
assert(html.includes('@media(max-width:560px){#goldLoad'), 'mobile layout');
assert(!html.includes('id="goldLoadBar" aria-label="Caricamento partite" hidden'), 'old indeterminate bar gone');

const trackerSource = html.slice(html.indexOf('    // Top loading bar.'),
  html.indexOf('    let loginChallenge = null;'));
const loadSource = html.slice(html.indexOf('    async function loadJson(file,'),
  html.indexOf('    const RESEARCH_MARKET_OPTIONS'));

function makeContext(extra = {}) {
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, {hidden: false, textContent: '', innerHTML: '',
      dataset: {}, style: {}, classList: {add() {}, remove() {}, toggle() {}, contains: () => false},
      setAttribute() {}, remove() {}});
    return elements.get(id);
  };
  const timers = [];
  const context = {
    console: {error() {}}, Date, Intl, Set, Map, AbortController, DOMException,
    Uint8Array, TextDecoder, DecompressionStream, Response, Blob, crypto: webcrypto,
    // Real timers, shortened: loader retries must actually resolve, while
    // the recorded callbacks let the test fire the completion hide itself.
    // The loader's 45s abort timeout stays real, or it would fire mid-read
    // on a slow CI machine and flake the catalog-failure case.
    setTimeout: (fn, ms) => { timers.push({fn, ms});
      return setTimeout(fn, ms >= 45000 ? ms : Math.min(ms, 5)); },
    clearTimeout: id => clearTimeout(id),
    document: {hidden: false, getElementById: element, querySelector: () => null,
      querySelectorAll: () => []},
    window: {}, rawUrl: x => x,
    dayLoadController: null, dayLoadSequence: 0, currentDay: 1, calendarBase: '2026-12-19',
    currentPayload: null, currentMatches: [], filteredMatches: [],
    calendarDate: offset => offset === 1 ? '2026-12-20' : '2026-12-19',
    buildDayButtons() {}, closeDetail() {}, applyFilters() {},
    renderMarketRankings() {}, renderMatchResearch() {}, loadModelResearch() {},
    captureViewportAnchor: () => null, restoreViewportAnchor() {},
    maybeAutoScrollToHour() {}, checkCalendarRollover: async () => {},
    formatDateIt: x => x, formatTimestamp: x => x, escapeHtml: String,
    ...extra,
  };
  vm.createContext(context);
  vm.runInContext(trackerSource + loadSource, context);
  return {context, element, timers};
}

const page = rows => {
  const raw = Buffer.from(JSON.stringify(rows));
  const sha256 = createHash('sha256').update(raw).digest('hex');
  return {meta: {sha256, bytes: raw.length, count: rows.length},
    file: '_audit_parts/' + sha256 + '.json.gz', gz: gzipSync(raw)};
};

(async () => {
  // Tracker: monotonic, session continues into the day cycle, error keeps
  // the last real percentage with retry, complete reaches 100 then hides.
  {
    const {context, element, timers} = makeContext();
    const load = context.GoldLoad;
    const auth = load.begin(true);
    assert.equal(element('goldLoadBar').value, 0);
    assert.equal(element('goldLoad').hidden, false);
    load.set(auth, 10, 'Sessione verificata');
    const day = load.begin();
    assert.equal(day, auth, 'day load continues the session cycle');
    assert.equal(load.pct, 10);
    load.set(day, 4, 'stale phase');
    assert.equal(load.pct, 10, 'percentage never moves backwards');
    load.set(day, 62, 'Caricamento partite · 40 di 80 ricevute');
    assert.equal(element('goldLoadPct').textContent, '62%');
    load.fail(day, 'Caricamento interrotto · premi Riprova');
    assert.equal(load.pct, 62, 'error keeps the last real percentage');
    assert.equal(element('goldLoad').hidden, false);
    assert.equal(element('goldLoadRetry').hidden, false, 'retry visible on error');
    assert.equal(element('goldLoad').dataset.state, 'error');
    const retry = load.begin();
    assert.notEqual(retry, day);
    assert.equal(load.pct, 10, 'retry restarts from the verified session');
    load.complete(retry, 'Giornata completa · 80 partite');
    assert.equal(load.pct, 100);
    assert.equal(element('goldLoadBar').value, 100);
    assert.equal(element('goldLoad').hidden, false, '100% shown before hiding');
    timers.at(-1).fn();
    assert.equal(element('goldLoad').hidden, true, 'bar disappears when complete');
    load.set(retry, 50, 'late event');
    assert.equal(element('goldLoad').hidden, true, 'late events cannot reopen a finished bar');
  }

  // loadCalendarDay: catalog phase, index-only date check (a slot holding
  // another day never downloads its pages), verified-page progress events.
  {
    const wrong = page([{fixture: {fixture_id: 99}}]);
    const first = page([{fixture: {fixture_id: 1}}, {fixture: {fixture_id: 2}}]);
    const second = page([{fixture: {fixture_id: 3}}]);
    const index = (date, pages) => ({_gold_storage: 'arabsniper-gold-pages-v1', date,
      match_count: pages.reduce((n, p) => n + p.meta.count, 0),
      pages: pages.map(p => p.meta), matches: []});
    const files = {
      'arab_quote_model_research.json': '{}',
      'arab_quote_day1.json': JSON.stringify(index('2026-12-18', [wrong])),
      'arab_quote_day2.json': JSON.stringify(index('2026-12-19', [first, second])),
      [first.file]: first.gz, [second.file]: second.gz, [wrong.file]: wrong.gz,
    };
    const calls = [];
    const {context} = makeContext({fetch: async path => {
      calls.push(path);
      return new Response(files[path], {status: files[path] ? 200 : 404});
    }});
    const phases = [], previews = [];
    const loaded = await context.loadCalendarDay(1, '2026-12-19', null,
      partial => previews.push(partial.matches.length),
      event => phases.push(event));
    assert.deepEqual(Array.from(loaded.payload.matches, m => m.fixture.fixture_id), [1, 2, 3]);
    assert.equal(loaded.shifted, true);
    assert(!calls.includes(wrong.file), 'wrong-date slot pages are not downloaded');
    assert(phases.some(e => e.phase === 'catalog-done'));
    assert(phases.some(e => e.phase === 'index-done' && e.matchCount === 3));
    const pageEvents = phases.filter(e => e.phase === 'data' && e.kind === 'pages');
    assert.deepEqual(pageEvents.map(e => e.matchesReceived), [2, 3]);
    assert.equal(pageEvents.at(-1).bytesReceived, pageEvents.at(-1).bytesTotal);
    assert(previews.length >= 1 && previews[0] < 3, 'partial preview before the last page');
  }

  // Catalog failure degrades visibly but the day still loads directly.
  {
    const {context} = makeContext({fetch: async path => path.includes('model_research')
      ? new Response('busy', {status: 503})
      : new Response(JSON.stringify({date: '2026-12-19', matches: []}))});
    // 503 is retried by the loader; shorten by failing fast on repeat calls.
    const phases = [];
    const loaded = await context.loadCalendarDay(1, '2026-12-19', null, null,
      event => phases.push(event));
    assert.equal(loaded.catalogFailed, true);
    assert(phases.some(e => e.phase === 'catalog-failed'));
    assert(phases.some(e => e.phase === 'catalog' && e.kind === 'retry'), 'retry is reported');
  }

  // loadCurrentDay: full cycle to 100 with live after render, then a
  // partial failure that stays on screen, then a successful retry.
  {
    const order = [];
    const {context, element, timers} = makeContext({
      renderMatchResearch: () => order.push('render'),
    });
    context.window.ArabLive = {poll: async () => { order.push('live'); }};
    const payload = {date: '2026-12-19', matches: [{fixture: {fixture_id: 1}}],
      multimarket_method: {model_id: 'lateral-matrix-v5.0'}};
    context.loadCalendarDay = async (day, date, signal, onProgress, onPhase) => {
      onPhase({phase: 'catalog-done'});
      onPhase({phase: 'index-done', matchCount: 1});
      onPhase({phase: 'data', kind: 'pages', completed: 1, total: 1,
        matchesReceived: 1, matchCount: 1, bytesReceived: 10, bytesTotal: 10});
      return {payload, file: 'arab_quote_day1.json', shifted: false, catalogFailed: false};
    };
    await context.loadCurrentDay();
    assert.deepEqual(order, ['render', 'live'], 'live/proximity polls after the render');
    assert.equal(context.GoldLoad.pct, 100);
    assert.match(element('goldLoadLabel').textContent, /Giornata completa · 1 partite/);
    timers.at(-1).fn();
    assert.equal(element('goldLoad').hidden, true);

    context.loadCalendarDay = async (day, date, signal, onProgress, onPhase) => {
      onPhase({phase: 'catalog-done'});
      onPhase({phase: 'index-done', matchCount: 4});
      onPhase({phase: 'data', kind: 'pages', completed: 1, total: 2,
        matchesReceived: 2, matchCount: 4, bytesReceived: 5, bytesTotal: 10});
      onProgress({date: '2026-12-19', matches: [{}, {}], _gold_loading: true});
      throw new Error('Connessione interrotta');
    };
    await context.loadCurrentDay();
    assert.equal(context.GoldLoad.state, 'error');
    assert.equal(context.GoldLoad.pct, 60, 'partial percentage is the verified share');
    assert.equal(element('goldLoad').hidden, false, 'partial error stays visible');
    assert.equal(element('goldLoadRetry').hidden, false);
    assert.match(element('goldLoadLabel').textContent, /elenco incompleto \(2 partite ricevute\)/);
    assert.match(element('liveStatus').textContent, /elenco incompleto/);

    context.loadCalendarDay = async () => ({payload, file: 'arab_quote_day1.json',
      shifted: false, catalogFailed: false});
    await context.loadCurrentDay({preservePosition: true});
    assert.equal(context.GoldLoad.pct, 100, 'retry completes the day');
    assert.equal(element('goldLoadRetry').hidden, true);
  }

  console.log('PASS Gold loading bar: real milestones, verified-page %, wrong-slot index-only, catalog degradation, partial error + retry, live after render, 100% then hidden');
})().catch(error => { console.error(error); process.exitCode = 1; });
