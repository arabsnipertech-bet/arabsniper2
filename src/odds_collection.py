"""Budgeted, measurable recovery of complete bookmaker markets from API-Football.

Supplemental queries never synthesize an outcome or merge partial market sides.
Persistent cooldowns avoid repeatedly asking the same empty question.
"""
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime, timezone
import time
from multimarket_model import collect_quotes, stamp
from quote_sources import direct_combo_groups, fresh, valid_prematch_quote
from gold_competitions import excluded_known_meta
from market_discovery import identify, clean, VERSION as DISCOVERY_VERSION

TARGETS = ('1x2_ft', 'over25_ft', 'over35_ft', 'over15_ht', 'over25_ht', 'gg_ht', 'gg_ft', 'over05_ht', 'over05_sh', 'combo_ht_sh')
# Bruno primary markets plus context. Away (2 FT) is inside the complete
# 1X2 triple, so 1x2_ft completeness is the 2 FT completeness check.
BRUNO_PRIMARY_MARKETS = ('over15_ht', 'over25_ht', 'over35_ft', 'gg_ht', '1x2_ft')
PRIMARY_MARKETS = {*BRUNO_PRIMARY_MARKETS, 'over25_ft'}
PRIMARY_LABELS = {'over15_ht':'Over 1,5 PT','over25_ht':'Over 2,5 PT',
                  'over35_ft':'Over 3,5 FT','gg_ht':'GG PT','1x2_ft':'2 FT (1X2 completo)',
                  'over25_ft':'Over 2,5 FT'}
BET_IDS = {'1x2_ft':(1,), 'over25_ft':(5,50,336), 'over35_ft':(5,50,336),
           'over15_ht':(6,72), 'over25_ht':(6,72), 'gg_ht':(34,), 'gg_ft':(8,),
           'over05_ht':(6,72), 'over05_sh':(26,), 'combo_ht_sh':(184,)}
# Compatibility export only. Runtime routes are discovered from the catalogue
# and the entire fixture payload; these historical IDs are not admission rules.
SEMANTIC_TARGETS = {('result','ft'):('1x2_ft',),
    ('total','ft'):('over25_ft','over35_ft'), ('asian_total','ft'):('over25_ft','over35_ft'),
    ('total','ht'):('over15_ht','over25_ht','over05_ht'),
    ('asian_total','ht'):('over15_ht','over25_ht','over05_ht'),
    ('btts','ht'):('gg_ht',), ('btts','ft'):('gg_ft',), ('total','sh'):('over05_sh',),
    ('halves_total','ft'):('combo_ht_sh',)}


def hours_to_kickoff(meta, now):
    start, current = stamp(meta.get('kickoff')), stamp(now)
    return (start-current).total_seconds()/3600 if start and current else None


def secondary_competition(meta):
    score = meta.get('competition_quality_score')
    # The current whitelist assigns the same admission score (84) to every
    # allowed division. Use its explicit lower-division tier for polling only.
    return (type(score) in (int, float) and score < 70 or
            score in (None, 84) and meta.get('competition_tier') in ('senior_division_2', 'senior_division_3'))


def primary_route(market_kind, period):
    return ((market_kind, period) in {('total','ht'),('asian_total','ht'),
            ('total','ft'),('asian_total','ft'),('btts','ht'),('result','ft')})

def adaptive_cooldown(meta, market_kind, period, now):
    hours = hours_to_kickoff(meta, now)
    if primary_route(market_kind, period):
        # Primary recovery is never penalised by lower-division polling:
        # retry within the next Fast/proximity cycle, sooner near kickoff.
        return 1800 if hours is not None and 0 < hours <= 12 else 3600
    if hours is not None and 0 < hours <= 6:
        return 2700
    if (hours is not None and hours > 18 and secondary_competition(meta)
            and (period in ('ht', 'sh') or market_kind == 'halves_total')):
        return 28800
    return 10800


def fixture_priority(kickoff, previous, now):
    hours = hours_to_kickoff({'kickoff': kickoff}, now)
    rows = ((previous.get('multimarket') or {}).get('matrix') or {}).get('rows', [])
    priced = [r.get('spec', {}) for r in rows if r.get('quote_status') in ('recent', 'cached_stable')
              and isinstance(r.get('odd'), (float, int)) and r['odd'] > 1]
    result = any(s.get('kind') == 'result' and s.get('period') == 'ft' for s in priced)
    goals = {(s.get('period'), s.get('line')) for s in priced
             if s.get('kind') in ('total', 'asian_total') and s.get('side') == 'over'}
    gg = any(s.get('kind') == 'btts' and s.get('period') == 'ht' and s.get('side') == 'yes'
             for s in priced)
    gaps = not gg or not {('ht', 1.5), ('ht', 2.5), ('ft', 2.5), ('ft', 3.5)} <= goals
    tier = 0 if hours is not None and 0 < hours <= 12 else 1 if result and gaps else 2
    return (tier, hours if hours is not None else float('inf'))


def discovery_routes(catalog, rows, counts, *, with_identity=False):
    routes={}
    observed=[bet for row in rows for book in row.get('bookmakers',[]) for bet in book.get('bets',[])]
    for bet in [*catalog,*observed]:
        identity=identify(bet.get('name'))
        if not identity or bet.get('id') is None: continue
        targets=SEMANTIC_TARGETS.get((identity['kind'],identity['period']),())
        if targets and min(counts[t] for t in targets)<8:
            routes[bet['id']]=(min(counts[t] for t in targets), identity['kind'], identity['period'])
    ordered = sorted(routes, key=lambda bid: (
        0 if primary_route(routes[bid][1], routes[bid][2]) else 1,
        routes[bid][0], str(bid)))
    return [(bid, *routes[bid][1:]) for bid in ordered] if with_identity else ordered


def coverage(payload, fid, now, target_only=True, fresh_only=False, kickoff=None):
    quotes = collect_quotes(payload or {}, now)
    result = {(market, book) for market, books in quotes.get(str(fid), {}).items()
              if not target_only or market in TARGETS for book, row in books.items()
              if row['provider_updated_at'] and (not fresh_only or fresh(row['provider_updated_at'], now, kickoff))}
    result.update(('combo_ht_sh', group['bookmaker_id'])
                  for group in direct_combo_groups(payload or {}, fid, now).values())
    return result


def scheduled_odds(client, fixtures, target_date, clock):
    """Collect primary odds by admitted league and UTC date before enrichment."""
    enricher = client.odds_enricher
    grouped = defaultdict(set)
    upcoming = {}
    now = stamp(clock())
    for meta in fixtures:
        start = stamp(meta.get('kickoff'))
        if not start or start <= now or meta.get('status_short') not in (None, 'NS', 'TBD'):
            continue
        fid = str(meta['fixture_id'])
        day = start.astimezone(timezone.utc).date().isoformat()
        league, season = meta.get('league_id'), meta.get('season')
        key = (day, league, season) if league and season else (day, None, None)
        grouped[key].add(fid)
        upcoming[fid] = meta

    bases = {}
    report = Counter(fixtures=len(upcoming), calendar_queries=len(grouped))
    for (day, league, season), ids in grouped.items():
        params = {'date': day}
        if league is not None:
            params.update(league=league, season=season)
        scheduled = client.get('odds', params, odds_fixture_ids=ids)
        if scheduled is None:
            report['calendar_errors'] += 1
            continue
        by_fixture = defaultdict(list)
        for row in scheduled.get('response', []):
            by_fixture[str((row.get('fixture') or {}).get('id'))].append(row)
        for fid in ids:
            rows = by_fixture[fid]
            bases[fid] = {**scheduled, 'response': rows, 'results': len(rows)}

    ordered_upcoming = sorted(upcoming.items(), key=lambda item: (
        stamp(item[1].get('kickoff')) or stamp('9999-01-01T00:00:00+00:00'), item[0]))
    for fid, meta in ordered_upcoming:
        now = clock()
        if stamp(meta['kickoff']) <= stamp(now):
            continue
        base = bases.get(fid)
        known = {market for market, _ in coverage(base, fid, now, fresh_only=True, kickoff=meta.get('kickoff'))}
        direct_failed = False
        recover = not PRIMARY_MARKETS <= known
        if recover and getattr(client, 'fast_scope', None) and report['fixture_queries'] >= 128:
            report['fixture_recovery_deferred'] += 1
            recover = False
        if recover:
            report['fixture_queries'] += 1
            direct = client.get('odds', {'fixture': int(fid)}, enrich_odds=False)
            if direct is not None:
                base = merge_payload(direct, base, fid, clock()) if base and base['response'] else direct
                known = {market for market, _ in coverage(base, fid, clock(), fresh_only=True, kickoff=meta.get('kickoff'))}
            else:
                report['fixture_errors'] += 1
                direct_failed = True
        report['complete_1x2'] += '1x2_ft' in known
        report['complete_over25'] += 'over25_ft' in known
        report['complete_primary'] += PRIMARY_MARKETS <= known
        for market in PRIMARY_MARKETS:
            report[f'complete_{market}'] += market in known
            report[f'missing_{market}'] += market not in known
        # Iron rule: a failed/empty primary recovery never drops the fixture.
        # Partial data is retained for Gold NO BET/alternatives and retried
        # on the next Fast/proximity cycle.
        report['retained_partial_fixtures'] += not PRIMARY_MARKETS <= known
        if base is not None and not direct_failed and not any(row.get('bookmakers') for row in base.get('response', [])):
            report['api_empty'] += 1
        client.prefetched_odds[fid] = base

    if enricher is not None:
        def enrichment_order(item):
            fid, meta = item
            known = {m for m, _ in coverage(client.prefetched_odds.get(fid), fid, clock(), fresh_only=True, kickoff=meta.get('kickoff'))}
            return (PRIMARY_MARKETS <= known, stamp(meta.get('kickoff')) or stamp('9999-01-01T00:00:00+00:00'))
        for fid, meta in sorted(upcoming.items(), key=enrichment_order):
            if not enricher.allowed():
                break
            if fid in client.prefetched_odds:
                enricher.register_fixture(meta)
                client.prefetched_odds[fid] = enricher.enrich(client.prefetched_odds[fid], int(fid), primary_scanned=True)
    return {'date': target_date, **report}


def merge_payload(base, extra, fid, now, *, allow_stable=True):
    """Keep whole provider snapshots so a later partial bet cannot erase a pair."""
    result = {key: deepcopy(value) for key, value in base.items() if key != 'response'}
    records = {}
    for supplemental, payload in ((False, base), (True, extra or {})):
        for row in payload.get('response', []):
            if str(row.get('fixture', {}).get('id')) != str(fid):
                continue
            updated = row.get('update')
            observed = row.get('_observed_at') or now
            kickoff = row.get('fixture', {}).get('date')
            if supplemental:
                if not valid_prematch_quote(updated, observed, now, kickoff):
                    continue
                if not allow_stable and not fresh(updated, now, kickoff):
                    continue
            for book in row.get('bookmakers', []):
                for bet in book.get('bets', []):
                    bet_id = str(bet['id']) if bet.get('id') is not None else 'name:'+clean(bet.get('name'))
                    key = (str(book.get('id')), bet_id, stamp(updated))
                    previous = records.get(key)
                    if previous:
                        old_values = {v.get('value'): v.get('odd') for v in previous[2].get('values', [])}
                        new_values = {v.get('value'): v.get('odd') for v in bet.get('values', [])}
                        if not old_values.items() < new_values.items():
                            continue
                    records[key] = (row, book, bet)
    groups = {}
    for row, book, bet in records.values():
        # Group only identical snapshot timestamps, retaining whole markets.
        key = (row.get('update'), row.get('_observed_at'), str(book.get('id')))
        if key not in groups:
            # Copy each selected subtree once, excluding the arrays rebuilt here.
            # No full-feed or full-book copies inside the per-market loop.
            groups[key] = {**{k: deepcopy(v) for k, v in row.items() if k != 'bookmakers'},
                           'bookmakers': [{**{k: deepcopy(v) for k, v in book.items() if k != 'bets'}, 'bets': []}]}
        groups[key]['bookmakers'][0]['bets'].append(deepcopy(bet))
    result['response'] = list(groups.values())
    result['results'] = len(groups)
    return result


def quota_reserve(limit):
    return min(500, int(limit * .05))


class OddsEnricher:
    def __init__(self, client, state, now=None, max_calls=1200, max_seconds=900, market_catalog=None):
        self.client, self.state = client, state
        self.fixed_now = now
        self.now = now or datetime.now(timezone.utc).isoformat()
        self.elapsed = 0.0
        self.fixtures = {}
        self.priority_fixtures = set()
        self.max_calls, self.max_seconds = max_calls, max_seconds
        self.calls = 0
        self.quota_remaining = None
        self.quota_checked_at = None
        self.quota_calls = 0
        self.reserve = 0
        self.stats = dict(odds_targeted_requests=0, odds_targeted_books_recovered=0,
                          odds_targeted_markets_recovered=0, odds_targeted_empty=0,
                          odds_targeted_errors=0, odds_targeted_no_gain=0,
                          odds_targeted_cooldown_skips=0, odds_targeted_budget_stops=0,
                          odds_targeted_fixtures=0, odds_targeted_unproductive_skips=0)
        self.report = []
        self.catalog = state.get('bookmakers', [])
        self.market_catalog = market_catalog if market_catalog is not None else state.get('market_catalog', [])
        if market_catalog is not None: state['market_catalog']=deepcopy(market_catalog)
        state.pop('route_health', None)
        if state.get('discovery_version') and state['discovery_version'] != DISCOVERY_VERSION:
            # Old no-gain decisions used stricter market labels. Let the
            # bounded collector reassess them without touching prices or history.
            state.pop('queries', None)
        state['discovery_version']=DISCOVERY_VERSION

    def allowed(self, check_limits=True):
        if check_limits and (self.calls >= self.max_calls or self.elapsed >= self.max_seconds):
            return False
        # Recheck provider quota to account for other consumers and UTC resets.
        if self.quota_checked_at is None or time.monotonic()-self.quota_checked_at > 60:
            status = self.client.get('status', {}, use_cache=False)
            info = ((status or {}).get('response') or {}).get('requests') or {}
            used, limit = info.get('current'), info.get('limit_day')
            known = type(used) is int and type(limit) is int and limit > 0
            self.quota_remaining = limit-used if known else None
            self.reserve = quota_reserve(limit) if known else 0
            self.quota_calls = self.client.request_count
            self.quota_checked_at = time.monotonic()
        remaining = None if self.quota_remaining is None else self.quota_remaining-(self.client.request_count-self.quota_calls)
        return remaining is not None and remaining > self.reserve+10

    def refresh_catalog(self):
        seen = stamp(self.state.get('catalog_at'))
        if seen and 0 <= (stamp(self.now)-seen).total_seconds() < 86400 and self.catalog:
            return
        if not self.allowed():
            return
        payload = self.client.get('odds/bookmakers', {}, use_cache=False)
        if payload and payload.get('response'):
            self.catalog = [{'id':b['id'],'name':b.get('name') or str(b['id'])}
                            for b in payload['response'] if b.get('id') is not None]
            self.state.update(bookmakers=self.catalog, catalog_at=self.now)

    def reserve_priority(self, prior_matches, now):
        self.priority_fixtures = {str(m['fixture']['fixture_id']) for m in prior_matches
            if (m.get('fixture') or {}).get('status_short') in ('NS', 'TBD')
            and not excluded_known_meta(m['fixture'])
            and (hours_to_kickoff(m['fixture'], now) or 0) > 0
            and fixture_priority(m['fixture'].get('kickoff'), m, now)[0] <= 1}

    def register_fixture(self, meta):
        """Trusted fixture metadata from the fixtures endpoint, never inferred odds."""
        self.fixtures[str(meta["fixture_id"])] = dict(meta)

    def enrich(self, base, fid, *, primary_scanned=False):
        self.now = self.fixed_now or datetime.now(timezone.utc).isoformat()
        prioritized = str(fid) in self.priority_fixtures
        self.priority_fixtures.discard(str(fid))
        if not base or (not base.get('collection', {}).get('complete')
                        and not base.get('response')):
            return base
        rows = base.get('response', [])
        meta = self.fixtures.get(str(fid), {})
        if excluded_known_meta(meta):
            return base
        # Verify kickoff from independently fetched fixture metadata for empty odds.
        starts = [stamp(r.get('fixture', {}).get('date')) for r in rows if str(r.get('fixture', {}).get('id'))==str(fid)]
        if not starts and meta:
            starts = [stamp(meta.get("kickoff"))]
        if not starts or any(t is None or t <= stamp(self.now) for t in starts):
            return base
        before_all = coverage(base, fid, self.now, target_only=False)
        before = {item for item in before_all if item[0] in TARGETS}
        current_all, current = before_all, before
        present_books = {str(b['id']) for r in rows for b in r.get('bookmakers', []) if b.get('id') is not None}
        fresh_before = {item for item in coverage(base, fid, self.now, fresh_only=True,
                        kickoff=meta.get('kickoff')) if item[0] in TARGETS}
        counts = {k:sum(m==k for m,b in fresh_before) for k in TARGETS}
        # Query sparsest goal markets first, but do not alter eligibility thresholds.
        start = stamp(meta.get('kickoff')) or min(starts)
        meta = {**meta, 'kickoff': start.isoformat()}
        hours = hours_to_kickoff(meta, self.now)
        if hours <= 0:
            return base
        # The first usable 1X2 snapshot must be collected early, otherwise
        # later movements cannot be compared with the opening observation.
        # Cover the entire five-day Night schedule with bounded early probes.
        distant_without_book = hours > 30 and not present_books
        if distant_without_book and hours > 120:
            self.stats['odds_targeted_unproductive_skips'] += 1
            return base
        distant = hours > 18 and secondary_competition(meta)
        routes = discovery_routes(self.market_catalog, rows, counts, with_identity=True)
        identities = {bid: (kind, period) for bid, kind, period in routes}
        # Known API-Football primary routes stay reachable even if catalogue
        # discovery is sparse: 1X2/2FT, FT totals, HT totals, GG PT.
        for bid, identity, targets in ((1,('result','ft'),('1x2_ft',)),
                (5,('total','ft'),('over25_ft','over35_ft')),
                (6,('total','ht'),('over15_ht','over25_ht')),
                (34,('btts','ht'),('gg_ht',)),
                (50,('asian_total','ft'),('over25_ft','over35_ft')),
                (336,('asian_total','ft'),('over35_ft',)),
                (72,('asian_total','ht'),('over15_ht','over25_ht'))):
            if bid not in identities and any(not counts[t] for t in targets):
                identities[bid] = identity
                routes.append((bid, *identity))
        history = self.state.setdefault('queries', {})
        cursor = self.state.setdefault('cursors', {}).get(str(fid), 0)
        missing = [b['id'] for b in self.catalog if not distant and str(b['id']) not in present_books]
        missing = missing[cursor % len(missing):]+missing[:cursor % len(missing)] if missing else []
        # Keep catalogue expansion reachable even when all eight query slots have
        # sparse markets: interleave unknown operators and exact market routes.
        markets = list(identities)
        primary_bets = [b for b in markets if primary_route(*identities[b])]
        other_bets = [b for b in markets if b not in primary_bets]
        # All missing-primary routes before bookmaker expansion/other markets.
        queries = [('bet', b) for b in primary_bets]
        for index in range(max(len(other_bets), len(missing))):
            if index < len(other_bets): queries.append(('bet', other_bets[index]))
            if index < len(missing): queries.append(('bookmaker', missing[index]))
        uncovered = not before
        if uncovered and not distant and not primary_scanned and not queries:
            queries.append(('fixture',fid))  # Unfiltered discovery when even the catalogue is unavailable.
        if uncovered and not distant and not primary_scanned and all(meta.get(k) is not None for k in ('league_id','season')):
            queries.insert(0, ('league_date', start.astimezone(timezone.utc).date().isoformat()))
        if not counts['1x2_ft']:
            # Do not spend all eight targeted attempts on secondary markets
            # while Match Winner is still absent. Never synthesize 1/X/2 odds.
            identities[1] = ('result', 'ft')
            queries = [('bet', 1)] + [q for q in queries if q != ('bet', 1)]
        if distant_without_book:
            # A provider may offer goals before 1X2. Spend at most two queries,
            # prioritising 1X2 and then catalogue-verified FT goal markets.
            # Per-route cooldowns rotate later probes instead of repeating gaps.
            identities[1] = ('result', 'ft')
            early_routes = sorted((r for r in routes if r[0] != 1),
                                  key=lambda r: (r[2] != 'ft', r[1] != 'total', str(r[0])))
            queries = [('bet', 1)]+[('bet', r[0]) for r in early_routes]
        result = base
        attempts = 0
        # Retain bounded calls for known priority fixtures on subsequent calendar days.
        call_limit = self.max_calls
        if not prioritized and hours > 12 and all(counts[k] for k in PRIMARY_MARKETS):
            call_limit = max(0, self.max_calls - 8*len(self.priority_fixtures))
        for kind, value in queries:
            route_kind, period = identities[value] if kind == 'bet' else (kind, 'ft')
            cooldown = adaptive_cooldown(meta, route_kind, period, self.now)
            key = f'{fid}:{kind}:{value}'
            checked = stamp(history.get(key))
            if distant and cooldown == 28800 and not primary_route(route_kind, period) and not checked:
                # Start the eight-hour observation window without spending a call.
                deferred = self.state.setdefault('deferred_since', {})
                checked = stamp(deferred.setdefault(key, self.now))
            if checked and (stamp(self.now)-checked).total_seconds() < cooldown:
                self.stats['odds_targeted_cooldown_skips'] += 1
                continue
            if attempts >= (2 if distant_without_book else 3 if distant else 8):
                break
            if self.calls >= call_limit or not self.allowed():
                self.stats['odds_targeted_budget_stops'] += 1
                break
            start_calls = self.client.request_count
            params = ({'league':meta['league_id'],'season':meta['season'],'date':value}
                      if kind == 'league_date' else {'fixture':fid,kind:value})
            started = time.monotonic()
            try:
                if callable(getattr(type(self.client),'get_bounded',None)):
                    extra,_ = self.client.get_bounded('odds',params,call_limit-self.calls)
                else:
                    extra = self.client.get('odds', params, use_cache=False)
            finally:
                self.elapsed += time.monotonic()-started
            if not self.fixed_now:
                self.now = datetime.now(timezone.utc).isoformat()
            used = self.client.request_count-start_calls
            self.calls += max(1,used)
            self.stats['odds_targeted_requests'] += max(1,used)
            attempts += 1
            if extra is None:
                self.stats['odds_targeted_errors'] += 1
                continue  # Failed request is not cached as an empty result.
            if extra.get('collection',{}).get('complete') is False:
                # Partial pages still carry usable complete pairs; merge
                # below only accepts them if coverage does not regress.
                self.stats['odds_targeted_errors'] += 1
                if not extra.get('response'):
                    continue
            history[key] = self.now
            if kind == 'bookmaker':
                self.state['cursors'][str(fid)] = cursor = cursor+1
            if not extra.get('response'):
                self.stats['odds_targeted_empty'] += 1
                continue
            candidate = merge_payload(result,extra,fid,self.now)
            candidate_all = coverage(candidate,fid,self.now,target_only=False)
            after = {item for item in candidate_all if item[0] in TARGETS}
            # Don't discard a usable market in favour of a partial targeted response.
            if not current_all <= candidate_all:
                self.stats['odds_targeted_no_gain'] += 1
                continue
            result = candidate
            if not after-current:
                self.stats['odds_targeted_no_gain'] += 1
            current_all, current = candidate_all, after
        after = current
        new_books = {b for m,b in after}-{b for m,b in before}
        self.stats['odds_targeted_books_recovered'] += len(new_books)
        self.stats['odds_targeted_markets_recovered'] += len(after-before)
        self.stats['odds_targeted_fixtures'] += bool(attempts)
        self.report.append({'fixture_id':str(fid),'raw_books':len(present_books),
                            'usable_before':counts, 'usable_after':{k:sum(m==k for m,b in after) for k in TARGETS},
                            'new_books':sorted(new_books),'attempts':attempts,
                            'match':meta.get('match'), 'league':meta.get('league'),
                            'country':meta.get('country'), 'date':meta.get('date'),
                            'baseline_empty':not bool(rows), 'recovered_from_empty':not bool(rows) and bool(after)})
        return result

    def finish(self):
        cutoff = stamp(self.now).timestamp()-7*86400
        self.state['queries'] = {k:v for k,v in self.state.get('queries',{}).items() if stamp(v) and stamp(v).timestamp() >= cutoff}
        self.state['deferred_since'] = {k:v for k,v in self.state.get('deferred_since',{}).items() if k not in self.state['queries'] and stamp(v) and stamp(v).timestamp() >= cutoff}
        active = {k.split(':')[0] for k in self.state['queries']}
        self.state['cursors'] = {k:v for k,v in self.state.get('cursors',{}).items() if k in active}
        self.state.update(updated_at=self.now, last_run=dict(self.stats), coverage=self.report)
        return self.state

