"""Strict competition admission and uncapped observation within that scope."""
from collections import Counter
from copy import deepcopy
from json import loads
from lateral_matrix import MODEL_ID, CONFIG_ID, base_specs, build_matrix, market_id, matrix_rows, specification
from matrix_quotes import expire, safe_price_row, attach
from market_scope import trim_matrix
from multimarket_model import stamp
from opportunity_policy import POLICY_ID, goal_market, numeric
from platinum_policy import POLICY_ID as PLATINUM_POLICY_ID
from gold_competitions import (SCOPE_ID, profile as whitelist_profile, fixture_allowed,
                               fixture_profile, enforce_day, output_allowed,
                               merge_excluded_sample, provider_excluded_entry)

LEGACY = {'over25_ft': specification('total', 'ft', 'over', 2.5),
          'over15_ht': specification('total', 'ht', 'over', 1.5),
          'over25_ht': specification('total', 'ht', 'over', 2.5),
          'over35_ft': specification('total', 'ft', 'over', 3.5),
          'gg_ht': specification('btts', 'ht', 'yes')}


universal_profile = whitelist_profile  # Compatibility alias; admission is strict.


def radar_watch(row, as_of, kickoff=None):
    from quote_cache import within_window
    from adaptive_calibration import market_of
    spec = row.get('spec') or {}
    if not (market_of(spec) or goal_market(row)) or row.get('quality') != 'supported':
        return False
    paired, agreeing = row.get('paired_books'), row.get('agreeing_books')
    ev, speed = row.get('ev_pct'), row.get('speed_pp_per_hour')
    oci, delta = row.get('oci'), row.get('fair_delta_pp')
    if not (type(paired) is int and type(agreeing) is int and 2 <= paired and .6*paired <= agreeing <= paired
            and numeric(ev) and ev > 0 and numeric(speed) and speed >= .8
            and (numeric(oci) and 25 <= abs(oci) < 40 or numeric(delta) and abs(delta) >= 1.2)
            and numeric(row.get('odd')) and row['odd'] > 1 and row.get('quote_executable') is not False):
        return False
    now, start = stamp(as_of), stamp(kickoff)
    if not now or not start or now >= start:
        return False
    if row.get('quote_status') == 'cached_stable':
        return within_window(row, as_of, kickoff)
    updated = stamp(row.get('provider_updated_at'))
    return bool(row.get('quote_status') == 'recent' and updated and
                0 <= (now-updated).total_seconds() <= (3600 if (start-now).total_seconds() <= 10800 else 21600))


def quote_monitoring(matrix, as_of, kickoff=None):
    """Observation metadata only: never an OCI, Gold or Platinum decision."""
    groups={key:[] for key in LEGACY}
    groups['combo_ht_sh']=[]
    for row in matrix.get('rows',[]):
        key=goal_market(row)
        if row.get('spec',{}).get('kind')=='halves_total': key='combo_ht_sh'
        if key in groups: groups[key].append(row)
    waiting=[]
    for key,rows in groups.items():
        valid=[r for r in rows if r.get('quote_status') in ('recent','cached_stable') and
               numeric(r.get('odd')) and r['odd']>1 and numeric(r.get('selected_margin_pct')) and
               0 <= r['selected_margin_pct'] <= 9+1e-9]
        if not valid:
            waiting.append({'market':key,'row_ids':[r['id'] for r in rows],
                'reason':'stale' if any(r.get('quote_status')=='stale' for r in rows) else
                         'incomplete_or_invalid_pair' if any(r.get('odd') for r in rows) else 'missing'})
    rows = matrix.get('rows', [])
    priced = [r for r in rows if r.get('quote_status') in ('recent', 'cached_stable')
              and numeric(r.get('odd')) and r['odd'] > 1]
    # Positive price availability and an admissible margin answer different questions.
    core = {goal_market(r) for r in priced if numeric(r.get('selected_margin_pct'))} - {None}
    both_periods = any(m.endswith('_ht') for m in core) and any(m.endswith('_ft') for m in core)
    broad = len(core) == len(LEGACY) or len(priced) >= 20 and both_periods
    watch = sorted((r for r in rows if radar_watch(r, as_of, kickoff)),
                   key=lambda r: (-r['speed_pp_per_hour'], -r['agreeing_books']/r['paired_books'], r['id']))
    moving = any(r.get('movement_confirmed') and numeric(r.get('oci')) and abs(r['oci']) >= 40
                 for r in priced if goal_market(r) or (r.get('spec') or {}).get('kind') == 'result')
    state = 'radar_watch' if watch else 'waiting_quotes' if not broad else (
        'observing_flow' if moving or (matrix.get('goal_context') or {}).get('imbalance') else 'balanced')
    ids = [r['id'] for group in groups.values() for r in group]
    if watch and watch[0]['id'] not in ids:
        ids.append(watch[0]['id'])
    matrix['quote_monitoring'] = {'version':'quote-monitoring-v1','as_of':as_of,'study_only':True,
        'state':'waiting_quotes' if waiting else 'observing_flow', 'waiting_markets':waiting, 'row_ids':ids,
        'radar_state':state, 'priced_markets':len(priced), 'priced_core':sorted(core),
        'watch_id':watch[0]['id'] if watch else None}



FRESH_WINDOW_HOURS = 3


def freshness_counts(day, as_of):
    """Fresh vs retained analyses beside the scan timestamp (27/12/2026).

    Fresh: multimarket analysis captured within the last 3 hours of
    the scan (Fast runs every 90 minutes, so one missed cycle still
    counts fresh; a small clock lead is tolerated). Retained: an
    older captured analysis kept on the board (started/finished or
    not refreshed). Missing: no captured analysis at all. Counts
    only; no selection reads them.
    """
    scan = stamp(as_of)
    fresh = retained = missing = 0
    for match in day.get('matches', []) or []:
        captured = stamp((match.get('multimarket') or {}).get('captured_at'))
        if not scan or not captured:
            missing += 1
            continue
        age_hours = (scan - captured).total_seconds() / 3600
        if -0.25 <= age_hours <= FRESH_WINDOW_HOURS:
            fresh += 1
        else:
            retained += 1
    return {'as_of': as_of, 'fresh': fresh, 'retained': retained,
            'missing': missing, 'total': fresh + retained + missing,
            'fresh_window_hours': FRESH_WINDOW_HOURS,
            'basis': 'multimarket.captured_at within 3h of scan'}


def complete_day(ns, client, day, as_of):
    """Keep coverage explicit, including fixtures with failed data or no snapshot."""
    schedules = getattr(client, 'fixture_schedules', {})
    if day['date'] in schedules:
        response = schedules[day['date']]
    else:
        response = client.get('fixtures', {'date': day['date'], 'timezone': 'Europe/Rome'}) if client is not None else None
    rows = (response or {}).get('response', [])
    enforce_day(day)
    seen = {str(m.get('fixture', {}).get('fixture_id')) for m in day.get('matches', [])}
    existing = {str(m.get('fixture', {}).get('fixture_id')): m for m in day.get('matches', [])}
    for raw in rows:
        # Rescheduled kickoff: update retained meta instead of skipping
        # the fixture as already seen with its old time.
        raw_fid = str((raw.get('fixture') or {}).get('id'))
        if raw_fid in existing and fixture_allowed(raw):
            meta = existing[raw_fid].setdefault('fixture', {})
            reported = (raw.get('fixture') or {}).get('date')
            if reported and meta.get('kickoff') and reported != meta['kickoff']:
                meta['kickoff_rescheduled_from'] = meta['kickoff']
                meta['kickoff'] = reported
                meta['status_short'] = ((raw.get('fixture') or {}).get('status') or {}).get('short', meta.get('status_short'))
        fid = str((raw.get('fixture') or {}).get('id'))
        if not fixture_allowed(raw) or fid in seen: continue
        meta = ns['fixture_meta'](raw)
        kickoff = stamp(meta.get('kickoff'))
        item = {'fixture': meta, 'statistics': {}, 'display': {'analysis_engine': MODEL_ID}}
        future = kickoff and kickoff > stamp(as_of) and meta.get('status_short') in ('NS', 'TBD')
        if future:
            from statistics_first import statistical_analysis
            a = build_matrix(statistical_analysis(item, as_of), as_of)
            a['matrix']['data_status'] = 'prior_only_after_missing_inputs'
            a['notes'].append('Raccolta dei dati della partita incompleta: valori di riferimento, non storico squadra inventato.')
            # A statistics failure must not prevent independent odds collection.
            state=ns['read_json'](ns['STATE_FILE'],{}) if all(k in ns for k in ('read_json','STATE_FILE')) else {}
            if getattr(client,'odds_enricher',None) is not None: client.odds_enricher.register_fixture(meta)
            try:
                prefetched = getattr(client, 'prefetched_odds', None)
                payload = prefetched.pop(fid, None) if isinstance(prefetched, dict) else None
                if not (payload and any(r.get('bookmakers') for r in payload.get('response') or [])):
                    payload = client.get('odds', {'fixture': int(meta['fixture_id'])})
            except Exception as exc:
                payload=None
                a['notes'].append('Quote temporaneamente non disponibili: '+type(exc).__name__)
            observed=ns['iso_now']() if 'iso_now' in ns else as_of
            if stamp(observed) < kickoff:
                journal = getattr(client, 'odds_observer', None)
                if journal is not None:
                    journal.restore_openings(state, meta, observed)
                try:
                    attach(a,payload or {},state,meta,observed)
                except Exception as exc:
                    meta['odds_recovery_status'] = 'primary_recovery_failed_retained'
                    a['notes'].append('Quote primarie non recuperate: partita mantenuta, NO BET/alternative con dati parziali, recupero al prossimo ciclo.')
                if all(k in ns for k in ('atomic_write_json','STATE_FILE')):
                    ns['atomic_write_json'](ns['STATE_FILE'],state)
        else:
            a = {'model_id': MODEL_ID, 'status': 'no_prematch_snapshot', 'captured_at': None,
                 'matrix': {'rows': [], 'data_status': 'no_prematch_snapshot', 'coverage': {'modeled_markets': 0, 'priced_markets': 0}},
                 'markets': [], 'profiles': {}, 'data_quality': {},
                 'best_candidate': None, 'selected_markets': []}
            result = ns['_result_payload'](raw)
            if result: meta['result'] = result
            item['display'].update(primary_choice=None, ranked_choices=[], market_candidates=[], markets={})
        item['multimarket'] = a
        meta['data_freshness'] = 'data_unavailable' if future else 'no_prematch_snapshot'
        day.setdefault('matches', []).append(item)
        seen.add(fid)
    day['matches'].sort(key=lambda m: ((m.get('fixture') or {}).get('kickoff') or '', str((m.get('fixture') or {}).get('fixture_id'))))
    drop_reasons, status_counts = Counter(), Counter()
    provider_excluded = []
    for r in rows:
        decision = fixture_profile(r)
        status_counts[str(((r.get('fixture') or {}).get('status') or {}).get('short') or 'unknown')] += 1
        if not decision['allowed']:
            drop_reasons[decision['reason']] += 1
            provider_excluded.append(provider_excluded_entry(r, decision))
    if response is not None:
        # Per-fixture reason for real matches outside the board (bounded
        # sample in gold_scope; Greece/Super Cups stay closed, only labelled).
        scope = day.setdefault('gold_scope', {})
        scope['excluded_sample'] = merge_excluded_sample(
            scope.get('excluded_sample'), provider_excluded)
        scope['excluded_provider_fixtures'] = len(provider_excluded)
        # Totals per reason from the full provider schedule; the
        # sample above stays bounded at 60 and enforce_day flags the cut.
        scope['exclusion_provider_reasons'] = dict(drop_reasons)
    day['universal_coverage'] = {'available_fixture_ids': len({str(r.get('fixture', {}).get('id')) for r in rows if fixture_allowed(r)}) if response is not None else None,
        'provider_fixture_rows': len(rows) if response is not None else None,
        'displayed_fixtures': len(day['matches']),
        'excluded_by_competition': sum(not fixture_allowed(r) for r in rows),
        'drop_counters': {'exclusion_reasons': dict(drop_reasons),
                          'provider_status_counts': dict(status_counts),
                          'allowed_fixtures': sum(fixture_allowed(r) for r in rows),
                          'displayed_fixtures': len(day['matches'])},
        'coverage_basis': 'provider_schedule' if response is not None else 'provider_unavailable',
        'competition_policy': SCOPE_ID,
        'statistics_without_prices_are_retained': True}
    enforce_day(day)
    day['data_freshness_counts'] = freshness_counts(day, as_of)


def build_board(day, as_of, *, previous_matches=None, provisional=False):
    from adaptive_calibration import calibration_status, market_of
    from v7_decision import TRIAD_MARKETS, VERSION, capture, prior_triad_commitments, recheck_policies
    from v7_learning import active_weight
    from v7_patterns import POLICY as empirical_policy, active as empirical_active

    day['calibration_status'] = calibration_status(as_of=as_of)
    day['decision_model'] = VERSION
    enforce_day(day)
    board = {key: {'label': key, 'selected': [], 'eligible': 0, 'remaining_slots': None, 'started_selections': 0} for key in LEGACY}
    categories = Counter()
    standard = {market_id(spec): spec for spec in base_specs()}
    modeled, priced, complete, eligible, proposals, platinum = 0, 0, 0, 0, 0, 0
    for match in day.get('matches', []):
        a, meta = match.get('multimarket') or {}, match.get('fixture') or {}
        kickoff = stamp(meta.get('kickoff'))
        if kickoff and kickoff <= stamp(as_of):
            for row in a.get('markets', []):
                if row.get('published_selection') and row.get('market') in board:
                    board[row['market']]['started_selections'] += 1
        if a.get('model_id') != MODEL_ID: continue
        matrix = a.setdefault('matrix', {})
        before_kickoff = (kickoff and kickoff > stamp(as_of) and not meta.get('result')
                          and meta.get('status_short') in ('NS', 'TBD'))
        if before_kickoff:
            existing = {row['id'] for row in matrix.get('rows', [])}
            if a.get('rates') and not standard.keys() <= existing:
                missing = {key: spec for key, spec in standard.items() if key not in existing}
                matrix.setdefault('rows', []).extend(matrix_rows(a, missing))
                trim_matrix(matrix, as_of, meta['kickoff'])
            expire(a, meta, as_of)
            matrix.pop('decision_shadow', None)
            matrix.pop('v51_stability', None)
            matrix['publication_model'] = VERSION
            weight, learning = active_weight(as_of)
            commitments = None
            if not provisional:
                prior = a if previous_matches is None else (
                    (previous_matches.get(str(meta.get('fixture_id'))) or {}).get('multimarket') or {})
                commitments = prior_triad_commitments(prior, meta, as_of)
            snapshot = matrix['v7'] = capture(a, meta, as_of, weight, learning, commitments=commitments)
            if not provisional:
                matrix.pop('v7_waiting_commitments', None)
                if snapshot is None and commitments:
                    matrix['v7_waiting_commitments'] = {'fixture_id': str(meta['fixture_id']),
                                                        'kickoff': meta['kickoff'], 'slots': commitments}
            if snapshot is None:
                for row in matrix.get('rows', []):
                    row.update(v7_supported=False, statistical_pct=None, low_pct=None, high_pct=None,
                               fair_odd=None, ev_pct=None, ev_low_pct=None, ev_high_pct=None)
                recheck_policies(a, meta, as_of, None)
            decision = snapshot or {}
            for key, field in (('gold','opportunity_policy'), ('platinum','platinum_policy')):
                pick = (decision.get('signals') or {}).get(key) or {}
                matrix[field]['published_market_id'] = pick.get('source_market_id')
            match.update({key: decision.get(key) for key in ('tier', 'badge', 'horizon', 'niche_id')},
                         triad=decision.get('triad', dict.fromkeys(TRIAD_MARKETS)))
            match.setdefault('display', {}).update(analysis_engine=VERSION,
                primary_choice=match['triad']['most_probable'],
                ranked_choices=[pick for pick in match['triad'].values() if pick])
            if snapshot and 'model' in match:
                rates = snapshot['rates']
                raw, calibrated = {}, {}
                for key, record in snapshot['markets'].items():
                    spec = loads(key)
                    name = market_of(spec)
                    if name:
                        raw.setdefault(name, {})[spec['side']] = record['raw']
                        calibrated.setdefault(name, {})[spec['side']] = record['calibrated']
                match['model'].update(active_engine=VERSION, probabilities_raw=raw,
                    probabilities_calibrated=calibrated, probabilities=deepcopy(calibrated),
                    calibration_applied=any(calibrated[k] != raw[k] for k in raw),
                    calibration={'version': VERSION, 'status': snapshot['calibration'], 'weight': snapshot['weight']},
                    lambdas={**rates, 'total_ft': rates['home_ft']+rates['away_ft'],
                             'total_ht': rates['home_ht']+rates['away_ht']})
            quote_monitoring(matrix, as_of, meta.get('kickoff'))
        rows = [safe_price_row(r) for r in matrix.get('rows', [])]
        modeled += len(rows)
        priced += sum(r.get('quote_status') in ('recent', 'cached_stable') for r in rows)
        complete += bool(rows)
        category_counts = Counter(r.get('category', 'no_quote') for r in rows)
        categories.update(category_counts)
        if not before_kickoff:
            continue  # Immutable forecast, even when it is no longer upcoming.
        indexed = {r['id']: r for r in rows}
        platinum += bool(matrix.get('platinum_policy', {}).get('published_market_id'))
        a.get('matrix', {})['summary'] = {'categories': dict(category_counts), 'observed_markets': len(rows),
                                        'priced_markets': sum(r.get('quote_status') in ('recent', 'cached_stable') for r in rows)}
        policy = a.get('matrix', {}).get('opportunity_policy') or {}
        eligible += policy.get('eligible_markets', 0)
        published = next((pick for pick in match['triad'].values()
                          if pick and pick['tier'] in ('GOLD','PLATINUM')), None)
        published_id = published['source_market_id'] if published else None
        proposals += bool(published_id)
        a['selected_markets'], a['best_candidate'] = [], None
        a['markets'] = [r for r in a.get('markets', []) if r.get('market') in LEGACY]
        if market_id(LEGACY['over25_ht']) in indexed and not any(r.get('market') == 'over25_ht' for r in a['markets']):
            a['markets'].append({'market': 'over25_ht', 'selection': 'over',
                                'label': 'Over 2,5 primo tempo', 'source': 'analisi statistica', 'probabilities': {}})
        # Backward-compatible four-market exports. The dashboard uses the full
        # matrix; these flags no longer restrict fixtures or the other markets.
        for old in a.get('markets', []):
            if old['market'] not in LEGACY: continue
            offered = indexed.get(published_id)
            new = offered if offered and goal_market(offered) == old['market'] else indexed.get(market_id(LEGACY[old['market']]))
            if not new: continue
            chosen = new['id'] == published_id
            probability = new.get('statistical_pct')
            known_probability = numeric(probability) and 0 <= probability <= 100
            old.update(statistical_pct=probability if known_probability else None,
                       statistical_candidate=new.get('quality') == 'supported' and known_probability,
                       primary_eligible=chosen, published_selection=chosen, published_rank=None,
                       statistical_score=new.get('low_pct'), selection_reasons=[], odd=new.get('odd'),
                       matrix_category=new.get('category'))
            old['probabilities']['statistics'] = probability/100 if known_probability else None
            old['probabilities']['selection_reference'] = probability/100 if known_probability else None
            old['quote_status'] = new['quote_status']
            old['book_probability_pct'] = new.get('market_fair_pct')
            old['quote'] = {'bookmaker': new.get('bookmaker'), 'bookmaker_id': new.get('bookmaker_id'),
                'provider_updated_at': new.get('provider_updated_at'),
                'movement': {'first_odds': {old['selection']: new.get('first_odd')}}} if new.get('odd') else None
            old['price_assessment'] = {'reference_source': 'v7_calibrated' if new.get('probability_model') else 'statistics_only',
                'reference_fair_odd': new.get('fair_odd'), 'estimated_return_pct': new.get('ev_pct'),
                'validated_advantage': False}
            if new.get('probability_model'):
                old['probability_model'] = new['probability_model']
            else:
                old.pop('probability_model', None)
            old['opportunity'] = deepcopy(new.get('opportunity') or {})
            old['matrix_market_id'] = new['id']
            old['selection_reasons'] = list(old['opportunity'].get('reasons') or [])
            old['published_rank'] = 1 if chosen else None
            old['market_confirmation'] = {'status': {'convergence': 'confirmed', 'contrarian': 'contrary'}.get(old['opportunity'].get('signal'), 'neutral'),
                                         'scope': 'same_market', 'patterns': [], 'probability_bonus': 0}
            if chosen:
                a['selected_markets'].append(old['market'])
                if kickoff and kickoff > stamp(as_of):
                    board[old['market']]['selected'].append({'fixture_id': str(meta['fixture_id']),
                        'market': old['market'], 'kickoff': meta['kickoff'], 'statistical_pct': new['statistical_pct'],
                        'statistical_score': new['low_pct'], 'confirmation': old['market_confirmation']['status']})
                old['matrix_ev_low_pct'] = new.get('ev_low_pct')
                a['best_candidate'] = old
    for key, group in board.items():
        group['selected'].sort(key=lambda r: (r['kickoff'], r['fixture_id']))
        group['eligible'] = len(group['selected'])
        for rank, row in enumerate(group['selected'], 1): row['rank'] = rank
    day['selection_board'] = {'model_id': MODEL_ID, 'config_id': CONFIG_ID, 'as_of': as_of,
        'max_per_market': None, 'markets': board, 'ranking': 'all_fixtures_observation', 'book_weight_in_statistics': 0, 'book_weight_in_ranking': 0}
    day['matrix_summary'] = {'model_id': MODEL_ID, 'as_of': as_of, 'analyzed_fixtures': complete,
        'displayed_fixtures': len(day.get('matches', [])), 'modeled_markets': modeled,
        'priced_markets': priced, 'categories': dict(categories), 'selection_limit': None}
    gold_policy, platinum_policy = (empirical_policy, empirical_policy) if empirical_active(as_of) else (POLICY_ID, PLATINUM_POLICY_ID)
    day['matrix_summary'].update(opportunity_policy=gold_policy, competition_policy=SCOPE_ID, eligible_markets=eligible,
                                 upcoming_fixtures_with_proposal=proposals,
                                 platinum_policy=platinum_policy, upcoming_fixtures_with_platinum=platinum)
    day.setdefault('multimarket_method', {}).update(model_id=MODEL_ID,
        competition_policy=SCOPE_ID, opportunity_policy=gold_policy)
    day['data_freshness_counts'] = freshness_counts(day, as_of)
    refresh_exports(day, as_of)
    return day['selection_board']


def refresh_exports(day, as_of):
    """Keep legacy display/ranking projections on the exact Gold policy."""
    rankings = {key: [] for key in LEGACY}
    for match in day.get('matches', []):
        a, meta = match.get('multimarket') or {}, match.get('fixture') or {}
        kickoff = stamp(meta.get('kickoff'))
        if (a.get('model_id') != MODEL_ID or not kickoff or kickoff <= stamp(as_of)
                or meta.get('status_short') not in ('NS', 'TBD') or meta.get('result')): continue
        candidates = []
        for row in a.get('markets', []):
            if row.get('market') not in rankings: continue
            candidate = {**{k: meta.get(k) for k in ('fixture_id', 'match', 'time', 'kickoff', 'league', 'country')},
                'market': row['market'], 'selection': row['selection'],
                'probability_pct': row['statistical_pct'], 'odd': row.get('odd'),
                'gate': {'eligible': row.get('published_selection') is True, 'reasons': row.get('selection_reasons', [])},
                'ranking_score': row.get('statistical_score'), 'market_confirmation': row.get('market_confirmation'),
                'published_rank': row.get('published_rank'), 'opportunity': deepcopy(row.get('opportunity'))}
            candidates.append(candidate)
            if candidate['gate']['eligible']: rankings[row['market']].append(candidate)
        display = match.setdefault('display', {})
        if 'triad' not in match:
            display.update(analysis_engine=MODEL_ID, primary_choice=a.get('best_candidate'),
                ranked_choices=sorted((r for r in candidates if r['gate']['eligible']),
                                      key=lambda r: r['published_rank'] or 999))
        display.update(market_candidates=candidates, markets={})
    for rows in rankings.values(): rows.sort(key=lambda r: (r['published_rank'] or 999, str(r['fixture_id'])))
    day['market_rankings'] = rankings
    day['probability_rankings'] = deepcopy(rankings)


def selection_export(day, as_of):
    return {'date': day.get('date'), 'generated_at': as_of,
        'gold_scope': deepcopy(day.get('gold_scope')), 'opportunity_policy': POLICY_ID,
        'selection_board': day.get('selection_board', {}), 'rankings': day.get('market_rankings', {}),
        'probability_rankings': day.get('probability_rankings', {})}

