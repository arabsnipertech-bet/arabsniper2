"""Reprice existing future matrices from saved observations, with zero API calls."""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from audit_storage import read_store, write_store
from lateral_matrix import MODEL_ID, CONFIG_ID, base_specs, market_id, matrix_rows
from matrix_quotes import (CATALOG, partition, migrate_handicap_history, ledger_offers,
                           analyse_prices, expire, preserve_confirmed_oci)
from matrix_pipeline import build_board, selection_export
from multimarket_model import stamp
from opportunity_policy import POLICY_ID
from platinum_policy import POLICY_ID as PLATINUM_POLICY_ID
from gold_competitions import SCOPE_ID, SCOPE_DESCRIPTION, enforce_day
from market_scope import MARKET_SCOPE_ID, canonical_market, trim_matrix, core_market
from proposal_stability import seed_stability
from copy import deepcopy


def selection_coverage(day, as_of):
    """Aggregate availability only: no private picks or future prices in logs."""
    from lateral_matrix import label
    from v7_decision import _coherence_spec

    roles = ('most_probable', 'recommended_alternative', 'high_odds_shot')
    counts, policies, qualifications, quoted_markets = Counter(), Counter(), Counter(), Counter()
    now = stamp(as_of)
    for match in day.get('matches', []):
        meta = match.get('fixture') or {}
        kickoff = stamp(meta.get('kickoff'))
        if not kickoff or kickoff <= now or meta.get('status_short') not in ('NS', 'TBD') or meta.get('result'):
            continue
        snapshot = ((match.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
        policies[(snapshot.get('triad_timing') or {}).get('id') or 'legacy'] += 1
        qualifications[snapshot.get('qualification_policy') or 'legacy'] += 1
        counts['fixtures'] += 1
        quoted = 0
        for role in roles:
            pick = (snapshot.get('triad') or {}).get(role)
            if pick:
                if role == 'most_probable':
                    record = (snapshot.get('markets') or {}).get(pick.get('market_id')) or {}
                    forbidden = record.get('side') == 'under' or (
                        record.get('spec_kind') == 'btts' and record.get('side') == 'no')
                    counts['most_probable_forbidden_st'] += int(record.get('horizon') == 'ST' and forbidden)
                if pick.get('selected_contract_badge'):
                    counts['extended_badges_evaluated'] += 1
                    counts['extended_badges_' + pick['tier'].lower()] += 1
                counts['documented_recoveries'] += bool(pick.get('ev_recovery'))
                counts['positive_qualified_alternatives'] += (
                    (pick.get('selection_policy') or {}).get('id') == 'TRIAD_POSITIVE_ALTERNATIVES_V2')
            if not pick:
                counts[role+'_empty'] += 1
            elif (isinstance(pick.get('odd'), (int, float)) and pick['odd'] > 1
                    and pick.get('tier') not in ('NO_BET', 'NO BET') and pick.get('quote_state') != 'model_estimate'):
                counts[role+'_quoted'] += 1
                quoted += 1
                row = (snapshot.get('markets') or {}).get(pick.get('market_id')) or {}
                contract = _coherence_spec(row.get('price_upgrade_control_market') or pick.get('market_id'))
                if contract:
                    quoted_markets[label(contract)] += 1
            elif pick.get('quote_state') == 'no_offer':
                counts[role+'_no_offer'] += 1
            else:
                counts[role+'_estimate'] += 1
        counts['three_quoted'] += quoted == 3
    return dict(counts=dict(counts), policies=dict(policies), qualification_policies=dict(qualifications),
                quoted_markets=dict(quoted_markets))


def cached_refresh_safe(paths):
    """A price/UI-only push needs no new statistical collection.

    Unknown paths fail to the normal scan. Scheduled/manual scans stay normal.
    """
    price_files = {'src/opportunity_policy.py', 'src/matrix_quotes.py', 'src/matrix_pipeline.py',
                   'src/homepage_preview.py', 'src/context_analysis.py', 'src/refresh_opportunities.py',
                   'src/statistics_integration.py', 'src/gold_policy_audit.py',
                   'src/market_scope.py', 'src/proposal_stability.py',
                   'src/platinum_policy.py', 'src/platinum_audit.py', 'src/v7_decision.py', 'src/v7_triad.py',
                   'src/v7_recent_selection.py', 'src/v7_over15_deficit.py', 'src/v7_confirmation.py',
                   'src/v7_movement_shadow.py','src/v7_shadow_metrics.py','src/decision_shadow.py',
                   'src/v7_learning.py','src/v7_archive.py','src/selection_studies.py','src/gold_explorer.py',
                   'src/selected_qualification.py','src/quote_cache.py','src/decision_telemetry.py',
                   'src/two_track_decision.py', 'src/interceptor.py', 'src/session_policy.py', 'src/two_engines.py'}
    # This migration changes the computed market universe, not the Poisson
    # kernel or source statistics; the dedicated tests require identical core probabilities.
    if 'src/market_scope.py' in paths: price_files.add('src/lateral_matrix.py')
    # A competition change needs a provider schedule fetch: repricing only the
    # old snapshot cannot recover fixtures previously excluded by the whitelist.
    auxiliary = {'.github/workflows/fast_scan.yml', '.github/workflows/night_scan.yml', '.github/workflows/policy_tests.yml',
                 'src/audit_journal.py', 'src/v7_weight_review.py', '.github/workflows/v7-weight-review.yml',
                 'src/gold_storage.py', 'src/gold_shortlist_publication.py', 'src/v7_shortlist.py', 'src/gold_live_watch.py', 'workers/live-scores/proximity.mjs',
                 'src/gold_shortlist_shadow.py', 'src/gold_shadow_storage.py', 'src/gold_triad_reserves.py',
                 'scripts/gold-shortlist-online.py', 'scripts/check-gold-triad-coverage.py',
                 '.github/workflows/publisher-v71.yml',
                 'scripts/check-v7-empirical.py', 'scripts/check-v7-empirical-browser.cjs',
                 'scripts/v7-selection-reliability-preflight.py',
                 'scripts/v7-selected-qualification-preflight.py'}
    return bool(set(paths) & (price_files | auxiliary)) and all(
        p in price_files | auxiliary or p.startswith(('web/', 'tests/', 'docs/')) for p in paths)


def captured_prices(fixture, rows):
    migrate_handicap_history(fixture)
    names = {str(r['bookmaker_id']): r.get('bookmaker') for r in rows if r.get('bookmaker_id')}
    specs = {}
    for row in rows:
        spec = row.get('spec')
        if not core_market(spec): continue
        equivalents = [spec]
        if spec['kind'] == 'total':
            asian = {**spec, 'kind': 'asian_total'}
            if canonical_market(asian) == spec:
                equivalents.append(asian)
        for equivalent in equivalents:
            group, token, _ = partition(equivalent)
            for bid, (_, kind, period) in CATALOG.items():
                if period == equivalent['period'] and (kind == equivalent['kind'] or kind == 'total' and equivalent['kind'] == 'asian_total'):
                    specs.setdefault(f'{bid}|{group}', {})[token] = equivalent
    captured = {}
    for key, points in fixture.get('groups', {}).items():
        if not points: continue
        parts = key.split('|')
        if 'handicap' in parts and parts[0] != 'ah2' and not (parts[0].startswith('discovery1_') and parts[1]=='ah2'): continue
        normal = key.removeprefix('ah2|')
        if normal.startswith('discovery1_'): normal = normal.split('|',1)[1].removeprefix('ah2|')
        if normal.startswith('asian'): normal = normal.split('|', 1)[1]
        group, book = normal.rsplit('|', 1)
        point = points[-1]
        if key.startswith(('direct_combo_v1|','direct_combo_discovery_v1|')):
            from quote_sources import number
            if (point.get('quote_executable') is True and point.get('complete') and point.get('specs') and
                    set(point.get('odds', {})) == {'over', 'not_over'} and
                    all(number(v) is not None and number(v) > 1 for v in point['odds'].values()) and
                    all(core_market(s) for s in point['specs'].values())):
                captured[key] = {**point, 'bookmaker_id':book,
                    'bookmaker':point.get('bookmaker') or names.get(book) or f'Operatore {book}'}
            continue
        if key.startswith(('synthetic_combo_v1|','synthetic_combo_discovery_v1|')):
            from quote_sources import synthetic_margin
            if synthetic_margin(point) is not None and all(core_market(s) for s in point.get('specs', {}).values()):
                captured[key] = {**point, 'bookmaker_id': book, 'bookmaker': point.get('bookmaker') or names.get(book) or f'Operatore {book}'}
            continue
        if group not in specs: continue
        current_specs = {s: spec for s, spec in specs[group].items() if s in point['odds']}
        if not current_specs: continue
        captured[key] = {**point, 'bookmaker_id': book, 'bookmaker': point.get('bookmaker') or names.get(book) or f'Operatore {book}',
            'bet_id': int(group.split('|')[0]), 'group': group, 'specs': current_specs}
    return captured


def refresh_day(day, state, as_of):
    count = 0
    scope_changed = (day.get('gold_scope') or {}).get('policy_id') != SCOPE_ID
    previous_count = len(day.get('matches', []))
    enforce_day(day)
    scope_changed = scope_changed or previous_count != len(day['matches'])
    now = stamp(as_of)
    for match in day.get('matches', []):
        meta, a = match.get('fixture') or {}, match.get('multimarket') or {}
        kickoff = stamp(meta.get('kickoff'))
        if (a.get('model_id') != MODEL_ID or meta.get('data_freshness') == 'preserved' or not kickoff or kickoff <= now or
                meta.get('status_short') not in ('NS', 'TBD') or meta.get('result')): continue
        matrix = a.setdefault('matrix', {})
        # Save the published choice before repricing can expire its quote.
        seed_stability(deepcopy(a), a)
        trim_matrix(matrix, as_of, meta['kickoff'])
        rows = matrix.get('rows', [])
        if a.get('rates'):
            existing = {r['id'] for r in rows}
            missing = {market_id(s): s for s in base_specs() if market_id(s) not in existing}
            if missing: rows.extend(matrix_rows(a, missing))
        matrix['market_scope'] = {'id': MARKET_SCOPE_ID, 'modeled_markets': len(rows)}
        a['config_id'] = CONFIG_ID
        a.setdefault('config', {})['market_scope'] = MARKET_SCOPE_ID
        fixture = state.get('matrix_quotes', {}).get(str(meta.get('fixture_id')))
        if fixture:
            captured = captured_prices(fixture, rows)
            # This path only replays the ledger. An API confirmation can originate only in attach().
            cached = {k: {**v, '_no_new_observation': True} for k, v in captured.items()}
            offers = ledger_offers(state, meta['fixture_id'], cached, as_of, meta['kickoff'])
            history = fixture.setdefault('confirmed_oci', {})
            for row in rows:
                preserve_confirmed_oci(row, history, as_of)
                prior_contract = tuple(row.get(k) for k in ('bookmaker_id','bet_id','odd'))
                analyse_prices(row, offers.get(row['id'], []), as_of, meta['kickoff'], allow_cached=True)
                from v7_ranked import active as ranked_active
                if ranked_active(as_of):
                    if tuple(row.get(k) for k in ('bookmaker_id','bet_id','odd')) != prior_contract:
                        row.update(quote_confirmation='unconfirmed', quote_verified_at=None, quote_changed_at=None)
                    if row.get('prematch_stable') and not row.get('oci_observed_at'):
                        row.update(oci=None, oci_state='stale_cleared', delta_pct=None)
                preserve_confirmed_oci(row, history, as_of)
        expire(a, meta, as_of)
        matrix['opportunity_refreshed_at'] = as_of
        matrix.setdefault('coverage', {}).update(modeled_markets=len(rows),
            priced_markets=sum(r.get('quote_status') in ('recent', 'cached_stable') for r in rows),
            movement_markets=sum(r.get('oci') is not None and not r.get('prematch_stable') for r in rows),
            categories=dict(Counter(r.get('category', 'no_quote') for r in rows)))
        count += 1
    if count or scope_changed:
        day['opportunity_refreshed_at'] = as_of
        day['updated_at'] = as_of
        build_board(day, as_of)
    return count


def main(directory='data'):
    from v7_decision import TRIAD_MARKETS
    from v7_patterns import POLICY as empirical_policy, active as empirical_active

    directory = Path(directory)
    as_of = datetime.now(timezone.utc).isoformat()
    policy_version = empirical_policy if empirical_active(as_of) else POLICY_ID
    state = read_store(directory/'arab_quote_state.json')
    refreshed, counters = {}, {}
    import os
    fast = os.getenv('ARAB_FAST_TWO_DAYS') == '1'
    dashboard_path = directory/'arab_quote_dashboard.json'
    dashboard = read_store(dashboard_path)
    mode = os.getenv('GOLD_RELEASE_REFRESH')
    collected = set(dashboard['fast_scan']['collected_dates']) if fast and mode == 'full' else None
    retain_third = fast and (mode == 'cached' or os.getenv('GITHUB_EVENT_NAME') != 'push')
    preserved = {}
    for path in sorted(directory.glob('arab_quote_day[1-3].json')):
        day = read_store(path)
        if (collected is not None and day['date'] not in collected) or (retain_third and path.name == 'arab_quote_day3.json'):
            preserved[day['date']] = day
            continue
        before_selection = selection_coverage(day, as_of)
        count = refresh_day(day, state, as_of)
        print('Prematch selection availability '+str(day.get('date'))+': '+str(
            dict(before=before_selection, after=selection_coverage(day, as_of))), flush=True)
        # Empty allowed schedules are valid. Publish the scope even when every
        # former fixture was excluded; otherwise stale minor leagues reappear.
        write_store(path, day)
        write_store(directory/path.name.replace('arab_quote_day', 'arab_quote_selections_day'),
                    selection_export(day, as_of))
        refreshed[day['date']] = day
        summary = day.get('matrix_summary') or {}
        active = [m.get('multimarket') or {} for m in day.get('matches', [])
            if m.get('fixture', {}).get('status_short') in ('NS', 'TBD')
            and not m['fixture'].get('result') and stamp(m['fixture'].get('kickoff'))
            and stamp(m['fixture']['kickoff']) > stamp(as_of)]
        upcoming = [a for a in active if a.get('model_id') == MODEL_ID]
        policies = Counter(a.get('matrix', {}).get('opportunity_policy', {}).get('id') for a in upcoming)
        v7_tiers, v7_picks = Counter(), Counter()
        complete_triads = 0
        origin_coverage = dict(triad_slots=0, badged_slots=0, markets=0, badged_markets=0)
        for a in active:
            matrix = a.get('matrix') or {}
            snapshot = matrix.get('v7') or {}
            triad = snapshot.get('triad') or {}
            complete_triads += all((triad.get(role) or {}).get('motivation') for role in TRIAD_MARKETS)
            slots = [triad.get(role) or {} for role in TRIAD_MARKETS]
            markets = (snapshot.get('markets') or {}).values()
            origin_coverage['triad_slots'] += len(slots)
            origin_coverage['badged_slots'] += sum(bool(p.get('origin_badge') and p.get('origin_tooltip')) for p in slots)
            origin_coverage['markets'] += len(markets)
            origin_coverage['badged_markets'] += sum(bool(r.get('origin_badge') and r.get('origin_tooltip')) for r in markets)
        required = {market_id(s) for s in base_specs()}
        for a in upcoming:
            snap = a.get('matrix', {}).get('v7') or {}
            empirical = snap.get('selected_badge_policy') == empirical_policy
            if a.get('matrix', {}).get('platinum_policy', {}).get('id') != (empirical_policy if empirical else PLATINUM_POLICY_ID):
                raise RuntimeError('Incomplete Platinum migration; refusing publication')
            if a.get('matrix', {}).get('opportunity_policy', {}).get('id') != (empirical_policy if empirical else POLICY_ID):
                raise RuntimeError('Incomplete Gold policy migration; refusing publication')
            if a.get('rates') and not required.issubset({r['id'] for r in a['matrix']['rows']}):
                raise RuntimeError('Incomplete Gold market migration; refusing publication')
            matrix = a['matrix']
            model = matrix.get('publication_model')
            if model:
                if any(matrix[k].get('probability_model') != model
                       for k in ('opportunity_policy', 'platinum_policy')):
                    raise RuntimeError('Gold and Platinum have different probability sources')
                v7 = matrix.get('v7') or {}
                v7_tiers[v7.get('tier', 'unavailable')] += 1
                for role in ('primary', 'consigliata', 'colpaccio'):
                    signal = (v7.get('signals') or {}).get(role)
                    if signal:
                        v7_picks[role] += 1
        counters[path.name] = {'fixtures': count, 'eligible_markets': summary.get('eligible_markets', 0),
            'fixtures_with_proposal': summary.get('upcoming_fixtures_with_proposal', 0),
            'fixtures_with_platinum': summary.get('upcoming_fixtures_with_platinum', 0),
            'saved_policy_versions': dict(policies),
            'v7_publication_tiers': dict(v7_tiers), 'v7_selections': dict(v7_picks),
            'v7_complete_triads_with_motivation': complete_triads, 'active_fixtures': len(active),
            'v7_origin_coverage': origin_coverage,
            'fixtures_with_combo': sum(any(r.get('spec', {}).get('kind') == 'halves_total'
                for r in a.get('matrix', {}).get('rows', [])) for a in upcoming),
            'allowed_fixtures': len(day.get('matches', [])),
            'excluded_fixtures': (day.get('gold_scope') or {}).get('excluded_fixtures', 0)}
        coverage = Counter()
        for analysis in upcoming:
            monitor = analysis.get('matrix', {}).get('quote_monitoring') or {}
            if monitor.get('version') == 'quote-monitoring-v1':
                missing = len(monitor['waiting_markets'])
                coverage['all_six' if missing == 0 else 'none' if missing == 6 else 'partial'] += 1
        counters[path.name]['radar_goal_quote_coverage'] = dict(coverage)
        print(f'{path.name}: {counters[path.name]}; policy {policy_version}; API calls: 0', flush=True)
    if not refreshed: raise RuntimeError('No day files restored; refusing publication')
    dashboard['days'] = sorted([*refreshed.values(), *preserved.values()], key=lambda d: d['date'])
    dashboard['updated_at'] = as_of
    from adaptive_calibration import calibration_status
    from v7_probability import VERSION
    dashboard['calibration_status'] = calibration_status(as_of=as_of)
    dashboard['opportunity_refresh'] = {'policy_id': policy_version, 'at': as_of, 'api_calls': 0, 'days': counters,
        'refreshed_dates': sorted(refreshed), 'preserved_dates': {date: 'outside_scan_scope' for date in preserved}}
    dashboard.setdefault('method', {}).setdefault('user_policy', {}).update(
        competition_policy=SCOPE_ID, universal_observation=False, romania_allowed=True,
        goals_only_proposals=not empirical_active(as_of), drought_probability_bonus=0)
    dashboard['method'].setdefault('active_analysis', {}).update(
        competition_policy=SCOPE_ID, opportunity_policy=policy_version, decision_model=VERSION,
        universal_observation=False, all_whitelisted_fixtures=True)
    dashboard['method'].update(
        competition_filter=SCOPE_DESCRIPTION,
        markers='Triade V7 con mercati PT, ST e FT; livelli Blu, Gold e Platinum.')
    write_store(dashboard_path, dashboard)
    write_store(directory/'arab_quote_state.json', state)
    from decision_telemetry import print_fast_selection_counts
    print_fast_selection_counts(
        directory,
        enabled=fast, as_of=as_of,
        logger=lambda message: print(message, flush=True),
    )
    print('Policy refresh complete: statistics, source timestamps and started forecasts preserved', flush=True)


if __name__ == '__main__':
    import sys
    if '--classify-push' in sys.argv:
        print('cached' if cached_refresh_safe(sys.stdin.read().splitlines()) else 'full')
    else: main()

