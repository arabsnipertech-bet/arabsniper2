"""Nightly calibration for V7, with a chronological holdout."""
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from functools import lru_cache
import json
from math import log
from pathlib import Path
from random import Random

from adaptive_calibration import HALF_LIFE, WINDOW
from audit_storage import read_store, write_store
from lateral_matrix import settle_spec
from multimarket_model import stamp
from v7_archive import ABLATIONS, ROME, WEIGHTS, day_path
from v7_decision import SIGNAL_ROLES, TRACK_PAIR_POLICY
from v7_patterns import POLICY as PATTERN_POLICY, active as empirical_active, cell, macro_id, pattern, proposal_key
from v7_probability import BASE_WEIGHT, MAX_WEIGHT, MIN_WEIGHT, VERSION, finite, utc

ROOT = Path(__file__).resolve().parents[1]
STATE = 'data/arab_quote_v7_weights.json'
MIN_TRAIN_DAYS, MIN_TRAIN_FIXTURES = 8, 100
MIN_TEST_DAYS, MIN_TEST_FIXTURES = 5, 80
STEP, MIN_GAIN = .05, .001
BASELINES = ('raw', 'corrected', 'calibrated', 'v51', 'fair')
V7_BASELINES = tuple(key for key in BASELINES if key != 'v51')
STRESS_ROLES = ('radar_sorprese', 'colpaccio')


@lru_cache(maxsize=4)
def _state(path, mtime, size):
    return read_store(path, {})


def active_weight(as_of, root=ROOT):
    at = stamp(as_of)
    if empirical_active(at):
        return BASE_WEIGHT, 'fixed_80_20'
    if not at:
        return BASE_WEIGHT, 'baseline'
    try:
        path = Path(root) / STATE
        stat = path.stat()
        state = _state(path, stat.st_mtime_ns, stat.st_size)
        trained = stamp(state.get('trained_at'))
        weight = state.get('weight')
        if (state.get('version') == VERSION and trained and trained <= at
                and 0 <= (at.astimezone(ROME).date() - trained.astimezone(ROME).date()).days <= 2
                and finite(weight) and MIN_WEIGHT <= weight <= MAX_WEIGHT):
            return weight, state.get('status', 'baseline')
    except (OSError, ValueError, AttributeError):
        pass
    return BASE_WEIGHT, 'baseline'


def metrics(rows, p, today):
    weighted = [(2 ** (-(today - date.fromisoformat(row['date'])).days / HALF_LIFE),
                 p(row), row['outcome']) for row in rows]
    weighted = [(w, v, y) for w, v, y in weighted if finite(v) and 0 <= v <= 1]
    mass = sum(w for w, _, _ in weighted)
    if not mass:
        return dict(n=0, brier=None, log_loss=None)
    return dict(n=len(weighted), brier=sum(w * (v-y)**2 for w, v, y in weighted) / mass,
                log_loss=-sum(w * log(max(1e-12, v if y else 1-v)) for w, v, y in weighted) / mass)


def evaluate(rows, today):
    # V7 and fair use the same population. V5.1 is a comparison when available.
    matched = [r for r in rows if all(finite(r.get(k)) for k in V7_BASELINES)]
    return {k: metrics(matched, lambda r: r.get(k), today) for k in BASELINES}


def deduplicated(rows, cutoff):
    today = cutoff.astimezone(ROME).date()
    data, kickoffs, available = {}, defaultdict(set), []
    for row in rows:
        observed, kickoff = stamp(row.get('observed_at')), stamp(row.get('kickoff'))
        if not (observed and kickoff and kickoff < observed <= cutoff):
            continue
        if row.get('captured_at') is not None:
            captured=stamp(row['captured_at'])
            if not captured or captured >= kickoff:
                continue
        day = kickoff.astimezone(ROME).date()
        if str(day) != row.get('date') or not 0 < (today - day).days <= WINDOW:
            continue
        available.append(row)
        kickoffs[str(row['fixture_id'])].add(kickoff)
    # A changed kickoff is not another independent match, nor proof that an old
    # forecast belongs to the final result. Preserve archives; exclude ambiguity.
    for row in available:
        if len(kickoffs[str(row['fixture_id'])]) > 1:
            continue
        kickoff = stamp(row['kickoff'])
        key = str(row['fixture_id']), row['market']
        if key not in data or kickoff > stamp(data[key]['kickoff']):
            data[key] = row
    return list(data.values())


def market_calibration(rows, today):
    """Describe saved probability origins per market and frozen configuration.

    This report cannot select a weight, change P or promote a candidate. Legacy
    missing statistical probabilities are never substituted with raw/final P.
    """
    origins = ('raw', 'statistics', 'calibrated', 'fair')
    groups = defaultdict(list)
    for row in rows:
        if type(row.get('outcome')) is not int or row['outcome'] not in (0, 1):
            continue
        config = row.get('measurement_config_sha256') or 'legacy_unversioned'
        groups[(row['market'], config)].append(row)
    cells = {}
    for (market, config), group in groups.items():
        matched = [r for r in group if all(finite(r.get(k)) and 0 <= r[k] <= 1 for k in origins)]
        bins = defaultdict(list)
        for row in group:
            p = row.get('calibrated')
            if finite(p) and 0 <= p <= 1:
                bins[min(9, int(10*p))].append(row)
        cells[market+'|'+config] = dict(market=market, configuration=config,
            fixtures=len({str(r['fixture_id']) for r in group}),
            days=sorted({r['date'] for r in group}),
            available={key: metrics(group, lambda r, key=key:r.get(key), today) for key in origins},
            matched_origins={key: metrics(matched, lambda r, key=key:r[key], today) for key in origins},
            calibration_bins={str(10*key):dict(n=len(values),
                observed=sum(r['outcome'] for r in values)/len(values),
                predicted=sum(r['calibrated'] for r in values)/len(values)) for key,values in bins.items()},
            latest_snapshot_selection={name:dict(n=len(values),
                metrics={key:metrics(values,lambda r,key=key:r.get(key),today) for key in origins})
                for name in ('selected','unselected')
                if (values:=[r for r in group if r.get('selection_population')==name])})
    return dict(purpose='research_only', automatic_promotion=False, production_probabilities_changed=False,
                score_weighting='existing_half_life_days_'+str(HALF_LIFE), calibration_bins_weighted=False,
                roi_selection_criterion=False, cells=cells)


def day_roi(rows):
    by_date = defaultdict(list)
    for row in rows:
        if finite(row.get('roi')):
            by_date[row['date']].append(row['roi'])
    profit = [v for values in by_date.values() for v in values]
    result = dict(n=len(profit), days=len(by_date), roi=sum(profit) / len(profit) if profit else None)
    if len(by_date) >= 5:
        rng = Random(7)
        days = [(sum(v), len(v)) for _, v in sorted(by_date.items())]
        trials = []
        for _ in range(500):
            sampled = rng.choices(days, k=len(days))
            trials.append(sum(v for v, _ in sampled) / sum(n for _, n in sampled))
        trials.sort()
        result['bootstrap_days_95'] = [trials[12], trials[487]]
    largest = sorted((v for v in profit if v > 0), reverse=True)[:3]
    result['top_wins_removed'] = len(largest)
    result['n_without_three_largest_wins'] = len(profit) - len(largest)
    result['roi_without_three_largest_wins'] = ((sum(profit) - sum(largest)) / (len(profit) - len(largest))
                                                if len(profit) > len(largest) else None)
    return result


def intermediate_persistence(row):
    value = row['features'].get('persistence')
    return finite(value) and 0 < value < 1


def signal_diagnostics(rows):
    roles = defaultdict(list, {role: [] for role in STRESS_ROLES})
    for row in rows:
        for role in row['roles']:
            roles[role].append({**row, 'roi': row.get('role_roi', {}).get(role, row['roi'])})
    signals = {role: day_roi(group) for role, group in roles.items()}
    for role in STRESS_ROLES:
        signals[role]['persistence_intermediate'] = day_roi(
            row for row in roles[role] if intermediate_persistence(row))
    return signals


def diagnostics(rows, today):
    markets, bands, ablation, observed = (defaultdict(list) for _ in range(4))
    for row in rows:
        markets[row['market']].append(row)
        band = min(9, int(10 * row['calibrated']))
        bands[str(10 * band)].append(row)
        reasons = set(row['policy_exclusions'])
        if len(reasons) == 1 and reasons & ABLATIONS:
            ablation[next(iter(reasons))].append(row)
        features = row['features']
        dimensions = {'OCI': features.get('oci_band')}
        persistence, delta, margin = (features.get(k) for k in ('persistence', 'delta_pct', 'margin_pct'))
        if finite(persistence):
            dimensions['persistenza'] = 'intermedia' if intermediate_persistence(row) else 'estrema'
        if finite(delta):
            dimensions['movimento'] = 'calo_5_plus' if delta <= -5 else 'calo' if delta < 0 else 'salita' if delta > 0 else 'stabile'
        opening = features.get('opening_delta_pct')
        dimensions['movimento_apertura'] = ('mancante' if not finite(opening) else
            'calo' if opening < -1e-9 else 'salita' if opening > 1e-9 else 'stabile')
        if finite(margin):
            dimensions['aggio'] = 'fino_a_9' if margin <= 9 else 'oltre_9'
        paired, agreeing = features.get('paired_books'), features.get('agreeing_books')
        if type(paired) is int and type(agreeing) is int and paired >= 2:
            dimensions['concordanza'] = 'totale' if agreeing == paired else 'parziale'
        for dimension, band in dimensions.items():
            if band:
                observed['|'.join((row['market'], dimension, band))].append(row)
    return dict(cohorts={key: evaluate(group, today) for key, group in markets.items()},
                signals=signal_diagnostics(rows),
                calibration_bins={key: dict(n=len(group), observed=sum(r['outcome'] for r in group)/len(group),
                    predicted=sum(r['calibrated'] for r in group)/len(group)) for key, group in bands.items()},
                single_filter_observations={key: day_roi(group) for key, group in ablation.items()},
                feature_observations={key: day_roi(group) for key, group in observed.items()},
                market_calibration=market_calibration(rows,today))


def fit(rows, cutoff, previous):
    today = cutoff.astimezone(ROME).date()
    eligible = [r for r in deduplicated(rows, cutoff) if r.get('supported', True) and r.get('benchmark', True)
                and set(r['variants']) == {str(w) for w in WEIGHTS}
                and all(finite(r.get(k)) for k in V7_BASELINES)]
    dates = sorted({r['date'] for r in eligible})
    tests = dates[-MIN_TEST_DAYS:]
    split = datetime.combine(date.fromisoformat(tests[0]), time(), ROME) if tests else cutoff
    train = [r for r in eligible if r['date'] not in tests and stamp(r['observed_at']) < split]
    holdout = [r for r in eligible if r['date'] in tests]
    grid = [w for w in WEIGHTS if abs(w - previous) <= STEP + 1e-9]
    report = dict(previous_weight=previous, weight=previous, status='baseline_retained',
                  train_dates=sorted({r['date'] for r in train}), holdout_dates=tests,
                  train_fixtures=len({r['fixture_id'] for r in train}),
                  holdout_fixtures=len({r['fixture_id'] for r in holdout}),
                  holdout=evaluate(holdout, today), candidate=None, improvement_demonstrated=False,
                  applied=False, reason='insufficient_disjoint_samples')
    if (len(report['train_dates']) < MIN_TRAIN_DAYS or len(tests) < MIN_TEST_DAYS
            or report['train_fixtures'] < MIN_TRAIN_FIXTURES or report['holdout_fixtures'] < MIN_TEST_FIXTURES
            or not grid):
        return report
    compare = lambda records, w: metrics(records, lambda r: r['variants'][str(w)], today)
    fitted = {w: compare(train, w) for w in grid}
    candidate = min(grid, key=lambda w: (fitted[w]['log_loss'], fitted[w]['brier'], abs(w-previous)))
    scores = compare(holdout, candidate)
    before = compare(holdout, previous)
    report.update(candidate=candidate, train_scores={str(w): value for w, value in fitted.items()},
                  holdout_candidate=scores, holdout_previous=before, reason='holdout_gate_not_met')
    baselines = [before, report['holdout']['fair']]
    if report['holdout']['v51']['n'] == len(holdout):
        baselines.append(report['holdout']['v51'])
    consistently_better = sum(
        compare(group, candidate)['log_loss'] <= compare(group, previous)['log_loss']
        for day in tests if (group := [r for r in holdout if r['date'] == day])) >= MIN_TEST_DAYS - 1
    if candidate != previous and consistently_better and all(
        scores[k] + MIN_GAIN <= b[k] for b in baselines for k in ('brier', 'log_loss')
    ):
        report.update(weight=candidate, status='bounded_update_applied',
                      applied=True, improvement_demonstrated=True, reason='paired_chronological_holdout')
    return report


SEED = Path(__file__).with_name('v7_pattern_seed.json')


@lru_cache(maxsize=1)
def seed_catalogue():
    source = json.loads(SEED.read_text(encoding='utf-8'))
    if source['policy_id'] != PATTERN_POLICY:
        raise ValueError('Pattern seed catalogue mismatch')
    return source


def seed_days():
    return seed_catalogue()['days']


def summarize_patterns(days, today):
    totals = defaultdict(lambda: defaultdict(lambda: [0,0,0.]))
    for day, markets in sorted(days.items()):
        if not 0 < (today-date.fromisoformat(day)).days <= WINDOW:
            continue
        for market, patterns in markets.items():
            for identifier, (n, wins, odds_sum) in patterns.items():
                acc = totals[market][identifier]
                acc[0] += n
                acc[1] += wins
                acc[2] += odds_sum
    return {market:{identifier:cell(*counts) for identifier,counts in sorted(group.items())}
            for market,group in sorted(totals.items())}


@lru_cache(maxsize=8)
def _seed_table(today):
    return summarize_patterns(seed_days(),today)


def pattern_table(as_of, root=ROOT):
    when = stamp(as_of)
    if not when or not empirical_active(when):
        return {}
    day = when.astimezone(ROME).date()
    path = Path(root)/STATE
    if path.is_file():
        stat = path.stat()
        state = _state(path,stat.st_mtime_ns,stat.st_size)
        trained = stamp(state.get('trained_at'))
        if trained and trained <= when and state.get('pattern_policy') == PATTERN_POLICY:
            if trained.astimezone(ROME).date() == day:
                return state['patterns']
            return summarize_patterns(state['pattern_days'],day)
    return _seed_table(day)


def track_preferences(as_of, root=ROOT):
    """Only use a current completed nightly comparison available at capture time."""
    at = stamp(as_of)
    path = Path(root) / STATE
    if not at or not path.is_file():
        return {}
    stat = path.stat()
    state = _state(path, stat.st_mtime_ns, stat.st_size)
    trained = stamp(state.get('trained_at'))
    if (state.get('version') != VERSION or state.get('track_pair_policy') != TRACK_PAIR_POLICY
            or not trained or trained > at or at - trained > timedelta(days=2)):
        return {}
    return state.get('track_preferences') or {}


def closed_track_pairs(data, cutoff):
    """Settle both candidates from the same sealed, priced prematch decision."""
    for fid, fixture in data.get('fixtures', {}).items():
        captured, kickoff, observed = (stamp(fixture.get(k)) for k in ('captured_at', 'kickoff', 'observed_at'))
        if (fixture.get('status') != 'settled' or fixture.get('kickoff_conflict')
                or not captured or not kickoff or not observed or not captured < kickoff < observed <= cutoff
                or str(kickoff.astimezone(ROME).date()) != data.get('date')):
            continue
        prices = (fixture.get('measurement') or {}).get('markets') or {}
        outcomes = fixture.get('outcomes') or {}
        for role, pick in (fixture.get('triad') or {}).items():
            if not pick or role not in SIGNAL_ROLES or not fixture.get('forecast_sha256'):
                continue
            e = pick.get('choice_explanation') or {}
            pair = e.get('track_pair') or {}
            if (pair.get('policy') != TRACK_PAIR_POLICY or stamp(pick.get('captured_at')) != captured
                    or pick.get('forecast_sha256') != fixture['forecast_sha256']
                    or e.get('role') != role
                    or pair.get('group') != '|'.join((role, str(e.get('field_verdict')), str(e.get('market_verdict'))))):
                continue
            pnl = {}
            keys = set()
            for name in ('campo', 'mercato'):
                arm = pair.get(name) or {}
                key, odd = arm.get('market_id'), arm.get('odd')
                audit, outcome = prices.get(key) or {}, outcomes.get(key) or {}
                win = outcome.get('win')
                if (key in keys or not finite(odd) or odd <= 1 or audit.get('odd') != odd
                        or audit.get('quote_usable') is not True or win not in (0, 1)
                        or outcome.get('loss') != 1 - win):
                    break
                pnl[name] = win * odd - 1
                keys.add(key)
            if len(pnl) == 2:
                yield dict(fid=str(fid), group=pair['group'], date=data['date'], observed=observed, **pnl)


def validated_track_preferences(rows, conflicts):
    """Learn a direction on older days and validate its paired return on subsequent days."""
    groups = defaultdict(dict)
    for row in rows:
        if row['fid'] not in conflicts:
            groups[row['group']][row['fid']] = row
    preferences = {}
    for group, by_fixture in groups.items():
        dates = sorted({r['date'] for r in by_fixture.values()})
        if len(dates) < MIN_TRAIN_DAYS + MIN_TEST_DAYS:
            continue
        boundary = dates[-MIN_TEST_DAYS]
        split = datetime.combine(date.fromisoformat(boundary), time(), ROME)
        train = [r for r in by_fixture.values() if r['date'] < boundary and r['observed'] < split]
        test = [r for r in by_fixture.values() if r['date'] >= boundary]
        if (len(train) < MIN_TRAIN_FIXTURES or len({r['date'] for r in train}) < MIN_TRAIN_DAYS
                or len(test) < MIN_TEST_FIXTURES):
            continue
        returns = {name: sum(r[name] for r in train) for name in ('campo', 'mercato')}
        winner = max(returns, key=returns.get)
        other = 'campo' if winner == 'mercato' else 'mercato'
        if returns[winner] <= max(0, returns[other]):
            continue
        advantage = day_roi([dict(date=r['date'], roi=r[winner]-r[other]) for r in test])
        roi = sum(r[winner] for r in test) / len(test)
        if roi > 0 and advantage['bootstrap_days_95'][0] > 0:
            preferences[group] = dict(winner=winner, train_n=len(train), validation_n=len(test),
                validation_from=boundary, validation_to=dates[-1], roi=roi,
                paired_roi_delta=advantage['roi'], paired_delta_interval=advantage['bootstrap_days_95'])
    return preferences


def historical_picks(fixture):
    """Bootstrap older sealed evidence only when both election and price match."""
    if 'pattern_proposals' in fixture:
        return fixture['pattern_proposals']
    measurement = fixture.get('measurement') or {}
    rates = ((measurement.get('probability_origins') or {}).get('final_v7') or {}).get('rates') or {}
    result = {}
    for pick in (fixture.get('triad') or {}).values():
        if not pick or pick.get('playable') is False or pick.get('forecast_sha256') != fixture.get('forecast_sha256'):
            continue
        key = pick['market_id']
        audit = (measurement.get('markets') or {}).get(key) or {}
        outcome = (fixture.get('outcomes') or {}).get(key) or {}
        odd, fair = audit.get('odd'), audit.get('fair')
        if (audit.get('quote_usable') is not True or not finite(odd) or odd <= 1 or odd != pick.get('odd')
                or pick.get('captured_at') != fixture.get('captured_at') or outcome.get('win') not in (0,1)
                or outcome.get('loss') != 1-outcome['win']):
            continue
        margin = 100*(1/(odd*fair)-1) if finite(fair) and 0 < fair < 1 else None
        identifier,_ = pattern(json.loads(key),rates,{'margin_pct':margin})
        if identifier:
            result[key] = dict(pattern_id=identifier,outcome=int(outcome['win']),odd=odd)
    return result


def clean_pattern_day(data, cutoff):
    fixtures = data.get('fixtures') or {}
    proposals = {}
    for fid, fixture in fixtures.items():
        start, captured, observed = (stamp(fixture.get(k)) for k in ('kickoff','captured_at','observed_at'))
        if (not start or not captured or not observed or not captured < start < observed <= cutoff
                or str(start.astimezone(ROME).date()) != data['date'] or not fixture.get('forecast_sha256')
                or fixture.get('status') != 'settled' or fixture.get('kickoff_conflict')):
            continue
        score = fixture.get('result') or {}
        if any(type(score.get(k)) is not int or score[k] < 0 for k in ('home_ht','away_ht','home_ft','away_ft')):
            continue
        for market, pick in historical_picks(fixture).items():
            identifier = macro_id(pick.get('pattern_id'))
            outcome = pick.get('outcome')
            if (identifier and outcome in (0, 1) and finite(pick.get('odd')) and pick['odd'] > 1
                    and settle_spec(json.loads(market), score) == (outcome, 1 - outcome)):
                proposals[(str(fid),market)] = dict(pick, pattern_id=identifier)
    return proposals


def clean_pattern_days(days, conflicts):
    # Each source has already rejected ambiguous duplicates internally. Compare
    # overlapping sources by contract before accumulating anonymous daily cells.
    seed = seed_catalogue()['proposals']
    result = {}
    for day in set(seed) | set(days):
        rows = dict(seed.get(day, {}))
        markets = {value[0] for value in rows.values()}
        for fid in conflicts:
            for market in markets:
                rows.pop(proposal_key(day, fid, market), None)
        for (fid, market), pick in days.get(day, {}).items():
            if fid in conflicts:
                continue
            key = proposal_key(day, fid, market)
            value = [market, pick['pattern_id'], pick['outcome'], pick['odd']]
            if key in rows and rows[key] != value:
                del rows[key]
            else:
                rows[key] = value
        counts = {}
        for market, identifier, won, odd in rows.values():
            group = counts.setdefault(market, {}).setdefault(identifier, [0, 0, 0.])
            group[0] += 1
            group[1] += won
            group[2] += odd
        if counts:
            result[day] = counts
    return result


def run(root, cutoff):
    root = Path(root)
    today = cutoff.astimezone(ROME).date()
    path = root / f'auditarchive/prematch_{today-timedelta(days=1)}_v7_learning.json'
    existing = read_store(path, {})
    if (isinstance(existing, dict) and existing.get('date') == str(today) and existing.get('version') == VERSION
            and (not empirical_active(cutoff) or (existing.get('state') or {}).get('pattern_policy') == PATTERN_POLICY)):
        # Recovery can repeat the priority and full nightly phases. Restore the
        # same candidate after a partial write instead of applying a second step.
        if isinstance(existing.get('state'), dict):
            write_store(root/STATE, existing['state'])
        return existing
    rows, days, anomalies, previous = [], {}, {}, active_weight(cutoff, root)[0]
    fixture_kickoffs = defaultdict(set)
    shadow_archives = []
    track_pairs = []
    daily_patterns = {}
    for offset in range(1, WINDOW + 1):
        day = today - timedelta(days=offset)
        try:
            data = read_store(day_path(root, day), {})
        except (ValueError, OSError) as error:
            anomalies[str(day)] = type(error).__name__
            continue
        if not isinstance(data, dict):
            anomalies[str(day)] = 'invalid_v7_archive'
            continue
        if data.get('version') != VERSION or data.get('date') != str(day):
            continue
        if not isinstance(data.get('counts'), dict) or not isinstance(data.get('samples'), list):
            anomalies[str(day)] = 'invalid_v7_archive'
            continue
        days[str(day)] = {**data['counts'], 'rejected_forecasts': data.get('rejected_forecasts', 0)}
        rows.extend(data['samples'])
        if empirical_active(cutoff):
            daily_patterns[str(day)] = clean_pattern_day(data,cutoff)
            track_pairs.extend(closed_track_pairs(data, cutoff))
        for fid, fixture in data.get('fixtures', {}).items():
            captured, kickoff = (stamp(fixture.get(k)) for k in ('captured_at','kickoff'))
            seen=stamp(fixture.get('observed_at')) or stamp(data.get('generated_at'))
            if captured and kickoff and seen and captured < kickoff < seen <= cutoff:
                fixture_kickoffs[str(fid)].add(kickoff)
        shadow_archives.append({'fixtures':{fid:{'observed_at':r.get('observed_at'),
            'decision_shadow':r.get('decision_shadow')} for fid,r in data.get('fixtures',{}).items()}})
    conflicts = {fid for fid, starts in fixture_kickoffs.items() if len(starts)>1}
    settled = deduplicated([r for r in rows if str(r['fixture_id']) not in conflicts], cutoff)
    learned = fit(settled, cutoff, previous)
    state = dict(version=VERSION, trained_at=utc(cutoff), weight=learned['weight'],
                 status=learned['status'])
    if empirical_active(cutoff):
        cohorts = clean_pattern_days(daily_patterns,conflicts)
        cohorts = {d:v for d,v in cohorts.items() if 0 < (today-date.fromisoformat(d)).days <= WINDOW}
        state.update(weight=BASE_WEIGHT,status='fixed_80_20',pattern_policy=PATTERN_POLICY,
                     pattern_days=cohorts,patterns=summarize_patterns(cohorts,today),
                     track_pair_policy=TRACK_PAIR_POLICY,
                     track_preferences=validated_track_preferences(track_pairs, conflicts))
        learned.update(applied=False,weight=BASE_WEIGHT,status='fixed_80_20',shadow_candidate=learned['candidate'])
    report = dict(version=VERSION, date=str(today), window_days=WINDOW, half_life_days=HALF_LIFE,
                  state=state, checked_days=days, anomalies=anomalies, verified_fixtures=len({r['fixture_id'] for r in settled}),
                  comparison=evaluate([r for r in settled if r.get('benchmark', True)], today), update=learned,
                  diagnostics=diagnostics(settled, today),
                  learning_data_quality=dict(kickoff_conflict_fixtures=len(conflicts),
                      ambiguous_fixtures_excluded=True, original_archives_modified=False),
                  manual_review=['structural_parameters', 'market_feature_weights', 'gold_promotion'])
    from v7_shadow_metrics import report as shadow_report
    report['movement_shadow'] = shadow_report(shadow_archives,cutoff)
    write_store(path, report)
    write_store(root/STATE, state)
    return report
