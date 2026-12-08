"""Compare market weights on settled prematch snapshots, independently of live learning."""
from collections import Counter
from datetime import datetime, time, timedelta, timezone
import json
from math import log
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_storage import open_verified_json
from lateral_matrix import settle_spec
from multimarket_model import stamp
from v7_archive import ROME, WEIGHT_BENCHMARKS, checked_score
from v7_decision import fingerprint
from v7_learning import MIN_GAIN, MIN_TEST_DAYS, MIN_TEST_FIXTURES, MIN_TRAIN_DAYS, MIN_TRAIN_FIXTURES
from v7_probability import BASE_WEIGHT, MEASUREMENT_PROTOCOL, blend_rates, finite, score_model


WEIGHTS = (.65, .75, .80, .85, .90, .95, 1.)
PERIOD_RATES = ('home_ht', 'away_ht', 'home_st', 'away_st')
SPECS = {key: json.loads(key) for key in sorted(WEIGHT_BENCHMARKS)}


def frozen_models(trace, captured):
    config = trace.get('config') or {}
    weight = (config.get('control') or {}).get('weight')
    if (trace.get('protocol') != MEASUREMENT_PROTOCOL or not finite(weight) or not 0 < weight <= 1
            or trace.get('config_sha256') != fingerprint(config) or not trace.get('prematch_evidence_sha256')):
        return None
    origins = trace.get('probability_origins') or {}
    field, final = (origins.get(k) or {} for k in ('pre_market_statistics', 'final_v7'))
    field_at = stamp(field.get('observed_at'))
    if not field_at or field_at > captured or stamp(final.get('observed_at')) != captured:
        return None
    stats, mixed = field.get('rates') or {}, final.get('rates') or {}
    if not all(finite(r.get(k)) and r[k] >= 0 for r in (stats, mixed) for k in PERIOD_RATES):
        return None
    # Invert the archived production blend at the intensity level, before scoring contracts.
    projection = {k: stats[k] + (mixed[k] - stats[k]) / weight for k in PERIOD_RATES}
    if min(projection.values()) < -1e-10:
        return None
    projection = {k: max(0., v) for k, v in projection.items()}
    return {w: score_model(blend_rates(stats, projection, w)) for w in set(WEIGHTS) | {0., weight}}, weight


def score_fixture(fixture, day, split, as_of):
    captured, kickoff, observed = (stamp(fixture.get(k)) for k in ('captured_at', 'kickoff', 'observed_at'))
    if (fixture.get('status') != 'settled' or fixture.get('kickoff_conflict') or not fixture.get('forecast_sha256')
            or not captured or not kickoff or not observed or not captured < kickoff < observed <= as_of
            or kickoff.astimezone(ROME).date() != day or (day < split.date() and observed >= split)):
        return None, 'ineligible_result_or_time'
    trace = fixture.get('measurement') or {}
    models_and_weight = frozen_models(trace, captured)
    if not models_and_weight:
        return None, 'missing_or_unverified_rates'
    models, saved_weight = models_and_weight
    result = checked_score(fixture.get('result') or {})
    scores = {str(w): [0., 0.] for w in WEIGHTS}
    scores['fair'] = [0., 0.]
    markets = trace.get('markets') or {}
    n = 0
    for key, spec in SPECS.items():
        quote = markets.get(key) or {}
        fair = quote.get('fair')
        if (quote.get('supported') is not True or quote.get('quote_usable') is not True
                or not finite(quote.get('odd')) or quote['odd'] <= 1 or not finite(fair) or not 0 < fair < 1):
            continue
        settled = settle_spec(spec, result)
        if settled not in ((0., 1.), (1., 0.)):
            continue
        predictions = {w: model.estimate(spec)['p'] for w, model in models.items()}
        for w, label in ((0., 'statistical_probability'), (saved_weight, 'probability')):
            if not finite(quote.get(label)) or abs(predictions[w] - quote[label]) > 1e-7:
                # Never mix rows from a distribution the current kernel cannot reproduce.
                return None, 'archived_probability_mismatch'
        y = int(settled[0])
        values = {str(w): predictions[w] for w in WEIGHTS}
        for name, p in {**values, 'fair': fair}.items():
            scores[name][0] += (p - y) ** 2
            scores[name][1] -= log(max(1e-12, p if y else 1 - p))
        n += 1
    if not n:
        return None, 'no_matched_contract'
    return (day.isoformat(), n, {key: (b/n, ll/n) for key, (b,ll) in scores.items()}), 'included'


def summarize(rows):
    if not rows:
        return dict(fixtures=0, contracts=0, days=0, scores={})
    scores = {k: {label: sum(r[2][k][i] for r in rows)/len(rows)
                  for i, label in enumerate(('brier', 'log_loss'))} for k in rows[0][2]}
    return dict(fixtures=len(rows), contracts=sum(r[1] for r in rows),
                days=len({r[0] for r in rows}), scores=scores)


def compare(by_fixture, boundary):
    before = [r for r in by_fixture.values() if r[0] < boundary]
    later = [r for r in by_fixture.values() if r[0] >= boundary]
    train, test = summarize(before), summarize(later)
    report = dict(train=train, validation=test, candidate=None, criteria_met=False,
                  reason='insufficient_disjoint_samples')
    if (train['days'] < MIN_TRAIN_DAYS or train['fixtures'] < MIN_TRAIN_FIXTURES
            or test['days'] < MIN_TEST_DAYS or test['fixtures'] < MIN_TEST_FIXTURES):
        return report
    winner = min(WEIGHTS, key=lambda w: (train['scores'][str(w)]['log_loss'],
                                         train['scores'][str(w)]['brier'], abs(w-BASE_WEIGHT)))
    base, candidate = str(BASE_WEIGHT), str(winner)
    days = sorted({r[0] for r in later})
    daily = {day: summarize([r for r in later if r[0] == day])['scores'] for day in days}
    consistently_better = sum(s[candidate]['log_loss'] <= s[base]['log_loss'] for s in daily.values())
    scores = test['scores']
    passed = (winner != BASE_WEIGHT and consistently_better >= MIN_TEST_DAYS - 1
              and all(scores[candidate][m] + MIN_GAIN <= scores[ref][m]
                      for m in ('brier', 'log_loss') for ref in (base, 'fair')))
    report.update(candidate=winner, criteria_met=passed, favorable_days=consistently_better,
                  reason='held_out_gain' if passed else 'holdout_gate_not_met')
    return report


def main():
    import ijson
    from gold_storage import client, previous_manifest, restore_subset
    now = datetime.now(timezone.utc)
    end = now.astimezone(ROME).date() - timedelta(days=1)
    start = end - timedelta(days=MIN_TRAIN_DAYS + MIN_TEST_DAYS - 1)
    split = datetime.combine(end - timedelta(days=MIN_TEST_DAYS - 1), time(), ROME)
    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    manifest = previous_manifest(storage, bucket)
    rows, seen, repeated, archive_hashes = {}, set(), set(), {}
    counts = Counter()
    for offset in range((end-start).days + 1):
        day = start + timedelta(days=offset)
        path = f'auditarchive/prematch_{day}_v7.json'
        if path not in manifest:
            print(f'WEIGHT_REVIEW_DAY {day} archive_missing', flush=True)
            continue
        archive_hashes[day.isoformat()] = manifest[path]['sha256']
        with TemporaryDirectory() as folder:
            root = Path(folder)
            restore_subset(storage, bucket, root, manifest, [path], fast_restore=True)
            with open_verified_json(root/path) as stream:
                daily = Counter()
                for fid, fixture in ijson.kvitems(stream, 'fixtures', use_float=True):
                    if fid in seen:
                        repeated.add(fid)
                    seen.add(fid)
                    row, reason = score_fixture(fixture, day, split, now)
                    daily[reason] += 1
                    if row:
                        rows[fid] = row
            counts.update(daily)
            print('WEIGHT_REVIEW_DAY', day, dict(daily), flush=True)
    for fid in repeated:
        rows.pop(fid, None)
    report = compare(rows, split.date().isoformat())
    report.update(first_day=str(start), validation_from=str(split.date()), last_day=str(end),
                  cutoff=now.isoformat(), archive_hashes=archive_hashes,
                  duplicate_fixture_ids=len(repeated), coverage=dict(counts),
                  weighting='equal_fixture_matched_binary_contracts', production_changes=False)
    print('V7_WEIGHT_REVIEW='+json.dumps(report, sort_keys=True, separators=(',', ':')), flush=True)


if __name__ == '__main__':
    main()
