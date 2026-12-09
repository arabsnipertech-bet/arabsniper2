"""Compare slot coverage on the same sealed, private Gold input. Aggregate output only."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import types

import ijson

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from gold_storage import client
from lateral_matrix import label
from quote_sources import prematch_observation
from v7_archive import valid_snapshot
from v7_decision import GG, GOAL, RESULTS, compatible
from v7_probability import finite, price_identity, price_usable, stamp
from v7_triad import elect_market_first, field_track, market_first_band, market_track


def choice_totals(picks, counts):
    picks = [p for p in picks.values() if p.get('event')]
    events = [p['event'] for p in picks]
    counts['slots'] += len(events)
    counts['complete'] += len(events) == 3
    counts.update(label(json.loads(event)) for event in events)
    return events


def exclusions(event, rows, sources, paths, captured, kickoff):
    matching = [r for key, r in rows.items() if (r.get('price_upgrade_control_market') or key) == event
                and not r.get('price_replaced_by')]
    for row in matching:
        source = sources.get(row.get('source_market_id')) or {}
        odd = row.get('odd')
        if not finite(odd) or not price_usable(source, captured, kickoff):
            yield 'quota assente o non eseguibile'
        elif not any(market_first_band(role, event, odd) for role in (
                'most_probable', 'recommended_alternative', 'high_odds_shot')):
            yield 'quota fuori fascia'
        elif not price_identity(source) or row.get('fair') is None:
            yield 'fair non confrontabile'
        elif not prematch_observation(source.get('provider_updated_at'), source.get('quote_observed_at'), captured, kickoff):
            yield 'osservazione fuori finestra'
        else:
            market = market_track(source, row, captured, kickoff)
            campo = field_track(row, event, paths['field'], row['fair'])
            if row.get('opposite_conflict_flag'):
                yield 'veto EV V7 del mercato opposto nella regola precedente'
            elif market is None or market['state'] == 'opposed':
                yield 'movimento contrario o non verificato'
            elif campo['state'] == 'opposed':
                yield 'scenario Campo contrario'
            elif market['margin_pct'] > 8 and campo['state'] != 'price':
                yield 'aggio alto e Campo sotto soglia'
            elif campo['state'] == 'unavailable':
                yield 'Campo senza campione'
            else:
                yield 'valutabile con gli altri slot'
    if not matching:
        yield 'contratto assente'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--base-ref', required=True)
    args = parser.parse_args()
    src = subprocess.check_output(['git', 'show', args.base_ref+':src/v7_triad.py'], cwd=ROOT, text=True)
    baseline = types.ModuleType('baseline_gold_triad')
    exec(compile(src, 'baseline_gold_triad', 'exec'), baseline.__dict__)
    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    now = datetime.now(timezone.utc)
    for slot in (1, 2, 3):
        before, after, seen = Counter(), Counter(), set()
        reasons = defaultdict(Counter)
        key = f'arab_quote_day{slot}.json'
        with storage.get_object(Bucket=bucket, Key=key)['Body'] as body:
            for match in ijson.items(body, 'matches.item', use_float=True):
                meta = match.get('fixture') or {}
                v7 = ((match.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
                fid, kickoff = str(meta.get('fixture_id')), stamp(meta.get('kickoff'))
                if (fid in seen or not kickoff or kickoff <= now or meta.get('status_short') not in ('NS', 'TBD')
                        or meta.get('result') or not (match.get('gold_scope') or {}).get('allowed')
                        or v7.get('status') != 'published' or not valid_snapshot(v7, meta, now)):
                    continue
                seen.add(fid)
                paths = v7.get('decision_paths') or {}
                if not paths.get('market') or not paths.get('field'):
                    continue
                rows, captured = v7['markets'], stamp(v7['captured_at'])
                sources = {r['id']: r for r in match['multimarket']['matrix'].get('rows', [])}
                opts = dict(as_of=captured, kickoff=kickoff, certify_candidate=lambda *args: {})
                previous = choice_totals(baseline.elect_market_first(rows, sources, None, paths, **opts), before)
                proposed = choice_totals(elect_market_first(rows, sources, None, paths, **opts), after)
                assert not proposed or compatible(*proposed)
                assert all(json.loads(e)['side'] != 'under' for e in proposed)
                for event in (GOAL['over15_ht'], GG):
                    if event not in previous:
                        reasons[label(json.loads(event))].update(exclusions(event, rows, sources, paths, captured, kickoff))
        print('GOLD_TRIAD_COVERAGE '+json.dumps(dict(slot=slot, fixtures=len(seen), before=before, after=after,
              opening_slots=dict(reasons), provider_calls=0, writes=0)), flush=True)


if __name__ == '__main__':
    main()
