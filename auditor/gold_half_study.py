"""Prematch and live cohorts from frozen Gold publications and private observations."""
from collections import Counter
import json
import os

from v7_probability import finite


def archive_for(day, groups):
    if not groups:
        return {}, 'no_qualifying_publication'
    if not all(os.getenv(k) for k in ('R2_ACCOUNT_ID', 'R2_BUCKET', 'R2_ACCESS_KEY_ID', 'R2_SECRET_ACCESS_KEY')):
        return {}, 'archive_unavailable'
    from gold_storage import client
    from botocore.exceptions import BotoCoreError, ClientError
    s3, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    records = {}
    for fid in groups:
        try:
            obj = s3.get_object(Bucket=bucket, Key=f'gold-live/audit/{day}/{fid}.json')
            with obj['Body'] as body:
                record = json.load(body)
            if str(record.get('fixture_id')) == fid:
                records[fid] = record
        except ClientError as error:
            if error.response.get('Error', {}).get('Code') not in ('NoSuchKey', '404'):
                return records, 'archive_incomplete'
        except (BotoCoreError, ValueError):
            return records, 'archive_incomplete'
    return records, 'read'


def summarize_half(rows, day, loader=archive_for):
    groups = {r['fixture_id']: (r['home_price_group'], r['outcome']) for r in rows if r.get('home_price_group')}
    records, availability = loader(day, groups)
    summaries = {}
    for fid, (group, outcome) in groups.items():
        rec = records.get(fid) or {}
        # A quote belongs to the published prematch cohort even across later corrections.
        saved = rec.get('group') or {}
        if saved and any(saved.get(k) != group.get(k) for k in ('group', 'first_at', 'last_at', 'bookmaker_id')):
            rec = {}
        obs = rec.get('observations') or []
        pt = outcome.get('pt') or {}
        half = (pt.get('home'), pt.get('away')) if pt.get('available') else ()
        if not half and rec.get('halftime'):
            half = (rec['halftime'].get('home'), rec['halftime'].get('away'))
        valid = len(half) == 2 and all(type(g) is int and g >= 0 for g in half)
        void = outcome.get('status') in ('CANC','ABD','AWD','WO') or rec.get('settlement', {}).get('status') == 'void'
        for cohort, enabled in [('opening',group['opening_in_range']), ('closing_sensitivity',group['final_in_range'])]:
            if not enabled:
                continue
            cell = summaries.setdefault(cohort+'/'+group['group'], dict(counts=Counter(), reasons=Counter(), net_units=0.))
            c = cell['counts']
            c['fixtures'] += 1
            if valid and not void:
                c['whole_half_known'] += 1
                c['whole_over05'] += sum(half) > 0
                c['whole_home_goal'] += half[0] > 0
                c['whole_over15'] += sum(half) > 1
                c['whole_gg'] += min(half) > 0
            c['live_records'] += bool(rec)
            c['live_observed'] += bool(obs)
            c['missing_live_record'] += not rec
            priced = [x for x in obs if x.get('state') in ('eligible','below_threshold')]
            c['live_priced'] += bool(priced)
            c['zero_zero_verified'] += any(x.get('goals') == {'home':0,'away':0} and x.get('elapsed',0)>=30 for x in obs)
            c['below_threshold'] += any(x.get('state')=='below_threshold' for x in obs)
            official = cohort=='opening' and group['group']=='down'
            entry = rec.get('entry' if official else 'control_entry') or {}
            entry_at = entry.get('published_at') or entry.get('observed_at')
            c['goal_before_entry'] += any(x.get('state')=='goal_before_entry' and (not entry_at or x['at']<entry_at) for x in obs)
            for reason in {x.get('state') for x in obs} - {'eligible','below_threshold','before_window','goal_before_entry',None}:
                cell['reasons'][reason] += 1
            if entry_at and finite(entry.get('odd')) and entry['odd']>=2:
                c['published_entries' if official else 'control_entries'] += 1
                if void:
                    c['void'] += 1
                elif valid:
                    won = sum(half)>0
                    c['won' if won else 'lost'] += 1
                    cell['net_units'] += entry['odd']-1 if won else -1
                else:
                    c['pending'] += 1
    for cell in summaries.values():
        c = cell['counts']
        settled = c['won']+c['lost']+c['void']
        cell['settled_stake_units'] = settled
        cell['roi_pct'] = 100*cell['net_units']/settled if settled else None
    return {'fixtures': len(groups), 'archives': len(records), 'availability':availability, 'cohorts':summaries}
