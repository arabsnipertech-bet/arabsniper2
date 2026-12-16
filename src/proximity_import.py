"""Replay prior Cloudflare samples through the normal matrix ledger before a fresh Fast."""
from datetime import datetime, timezone
import json
import os
from functools import lru_cache


@lru_cache(maxsize=1)
def storage():
    from gold_storage import client
    return client()


def ingest(state, meta, observed, source=None):
    from matrix_quotes import collect, ledger_offers
    from quote_sources import stamp
    ko, now = stamp(meta.get('kickoff')), stamp(observed)
    if not ko or not now or not 0 < (ko-now).total_seconds() <= 7200:
        return
    if source is None and os.getenv('GOLD_PRIVATE') != 'true':
        return
    fid = str(meta['fixture_id'])
    epoch = int(ko.timestamp()*1000)
    prefix = f'prematch/{fid}/{epoch}/'
    try:
        s3 = source if source is not None else storage()
        bucket = os.getenv('R2_BUCKET')
        keys = {o['Key'] for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=5).get('Contents', [])}
        for slot in (120, 60, 30, 15, 5):
            key = prefix + str(slot) + '.json'
            if key not in keys:
                continue
            sample = json.load(s3.get_object(Bucket=bucket, Key=key)['Body'])
            at = datetime.fromtimestamp(sample['at']/1000, timezone.utc)
            if (sample['ko'] != epoch or str(sample['id']) != fid or sample['slot'] != slot or
                    not at <= now or not 0 < (ko-at).total_seconds() <= slot*60):
                continue
            prior = state.get('matrix_quotes', {}).get(fid, {})
            if prior.get('proximity_cursor', 0) >= sample['at']:
                continue
            groups, _ = collect(sample, fid, at.isoformat())
            valid = {}
            for key, group in groups.items():
                points = prior.get('groups', {}).get(key) or []
                if not points or stamp(points[-1].get('observed_at')) < at:
                    valid[key] = group
            if valid:
                ledger_offers(state, meta['fixture_id'], valid, at.isoformat(), meta['kickoff'])
                state['matrix_quotes'][fid]['proximity_cursor'] = sample['at']
    except Exception as error:
        print('PROXIMITY_READ_FAILED', fid, type(error).__name__, flush=True)
