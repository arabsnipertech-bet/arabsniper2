"""Small private watchlists from Gold publications, frozen at kickoff."""
import json
from v7_probability import stamp
from v7_ranked import POLICY


def update_watch(previous, matches, published_at):
    out = dict(previous)
    for match in matches:
        f = match.get('fixture') or {}
        v = (match.get('multimarket') or {}).get('matrix', {}).get('v7') or {}
        fid = str(f.get('fixture_id') or '')
        ko, captured = stamp(v.get('kickoff')), stamp(v.get('captured_at'))
        if (not fid.isdecimal() or not ko or not captured or not captured <= published_at < ko
                or v.get('ranked_policy') != POLICY or v.get('status') != 'published'
                or str(v.get('fixture_id')) != fid or stamp(f.get('kickoff')) != ko):
            continue
        old = out.get(fid, {})
        if old.get('captured_at') and stamp(old['captured_at']) > captured:
            continue
        group = v.get('home_price_group')
        if group and f.get('status_short') in ('NS','TBD'):
            out[fid] = {**group, 'fixture_id':fid, 'kickoff':v['kickoff'], 'captured_at':v['captured_at'],
                        'snapshot_sha256':v.get('sha256')}
        else:
            out.pop(fid, None)
    return out


def publish_watch(s3, bucket, day, now):
    matches = day.get('matches') or []
    if not any((m.get('multimarket') or {}).get('matrix', {}).get('v7', {}).get('ranked_policy') == POLICY
               for m in matches if isinstance((m.get('multimarket') or {}).get('matrix', {}).get('v7'), dict)):
        return
    key = 'gold-live/watch/' + day['date'] + '.json'
    for attempt in range(3):
        try:
            old = s3.get_object(Bucket=bucket, Key=key)
            previous = json.load(old['Body'])
            guard = {'IfMatch': old['ETag']}
        except Exception as error:
            if getattr(error, 'response', {}).get('Error', {}).get('Code') not in ('NoSuchKey','404'):
                raise
            previous, guard = {}, {'IfNoneMatch':'*'}
        updated = update_watch(previous, matches, now)
        if updated == previous:
            return
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(updated, separators=(',',':')).encode(),
                          ContentType='application/json', CacheControl='private, no-store', **guard)
            return
        except Exception as error:
            if attempt == 2 or getattr(error, 'response', {}).get('Error', {}).get('Code') not in ('PreconditionFailed','412','ConditionalRequestConflict'):
                raise
