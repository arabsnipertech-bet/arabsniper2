"""Publish the experimental shortlist in the authenticated Gold browser index."""

from datetime import date, timedelta
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from adaptive_calibration import WINDOW
from audit_journal import DATED_PREFIX, journal_fields
from audit_storage import read_store
from gold_browser_feed import encoded
from gold_storage import read_checkpoint_object, restore_subset
from gold_triad_reserves import browser_report, build_report
from v7_archive import ROME
from v7_shortlist import (PROTOCOL, REASONS, historical_samples, read_publications,
                          shortlist_from_history, stamp, utc)


CATALOG_FIELD = '_gold_shortlist'
HISTORY_CACHE = 'state/studies/gold-shortlist-history-v1.json.gz'


def recent_history(storage, bucket, index, now):
    today = now.astimezone(ROME).date()
    archives = {
        f'auditarchive/prematch_{today-timedelta(days=days)}_v7.json'
        for days in range(1, WINDOW + 1)
    }.intersection(index)
    sources = {path: index[path] for path in sorted(archives)}
    if not sources:
        return []
    try:
        cached = json.loads(gzip.decompress(read_checkpoint_object(storage, bucket, HISTORY_CACHE)))
    except Exception as error:
        if not (isinstance(error, (ValueError, OSError, EOFError))
                or getattr(error, 'response', {}).get('Error', {}).get('Code') in ('NoSuchKey', '404')):
            raise
        cached = {}
    cached_at = stamp(cached.get('as_of'))
    if (cached.get('protocol') == PROTOCOL and cached.get('date') == today.isoformat()
            and cached_at and cached_at <= now and cached.get('sources') == sources
            and isinstance(cached.get('samples'), list)):
        return cached['samples']
    # Existing checkpoint objects and compressed parts are validated before use.
    # Regular Fast scans can reuse this compact sample while the dated sources hold.
    with TemporaryDirectory(prefix='gold-shortlist-') as folder:
        restore_subset(storage, bucket, Path(folder), index, sources, fast_restore=True)
        samples = historical_samples((read_store(Path(folder)/path) for path in sources), now)
    data = {'protocol': PROTOCOL, 'as_of': utc(now), 'date': today.isoformat(), 'sources': sources, 'samples': samples}
    storage.put_object(Bucket=bucket, Key=HISTORY_CACHE, Body=gzip.compress(encoded(data), mtime=0),
                       ContentType='application/gzip', CacheControl='private, no-store')
    return samples


def reports_for_publication(storage, bucket, root, index, visible, now, *, shadow_reports=None, reserves=None):
    latest = {}
    for path in sorted((root/'data').glob(f'{DATED_PREFIX}*_policies.json')):
        fields = journal_fields(path)
        if fields and fields[1] and len(fields[1]) == 8:
            scope = f'{fields[1][:4]}-{fields[1][4:6]}-{fields[1][6:]}'
            if scope in visible:
                latest[scope] = path
    if not latest:
        return {}
    published = set().union(*(visible[day] for day in latest))
    records = []
    for record in read_publications(latest.values()):
        snapshot = ((record.get('multimarket') or {}).get('matrix', {}).get('v7') or {})
        if snapshot.get('sha256') and (snapshot.get('fixture_id'), snapshot['sha256']) in published:
            records.append(record)
    historic = recent_history(storage, bucket, index, now)
    web_reports = {}
    for day in sorted(latest):
        day_date = date.fromisoformat(day)
        report = shortlist_from_history(records, historic, now, day_date)
        if shadow_reports is not None:
            shadow_reports[day] = report
        web_reports[day] = {key: report[key] for key in ('protocol', 'status', 'as_of', 'date',
                           'historical_fixtures', 'proposals', 'empty_reason', 'sha256')}
        web_reports[day]['proposals'] = [{
            **item, 'risks': [REASONS[code] for code in item['contra_signals']],
        } for item in report['proposals']]
        web_reports[day]['exclusions'] = [
            {'reason': REASONS[code], 'count': count} for code, count in report['excluded_by_reason'].items()
        ]
        if reserves is not None:
            try:
                reserve = build_report(records, historic, now, day_date)
                reserves[day] = browser_report(reserve)
                if shadow_reports is not None:
                    shadow_reports['reserve:'+day] = reserve
            except Exception as error:
                print('Gold Studio reserves deferred: '+type(error).__name__, flush=True)
    return web_reports
