"""Private append-only forecasts and linked results, with a cached Gold projection."""

from collections import defaultdict
from datetime import timedelta
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from adaptive_calibration import WINDOW
from audit_storage import read_store
from gold_browser_feed import encoded
from gold_shortlist_shadow import VERSION, freeze_reports, summarize
from gold_storage import read_checkpoint_object, restore_subset
from v7_archive import ROME
from v7_decision import fingerprint
from v7_probability import stamp, utc


ROOT = f'state/studies/{VERSION}/'
PUBLISHED = ROOT + 'published/'
STAGED = ROOT + 'staged/'
INDEX = ROOT + 'projection.json.gz'
CATALOG = 'arab_quote_model_research.json'


def not_found(error):
    return getattr(error, 'response', {}).get('Error', {}).get('Code') in ('NoSuchKey', '404')


def get_document(storage, bucket, key):
    try:
        return json.loads(gzip.decompress(read_checkpoint_object(storage, bucket, key)))
    except Exception as error:
        if not not_found(error):
            raise
        return None


def put_document(storage, bucket, key, value, *, immutable=True):
    condition = {'IfNoneMatch': '*'} if immutable else {}
    try:
        storage.put_object(Bucket=bucket, Key=key, Body=gzip.compress(encoded(value), mtime=0),
                           ContentType='application/gzip', CacheControl='private, no-store', **condition)
    except Exception as error:
        if (not immutable or getattr(error, 'response', {}).get('Error', {}).get('Code') not in
                ('PreconditionFailed', '412')):
            raise
        # Retries may encounter the immutable object that was already written.
        if get_document(storage, bucket, key) != value:
            raise ValueError('Conflicting shadow record') from error


def prepared_rows(draft, published):
    return [{**row, 'published_at': utc(published)} for row in draft['rows']]


def confirm(storage, bucket, ref, catalog_response, *, recovery=False):
    """Commit a publication only when the served catalog names that exact batch."""
    catalog, when = catalog_response
    published = stamp(when)
    if not ref or catalog.get('_gold_shadow_receipt') != ref or not published:
        return None
    key = PUBLISHED + ref
    old = get_document(storage, bucket, key)
    if old is not None:
        return key, old
    draft = get_document(storage, bucket, STAGED+ref)
    if (not draft or fingerprint(draft['rows']) != draft['sha256']
            or not ref.endswith('/'+draft['sha256']+'.json.gz')):
        raise ValueError('Unverifiable shadow draft')
    receipt = {'sha256': draft['sha256'], 'published_at': utc(published), 'rows': prepared_rows(draft, published),
               'clock_source': 'retained_catalog' if recovery else 'verified_catalog_write'}
    put_document(storage, bucket, key, receipt)
    return key, receipt


def read_catalog(storage, bucket):
    from contextlib import closing

    try:
        response = storage.get_object(Bucket=bucket, Key=CATALOG)
    except Exception as error:
        if not_found(error):
            return {}, None
        raise
    with closing(response['Body']) as body:
        return json.load(body), response.get('LastModified')


def listed_receipts(storage, bucket, earliest):
    params = {'Bucket': bucket, 'Prefix': PUBLISHED, 'StartAfter': PUBLISHED+earliest+'/'}
    while True:
        page = storage.list_objects_v2(**params)
        yield from (r['Key'] for r in page.get('Contents', []))
        if not page.get('IsTruncated'):
            break
        params.pop('StartAfter', None)
        params['ContinuationToken'] = page['NextContinuationToken']


def result_sources(storage, bucket, index, rows, cached, now):
    affected = defaultdict(lambda: defaultdict(set))
    for row in rows:
        kickoff, market = stamp(row.get('kickoff')), row.get('market')
        if row.get('fixture_id') and kickoff and kickoff < now and market:
            affected[row['date']][row['fixture_id']].add(market)
    sources, changed = {}, {}
    for day, contracts in affected.items():
        path = f'auditarchive/prematch_{day}_v7.json'
        if path not in index:
            continue
        ids = {fid: sorted(markets) for fid, markets in sorted(contracts.items())}
        source = index[path]['sha256']
        reference = fingerprint([source, ids])
        prior = cached.get(day) or {}
        if prior.get('reference') == reference:
            sources[day] = prior
        else:
            changed[path] = (day, contracts, source, reference)
    if changed:
        with TemporaryDirectory(prefix='gold-shadow-results-') as folder:
            target = Path(folder)
            restore_subset(storage, bucket, target, index, changed, fast_restore=True)
            for path, (day, contracts, source, ref) in changed.items():
                archived = read_store(target/path, {}).get('fixtures') or {}
                linked = {}
                for fid, markets in contracts.items():
                    item = archived.get(fid)
                    if not item:
                        continue
                    trace = (item.get('measurement') or {}).get('markets') or {}
                    linked[fid] = {k: item.get(k) for k in ('kickoff_conflict', 'kickoff', 'status',
                                                          'observed_at', 'captured_at', 'result')}
                    linked[fid]['measurement'] = {'markets': {key: trace[key] for key in markets if key in trace}}
                sources[day] = {'sha256': source, 'reference': ref, 'fixtures': linked}
                if linked:
                    put_document(storage, bucket, ROOT+'results/'+day+'/'+ref+'.json.gz', sources[day])
    return sources


def prepare(storage, bucket, index, reports, now):
    """Project the current publication and retain its exact private draft for confirmation."""
    earliest = (now.astimezone(ROME).date()-timedelta(days=WINDOW-1)).isoformat()
    cached = get_document(storage, bucket, INDEX) or {}
    previous = read_catalog(storage, bucket)
    recovered = confirm(storage, bucket, previous[0].get('_gold_shadow_receipt'), previous, recovery=True)
    batches = cached.get('batches', {})
    if recovered:
        batches[recovered[0]] = recovered[1]
    batches = {key: batches.get(key) or get_document(storage, bucket, key)
               for key in listed_receipts(storage, bucket, earliest)}
    prior_rows = [row for batch in batches.values() if batch for row in batch['rows']]
    rows = freeze_reports(reports)
    reference = None
    if rows:
        digest = fingerprint(rows)
        reference = f'{now.astimezone(ROME).date()}/{digest}.json.gz'
        put_document(storage, bucket, STAGED+reference, {'rows': rows, 'sha256': digest})
    sources = result_sources(storage, bucket, index, prior_rows, cached.get('sources', {}), now)
    projection = summarize([*prior_rows, *prepared_rows({'rows': rows}, now)], sources, now)
    projection.update(window_days=WINDOW, window_from=earliest, confirmed_observations=len(prior_rows),
                      current_observations=len(rows))
    put_document(storage, bucket, INDEX, {'batches': batches, 'sources': sources}, immutable=False)
    return projection, reference
