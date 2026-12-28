"""Private R2 checkpoint + Gold projection. Activate only after staging verification."""
from contextlib import closing
from pathlib import Path
from datetime import datetime, timezone
import hashlib, json, os, re, sys
from tempfile import TemporaryDirectory
from time import sleep
from concurrent.futures import ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from audit_storage import read_store, atomic_bytes, FORMAT, validate_store
from quote_history import OPENING_SNAPSHOT
PUBLIC = {'data/arab_quote_homepage.json','data/arab_quote_results_public.json'}
GOLD_DAYS = [f'arab_quote_day{i}.json' for i in range(1,4)]
GOLD = GOLD_DAYS +['arab_quote_prediction_audit.json','arab_quote_model_research.json']
WEIGHTS = 'data/arab_calibration_weights.json'
FAST_DATA = (WEIGHTS, 'data/'+OPENING_SNAPSHOT, 'data/arab_quote_*.json')

def sha(data): return hashlib.sha256(data).hexdigest()
def allowed(path):
    if path in ('data/arab_calibration_weights.json', 'data/'+OPENING_SNAPSHOT): return True
    return path not in PUBLIC and bool(re.fullmatch(r'(data/arab_quote_[a-zA-Z0-9_]+\.json|auditordata/prematch_[a-zA-Z0-9_.-]+\.json|auditarchive/prematch_[a-zA-Z0-9_.-]+\.(json|md|jsonl)|(data|data/private|auditordata|auditarchive)/_audit_parts/[a-f0-9]{64}\.json\.gz)',path))

def checkpoint_files(root, verified=None, *, patterns=None):
    """Yield checkpoint files without retaining the historical archive in memory."""
    root = Path(root)
    verified=verified or {}
    trusted_chunks = {}

    def unchanged(key, raw):
        item=verified.get(key, {})
        return item.get('bytes')==len(raw) and item.get('sha256')==sha(raw)
    if patterns is None:
        patterns=('data/arab_calibration_weights.json','data/'+OPENING_SNAPSHOT,'data/arab_quote_*.json','auditordata/prematch_*.json','auditarchive/prematch_*')
    for pattern in patterns:
        for p in root.glob(pattern):
            key=p.relative_to(root).as_posix()
            if not allowed(key) or not p.is_file() or p.is_symlink(): continue
            raw = p.read_bytes()
            yield key, raw
            # Incremental publication inherits the manifest and all immutable
            # remote chunks. An identical verified pointer requires no re-upload.
            if patterns is not None and os.getenv('ARAB_FAST_TWO_DAYS') == '1' and unchanged(key,raw):
                continue
            if p.suffix=='.json':
                value=json.loads(raw)
                if isinstance(value,dict) and value.get('_storage')==FORMAT:
                    trusted=unchanged(key,raw)
                    for part in value['parts']:
                        if not re.fullmatch('[a-f0-9]{64}',part['sha256']):
                            raise ValueError('Invalid audit part identifier')
                        chunk=p.parent/'_audit_parts'/(part['sha256']+'.json.gz')
                        chunk_key=chunk.relative_to(root).as_posix()
                        if chunk_key not in trusted_chunks:
                            chunk_bytes = chunk.read_bytes()
                            trusted_chunks[chunk_key] = unchanged(chunk_key, chunk_bytes)
                            yield chunk_key, chunk_bytes
                        trusted = trusted_chunks[chunk_key] and trusted
                    # Unchanged pointers AND compressed parts were verified in the
                    # published checkpoint. Do not reparse historical JSON hourly.
                    if not trusted:
                        validate_store(p)


def collect(root, verified=None, *, patterns=None):
    return dict(checkpoint_files(root, verified, patterns=patterns))

def read_checkpoint_object(storage, bucket, key, consume=None):
    try:
        from botocore.exceptions import IncompleteReadError, ReadTimeoutError, ResponseStreamingError
    except ImportError:
        # Local tests and offline callers can inject a storage implementation.
        streaming_errors = ()
    else:
        streaming_errors = (IncompleteReadError, ReadTimeoutError, ResponseStreamingError)

    def read_body():
        with closing(storage.get_object(Bucket=bucket, Key=key)['Body']) as body:
            return body.read() if consume is None else consume(body)

    try:
        return read_body()
    except streaming_errors:
        sleep(1)
        return read_body()


def previous_manifest(s3,bucket):
    try:
        value=json.loads(read_checkpoint_object(s3,bucket,'state/current.json'))
    except Exception as error:
        code=getattr(error,'response',{}).get('Error',{}).get('Code')
        if code in ('NoSuchKey','404'):return {}
        raise
    if value.get('version')!=1 or not isinstance(value.get('files'),dict):raise ValueError('Invalid checkpoint')
    return value['files']

def previous_objects(s3,bucket):
    return {item['sha256'] for item in previous_manifest(s3,bucket).values()}

def publish(s3,bucket,root, *, checkpoint_only=False, selected_paths=None):
    root=Path(root)
    verified=previous_manifest(s3,bucket)
    active_names = list(GOLD_DAYS)
    retained = {}
    if not checkpoint_only and selected_paths and os.getenv('ARAB_FAST_TWO_DAYS') == '1':
        third = GOLD_DAYS[2]
        pointer = root/'data'/third
        if pointer.exists() and sha(pointer.read_bytes()) == verified.get('data/'+third,{}).get('sha256'):
            previous_catalog = json.loads(read_checkpoint_object(s3,bucket,'arab_quote_model_research.json'))
            board = previous_catalog.get('_gold_browser_days',{}).get(third)
            if board and board.get('date'):
                prior_reserve = (previous_catalog.get('_gold_triad_reserves_by_day') or {}).get(board['date'])
                if prior_reserve and not board.get('_gold_triad_reserves'):
                    board = {**board, '_gold_triad_reserves': prior_reserve}
                retained[third] = board
                active_names.remove(third)
    # Retain the immutable Night pages and original day3 object in place.
    gold={} if checkpoint_only else {name:json.dumps(read_store(root/'data'/name),ensure_ascii=False,separators=(',',':')).encode() for name in GOLD if name not in retained and (root/'data'/name).exists()}
    if not checkpoint_only and len(gold)+len(retained)!=len(GOLD): raise ValueError('Missing Gold files; publication aborted')
    # Optional display archive: the scan files and decision engine stay untouched.
    if not checkpoint_only:
        try:
            from gold_history import project
            projection=project(root,json.loads(gold['arab_quote_day1.json']))
            gold['arab_quote_day1.json']=json.dumps(projection,ensure_ascii=False,separators=(',',':')).encode()
        except Exception as error:
            print('Gold yesterday archive deferred: '+type(error).__name__,flush=True)
    index = dict(verified) if selected_paths is not None else {}
    known = {item['sha256'] for item in verified.values()}
    uploads = {}
    for path, raw in checkpoint_files(root, verified, patterns=selected_paths):
        digest = sha(raw)
        if digest not in known:
            uploads[digest] = root / path
        index[path] = {'sha256': digest, 'bytes': len(raw)}
    print(f'Uploading {len(uploads)} changed objects; reusing unchanged data',flush=True)
    def upload(item):
        digest, path = item
        raw = path.read_bytes()
        if sha(raw) != digest:
            raise ValueError('Checkpoint file changed during publication')
        s3.put_object(Bucket=bucket,Key='state/objects/'+digest,Body=raw,Metadata={'sha256':digest})
    with ThreadPoolExecutor(max_workers=8) as pool:
        tasks=[pool.submit(upload,item) for item in uploads.items()]
        for count,task in enumerate(as_completed(tasks),1):
            task.result()
            if count%25==0 or count==len(tasks):print(f'Uploaded {count}/{len(tasks)} objects',flush=True)
    if selected_paths is not None and previous_manifest(s3, bucket) != verified:
        raise RuntimeError('Private checkpoint advanced during incremental publication')
    if checkpoint_only:
        if not index:
            raise ValueError('Empty private checkpoint')
        write_manifest(s3,bucket,index)
        print(f'Private audit checkpoint saved: {len(index)} files; Gold feeds unchanged',flush=True)
        return
    # Gold uses its existing names and requires authenticated Worker access.
    from gold_browser_feed import (project as browser_project, encoded, prematch_coverage,
                                   read_triad_history, save_triad_history)
    from gold_triad_history import keep_visible_days, observe_day
    def upload_browser_page(key, data):
        s3.put_object(Bucket=bucket, Key=key, Body=data,
                      ContentType='application/octet-stream', CacheControl='private, no-store')
    # Add the browser index to the already-authenticated metadata endpoint.
    # Keep every original daily feed unchanged for Telegram/Facebook readers.
    catalog = json.loads(gold['arab_quote_model_research.json'])
    boards = catalog['_gold_browser_days'] = dict(retained)
    triad_history = read_triad_history(s3, bucket)
    now = datetime.now(timezone.utc)
    keep_visible_days(triad_history, now)
    visible = {}
    for name in active_names:
        day = json.loads(gold[name])
        observe_day(triad_history, day, now)
        from gold_live_watch import publish_watch
        publish_watch(s3, bucket, day, now)
        boards[name] = browser_project(day, upload_browser_page, triad_history=triad_history)
        if day.get('date'):
            visible[day['date']] = {
                (str(match['fixture']['fixture_id']),
                 ((match.get('multimarket') or {}).get('matrix', {}).get('v7') or {}).get('sha256'))
                for match in day.get('matches', [])
                if (match.get('gold_scope') or {}).get('allowed') is True
            }
        print('Gold prematch coverage '+json.dumps(prematch_coverage(day), sort_keys=True), flush=True)
        # Session counts per published day (27/12/2026): levels, shadow
        # version/arms, combo-main and Gold-without-true-relation
        # guards, freshness and exclusion totals, so a fresh board can
        # be verified from the scan log without opening Gold data.
        try:
            from noon_board import build_board as _session_board
            _counts = _session_board([day], now.isoformat(),
                                     now.isoformat(), None)['counts']
            print('Gold session counts '+json.dumps({
                'date': day.get('date'), 'updated_at': day.get('updated_at'),
                'matches': len(day.get('matches') or []),
                'session': _counts['session'],
                'freshness': day.get('data_freshness_counts'),
                'exclusion_reason_totals': (day.get('gold_scope') or {}).get(
                    'exclusion_reason_totals'),
                'excluded_sample_truncated': (day.get('gold_scope') or {}).get(
                    'excluded_sample_truncated'),
            }, sort_keys=True), flush=True)
        except Exception as error:
            print('Gold session counts deferred: '+type(error).__name__, flush=True)
    shortlists, shadow_reports, reserves = {}, {}, {}
    try:
        from gold_shortlist_publication import CATALOG_FIELD, reports_for_publication
        from gold_triad_reserves import CATALOG_FIELD as RESERVE_FIELD
        shortlist_at = datetime.now(timezone.utc)
        shortlists = reports_for_publication(s3, bucket, root, index, visible, shortlist_at,
                                             shadow_reports=shadow_reports, reserves=reserves)
        for board in boards.values():
            if board.get('date') in shortlists:
                board[CATALOG_FIELD] = shortlists[board['date']]
            if board.get('date') in reserves:
                board[RESERVE_FIELD] = reserves[board['date']]
        catalog['_gold_triad_reserves_by_day'] = {board['date']: board[RESERVE_FIELD] for board in boards.values()
                                                  if board.get(RESERVE_FIELD)}
    except Exception as error:
        print('Gold shortlist deferred: '+type(error).__name__, flush=True)
    # Keep the protected report when the archive-only job rebuilds browser pages.
    catalog['_gold_shortlists'] = {board['date']: board['_gold_shortlist'] for board in boards.values()
                                  if board.get('_gold_shortlist')}
    shadow_ref = None
    if visible:
        try:
            from gold_shadow_storage import prepare as prepare_shadow
            summary, shadow_ref = prepare_shadow(s3, bucket, index, shadow_reports, datetime.now(timezone.utc))
            catalog['_gold_shadow'] = summary
            catalog['_gold_shadow_receipt'] = shadow_ref
        except Exception as error:
            print('Gold shadow projection deferred: '+type(error).__name__, flush=True)
    save_triad_history(catalog, triad_history, upload_browser_page)
    audit = json.loads(gold['arab_quote_prediction_audit.json'])
    catalog['_gold_audit_summary'] = {key: audit[key] for key in ('summary', 'updated_at') if key in audit}
    gold['arab_quote_model_research.json'] = encoded(catalog)
    for name, board in catalog['_gold_browser_days'].items():
        print(f"Browser feed {name}: {board.get('match_count', 0)} matches, {len(board.get('pages', []))} verified pages", flush=True)
    for name,data in gold.items():
        s3.put_object(Bucket=bucket,Key=name,Body=data,ContentType='application/json',CacheControl='private, no-store')
    write_manifest(s3,bucket,index)
    print(f'Private checkpoint saved: {len(index)} files; {len(gold)} Gold feeds')
    if shortlists:
        try:
            if shadow_ref:
                from gold_shadow_storage import confirm as confirm_shadow, read_catalog as read_shadow_catalog
                saved, saved_at = read_shadow_catalog(s3, bucket)
            else:
                saved = json.loads(read_checkpoint_object(s3, bucket, 'arab_quote_model_research.json'))
            confirmed = {item['date']: item['_gold_shortlist'] for item in saved['_gold_browser_days'].values()
                         if item.get('_gold_shortlist') and item.get('date') in shortlists}
            if shortlists != confirmed:
                raise ValueError('Shortlist readback mismatch')
            confirmed_reserves = saved.get('_gold_triad_reserves_by_day') or {}
            if any(confirmed_reserves.get(day) != report for day, report in reserves.items()):
                raise ValueError('Studio reserve readback mismatch')
            if shadow_ref:
                receipt = confirm_shadow(s3, bucket, shadow_ref, (saved, saved_at))
                if receipt is None:
                    raise ValueError('Shadow publication receipt not confirmed')
                print('Gold shadow confirmed: '+json.dumps({
                    'published_at': receipt[1]['published_at'], 'batch_sha256': receipt[1]['sha256'],
                    'observations': len(receipt[1]['rows']), 'closed': catalog['_gold_shadow']['closed']['n'],
                }), flush=True)
            for report in confirmed.values():
                print('Gold shortlist online: '+json.dumps({
                    'date': report['date'], 'as_of': report['as_of'], 'protocol': report['protocol'],
                    'choices': len(report['proposals']), 'historical_fixtures': report['historical_fixtures'],
                }), flush=True)
            for report in reserves.values():
                print('Gold Studio reserves online: '+json.dumps({key: report[key] for key in
                      ('date', 'as_of', 'sha256', 'selected', 'prudent')}), flush=True)
        except Exception as error:
            print('Gold shortlist verification deferred: '+type(error).__name__, flush=True)
    # Recording-only noon board: after shortlist/shadow and the manifest,
    # so Gold is already committed.  It can never fail the publication.
    try:
        from noon_board import build_board, gate_reason, noon_env, should_write, write_board
        board_env = noon_env(root, os.environ)
        reason = gate_reason(board_env)
        if should_write(board_env):
            # Active day1/day2 only; a retained day3 is never re-recorded.
            noon_days = [json.loads(gold[name]) for name in GOLD_DAYS[:2]
                         if name in active_names and name in gold]
            board = build_board(noon_days, board_env.get('FAST_SLOT'),
                                datetime.now(timezone.utc).isoformat(),
                                os.environ.get('GITHUB_SHA'),
                                shortlists=shortlists or None,
                                reserves=reserves or None,
                                shadow=shadow_reports or None)
            result = write_board(s3, bucket, board)
            print('Noon board: '+json.dumps({**result, 'counts': board['counts']},
                                            sort_keys=True), flush=True)
        else:
            print('Noon board skipped: '+str(reason), flush=True)
    except Exception as error:
        print('Noon board deferred: '+type(error).__name__, flush=True)
    # Gold is committed first. Explorer cannot fail a scan or change its feeds.
    if os.environ.get('GOLD_EXPLORER_ENABLED') == 'true':
        try:
            from gold_explorer import publish as publish_explorer
            workflow = os.environ.get('GITHUB_WORKFLOW', '').lower()
            phase = 'night' if 'night scan' in workflow else 'fast' if 'fast scan' in workflow else 'results'
            started = os.environ.get('EXPLORER_SCAN_STARTED_AT')
            if phase in ('night', 'fast') and not started:
                phase = 'refresh'
            from explorer_lease import writer
            with writer(s3, bucket) as explorer_store:
                if explorer_store is not None:
                    publish_explorer(explorer_store, bucket, root, [json.loads(gold[name]) for name in active_names],
                                     phase, scan_started=started, source_manifest=index,
                                     retained_dates={board['date'] for board in retained.values()})
                else:
                    print('Explorer writer busy; Gold publication already complete', flush=True)
        except Exception as error:
            print('Explorer projection deferred: '+type(error).__name__, flush=True)


def checkpoint_day(s3, bucket, root, day, *, legacy=False):
    """Commit one verified priority day without rebuilding Gold or old archives.

    The caller holds the normal data-writer mutex. Merge with the current
    manifest so old progress, unconsumed journals and current scans survive.
    """
    from datetime import date, datetime, timedelta
    from adaptive_calibration import VERSION, VALIDATION_CYCLE
    from auditor_daily_priority import LEGACY_STATUS, STATUS, WEIGHTS, signature, v7_paths, v7_ready
    from auditor_history_chunks import reusable
    from auditor_schedule import ROME
    day = date.fromisoformat(str(day))
    root = Path(root)
    required = {f'auditordata/prematch_{day}.json', STATUS}
    required.update(f'auditarchive/prematch_{day}_{suffix}' for suffix in
                    ('daily.json', 'daily.md', 'results.json'))
    status = read_store(root/STATUS, {})
    today = day+timedelta(days=1)
    if status.get('version') == 2:
        if not v7_ready(root, today):
            raise ValueError('Unverified V7 priority checkpoint evidence')
        required.update(v7_paths(day).values())
        legacy_status = read_store(root/LEGACY_STATUS, {})
        promo = f'auditarchive/prematch_{day}_promo.json'
        if (root/promo).is_file():
            required.add(promo)
        if legacy and legacy_status.get('date') == str(today):
            required.add(LEGACY_STATUS)
            # Legacy evidence is optional for the V7 checkpoint.
            if legacy_status.get('evidence_saved') is True:
                required.update(f'auditarchive/prematch_{day}_{suffix}' for suffix in ('calibration.json','checkpoint.json'))
            if legacy_status.get('status') == 'complete':
                required.add(WEIGHTS)
    else:
        required.add(WEIGHTS)
        required.update(f'auditarchive/prematch_{day}_{suffix}' for suffix in ('calibration.json','checkpoint.json'))
    if any(not (root/path).is_file() or (root/path).is_symlink() for path in required):
        raise ValueError('Missing priority checkpoint evidence')
    report = root/f'auditarchive/prematch_{day}_daily.json'
    if status.get('version') != 2:
        weights = read_store(root/WEIGHTS, {})
        if (status.get('version') != 1 or status.get('date') != str(today)
                or status.get('report_date') != str(day)
                or status.get('report_sha256') != signature(report)
                or status.get('weights_sha256') != signature(root/WEIGHTS)
                or weights.get('as_of') != status['date']
                or weights.get('version') != VERSION
                or weights.get('validation_cycle') != VALIDATION_CYCLE
                or read_store(report, {}).get('audit_date') != str(day)
                or not reusable(root, day, datetime.now(ROME))):
            raise ValueError('Unverified priority checkpoint evidence')
        required.update(path for path in v7_paths(day).values() if (root/path).is_file())
    verified = previous_manifest(s3,bucket)
    files = collect(root,verified,patterns=sorted(required))
    additions = {path:{'sha256':sha(raw),'bytes':len(raw)} for path,raw in files.items()}
    known = {item['sha256'] for item in verified.values()}
    uploads = {sha(raw):raw for raw in files.values() if sha(raw) not in known}
    def upload(item):
        digest, raw = item
        s3.put_object(Bucket=bucket,Key='state/objects/'+digest,Body=raw,Metadata={'sha256':digest})
    with ThreadPoolExecutor(max_workers=8) as pool:
        for _ in pool.map(upload,uploads.items()):
            pass
    if previous_manifest(s3,bucket) != verified:
        raise RuntimeError('Private checkpoint advanced during priority publication')
    write_manifest(s3,bucket,{**verified,**additions})
    print(f'Priority daily checkpoint saved: {day}; {len(additions)} files; Gold feeds unchanged',flush=True)

def checkpoint_results(storage, bucket, root, day):
    from audit_daily_evidence import evidence_paths, receipt_path, verified_evidence
    if verified_evidence(root, day) is None:
        raise ValueError('Unverified daily results')
    paths = evidence_paths(day) | {receipt_path(day)}
    daily = read_store(Path(root)/f'auditarchive/prematch_{day}_daily.json', {})
    export = (daily.get('prospective_export') or {}).get('path') if isinstance(daily, dict) else None
    if isinstance(export, str) and (Path(root)/export).is_file():
        paths.add(export)
    promo = f'auditarchive/prematch_{day}_promo.json'
    if (Path(root)/promo).is_file():
        paths.add(promo)
    publish(storage, bucket, root, checkpoint_only=True, selected_paths=sorted(paths))
    print(f'Daily forecasts, results and prospective export saved independently: {day}', flush=True)


def write_manifest(s3, bucket, index):
    manifest = json.dumps({'version': 1, 'files': index}, sort_keys=True, separators=(',', ':')).encode()
    s3.put_object(Bucket=bucket, Key='state/manifests/'+sha(manifest)+'.json', Body=manifest)
    # Pointer last: a failed upload leaves the previous checkpoint recoverable.
    s3.put_object(Bucket=bucket, Key='state/current.json', Body=manifest, ContentType='application/json')

def restore_subset(storage, bucket, root, index, paths, *, fast_restore=False, worker_count=None):
    """Download only named pointers and their verified content-addressed chunks."""
    def download(path, raw=None):
        info = index[path]
        digest = info['sha256']
        if not allowed(path) or not re.fullmatch('[0-9a-f]{64}', digest):
            raise ValueError('Invalid private object reference')
        if raw is None:
            raw = read_checkpoint_object(storage, bucket, 'state/objects/'+digest)
        if len(raw) != info['bytes'] or sha(raw) != digest:
            raise ValueError('Private object checksum mismatch')
        target = root / path
        atomic_bytes(target, raw)
        if target.suffix == '.json' and len(raw) <= 1024*1024:
            value = json.loads(raw)
            if isinstance(value, dict) and value.get('_storage') == FORMAT:
                parts = []
                for item in value['parts']:
                    name = item['sha256']
                    if not re.fullmatch('[0-9a-f]{64}', name):
                        raise ValueError('Invalid private chunk')
                    parts.append(str(Path(path).parent/'_audit_parts'/(name+'.json.gz')))
                return parts
        return []

    if fast_restore:
        def batch(paths, phase):
            # One immutable object can be referenced by several local paths,
            # including identical chunks in different historical directories.
            groups, sizes = {}, {}
            for path in sorted(set(paths)):
                info = index[path]
                digest = info['sha256']
                if not allowed(path) or not re.fullmatch('[0-9a-f]{64}', digest):
                    raise ValueError('Invalid private object reference')
                if digest in sizes and sizes[digest] != info['bytes']:
                    raise ValueError('Conflicting private object sizes')
                sizes[digest] = info['bytes']
                groups.setdefault(digest, []).append(path)
            print(f'Fast restore {phase}: {sum(map(len, groups.values()))} paths; '
                  f'{len(groups)} unique objects', flush=True)

            def grouped(item):
                digest, aliases = item
                # One transient R2 read must not kill the whole Night restore
                # (22/12/2026: restore failed before the scan, no retry).
                # Objects are immutable and checksum-verified on every try.
                for attempt in range(1, 4):
                    try:
                        raw = read_checkpoint_object(storage, bucket, 'state/objects/'+digest)
                        return [part for path in aliases for part in download(path, raw)]
                    except Exception as error:
                        # Safe path/type only: never SDK messages, headers or keys.
                        print(f'Fast restore object failed: {aliases[0]} '
                              f'({type(error).__name__}) attempt {attempt}/3', flush=True)
                        if attempt == 3:
                            raise
                        sleep(attempt)

            parts = set()
            workers = worker_count or (24 if os.getenv('ARAB_FAST_TWO_DAYS') == '1' else 8)
            with ThreadPoolExecutor(max_workers=workers) as pool:
                remaining = iter(groups.items())
                tasks = {pool.submit(grouped, item) for _, item in zip(range(workers), remaining)}
                count = 0
                try:
                    while tasks:
                        done, tasks = wait(tasks, return_when=FIRST_COMPLETED)
                        # Inspect every finished read before queueing another
                        # batch. At most eight object reads can be outstanding.
                        for task in done:
                            parts.update(task.result())
                        count += len(done)
                        if count//25 != (count-len(done))//25 or count == len(groups):
                            print(f'Fast restore {phase}: verified {count}/{len(groups)} objects', flush=True)
                        for _, item in zip(done, remaining):
                            tasks.add(pool.submit(grouped, item))
                except BaseException:
                    # Do not drain hundreds of queued reads after one required
                    # object failed. Join running reads before staging cleanup.
                    for task in tasks:
                        task.cancel()
                    pool.shutdown(cancel_futures=True)
                    raise
            return parts

        chunks = batch(paths, 'pointers')
        batch(chunks, 'chunks')
        return

    with ThreadPoolExecutor(max_workers=worker_count or 8) as pool:
        chunks = {part for parts in pool.map(download, sorted(set(paths))) for part in parts}
        for _ in pool.map(download, sorted(chunks)):
            pass


def restore_v7_priority(storage, bucket, root, day):
    """Restore only the closed day, eligible journals and V7 learning inputs."""
    from datetime import timedelta
    from audit_daily_evidence import evidence_paths, receipt_path, verified_evidence
    from audit_journal import LEGACY_PRIORITY_DAYS, journals_for_day
    from auditor_daily_priority import STATUS, v7_paths, v7_ready
    from auditor_schedule import MARKER
    from v7_archive import day_path
    from v7_learning import STATE, WINDOW

    index = previous_manifest(storage, bucket)
    if not index:
        raise ValueError('Private checkpoint required for V7 priority')
    paths = {STATUS, MARKER, STATE, *v7_paths(day).values(), *evidence_paths(day), receipt_path(day),
             f'auditarchive/prematch_{day}_prospective.jsonl',
             f'auditarchive/prematch_{day}_promo.json'}
    paths.update(day_path(Path('.'), day-timedelta(days=i)).as_posix() for i in range(1, WINDOW))
    selected = paths & index.keys()
    root = Path(root)
    restore_subset(storage, bucket, root, index, selected)
    if verified_evidence(root, day) is None and not v7_ready(root, day+timedelta(days=1)):
        sources = list(journals_for_day(index, day, legacy_days=LEGACY_PRIORITY_DAYS))
        restore_subset(storage, bucket, root, index, sources)
        print(f'Priority V7 journal sources restored: {len(sources)}', flush=True)
    print(f'Priority V7 inputs restored: {len(selected)} verified files', flush=True)


def keep_calibration(local, remote):
    if not local.is_file():
        return False
    if remote is None:
        return True
    from adaptive_calibration import VERSION
    from multimarket_model import stamp
    current = json.loads(local.read_bytes())
    saved = json.loads(remote.read_bytes())
    at, before = stamp(current.get('trained_at')), stamp(saved.get('trained_at'))
    return current.get('version') == VERSION and at and (not before or at > before)


def restore_fast(storage, bucket, root, *, night=False):
    """Restore current scan state plus the existing Gold/Explorer read inputs."""
    from audit_journal import DATED_PREFIX, PREFIX
    from fnmatch import fnmatchcase

    print('Reading authoritative Fast checkpoint manifest', flush=True)
    index = previous_manifest(storage, bucket)
    root = Path(root)
    paths = {path for path in index if (
        path.startswith('data/') and any(fnmatchcase(path, pattern) for pattern in FAST_DATA)
        and not Path(path).name.startswith((DATED_PREFIX, PREFIX))
        or re.fullmatch(r'auditordata/prematch_\d{4}-\d{2}-\d{2}\.json', path)
        or re.fullmatch(r'auditarchive/prematch_\d{4}-\d{2}-\d{2}_(daily|v7)\.json', path)
    )}
    if os.getenv('ARAB_FAST_TWO_DAYS') == '1':
        from datetime import timedelta
        from zoneinfo import ZoneInfo
        today = datetime.now(ZoneInfo('Europe/Rome')).date()
        # The public results summary consumes 30 daily receipts. The Night/Auditor
        # processes the full archive; the Fast needs yesterday's verified V7 result.
        receipts = {f'auditarchive/prematch_{today-timedelta(days=i)}_daily.json' for i in range(1,31)}
        receipts.add(f'auditarchive/prematch_{today-timedelta(days=1)}_v7.json')
        paths = {path for path in paths if path in receipts or path.startswith('data/') and
                 not re.search(r'(?:selections_)?day[45]\.json$',path) and
                 not re.fullmatch(r'data/arab_quote_price_history_\d{8}(?:_[0-9a-f])?\.json',path)}
    if night:
        # The Night refreshes three boards. Older price partitions are fetched
        # on demand by QuoteHistory if a new/rescheduled fixture needs them.
        paths = {path for path in paths if not re.fullmatch(
            r'data/arab_quote_price_history_\d{8}(?:_[0-9a-f])?\.json', path)}
    if not all('data/'+name in paths for name in GOLD):
        raise ValueError('Private Fast checkpoint is missing Gold feeds')
    # Night restores the most and had the fewest workers (8 vs Fast 24):
    # 32 minutes on 21/12, failed on 22/12. Same parallelism as Fast.
    workers = 24 if night or os.getenv('ARAB_FAST_TWO_DAYS') == '1' else 8
    with TemporaryDirectory(prefix='.gold-fast-', dir=root) as directory:
        staging = Path(directory)
        restore_subset(storage, bucket, staging, index, paths, fast_restore=True,
                       worker_count=workers)
        if night or os.getenv('ARAB_FAST_TWO_DAYS') == '1':
            from quote_history import PREFIX as PRICE_PREFIX, INDEX as PRICE_INDEX
            mapping = read_store(staging/'data'/PRICE_INDEX, {}).get('fixtures', {})
            fixture_ids = {str(m.get('fixture', {}).get('fixture_id')) for name in (GOLD_DAYS if night else GOLD_DAYS[:2])
                           for m in read_store(staging/'data'/name, {}).get('matches', [])}
            partitions = {'data/'+PRICE_PREFIX+mapping[fid]+'.json' for fid in fixture_ids if fid in mapping}
            restore_subset(storage, bucket, staging, index, partitions, fast_restore=True,
                           worker_count=workers)
            atomic_bytes(staging/'.gold-fast-sources.json',json.dumps(index).encode())
        for path in staging.rglob('*'):
            if path.is_file():
                target = root/path.relative_to(staging)
                if target != root/WEIGHTS or not keep_calibration(target, path):
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(path, target)
    print(f'Fast checkpoint inputs restored: {len(paths)} pointers; archive and existing journals retained in R2', flush=True)



def night_already_complete(storage, bucket, root, *, materialize=False):
    """Light already-done check: marker + three day boards only.

    The full Night restore (whole prematch archive) used to run before the
    guard, wasting ~27 minutes on duplicate runs and failing the run before
    the guard could skip it. This reads only the completion marker and the
    three day payloads it certifies; anything missing means not complete.
    """
    from night_scan_guard import MARKER, completed_today
    index = previous_manifest(storage, bucket)
    paths = {MARKER, *('data/'+name for name in GOLD_DAYS)}
    if not paths <= index.keys():
        return False
    with TemporaryDirectory(prefix='.gold-night-guard-', dir=root) as directory:
        staging = Path(directory)
        restore_subset(storage, bucket, staging, index, paths, fast_restore=True)
        done = completed_today(staging)
        if done and materialize:
            # Leave marker + day boards in the checkout so the workflow's
            # own guard step also skips the duplicate scan.
            for path in staging.rglob('*'):
                if path.is_file():
                    target = Path(root) / path.relative_to(staging)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(path, target)
        return done


def restore_night(storage, bucket, root):
    """Night restore with light already-done guard and one whole retry.

    The workflow cannot be edited by the GitHub App (no workflows
    permission), so the guard/retry live here: a duplicate run restores
    only marker + day boards and the guard step skips the scan; a failed
    restore is retried once before the run is lost (22/12/2026).
    """
    if os.getenv('ARAB_FORCE_NIGHT') != 'true':
        try:
            if night_already_complete(storage, bucket, root, materialize=True):
                print('Night Scan already completed for this Rome date; '
                      'heavy restore skipped', flush=True)
                return 'already_complete'
        except Exception as error:
            print(f'Night light guard unavailable ({type(error).__name__}); '
                  'full restore continues', flush=True)
    for attempt in (1, 2):
        try:
            restore_fast(storage, bucket, root, night=True)
            return 'restored'
        except Exception as error:
            print(f'Night restore attempt {attempt}/2 failed '
                  f'({type(error).__name__})', flush=True)
            if attempt == 2:
                raise
            sleep(20)

def restore(s3,bucket,root,manifest_sha=None):
    root=Path(root)
    if manifest_sha is not None and not re.fullmatch('[a-f0-9]{64}',manifest_sha):
        raise ValueError('Invalid immutable checkpoint identifier')
    key='state/manifests/'+manifest_sha+'.json' if manifest_sha else 'state/current.json'
    raw=read_checkpoint_object(s3,bucket,key)
    if manifest_sha and sha(raw)!=manifest_sha:raise ValueError('Immutable checkpoint checksum mismatch')
    manifest=json.loads(raw)
    if manifest.get('version')!=1 or not isinstance(manifest.get('files'),dict):raise ValueError('Invalid checkpoint')
    objects={}
    for path,item in manifest['files'].items():
        if not allowed(path) or not re.fullmatch('[a-f0-9]{64}',item['sha256']):raise ValueError('Invalid checkpoint path')
        if not isinstance(item['bytes'],int) or item['bytes']<0:raise ValueError('Invalid checkpoint size')
        digest=item['sha256']
        if digest in objects and objects[digest]!=item['bytes']:raise ValueError('Conflicting object sizes')
        objects[digest]=item['bytes']
    if not objects:
        raise ValueError('Empty checkpoint')
    print(f'Restoring {len(objects)} unique objects ({sum(objects.values()):,} bytes) to temporary storage', flush=True)
    with TemporaryDirectory(prefix='.gold-restore-', dir=root) as directory:
        staging = Path(directory)

        def download(item):
            digest, size = item

            def stage(body):
                checksum = hashlib.sha256()
                received = 0
                # Start a new file on each attempt so an interrupted read
                # cannot leave partial bytes in the retried object.
                with (staging / digest).open('wb') as target:
                    while block := body.read(1024 * 1024):
                        received += len(block)
                        if received > size:
                            raise ValueError('Checkpoint checksum mismatch')
                        checksum.update(block)
                        target.write(block)
                if received != size or checksum.hexdigest() != digest:
                    raise ValueError('Checkpoint checksum mismatch')

            read_checkpoint_object(s3, bucket, 'state/objects/' + digest, stage)

        with ThreadPoolExecutor(max_workers=8) as pool:
            tasks = [pool.submit(download, item) for item in objects.items()]
            try:
                for count, task in enumerate(as_completed(tasks), 1):
                    task.result()
                    if count % 25 == 0 or count == len(tasks):
                        print(f'Restored {count}/{len(tasks)} objects', flush=True)
            except Exception:
                pool.shutdown(cancel_futures=True)
                raise

        pending = {path: staging / item['sha256'] for path, item in manifest['files'].items()}
        # Weights are also certified in git. Keep the newer certified publication
        # or the local copy when migrating from a pre-calibration checkpoint.
        if keep_calibration(root / WEIGHTS, pending.get(WEIGHTS)):
            pending[WEIGHTS] = root / WEIGHTS

        # Leave the checkout untouched until every remote object is verified.
        existing = [path for path, _ in checkpoint_files(root)]
        for path in existing:
            if path not in pending:
                (root / path).unlink()
        for path, source in pending.items():
            if source != root / path:
                atomic_bytes(root / path, source.read_bytes())
    print(f'Private checkpoint restored: {len(pending)} files', flush=True)

def client(*, fast_restore=False):
    import boto3
    from botocore.config import Config
    account=os.environ.get('R2_ACCOUNT_ID','')
    if not re.fullmatch('[a-f0-9]{32}',account):raise ValueError('R2_ACCOUNT_ID missing/invalid')
    for key in ('R2_ACCESS_KEY_ID','R2_SECRET_ACCESS_KEY','R2_BUCKET'):
        if not os.environ.get(key):raise ValueError(key+' missing')
    config = (Config(retries={'total_max_attempts':2}, connect_timeout=5, read_timeout=20) if fast_restore
              else Config(retries={'max_attempts':3}, connect_timeout=15, read_timeout=60))
    return boto3.client('s3',endpoint_url=f'https://{account}.r2.cloudflarestorage.com',region_name='auto',aws_access_key_id=os.environ['R2_ACCESS_KEY_ID'],aws_secret_access_key=os.environ['R2_SECRET_ACCESS_KEY'],config=config)

if __name__=='__main__':
    import argparse
    from datetime import date
    parser=argparse.ArgumentParser()
    parser.add_argument('command',choices=('publish','restore','publish-fast','restore-fast','restore-night','night-guard','restore-v7-priority','checkpoint',
                                           'checkpoint-day','checkpoint-results'))
    parser.add_argument('--date',type=date.fromisoformat)
    parser.add_argument('--legacy',action='store_true')
    parser.add_argument('--manifest-sha',help='Restore an existing immutable checkpoint to this checkout')
    args=parser.parse_args()
    if (args.command in ('checkpoint-day','checkpoint-results','restore-v7-priority')) != (args.date is not None):
        parser.error('--date is required for dated priority operations')
    if args.manifest_sha and args.command!='restore':parser.error('--manifest-sha applies only to restore')
    try:
        storage,bucket,root=client(fast_restore=args.command in ('restore-fast','restore-night','night-guard')),os.environ['R2_BUCKET'],Path(__file__).resolve().parents[1]
        if args.command=='checkpoint':publish(storage,bucket,root,checkpoint_only=True)
        elif args.command=='publish-fast':publish(storage,bucket,root,selected_paths=FAST_DATA)
        elif args.command=='restore-night':restore_night(storage,bucket,root)
        elif args.command=='restore-fast':restore_fast(storage,bucket,root)
        elif args.command=='night-guard':
            done=os.getenv('ARAB_FORCE_NIGHT')!='true' and night_already_complete(storage,bucket,root)
            print('Night Scan already completed for this Rome date; heavy restore skipped' if done
                  else 'Night Scan required',flush=True)
            if os.getenv('GITHUB_OUTPUT'):
                with open(os.environ['GITHUB_OUTPUT'],'a') as out:
                    out.write(f"run={'false' if done else 'true'}\n")
        elif args.command=='checkpoint-day':checkpoint_day(storage,bucket,root,args.date,legacy=args.legacy)
        elif args.command=='checkpoint-results':checkpoint_results(storage,bucket,root,args.date)
        elif args.command=='restore-v7-priority':restore_v7_priority(storage,bucket,root,args.date)
        elif args.command=='restore':restore(storage,bucket,root,args.manifest_sha)
        else:globals()[args.command](storage,bucket,root)
    except Exception as error:
        # Never print SDK request headers/credentials.
        raise SystemExit('Private storage failed: '+type(error).__name__)

