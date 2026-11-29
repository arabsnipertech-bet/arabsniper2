"""Build yesterday from immutable dated evidence and still-pending scan journals."""
from datetime import datetime, timedelta
from pathlib import Path
import re
import sys

from audit_storage import read_store, write_store
from auditor_history_chunks import digest as signature

STATUS = 'data/arab_quote_auditor_daily_priority.json'
WEIGHTS = 'data/arab_calibration_weights.json'
LEGACY_STATUS = 'data/arab_quote_auditor_v51_status.json'


def v7_paths(day):
    from v7_learning import STATE
    return {'daily_sha256': f'auditarchive/prematch_{day}_daily.json',
            'outcomes_sha256': f'auditarchive/prematch_{day}_v7.json',
            'learning_sha256': f'auditarchive/prematch_{day}_v7_learning.json',
            'weights_sha256': STATE}


def v7_ready(root, today):
    from v7_probability import VERSION
    root = Path(root)
    day = today-timedelta(days=1)
    saved = read_store(root/STATUS, {})
    paths = v7_paths(day)
    if (not isinstance(saved, dict) or saved.get('version') != 2 or saved.get('date') != str(today)
            or saved.get('report_date') != str(day)
            or any(not (root/path).is_file() or saved.get(key) != signature(root/path)
                   for key, path in paths.items())):
        return False
    daily, outcomes, learning, weights = [read_store(root/path, {}) for path in paths.values()]
    return (all(isinstance(value, dict) for value in (daily, outcomes, learning, weights))
            and daily.get('audit_date') == str(day) and outcomes.get('date') == str(day)
            and outcomes.get('version') == learning.get('version') == weights.get('version') == VERSION
            and learning.get('date') == str(today) and learning.get('state') == weights)


def record_v7_status(root, today):
    day = today-timedelta(days=1)
    checksums = {key: signature(root/path) for key, path in v7_paths(day).items()}
    write_store(root/STATUS, {'version': 2, 'date': str(today), 'report_date': str(day), **checksums})


def ensure_priority(root, today, phase):
    from audit_daily_evidence import verified_evidence
    from auditor_schedule import has_daily_report
    root = Path(root)
    day = today-timedelta(days=1)
    if not v7_ready(root, today):
        if verified_evidence(root, day) is None:
            phase('src/auditor_daily_priority.py', '--date', str(day))
            if not has_daily_report(root, today):
                raise ValueError('Missing priority daily Auditor report')
            phase('src/gold_storage.py', 'checkpoint-results', '--date', str(day))
        phase('auditor/current_audit.py', 'learn-v7')
        record_v7_status(root, today)
        phase('src/gold_storage.py', 'checkpoint-day', '--date', str(day))
    print(f'V7 results, report and learning checkpoint verified: {day}', flush=True)


def save_frozen_checkpoint(root, day):
    """Save prematch work only; this is not a results or learning certificate."""
    import os
    from gold_storage import client, publish
    if os.getenv('GOLD_PRIVATE') != 'true':
        raise ValueError('Priority freeze checkpoint requires private production storage')
    publish(client(), os.environ['R2_BUCKET'], root, checkpoint_only=True,
            selected_paths=[f'auditordata/prematch_{day}.json'])
    print(f'V7: frozen observations checkpointed; results still require verification: {day}', flush=True)


def save_partial_results(root, day):
    """Persist settled evidence without issuing a daily certification."""
    import os
    from gold_storage import client, publish
    if os.getenv('GOLD_PRIVATE') != 'true':
        raise ValueError('Results checkpoint requires private production storage')
    publish(client(), os.environ['R2_BUCKET'], root, checkpoint_only=True,
            selected_paths=[f'auditarchive/prematch_{day}_results.json'])


def build_yesterday(root, day, now, fetcher=None, *, max_result_ids=None, checkpoint_frozen=None, checkpoint_results=None):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'auditor'))
    from current_audit import forecast_day, settle_day, fetch_results, TZ
    from audit_journal import ForecastHistory, LEGACY_PRIORITY_DAYS, journals_for_day, pending_journals, merge_forecast
    from audit_ledger import AuditLedger, entries
    if day != now.astimezone(TZ).date()-timedelta(days=1):
        raise ValueError('Priority phase is restricted to yesterday in Rome')
    root = Path(root)
    path = root/f'auditordata/prematch_{day}.json'
    journals = list(journals_for_day(pending_journals(root), day, legacy_days=LEGACY_PRIORITY_DAYS))
    print(f'V7: {day}: {len(journals)} journal files selected', flush=True)
    checksums = {p.relative_to(root).as_posix(): signature(p) for p in journals}
    with AuditLedger(path) as ledger:
        if path.exists() and ledger.metadata.get('audit_date') != str(day):
            raise ValueError('Priority archive date mismatch')
        ledger.metadata.update(schema_version=1, audit_date=str(day))
        ledger.add_collection('fixtures')
        saved = ledger.metadata.get('priority_journals', {'version': 1, 'sha256': {}})
        if (not isinstance(saved, dict) or saved.get('version') != 1
                or not isinstance(saved.get('sha256'), dict)
                or any(not isinstance(key, str) or not isinstance(value, str)
                       or not re.fullmatch('[0-9a-f]{64}', value)
                       for key, value in saved['sha256'].items())):
            raise ValueError('Invalid priority journal checkpoint')
        processed = saved['sha256']
        if any(key in processed and processed[key] != digest for key, digest in checksums.items()):
            raise ValueError('Previously frozen priority journal changed')
        pending = [p for p in journals if p.relative_to(root).as_posix() not in processed]
        print(f'V7: journal replay: {len(pending)} new; {len(journals)-len(pending)} already frozen', flush=True)
        # Match the ordinary ingestion order: forecasts first, then policies.
        forecasts = [p for p in pending if p.name.endswith('_forecasts.json')]
        policies = [p for p in pending if p.name.endswith('_policies.json')]
        if len(forecasts)+len(policies) != len(pending):
            raise ValueError('Unknown priority journal phase')
        history = ForecastHistory(ledger) if pending else None
        for source in forecasts:
            kind = None
            for col, key, record in entries(source, fixture_date=str(day)):
                if col is None:
                    if key == 'journal_type': kind = record
                elif key is not None and forecast_day(col, key, record, now) == str(day):
                    record.pop('settlement', None)
                    merge_forecast(ledger, col, key, record, history=history)
            if kind != 'forecasts':
                raise ValueError('Invalid forecast journal')
        for source in policies:
            metadata = {}
            for col, key, record in entries(source, fixture_date=str(day)):
                if col is None:
                    if key in ('schema_version','journal_type'): metadata[key] = record
                elif col in ('analysis_updates','study_observations') and key is not None:
                    if forecast_day(col, key, record, now) == str(day):
                        record.pop('settlement', None)
                        merge_forecast(ledger, col, key, record, history=history)
            if metadata != {'schema_version':1,'journal_type':'policies'}:
                raise ValueError('Invalid policy journal')
        if not path.exists() or pending:
            if any(signature(root/key) != digest for key, digest in checksums.items()):
                raise ValueError('Priority journal changed during replay')
            if checksums or processed:
                ledger.metadata['priority_journals'] = {'version': 1, 'sha256': {**processed, **checksums}}
            print(f'V7: writing frozen observations for {day}', flush=True)
            ledger.write(path)
        if checkpoint_frozen is not None:
            checkpoint_frozen(root, day)
        return settle_day(root, day, now, fetcher=fetcher or fetch_results, legacy_evidence=False,
                          ledger=ledger, max_result_ids=max_result_ids,
                          checkpoint_results=checkpoint_results,
                          progress=lambda message: print('V7: '+message, flush=True))


if __name__ == '__main__':
    import argparse
    from auditor_schedule import ROME, admission
    parser = argparse.ArgumentParser()
    parser.add_argument('--date', type=lambda value: datetime.fromisoformat(value).date(), required=True)
    parser.add_argument('--max-result-ids', type=int)
    parser.add_argument('--checkpoint-freeze', action='store_true')
    args = parser.parse_args()
    now = datetime.now(ROME)
    if not admission(now)['run']:
        parser.error('Priority audit requires the protected nighttime admission window')
    build_yesterday(Path(__file__).resolve().parents[1], args.date, now, max_result_ids=args.max_result_ids,
                    checkpoint_frozen=save_frozen_checkpoint if args.checkpoint_freeze else None,
                    checkpoint_results=save_partial_results if args.checkpoint_freeze else None)
