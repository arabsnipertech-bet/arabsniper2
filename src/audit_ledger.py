"""Disposable, disk-backed working index for immutable forecast JSON.

The durable format remains checksummed JSON. SQLite exists only in a temporary
directory and bounds RAM while importing, merging, settling and exporting it.
"""
from collections.abc import Mapping
from datetime import datetime
import io
import json
from pathlib import Path
import sqlite3
import tempfile
from zoneinfo import ZoneInfo

from audit_storage import FORMAT, MAX_MATERIALIZED_AUDIT_BYTES, open_verified_json, publish_spool

COLLECTIONS = ('fixtures', 'quality_evaluations', 'multimarket_evaluations',
               'signal_observations', 'analysis_updates', 'study_observations')


def encoded(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def kickoff_day(fixture):
    try:
        at = datetime.fromisoformat(str(fixture.get('kickoff')).replace('Z', '+00:00'))
        return at.astimezone(ZoneInfo('Europe/Rome')).date().isoformat() if at.tzinfo else None
    except (ValueError, TypeError):
        return None


def bounded_date_entries(path, fixture_date):
    """Decode one bounded journal at a time while verifying each compressed part."""
    path = Path(path)
    size = path.stat().st_size
    if size <= 1024*1024:
        header = json.loads(path.read_bytes())
        if isinstance(header, dict) and header.get('_storage') == FORMAT:
            size = header['bytes']
    if size > MAX_MATERIALIZED_AUDIT_BYTES:
        return None

    def invalid_constant(value):
        raise ValueError(f'Invalid audit number: {value}')

    with open_verified_json(path) as stream:
        raw = stream.read(MAX_MATERIALIZED_AUDIT_BYTES+1)
    if len(raw) > MAX_MATERIALIZED_AUDIT_BYTES:
        raise ValueError('Audit exceeds its declared size')
    document = json.loads(raw, parse_constant=invalid_constant)
    if not isinstance(document, dict):
        raise ValueError('Audit root must be an object')

    def records():
        for collection, value in document.items():
            if collection not in COLLECTIONS:
                yield None, collection, value
                continue
            if not isinstance(value, dict):
                raise ValueError('Audit collection must be an object')
            yield collection, None, None
            for key, record in value.items():
                if not isinstance(record, dict):
                    raise ValueError('Audit record must be an object')
                if kickoff_day(record.get('fixture') or {}) in (None, fixture_date):
                    yield collection, key, record
    return records()


class _ObjectReader:
    """Decode one JSON value with the native decoder, retaining one record in RAM."""
    def __init__(self, stream):
        self.stream = stream
        self.buffer = ''
        self.position = 0
        self.exhausted = False
        self.decoder = json.JSONDecoder(parse_constant=self.invalid_constant)

    @staticmethod
    def invalid_constant(value):
        raise ValueError('Invalid audit number: '+value)

    def more(self):
        self.buffer = self.buffer[self.position:]
        self.position = 0
        # Grow with the unfinished value to keep total decoding work linear.
        block = self.stream.read(max(65536, len(self.buffer)))
        self.exhausted = not block
        self.buffer += block

    def peek(self):
        while True:
            while self.position < len(self.buffer):
                character = self.buffer[self.position]
                if character not in ' \t\r\n':
                    return character
                self.position += 1
            if self.exhausted:
                return ''
            self.more()

    def expect(self, character):
        if self.peek() != character:
            raise ValueError('Invalid audit JSON delimiter')
        self.position += 1

    def value(self):
        self.peek()
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buffer, self.position)
            except json.JSONDecodeError:
                if self.exhausted:
                    raise
                self.more()
                continue
            # A number at the buffer boundary might continue in the next block.
            if end == len(self.buffer) and not self.exhausted:
                self.more()
                continue
            self.position = end
            return value

    def keys(self):
        self.expect('{')
        if self.peek() == '}':
            self.position += 1
            return
        while True:
            key = self.value()
            if not isinstance(key, str):
                raise ValueError('Invalid audit record key')
            self.expect(':')
            yield key
            if self.peek() == '}':
                self.position += 1
                return
            self.expect(',')


def entries(path, *, fixture_date=None):
    """Stream complete records through the native JSON decoder and verify all chunks."""
    if fixture_date is not None:
        bounded = bounded_date_entries(path, fixture_date)
        if bounded is not None:
            yield from bounded
            return
    with open_verified_json(path) as stream:
        text = io.TextIOWrapper(stream, encoding='utf-8')
        try:
            reader = _ObjectReader(text)
            for name in reader.keys():
                if name not in COLLECTIONS:
                    yield None, name, reader.value()
                    continue
                yield name, None, None
                for key in reader.keys():
                    record = reader.value()
                    if not isinstance(record, dict):
                        raise ValueError('Audit record must be an object')
                    if fixture_date is None or kickoff_day(record.get('fixture') or {}) in (None, fixture_date):
                        yield name, key, record
            if reader.peek():
                raise ValueError('Trailing audit data')
        finally:
            text.detach()


class Collection(Mapping):
    def __init__(self, ledger, name):
        self.ledger, self.name = ledger, name

    def __len__(self):
        return self.ledger.db.execute('SELECT count(*) FROM records WHERE collection=?',
                                      (self.name,)).fetchone()[0]

    def __iter__(self):
        return (key for key, in self.ledger.db.execute(
            'SELECT key FROM records WHERE collection=? ORDER BY rowid', (self.name,)))

    def __getitem__(self, key):
        row = self.ledger.db.execute('SELECT value FROM records WHERE collection=? AND key=?',
                                     (self.name, str(key))).fetchone()
        if row is None:
            raise KeyError(key)
        return json.loads(row[0])

    def items(self):
        for key, raw in self.ledger.db.execute(
                'SELECT key,value FROM records WHERE collection=? ORDER BY rowid', (self.name,)):
            yield key, json.loads(raw)

    def values(self):
        return (record for _, record in self.items())


class AuditLedger(Mapping):
    def __init__(self, path=None, progress=lambda message: None):
        self.temp = tempfile.TemporaryDirectory(prefix='arabsniper-ledger-')
        self.db = sqlite3.connect(str(Path(self.temp.name)/'work.sqlite'))
        self.db.execute('PRAGMA journal_mode=OFF')
        self.db.execute('PRAGMA cache_size=-8192')
        self.db.execute('PRAGMA temp_store=FILE')
        self.db.execute('CREATE TABLE records (collection TEXT, key TEXT, fixture_id TEXT, '
                        'day TEXT, value TEXT, UNIQUE(collection,key))')
        self.db.execute('CREATE INDEX fixture_lookup ON records(fixture_id)')
        self.db.execute('CREATE INDEX date_lookup ON records(day)')
        self.metadata, self.collections = {}, []
        self.progress = progress
        try:
            if path is not None and Path(path).exists():
                self.load(path)
        except BaseException:
            self.close()
            raise

    def close(self):
        self.db.close()
        self.temp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def __iter__(self):
        return iter([*self.metadata, *self.collections])

    def __len__(self):
        return len(self.metadata)+len(self.collections)

    def __getitem__(self, name):
        if name in self.collections:
            return Collection(self, name)
        return self.metadata[name]

    def add_collection(self, name):
        if name not in COLLECTIONS:
            raise ValueError('Unknown forecast collection')
        if name not in self.collections:
            self.collections.append(name)

    def put(self, collection, key, record, *, overwrite=True):
        self.add_collection(collection)
        fixture = record.get('fixture') or {}
        query = ('INSERT INTO records VALUES(?,?,?,?,?) ON CONFLICT(collection,key) '
                 'DO UPDATE SET fixture_id=excluded.fixture_id,day=excluded.day,value=excluded.value'
                 if overwrite else 'INSERT OR IGNORE INTO records VALUES(?,?,?,?,?)')
        return self.db.execute(query, (collection, str(key), str(fixture.get('fixture_id')),
                                       kickoff_day(fixture), encoded(record))).rowcount

    def load(self, path):
        count = 0
        self.progress(f'indicizzazione su disco: {Path(path).name}')
        for collection, key, record in entries(path):
            if collection is None:
                self.metadata[key] = record
            elif key is None:
                self.add_collection(collection)
            else:
                self.put(collection, key, record)
                count += 1
                if count % 1000 == 0:
                    self.progress(f'indicizzate {count} osservazioni da {Path(path).name}')
        self.db.commit()
        self.progress(f'indicizzazione completata: {count} osservazioni da {Path(path).name}')

    def records(self, day=None, fixture_id=None):
        sql = 'SELECT collection,key,value FROM records'
        parameters = ()
        if day is not None:
            sql += ' WHERE day=?'; parameters = (str(day),)
        elif fixture_id is not None:
            sql += ' WHERE fixture_id=?'; parameters = (str(fixture_id),)
        for collection, key, raw in self.db.execute(sql+' ORDER BY rowid', parameters):
            yield collection, key, json.loads(raw)

    def fixture_store(self, fixture_id):
        store = dict(self.metadata)
        for collection, key, record in self.records(fixture_id=fixture_id):
            store.setdefault(collection, {})[key] = record
        return store

    def update_store(self, store):
        for name, value in store.items():
            if name in COLLECTIONS:
                self.add_collection(name)
                for key, record in value.items():
                    self.put(name, key, record)
            else:
                self.metadata[name] = value

    def write(self, path, *, day=None):
        """Export one record at a time; pointer is replaced only after all parts."""
        self.db.commit()
        with tempfile.TemporaryFile(mode='w+b') as spool:
            spool.write(b'{')
            first = True
            for name, value in self.metadata.items():
                if not first: spool.write(b',')
                first = False
                spool.write((encoded(name)+':'+encoded(value)).encode())
            for collection in self.collections:
                if not first: spool.write(b',')
                first = False
                spool.write((encoded(collection)+':{').encode())
                first_record = True
                query = 'SELECT key,value FROM records WHERE collection=?'
                if day is None:
                    params = (collection,)
                else:
                    query += ' AND day IS ?'
                    params = (collection, day or None)
                for key, raw in self.db.execute(query+' ORDER BY rowid', params):
                    if not first_record: spool.write(b',')
                    first_record = False
                    spool.write((encoded(key)+':'+raw).encode())
                spool.write(b'}')
            spool.write(b'}')
            publish_spool(path, spool)


def settle_ledger(ledger, output):
    from prematch_audit import settle_predictions
    from v7_archive import FINISHED, VOID, merge_verified_result, rescheduled_result
    # Each fixture is handled once, even when the feed contains duplicates.
    matches = {str(m.get('fixture', {}).get('fixture_id')): m
               for day in output.get('days', []) for m in day.get('matches', [])}
    for fid, match in matches.items():
        fixture = match.get('fixture') or {}
        incoming = fixture.get('result') or (match.get('prediction_audit') or {}).get('result')
        if not incoming:
            continue
        store = ledger.fixture_store(fid)
        if incoming.get('status') in FINISHED | VOID or rescheduled_result(incoming):
            prior = next((result for collection in COLLECTIONS
                          for record in store.get(collection, {}).values()
                          if (result := (record.get('settlement') or {}).get('result') or {}).get('status') in FINISHED
                          and result.get('home_ft') is not None and result.get('away_ft') is not None), {})
            incoming = merge_verified_result(prior, incoming)
            if incoming.get('status') in VOID or rescheduled_result(incoming):
                for collection in COLLECTIONS:
                    for record in store.get(collection, {}).values():
                        record['settlement'] = {'result': incoming, 'outcomes': {}}
                ledger.update_store(store)
                continue
            if None in (incoming.get('home_ft'), incoming.get('away_ft')):
                continue
            match = {**match, 'fixture': {**fixture, 'result': incoming}}
        settle_predictions(store, {'days': [{'matches': [match]}]})
        ledger.update_store(store)


def capture_ledger(ledger, output, capture, as_of):
    ledger.add_collection('fixtures')
    ledger.metadata['updated_at'] = as_of.isoformat()
    for day in output.get('days', []):
        for match in day.get('matches', []):
            fid = str((match.get('fixture') or {}).get('fixture_id'))
            store = ledger.fixture_store(fid)
            capture({'days': [{'matches': [match]}]}, store=store, persist=False, observed_at=as_of)
            ledger.update_store(store)
