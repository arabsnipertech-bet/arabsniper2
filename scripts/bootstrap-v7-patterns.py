"""Build anonymous daily bootstrap counts from the verified V7 Gold export.

Usage: python scripts/bootstrap-v7-patterns.py <workbook.xlsx> <output.json>
Requires openpyxl only when importing a workbook.
"""
import argparse
from collections import defaultdict
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lateral_matrix import market_id, settle_spec
from v7_patterns import POLICY, macro_id, triggered_factors, proposal_key
from v7_probability import finite


def records(sheet):
    values = sheet.values
    header = next(values)
    return [dict(zip(header,row)) for row in values if row and isinstance(row[0],datetime)]


def pair(value):
    m = re.fullmatch(r'(\d+)\s*[–-]\s*(\d+)',str(value))
    return tuple(map(int,m.groups())) if m else (None,None)


def extract(workbook):
    from openpyxl import load_workbook
    book = load_workbook(workbook,read_only=True,data_only=True)
    fixtures = {(r['Data'],str(r['ID partita'])):r for r in records(book['Partite'])}
    snapshots = defaultdict(list)
    for q in records(book['Quote 1X2']):
        snapshots[(q['SHA-256 V7'],q['Bookmaker'],q['Ultima osservazione'],q['Timestamp provider'])].append(q)
    favorites = {}
    for (digest,operator,seen,updated),quotes in snapshots.items():
        if not operator or not updated or not seen or updated > seen:
            continue
        odds = {str(r['Esito 1X2']).lower():r['Ultima osservata'] for r in quotes}
        if set(odds)=={'1','x','2'} and all(finite(v) and v>1 for v in odds.values()):
            favorites[digest] = min(odds['1'],odds['2'])
    candidates = defaultdict(list)
    for r in records(book['Proposte']):
        fid = str(r['ID partita'])
        day = r['Data'].date().isoformat()
        f = fixtures.get((r['Data'],fid)) or {}
        odd, fair_p = r['Quota bookmaker'],r['Prob. fair book']
        digest = r['SHA-256 V7']
        proof = r['Prova risultato']
        if (f.get('Orari per ID partita') != 1 or not f.get('Impronta coincidente')
                or not digest or digest != f.get('SHA-256 Auditor') or digest != f.get('SHA-256 V7')
                or proof != f.get('Prova risultato')
                or proof not in ('Archivio V7', 'Archivio V7 · tracciato precedente', 'Ricevuta V7 verificata') or not r['Bookmaker']
                or not finite(odd) or odd <= 1 or not all(isinstance(t,datetime) for t in
                    (r['Timestamp provider'],r['Ultima osservazione'],r['Analisi'],f['Calcio d’inizio'],f['Rilevato il']))
                or not r['Timestamp provider'] <= r['Ultima osservazione'] <= r['Analisi'] < f['Calcio d’inizio'] < f['Rilevato il']):
            continue
        ft, ht = pair(f['Punteggio 90′']),pair(f['Punteggio PT'])
        spec = json.loads(r['Specifica mercato'])
        score = dict(status=f['Stato risultato'],home_ft=ft[0],away_ft=ft[1],home_ht=ht[0],away_ht=ht[1])
        result = settle_spec(spec,score)
        if result not in ((1,0),(0,1)) or r['Esito Auditor'] != ('Vinta' if result[0] else 'Persa'):
            continue
        rates = {side+'_'+period:f['λ '+team+' '+tag] for side,team in (('home','casa'),('away','ospiti'))
                 for period,tag in (('ht','PT'),('ft','FT'))}
        if not all(finite(v) for v in rates.values()):
            continue
        for side in ('home','away'):
            rates[side+'_st'] = rates[side+'_ft']-rates[side+'_ht']
        margin = 100*(1/(fair_p*odd)-1) if finite(fair_p) and 0<fair_p<1 else None
        factors = triggered_factors(spec,rates,{'margin_pct':margin},favorites.get(digest))
        identifier = '+'.join(f['id'] for f in factors) if len(factors) >= 2 else None
        if identifier:
            candidates[(day,fid,market_id(spec))].append((identifier,int(result[0]),odd))
    days = {}
    proposals = {}
    for (day,fid,market),group in sorted(candidates.items()):
        if len(set(group))!=1:
            continue
        identifier,won,odd=group[0]
        proposals.setdefault(day, {})[proposal_key(day, fid, market)] = [market, macro_id(identifier), won, odd]
        counts=days.setdefault(day,{}).setdefault(market,{}).setdefault(macro_id(identifier),[0,0,0.])
        counts[0]+=1
        counts[1]+=won
        counts[2]=round(counts[2]+odd,8)
    book.close()
    return dict(policy_id=POLICY,source=workbook.name,source_sha256=sha256(workbook.read_bytes()).hexdigest(),
                proposal_dates=sorted(days),days=days,proposals=proposals)


def reconcile_checkpoint():
    """Read a single immutable checkpoint manifest, keeping one date on disk at a time."""
    import os
    from tempfile import TemporaryDirectory
    from datetime import date, timezone
    import ijson
    from audit_storage import open_verified_json
    from gold_storage import client, previous_manifest, restore_subset
    from v7_archive import VERSION
    from v7_learning import clean_pattern_day, clean_pattern_days, summarize_patterns
    from multimarket_model import stamp
    from lateral_matrix import label

    storage, bucket = client(fast_restore=True), os.environ['R2_BUCKET']
    index = previous_manifest(storage, bucket)
    cutoff = datetime.now(timezone.utc)
    proposals, coverage = {}, {}
    kickoffs = defaultdict(set)
    for number in range(10, 30):
        day = date(2026, 11, number).isoformat()
        path = f'auditarchive/prematch_{day}_v7.json'
        coverage[day] = 'missing'
        if path not in index:
            continue
        with TemporaryDirectory() as folder:
            root = Path(folder)
            restore_subset(storage, bucket, root, index, [path], fast_restore=True)
            for field, expected in [('date', day), ('version', VERSION)]:
                with open_verified_json(root/path) as stream:
                    if next(ijson.items(stream, field), None) != expected:
                        raise ValueError(f'Archive {day}: invalid {field}')
            picks = {}
            with open_verified_json(root/path) as stream:
                for fid, fixture in ijson.kvitems(stream, 'fixtures', use_float=True):
                    start, captured, observed = (stamp(fixture.get(k)) for k in
                                                ('kickoff', 'captured_at', 'observed_at'))
                    if captured and start and observed and captured < start < observed <= cutoff:
                        kickoffs[fid].add(start)
                    picks.update(clean_pattern_day({'date':day, 'fixtures':{fid:fixture}}, cutoff))
            proposals[day] = picks
            coverage[day] = len(picks)
    conflicts = {fid for fid, starts in kickoffs.items() if len(starts) > 1}
    days = clean_pattern_days(proposals, conflicts)
    summary = summarize_patterns(days, date(2026, 11, 30))
    for day, checked in coverage.items():
        count = sum(v[0] for group in days.get(day, {}).values() for v in group.values())
        print('DAY', day, 'private', checked, 'deduplicated', count, flush=True)
    for market, group in summary.items():
        for identifier, row in group.items():
            n, gap = row['pattern_sample_n'], row['pattern_hit_margin_pp']
            if n >= 20 and gap >= 4:
                print('MATURE', label(json.loads(market)), identifier, json.dumps(row, sort_keys=True))
    missing = [d for d,v in coverage.items() if v == 'missing']
    print('MISSING', missing, 'GROUPS', sum(map(len, summary.values())), flush=True)


if __name__=='__main__' and sys.argv[1:] == ['--reconcile-checkpoint']:
    reconcile_checkpoint()
elif __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('workbook',type=Path)
    parser.add_argument('output',type=Path)
    args=parser.parse_args()
    data=extract(args.workbook)
    args.output.write_text(json.dumps(data,sort_keys=True,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')
