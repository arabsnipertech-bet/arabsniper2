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
from v7_patterns import POLICY, pattern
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
    closed = {r[0].date().isoformat() for r in book['Riepilogo'].values if len(r)>=8
              and isinstance(r[0],datetime) and r[7]=='Giornata chiusa'}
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
        if (day not in closed or f.get('Orari per ID partita') != 1 or not f.get('Impronta coincidente')
                or not digest or digest != f.get('SHA-256 Auditor') or digest != f.get('SHA-256 V7')
                or not str(r['Prova risultato']).startswith('Archivio V7') or not r['Bookmaker']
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
        identifier,_ = pattern(spec,rates,{'margin_pct':margin},favorites.get(digest))
        if identifier:
            candidates[(day,fid,market_id(spec))].append((identifier,int(result[0]),odd))
    days = {}
    for (day,fid,market),group in sorted(candidates.items()):
        if len(set(group))!=1:
            continue
        identifier,won,odd=group[0]
        counts=days.setdefault(day,{}).setdefault(market,{}).setdefault(identifier,[0,0,0.])
        counts[0]+=1
        counts[1]+=won
        counts[2]=round(counts[2]+odd,8)
    book.close()
    return dict(policy_id=POLICY,source=workbook.name,source_sha256=sha256(workbook.read_bytes()).hexdigest(),
                closed_dates=sorted(closed),days=days)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('workbook',type=Path)
    parser.add_argument('output',type=Path)
    args=parser.parse_args()
    data=extract(args.workbook)
    args.output.write_text(json.dumps(data,sort_keys=True,indent=2,ensure_ascii=False)+'\n',encoding='utf-8')
