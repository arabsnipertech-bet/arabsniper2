import json,re,tempfile,statistics
from pathlib import Path
from datetime import datetime
from collections import defaultdict,Counter
import ijson,boto3
from gold_storage import previous_manifest,restore_subset
from audit_storage import open_verified_json
from lateral_matrix import settle_spec
from gold_history import historical_score
db=boto3.client('s3',endpoint_url='https://dfdb02b4139b31c0ab4456a50eb371a2.r2.cloudflarestorage.com',region_name='auto')
bucket='arabsniper-gold'
idx=previous_manifest(db,bucket)
roles=['high_odds_shot','most_probable','recommended_alternative']
groups=defaultdict(list); seen=set(); dates=[]; count=Counter()
def process(fid,day,tri,result,at,ko,markets):
    if not at or not ko or datetime.fromisoformat(at)>=datetime.fromisoformat(ko) or fid in seen:return
    picks=[]
    for role in roles:
        pick=tri.get(role) or {}; key=pick.get('market_id'); odd=pick.get('odd')
        if not key or not odd or odd<=1:picks.append(None);continue
        spec=json.loads(key); w=settle_spec(spec,result)
        picks.append(None if w is None else (odd,w[0]*(odd-1)-w[1],spec,pick.get('probability')))
    if not picks[0]:return
    seen.add(fid);odd,profit,s,p=picks[0]
    target=s['kind']=='result' and s['period']=='ft' and s['side'] in ('1','2') and odd>4
    for role,rec in zip(roles,picks):
        if rec:groups['all '+role].append(rec)
    if not target:return
    count[day]+=1
    groups['today' if day=='2026-11-28' else 'prior'].append(picks[0])
    if p is not None:groups['P recorded'].append(picks[0])
    groups['all target'].append(picks[0]);groups['side '+s['side']].append(picks[0])
    if all(picks):
        for role,rec in zip(roles,picks):groups['paired '+role].append(rec)
    if markets:
        opp=[r.get('odd') for k,r in markets.items() if (sp:=json.loads(k))['kind']=='result' and sp['period']=='ft' and sp['side'] in ('1','2') and sp['side']!=s['side'] and r.get('odd')]
        if opp and opp[0]<odd:
            rec=picks[0]
            groups['verified opposite'].append(rec)
            row=markets.get(tri[roles[0]]['market_id']) or {}
            mv=(row.get('features') or {}).get('net_delta_pct')
            groups['move '+('unknown' if mv is None else 'up' if mv>0 else 'down' if mv<0 else 'flat')].append(rec)
            ev=row.get('ev');support=row.get('supported')
            groups['EV '+('unknown' if ev is None else 'positive' if ev>0 else 'nonpositive')].append(rec)
            groups['stats '+str(support)].append(rec)
            groups['confirmed '+str(not bool(tri[roles[0]].get('study_only')))].append(rec)
def board(prefix):
    with db.get_object(Bucket=bucket,Key='arab_quote_day1.json')['Body'] as body:
        for m in ijson.items(body,prefix+'.item',use_float=True):
            f=m.get('fixture') or {}; v=((m.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
            result=f.get('result') or {}
            if result.get('status') not in ('FT','AET','PEN'):result=historical_score(f.get('live') or {}) or {}
            if v.get('triad'):process(str(f.get('fixture_id')),str(f.get('kickoff'))[:10],v['triad'],result,v.get('captured_at'),v.get('kickoff'),v.get('markets'))
for pre in ('current_day_archive.matches','matches','previous_day.matches'):board(pre)
for path in sorted(idx,reverse=True):
    mt=re.fullmatch(r'auditarchive/prematch_(2026-11-\d\d)_v7.json',path)
    if not mt:continue
    day=mt[1];dates.append(day)
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);restore_subset(db,bucket,root,idx,[path])
        with open_verified_json(root/path) as fp:
            for fid,f in ijson.kvitems(fp,'fixtures',use_float=True):
                if f.get('status')=='settled':process(fid,day,f.get('triad') or {},f.get('result') or {},f.get('captured_at'),f.get('kickoff'),{})
print('DATES',dates,'HITS',dict(count))
for tag,ls in groups.items():
    n=len(ls);net=sum(x[1] for x in ls)
    print('GROUP',tag,n,'wins',sum(x[1]>0 for x in ls),'net',round(net,3),'meanprice',round(statistics.mean(x[0] for x in ls),2),'without_best',round(net-max(x[1] for x in ls),2),'expected_wins',round(sum(x[3] or 0 for x in ls),2),'known_p',sum(x[3]!=None for x in ls))
