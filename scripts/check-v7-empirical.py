"""Replay sealed private boards, with no remote writes or football provider calls."""
from collections import Counter
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from audit_storage import read_store
from gold_explorer import project_match
from gold_storage import client, previous_manifest, restore_subset
from matrix_pipeline import build_board, selection_export
from refresh_opportunities import selection_coverage
from multimarket_model import stamp
from v7_archive import valid_snapshot
from v7_decision import capture, compatible, GG, GOAL, STRICT_FIRST, STRICT_RESERVE
from v7_triad import in_band
from v7_patterns import active


class Reader:
    def __init__(self):
        self.storage = client(fast_restore=True)

    def get_object(self, *, Bucket, Key):
        if Bucket != 'arabsniper-gold' or not (Key=='state/current.json' or Key.startswith('state/objects/')):
            raise ValueError('Unrecognized read')
        return self.storage.get_object(Bucket=Bucket,Key=Key)


def strict_counts(snap, counts):
    """Validate the sealed sample independently of the election ordering."""
    rates=snap['rates']
    used=[]
    for role in ('most_probable','recommended_alternative','high_odds_shot'):
        pick=snap['triad'][role]
        row=snap['markets'][pick['market_id']]
        event=row.get('price_upgrade_control_market') or pick['market_id']
        spec=json.loads(event)
        assert event in STRICT_FIRST[role]+STRICT_RESERVE[role] and event not in used
        assert not (spec['period']=='sh' and spec['side'] in ('under','no'))
        assert spec['kind']!='result' or spec['side']!='x'
        if used:
            first=json.loads(used[0])
            assert not (first['side']=='under' and spec['side']=='over' and first['period']==spec['period'])
        assert compatible(event,*used)
        target={'recommended_alternative':GOAL['over15_ht'],'high_odds_shot':GG}.get(role)
        if target:
            tag='over15_pt' if role=='recommended_alternative' else 'gg_pt'
            candidate=snap['markets'].get(target) or {}
            odd=candidate.get('odd')
            admissible=(target not in used and isinstance(odd,(float,int)) and in_band(role,odd)
                        and compatible(target,*used))
            if role=='recommended_alternative':
                admissible=admissible and rates['home_ht']+rates['away_ht']>=1.25 and not (
                    json.loads(used[0])['side']=='under' and json.loads(used[0])['period']=='ht')
            else:
                admissible=admissible and candidate.get('calibrated',0)>=.20
            counts[tag+'_eligible']+=int(admissible)
            counts[tag+'_selected_eligible']+=int(admissible and event==target and pick.get('odd') is not None)
            counts[tag+'_selected_book']+=int(event==target and pick.get('odd') is not None)
        used.append(event)
    counts['fixtures']+=1


def verify(match, saved):
    meta, model = match['fixture'],match['multimarket']
    at = saved['captured_at']
    snapshot = capture(model,meta,at,commitments={})
    assert snapshot and valid_snapshot(snapshot,meta,at)
    model['matrix']['v7'] = snapshot
    triad = snapshot['triad']
    assert set(triad)=={'most_probable','recommended_alternative','high_odds_shot'}
    spec = json.loads(triad['most_probable']['market_id'])
    assert not (spec['period']=='sh' and (spec['side']=='under'
                or spec['kind']=='btts' and spec['side']=='no'))
    rows = [r for r in project_match(match,stamp(at)) if r['roles']]
    assert len(rows)==3
    for row in rows:
        role, = row['roles']
        pick = triad[role]
        why = pick['choice_explanation']
        assert row['choice_explanation']==why and 2<=len(why['factors_triggered'])<=3
        assert why['certification']['tier']==pick['tier'] and why['mathematics_market']['p_cal']==pick['probability']
    # Exercise the same component functions called by both actual page entry points.
    subprocess.run(['node','-e',NODE],cwd=ROOT,input=json.dumps(dict(match=match,rows=rows,at=at)),
                   text=True,encoding='utf8',check=True)
    return rows


NODE = """
const fs=require('node:fs'),assert=require('node:assert/strict');
const {match,rows,at}=JSON.parse(fs.readFileSync(0,'utf8'));
const gold=require('./web/lateral-matrix.js'), explorer=require('./web/gold-explorer-qualification.js');
const now=Date.parse(at), Clock=Date; global.Date=class extends Clock{
 constructor(...args){super(...(args.length?args:[now]));} static now(){return now;}};
const html=gold.triadPanel(gold.publishedView(match,now),false,match);
assert.equal((html.match(/class="v7-choice-explanation"/g)||[]).length,3);
for(const row of rows){
 const content=explorer.render(row,{tier:row.tier});
 for(const field of ['Fattori in confluenza','Matematica e mercato','P stat','P fair','P V7','Aggio','OCI']){
  assert.ok(content.includes(field)&&html.includes(field),field);
 }
 for(const f of row.choice_explanation.factors_triggered) assert.ok(content.includes(f.label)&&html.includes(f.label));
}
"""


def main():
    storage = Reader()
    index = previous_manifest(storage,'arabsniper-gold')
    levels, roles, bases, dates = Counter(), Counter(), Counter(), set()
    seen = set()
    today_counts = Counter()
    browser_sample = None
    published_fixtures = 0
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for i in range(1,6):
            key = f'data/arab_quote_day{i}.json'
            if key not in index:
                continue
            restore_subset(storage,'arabsniper-gold',root,index,[key],fast_restore=True)
            board = read_store(root/key,{})
            for source in board.get('matches',[]):
                match=deepcopy(source)
                meta=match.get('fixture') or {}
                saved=(((match.get('multimarket') or {}).get('matrix') or {}).get('v7') or {})
                captured=saved.get('captured_at')
                if (not active(captured) or not valid_snapshot(saved,meta,captured) or meta.get('result')
                        or meta.get('status_short') not in ('NS','TBD') or saved['fixture_id'] in seen):
                    continue
                if published_fixtures == 0:
                    day = {**board,'matches':[deepcopy(source)]}
                    build_board(day,captured)
                    coverage = selection_coverage(day,captured)['counts']
                    assert coverage['fixtures']==1 and not any(v for k,v in coverage.items() if k.endswith('_empty'))
                    published, = day['matches']
                    assert day['matrix_summary']['opportunity_policy']==published['multimarket']['matrix']['v7']['qualification_policy']
                    assert len(published['display']['ranked_choices'])==3
                    selection_export(day,captured)
                    published_fixtures += 1
                rows=verify(match,saved)
                if i==1:
                    strict_counts(match['multimarket']['matrix']['v7'],today_counts)
                if browser_sample is None or (not browser_sample['has_estimate'] and any(
                        r['choice_explanation']['price_basis']=='model_fair' for r in rows)):
                    browser_sample = dict(match=match,rows=rows,at=captured,has_estimate=any(
                        r['choice_explanation']['price_basis']=='model_fair' for r in rows))
                seen.add(saved['fixture_id'])
                dates.add(board['date'])
                for r in rows:
                    levels[r['tier']]+=1
                    roles.update(r['roles'])
                    bases[r['choice_explanation']['price_basis']]+=1
                if len(seen)>=24 and i>1:
                    break
            if len(seen)>=24 and i>1:
                break
    assert today_counts['fixtures'], 'No real sealed fixture today'
    print('V7_STRICT_TODAY '+json.dumps(today_counts),flush=True)
    assert seen,'No sealed prematch board at or after activation'
    if os.environ.get('RUNNER_TEMP'):
        sample = Path(os.environ['RUNNER_TEMP'])/'v7-real-ui.json'
        with sample.open('w',encoding='utf8') as stream:
            sample.chmod(0o600)
            json.dump(browser_sample,stream)
    print('V7_EMPIRICAL_VERIFIED '+json.dumps(dict(fixtures=len(seen),slots=sum(roles.values()),
          dates=sorted(dates),tiers=levels,roles=roles,price_basis=bases,empty=0,under_st_primary=0,
          checked_views=['gold','explorer'],full_board_exports=published_fixtures,remote_writes=0,football_requests=0)),flush=True)


if __name__=='__main__':
    main()
