import io
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src'))
from gold_live_watch import proximity_watch
from proximity_import import ingest
from v7_probability import stamp
from v7_ranked import POLICY


class ProximityTest(unittest.TestCase):
    def test_watch_uses_published_contract_and_freezes_at_kickoff(self):
        ko = '2026-12-16T13:00:00Z'
        f = dict(fixture_id=42, kickoff=ko, status_short='NS')
        key = json.dumps(dict(kind='result', side='1', period='ft'))
        pick = dict(tier='GOLD', market_id=key, probability=.58, quote=dict(bookmaker_id=8, bet_id=1))
        v = dict(fixture_id=42, kickoff=ko, status='published', ranked_policy=POLICY, triad=dict(most_probable=pick))
        m = dict(fixture=f, multimarket=dict(matrix=dict(v7=v)))
        watch = proximity_watch([m], stamp('2026-12-16T12:15:00Z'))
        self.assertTrue(watch['42']['priority'])
        self.assertEqual(watch['42']['prices'][0]['book'], '8')
        self.assertEqual(proximity_watch([m], stamp(ko)), {})

    def test_real_matrix_replay_once(self):
        ko = '2026-12-16T13:00:00Z'
        at = '2026-12-16T12:00:00Z'
        start = int(stamp(ko).timestamp()*1000)
        f = dict(fixture_id=42, kickoff=ko)
        bet = dict(id=1, name='Match Winner', values=[dict(value=v,odd=o) for v,o in zip(['Home','Draw','Away'],['2','3.5','4'])])
        row = dict(fixture=dict(id=42,date=ko),update=at,bookmakers=[dict(id=8,name='Bet365',bets=[bet])])
        data = dict(id='42',ko=start,slot=60,at=int(stamp(at).timestamp()*1000),response=[row])
        source = Mock()
        source.list_objects_v2.return_value = dict(Contents=[dict(Key=f'prematch/42/{start}/60.json')])
        source.get_object.side_effect = lambda **kw: dict(Body=io.StringIO(json.dumps(data)))
        state = {}
        for _ in range(2):
            ingest(state,f,'2026-12-16T12:01:00Z',source)
        groups = state['matrix_quotes']['42']['groups']
        self.assertTrue(groups)
        self.assertEqual(max(map(len,groups.values())),1)
