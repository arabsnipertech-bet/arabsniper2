import sys, unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'src'))
import interceptor
from odds_collection import PRIMARY_MARKETS, adaptive_cooldown, scheduled_odds
from near_kickoff_quotes import needs_refresh

NOW='2026-10-26T18:00:00+00:00'; START='2026-10-26T20:00:00+00:00'
META={'fixture_id':100,'kickoff':START,'league_id':101,'season':2026,'status_short':'NS',
      'match':'A vs B','competition_tier':'senior_division_2'}

def bet(bid, values):
    names={1:'Match Winner',5:'Goals Over/Under',6:'Goals Over/Under First Half',34:'Both Teams Score - First Half'}
    return {'id':bid,'name':names[bid],'values':[{'value':v,'odd':o} for v,o in values]}
def payload(bets):
    return {'collection':{'complete':True},'response':[{'fixture':{'id':100,'date':START},
        'update':NOW,'bookmakers':[{'id':1,'name':'Book','bets':bets}]}]}
WINNER=bet(1,[('Home',2.1),('Draw',3.2),('Away',3.5)])
OVER25=bet(5,[('Over 2.5',1.9),('Under 2.5',1.9)])

class PrimaryRecovery(unittest.TestCase):
    def test_primary_set_is_bruno_markets_plus_context(self):
        self.assertEqual(PRIMARY_MARKETS,
            {'over15_ht','over25_ht','over35_ft','gg_ht','1x2_ft','over25_ft'})

    def test_missing_gg_triggers_direct_recovery_despite_1x2_and_over25(self):
        client=Mock(prefetched_odds={}); client.odds_enricher.allowed.return_value=False
        direct=payload([bet(34,[('Yes',4.5),('No',1.2)])])
        client.get.side_effect=[payload([WINNER,OVER25]), direct]
        report=scheduled_odds(client,[META],'2026-10-26',lambda:NOW)
        self.assertEqual(client.get.call_args_list[1].args[1],{'fixture':100})
        self.assertEqual(report['complete_gg_ht'],1)
        self.assertIn('100',client.prefetched_odds)

    def test_failed_recovery_retains_partial_fixture(self):
        client=Mock(prefetched_odds={}); client.odds_enricher.allowed.return_value=False
        client.get.side_effect=[payload([WINNER,OVER25]), None]
        report=scheduled_odds(client,[META],'2026-10-26',lambda:NOW)
        self.assertIn('100',client.prefetched_odds)  # never dropped
        self.assertTrue(client.prefetched_odds['100']['response'])
        self.assertEqual(report['retained_partial_fixtures'],1)
        self.assertEqual(report['fixture_errors'],1)

    def test_primary_cooldown_not_penalised_for_secondary_league(self):
        meta=dict(META,kickoff='2026-10-27T20:00:00+00:00')
        self.assertEqual(adaptive_cooldown(meta,'btts','ht',NOW),3600)
        self.assertEqual(adaptive_cooldown(meta,'total','sh',NOW),28800)

    def test_near_kickoff_missing_primary_without_history(self):
        self.assertTrue(needs_refresh(payload([WINNER,OVER25]),{},META,NOW))

    def test_no_bet_reason_names_missing_primary_and_retention(self):
        result=interceptor.intercept([],['GG PT','Over 1,5 PT'])
        self.assertEqual(result['level'],'no_bet')
        self.assertIn('quota primaria mancante',result['no_bet_reason'])
        self.assertIn('partita mantenuta in lettura',result['no_bet_reason'])

if __name__=='__main__': unittest.main()
