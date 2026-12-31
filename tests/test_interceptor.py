import sys,pathlib,unittest
sys.path.insert(0,str(pathlib.Path(__file__).parents[1]/'src'))
import interceptor as I
def spec(k,p,s,l=None):return {'kind':k,'period':p,'side':s,'line':l}
class T(unittest.TestCase):
 def test_bands(self):
  # V5: Campo above fair is not a PT proof.
  self.assertEqual(I.score_candidate(spec('total','ht','over',1.5),2.5,.35,.42)['level'],'no_bet')
  self.assertEqual(I.score_candidate(spec('btts','ht','yes'),4.5,.2,.27)['level'],'no_bet')
  # Steam is support only: GG PT needs price/movement too for Forte.
  self.assertEqual(I.score_candidate(spec('btts','ht','yes'),4.5,.2,.27,steam=True)['level'],'osservata')
  self.assertEqual(I.score_candidate(spec('btts','ht','yes'),4.5,.22,.27,margin_pct=4,movement_pp=.6,steam=True)['level'],'forte')
  self.assertEqual(I.score_candidate(spec('result','ft','2'),3.5,.25,.32,steam=True)['score'],1.5)
  self.assertEqual(I.score_candidate(spec('total','ht','over',2.5),3.5,.25,.32)['level'],'no_bet')
 def test_audit_20261217_false_forti_demoted(self):
  # Ajax: steam ignored, Campo strongly contrary.
  ajax=I.score_candidate(spec('total','ht','over',1.5),2.30,.44,.222,margin_pct=5.21,movement_pp=1.78,steam=True)
  self.assertEqual(ajax['level'],'no_bet');self.assertFalse(ajax['shadow']['steam_support'])
  # Gent/Craiova: extreme Campo + movement = Osservata/Intercettata, not Forte.
  gent=I.score_candidate(spec('result','ft','2'),4.46,.20,.367,margin_pct=3.7,movement_pp=1.58)
  craiova=I.score_candidate(spec('total','ht','over',1.5),2.90,.329,.460,margin_pct=4.91,movement_pp=1.56)
  self.assertEqual((gent['level'],craiova['level']),('osservata','intercettata'))
  # Lugano: Campo forte alone = Osservata under V4 double validation.
  lugano=I.score_candidate(spec('result','ft','2'),3.10,.29,.378,margin_pct=4.8,movement_pp=.11)
  self.assertEqual(lugano['level'],'osservata')
  self.assertIn('manca doppia validazione 2 FT',lugano['reason'])
  # PT price + movement without volatility is Intercettata, not Forte.
  good=I.score_candidate(spec('total','ht','over',1.5),2.4,.40,.47,margin_pct=4,movement_pp=.6)
  self.assertEqual(good['level'],'intercettata');self.assertFalse(good['shadow']['forte_gate'])
 def test_balance_v2_thresholds_and_ranking(self):
  # Forte opens at 2.5 only through two-family + real-market gates.
  gated=I.score_candidate(spec('total','ht','over',1.5),2.4,.40,.47,margin_pct=4)
  self.assertEqual((gated['score'],gated['level']),(1,'osservata'))
  # Extreme Campo at 2.5 without movement stays out of Forte.
  extreme=I.score_candidate(spec('total','ht','over',1.5),2.4,.40,.51,margin_pct=4,steam=True)
  self.assertEqual(extreme['score'],2);self.assertEqual(extreme['level'],'intercettata')
  # Strong-only markets do not become Intercettata at 1.5.
  gg=I.score_candidate(spec('btts','ht','yes'),4.5,.2,.27)
  self.assertEqual((gg['score'],gg['level']),(0,'no_bet'))
  # Secondary Over 2.5 FT is alternative/context unless Forte gated.
  secondary=I.score_candidate(spec('total','ft','over',2.5),2.4,.4,.47,margin_pct=7)
  primary=I.score_candidate(spec('total','ht','over',1.5),2.4,.4,.41,margin_pct=4,movement_pp=.6)
  r=I.intercept([secondary,primary])
  self.assertEqual(r['pick']['market'],'over15_ht')
  self.assertEqual(r['alternatives'][0]['market'],'over25_ft')
  r=I.intercept([secondary])
  self.assertEqual(r['level'],'no_bet');self.assertEqual(r['alternatives'][0]['market'],'over25_ft')
  # Secondary Over 2.5 FT at ordinary Forte score 2.5 is only observed.
  secondary25=I.score_candidate(spec('total','ft','over',2.5),2.15,.45,.52,margin_pct=3)
  self.assertEqual((secondary25['score'],secondary25['level']),(2.5,'osservata'))
 def test_trap(self):
  c=I.score_candidate(spec('total','ht','over',1.5),2.5,.4,.43)
  self.assertEqual(c['score'],0)
  r=I.intercept([c,I.score_candidate(spec('total','ft','over',3.5),3.4,.25,.32)])
  self.assertEqual(r['pick']['market'],'over35_ft')
 def test_price_support_not_automatic(self):
  # fair*odd=.96, margin 4%, no strong rise: +1 only, observed alone.
  c=I.score_candidate(spec('total','ht','over',1.5),2.4,.4,.38,margin_pct=4,movement_pp=0)
  self.assertEqual((c['score'],c['level']),(1,'osservata'))
  self.assertIn('Prezzo vicino al fair, aggio basso',c['proofs'])
  # Same price plus Campo above fair and true movement validates.
  c=I.score_candidate(spec('total','ht','over',1.5),2.4,.4,.41,margin_pct=4,movement_pp=.6)
  self.assertEqual(c['level'],'intercettata')
  # High margin or a risen quote removes the price support.
  self.assertFalse(I.score_candidate(spec('total','ht','over',1.5),2.4,.4,.38,margin_pct=6,movement_pp=0)['price_support'])
  self.assertFalse(I.score_candidate(spec('total','ht','over',1.5),2.4,.4,.38,margin_pct=4,movement_pp=-.3)['price_support'])
 def test_alternatives_always_and_no_bet_reason_best(self):
  weak=I.score_candidate(spec('total','ht','over',1.5),2.8,.3,.28,margin_pct=7,movement_pp=0)
  best=I.score_candidate(spec('total','ht','over',2.5),5.5,.16,.15,margin_pct=7.47,movement_pp=0)
  gg=I.score_candidate(spec('btts','ht','yes'),4.5,.2,.19,margin_pct=7,movement_pp=0)
  r=I.intercept([weak,best,gg])
  self.assertEqual(r['level'],'no_bet')
  self.assertEqual(len(r['alternatives']),2)
  self.assertTrue(all(a['display_level']=='osservata' and not a['validated'] for a in r['alternatives']))
  self.assertIn('miglior primario',r['no_bet_reason'])
  self.assertIn('PT Volatilità',r['no_bet_reason'])
 def test_alternatives_fill_below_observed(self):
  pick=I.score_candidate(spec('total','ft','over',3.5),3.4,.25,.32,margin_pct=7)
  weak=I.score_candidate(spec('total','ht','over',1.5),2.8,.3,.28,margin_pct=7)
  r=I.intercept([pick,weak])
  self.assertEqual(len(r['alternatives']),1)
  self.assertEqual(r['alternatives'][0]['display_level'],'osservata')
 def test_away_ft_double_validation_v4(self):
  away=spec('result','ft','2')
  # Campo forte alone (1.5) and price+extreme Campo stay Osservata.
  self.assertEqual(I.score_candidate(away,3.5,.25,.32)['level'],'osservata')
  extreme=I.score_candidate(away,3.5,.28,.40,margin_pct=3,movement_pp=.6)
  self.assertEqual((extreme['score'],extreme['level']),(2,'osservata'))
  # Campo forte + movement = score 2, two families, market real: Intercettata.
  gated=I.score_candidate(away,3.5,.25,.32,margin_pct=7,movement_pp=.6)
  self.assertEqual((gated['score'],gated['level']),(2,'intercettata'))
  self.assertTrue(gated['shadow']['away_gate'])
  # Forte unchanged: Campo forte + price = 2.5 gated Forte.
  forte=I.score_candidate(away,3.25,.30,.396,margin_pct=1.53)
  self.assertEqual((forte['score'],forte['level']),(2.5,'forte'))
  # V8: a weak Osservata is never the pick inside the three selections;
  # it stays a labelled alternative under a motivated NO BET.
  demoted=I.score_candidate(away,4.28,.22,.32,margin_pct=7)
  primary=I.score_candidate(spec('total','ht','over',1.5),2.4,.40,.38,margin_pct=4)
  self.assertEqual(primary['score'],1)
  r=I.intercept([demoted,primary])
  self.assertEqual((r['level'],r['pick']),('no_bet',None))
  self.assertEqual([a['market'] for a in r['alternatives']],['over15_ht','away_ft'])
  self.assertTrue(all(a['display_level']=='osservata' and not a['validated'] for a in r['alternatives']))
  weak=I.score_candidate(spec('total','ht','over',1.5),2.8,.3,.28,margin_pct=7)
  r=I.intercept([demoted,weak])
  self.assertEqual((r['level'],r['pick']),('no_bet',None))
  self.assertEqual(r['alternatives'][0]['market'],'away_ft')
 def test_pt_volatility_v6_normal_lambda(self):
  profiles={side:{'for_ht':{'sample':6,'drought':1,'peak_reduction':.2,'frequency':.5}} for side in ('home','away')}
  ctx=I.pt_volatility_context(profiles,1.29)  # Bristol normal lambda; without-peak was 0.33
  strong=I.score_candidate(spec('total','ht','over',1.5),2.54,.39,.36,margin_pct=4,pt_context=ctx)
  self.assertEqual((strong['score'],strong['level']),(3,'forte'))
  self.assertEqual(strong['tags'],['PT Volatilità']);self.assertTrue(strong['pt_volatility']['strong']);self.assertEqual(strong['pt_volatility']['lambda_source'],'statistical_rates_normal')
  for odd,fair,lam in ((2.21,.44,1.29),(2.51,.39,1.17),(2.34,.41,1.33)):  # Bristol, V-varen, Bournemouth
   case=I.score_candidate(spec('total','ht','over',1.5),odd,fair,.36,margin_pct=4,pt_context=I.pt_volatility_context(profiles,lam))
   self.assertEqual(case['level'],'forte');self.assertTrue(case['pt_volatility']['active'])
  profiles['away']['for_ht']['peak_reduction']=.05
  base=I.score_candidate(spec('total','ht','over',1.5),2.52,.39,.36,margin_pct=7,pt_context=I.pt_volatility_context(profiles,1.05))
  self.assertEqual((base['score'],base['level']),(1.5,'intercettata'))
  gg=I.score_candidate(spec('btts','ht','yes'),4.59,.21,.18,margin_pct=4,pt_context=ctx)
  self.assertEqual(gg['level'],'forte')
  over25=I.score_candidate(spec('total','ht','over',2.5),3.5,.28,.25,margin_pct=4,pt_context=I.pt_volatility_context(profiles,1.25))
  self.assertEqual(over25['level'],'forte')
  low=I.score_candidate(spec('total','ht','over',1.5),2.54,.39,.36,margin_pct=4,pt_context=I.pt_volatility_context(profiles,.8))
  self.assertFalse(low['pt_volatility']['active']);self.assertIn('lambda PT sotto soglia',low['missing_proof'])
  # FT unchanged: Campo forte still proves Over 3.5 FT.
  self.assertEqual(I.score_candidate(spec('total','ft','over',3.5),3.4,.25,.32)['level'],'intercettata')
  r=I.intercept([base,I.score_candidate(spec('total','ft','over',3.5),3.4,.25,.32)])
  self.assertEqual(r['pick']['market'],'over15_ht');self.assertEqual(len(r['candidates']),2)
 def test_v8_gg_over25_intercettata_two_proofs(self):
  profiles={side:{'for_ht':{'sample':6,'drought':1,'peak_reduction':.2,'frequency':.5}} for side in ('home','away')}
  # Real 20/12 shape: GG PT @5.00, fair*odd=.948, margin 5.47, Campo
  # -6pp, both drought + peak but lambda below the old active floor.
  ctx=I.pt_volatility_context(profiles,.7)
  gg=I.score_candidate(spec('btts','ht','yes'),5.0,.1896,.129,margin_pct=5.47,movement_pp=0,pt_context=ctx)
  self.assertEqual((gg['score'],gg['level']),(2.5,'intercettata'))
  self.assertTrue(gg['shadow']['gg_gate']);self.assertFalse(gg['shadow']['forte_gate'])
  self.assertIn('PT Volatilità contesto: Casa digiuno PT 1 gara · Ospite digiuno PT 1 gara · Entrambe hanno già fatto partite con tanti gol',gg['proofs'])
  # Same proofs with Campo strongly contrary (-17pp, the Over 2,5 PT
  # shape blocked in simulation) stay Osservata alternative only.
  blocked=I.score_candidate(spec('total','ht','over',2.5),4.4,.214,.044,margin_pct=6.06,movement_pp=0,pt_context=ctx)
  self.assertEqual(blocked['level'],'osservata');self.assertFalse(blocked['shadow']['gg_gate'])
  self.assertIn('statistica troppo contraria',blocked['missing_proof'])
  # Price + movement alone (both market) does not validate GG PT.
  market_only=I.score_candidate(spec('btts','ht','yes'),5.0,.1896,.15,margin_pct=5.47,movement_pp=.8)
  self.assertEqual(market_only['score'],1.5);self.assertEqual(market_only['level'],'osservata')
  # Movement + PT context validates even at a poor price.
  moved=I.score_candidate(spec('btts','ht','yes'),4.5,.2,.14,margin_pct=7,movement_pp=1.8,pt_context=ctx)
  self.assertEqual((moved['score'],moved['level']),(2,'intercettata'))
  # One proof alone never validates: PT context without price/movement.
  alone=I.score_candidate(spec('btts','ht','yes'),5.0,.18,.12,margin_pct=7.5,movement_pp=0,pt_context=ctx)
  self.assertEqual(alone['level'],'osservata')
  # Over 1,5 PT good price + good movement, no both-drought: Intercettata.
  profiles['away']['for_ht']['drought']=0
  o15=I.score_candidate(spec('total','ht','over',1.5),2.4,.40,.38,margin_pct=4,movement_pp=.6,
                        pt_context=I.pt_volatility_context(profiles,1.0))
  self.assertEqual(o15['level'],'intercettata');self.assertTrue(o15['shadow']['over15_price_movement_gate'])
  self.assertFalse(o15['pt_volatility']['both_drought'])
  # Policy versioned.
  self.assertEqual(I.POLICY,'INTERCEPTOR_PT_INTERCETTATE_20261219_V8')
if __name__=='__main__':unittest.main()
