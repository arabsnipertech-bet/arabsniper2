import sys,pathlib,unittest
sys.path.insert(0,str(pathlib.Path(__file__).parents[1]/'src'))
import interceptor as I
def spec(k,p,s,l=None):return {'kind':k,'period':p,'side':s,'line':l}
class T(unittest.TestCase):
 def test_bands(self):
  self.assertEqual(I.score_candidate(spec('total','ht','over',1.5),2.5,.35,.42)['level'],'intercettata')
  self.assertEqual(I.score_candidate(spec('btts','ht','yes'),4.5,.2,.27)['level'],'osservata')
  self.assertEqual(I.score_candidate(spec('btts','ht','yes'),4.5,.2,.27,steam=True)['level'],'forte')
  self.assertEqual(I.score_candidate(spec('result','ft','2'),3.5,.25,.32,steam=True)['score'],2)
  self.assertEqual(I.score_candidate(spec('total','ht','over',2.5),3.5,.25,.32)['level'],'osservata')
 def test_trap(self):
  c=I.score_candidate(spec('total','ht','over',1.5),2.5,.4,.43)
  self.assertEqual(c['score'],-1.5)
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
  self.assertIn('statistica sotto il fair',r['no_bet_reason'])
 def test_alternatives_fill_below_observed(self):
  pick=I.score_candidate(spec('total','ft','over',3.5),3.4,.25,.32,margin_pct=7)
  weak=I.score_candidate(spec('total','ht','over',1.5),2.8,.3,.28,margin_pct=7)
  r=I.intercept([pick,weak])
  self.assertEqual(len(r['alternatives']),1)
  self.assertEqual(r['alternatives'][0]['display_level'],'osservata')
if __name__=='__main__':unittest.main()
