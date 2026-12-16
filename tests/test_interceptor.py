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
if __name__=='__main__':unittest.main()
