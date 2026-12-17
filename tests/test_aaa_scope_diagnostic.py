import unittest
from gold_competitions import SCOPE_ID, browser_data, profile
class Diagnostic(unittest.TestCase):
    def test_print_scope(self):
        cases=[('Belgium','Pro League'),('Germany','3. Liga'),('England','National League'),('China','League Two'),('Cyprus','First Division'),('Japan','J3 League')]
        print('::notice::SCOPE '+SCOPE_ID+' '+repr([(c,n,profile({'country':c,'name':n})) for c,n in cases])+' retired='+repr(sorted(browser_data()['retired'].keys())))
        self.assertTrue(True)
