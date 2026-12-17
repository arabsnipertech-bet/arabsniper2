import unittest
from gold_competitions import SCOPE_ID, profile

def allowed(country, name):
    return profile({'country': country, 'name': name})['allowed']

class WhitelistCleanupBlockA(unittest.TestCase):
    def test_scope_version(self):
        self.assertEqual(SCOPE_ID, 'gold-senior-whitelist-v2.4')
    def test_block_a_open(self):
        for c, n in [('Belgium','Pro League'),('Belgium','Challenger Pro League'),
                     ('Germany','3. Liga'),('England','National League'),('Hungary','NB I'),
                     ('Israel','Premier League'),('Qatar','Stars League'),('Slovenia','PrvaLiga'),
                     ('Wales','Cymru Premier'),('Cyprus','First Division')]:
            self.assertTrue(allowed(c, n), (c, n))
    def test_block_b_closed_until_quote_probe(self):
        for c, n in [('New Zealand','National League'),('Hong Kong','Premier League'),
                     ('Cambodia','Premier League'),('India','Indian Super League'),
                     ('Panama','LPF'),('Honduras','Liga Nacional'),('Costa Rica','Primera Division')]:
            self.assertFalse(allowed(c, n), (c, n))
    def test_only_first_and_first_two_rules(self):
        for c, n in [('Mexico','Liga MX'),('Uruguay','Primera Division'),('Paraguay','Division Profesional'),
                     ('Bolivia','Primera Division'),('Venezuela','Primera Division'),('China','Super League'),
                     ('Serbia','Super Liga'),('Chile','Primera B'),('Argentina','Primera Nacional'),
                     ('Colombia','Primera B'),('Peru','Liga 2'),('South Korea','K League 2'),
                     ('Ireland','First Division'),('USA','USL Championship')]:
            self.assertTrue(allowed(c, n), (c, n))
        for c, n in [('Mexico','Liga de Expansion MX'),('Uruguay','Segunda Division'),
                     ('Paraguay','Division Intermedia'),('Bolivia','Nacional B'),
                     ('Venezuela','Segunda Division'),('China','League One'),('Serbia','Prva Liga'),
                     ('Chile','Segunda Division'),('Argentina','Primera B Metropolitana'),
                     ('Colombia','Primera C'),('Peru','Liga 3'),('South Korea','K3 League'),
                     ('USA','MLS Next Pro')]:
            self.assertFalse(allowed(c, n), (c, n))
    def test_kept_scales_and_weak_seconds_out(self):
        for c, n in [('Japan','J1 League'),('Japan','J2 League'),('Japan','J3 League'),
                     ('Japan','J-League Cup'),('Brazil','Serie C'),('England','League One'),
                     ('England','League Two'),('Italy','Serie C'),('Australia','Victoria NPL'),
                     ('Finland','Ykkosliiga'),('Bulgaria','Second League'),('Poland','I Liga'),
                     ('Croatia','First NL'),('Romania','Liga II'),('Czech Republic','FNL')]:
            self.assertTrue(allowed(c, n), (c, n))
        for c, n in [('Azerbaijan','Birinci Dasta'),('Kazakhstan','1. Division'),
                     ('Northern Ireland','Championship')]:
            self.assertFalse(allowed(c, n), (c, n))
    def test_cups_major_only(self):
        for c, n in [('England','FA Cup'),('England','League Cup'),('Italy','Coppa Italia'),
                     ('Germany','DFB Pokal'),('Spain','Copa del Rey'),('France','Coupe de France'),
                     ('Scotland','League Cup'),('Belgium','Belgian Cup')]:
            self.assertTrue(allowed(c, n), (c, n))
        for c, n in [('Italy','Super Cup'),('England','Community Shield'),('Finland','League Cup'),
                     ('Portugal','Taca da Liga'),('Azerbaijan','Cup'),('China','FA Cup')]:
            self.assertFalse(allowed(c, n), (c, n))

if __name__ == '__main__':
    unittest.main()
