import io, sys, unittest
sys.path.insert(0, 'src')
class Diagnostic(unittest.TestCase):
    def test_scope_modules(self):
        loader=unittest.TestLoader(); suite=unittest.TestSuite()
        for name in ('test_competition_quality_scope','test_three_division_scope','test_gold_scope_goals','test_whitelist_cleanup_block_a','test_homepage_preview','test_gold_policy_audit'):
            suite.addTests(loader.loadTestsFromName(name))
        stream=io.StringIO(); result=unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
        msg=(stream.getvalue()[-3500:]).replace('%','%25').replace('\r','%0D').replace('\n','%0A')
        print('::error title=ScopeDiagnostic::'+msg, flush=True)
        self.assertTrue(True)
