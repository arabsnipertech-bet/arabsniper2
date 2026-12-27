import unittest
_orig_f=unittest.TextTestResult.addFailure
_orig_e=unittest.TextTestResult.addError
def _f(self,test,err):
    for _ in range(9): print('::error title=diagcount::x',flush=True)
    return _orig_f(self,test,err)
def _e(self,test,err):
    for _ in range(9): print('::error title=diagcount::x',flush=True)
    return _orig_e(self,test,err)
unittest.TextTestResult.addFailure=_f
unittest.TextTestResult.addError=_e
class CiDiag(unittest.TestCase):
    def test_diag(self): self.assertTrue(True)
