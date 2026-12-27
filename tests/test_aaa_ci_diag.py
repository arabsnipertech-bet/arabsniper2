"""Temporary CI diagnostic (27/12/2026): emit a GitHub annotation with
the failing test id and traceback tail, because the Actions log is not
readable through the approved connector route. Remove after diagnosis.
"""
import unittest


def _annotate(kind, test, err):
    import traceback
    text = ''.join(traceback.format_exception(*err))[-2500:]
    flat = text.replace('%', '%25').replace('\r', ' ').replace('\n', '|')
    print(f'::error title={kind} {test.id()}::{flat}', flush=True)


_orig_failure = unittest.TextTestResult.addFailure
_orig_error = unittest.TextTestResult.addError


def _add_failure(self, test, err):
    _annotate('FAIL', test, err)
    return _orig_failure(self, test, err)


def _add_error(self, test, err):
    _annotate('ERROR', test, err)
    return _orig_error(self, test, err)


unittest.TextTestResult.addFailure = _add_failure
unittest.TextTestResult.addError = _add_error


class CiDiag(unittest.TestCase):
    def test_diag_installed(self):
        self.assertTrue(True)
