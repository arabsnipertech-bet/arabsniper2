import json
import sys
import unittest
from contextlib import redirect_stdout
from copy import deepcopy
from datetime import date, datetime, timezone
from io import StringIO
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from v7_archive import ROME
from v7_decision import GOAL, fingerprint
from v7_probability import MEASUREMENT_PROTOCOL, blend_rates, probability_origins, score_model
from v7_weight_review import WEIGHTS, compare, main, score_fixture, summarize


class FrozenWeightReviewTests(unittest.TestCase):
    def setUp(self):
        self.day = date(2026, 12, 4)
        self.split = datetime(2026, 12, 3, tzinfo=ROME)
        self.cutoff = datetime(2026, 12, 8, tzinfo=timezone.utc)
        self.key = GOAL['over25_ft']
        self.spec = json.loads(self.key)
        self.stats = dict(home_ht=.8, away_ht=.4, home_st=.95, away_st=.65, home_ft=1.75, away_ft=1.05)
        self.projected = dict(home_ht=.55, away_ht=.6, home_st=.80, away_st=.90)
        final = blend_rates(self.stats, self.projected, .8)
        config = {'control': {'weight': .8}}
        captured = '2026-12-04T15:00:00Z'
        snapshot = dict(statistics=self.stats, rates=final, statistics_at=captured, captured_at=captured)
        self.fixture = dict(status='settled', forecast_sha256='a'*64, captured_at=captured,
            kickoff='2026-12-04T20:00:00Z', observed_at='2026-12-04T23:00:00Z',
            result=dict(status='FT', home_ht=1, away_ht=0, home_ft=2, away_ft=1),
            measurement=dict(protocol=MEASUREMENT_PROTOCOL, config=config, config_sha256=fingerprint(config),
                prematch_evidence_sha256='b'*64, probability_origins=probability_origins(snapshot),
                markets={self.key: dict(supported=True, quote_usable=True, odd=1.95, fair=.47,
                    statistical_probability=round(score_model(self.stats).estimate(self.spec)['p'], 8),
                    probability=round(score_model(final).estimate(self.spec)['p'], 8))}))

    def score(self, fixture):
        return score_fixture(fixture, self.day, self.split, self.cutoff)

    def test_exact_intensity_replay_above_and_below_the_old_ceiling(self):
        row, reason = self.score(self.fixture)
        self.assertEqual((row[1], reason), (1, 'included'))
        for w in WEIGHTS:
            p = score_model(blend_rates(self.stats, self.projected, w)).estimate(self.spec)['p']
            self.assertAlmostEqual(row[2][str(w)][0], (1-p)**2, places=12)
        self.assertNotEqual(row[2]['1.0'], row[2]['fair'])

    def test_missing_and_late_evidence_and_unreproducible_kernel_are_excluded(self):
        for change in ({'kickoff_conflict': True}, {'observed_at': '2026-12-09T00:00:01Z'}):
            self.assertIsNone(self.score({**self.fixture, **change})[0])
        past_split = datetime(2026, 12, 5, tzinfo=ROME)
        delayed = {**self.fixture, 'observed_at': '2026-12-05T05:10:00Z'}
        self.assertEqual(score_fixture(delayed, self.day, past_split, self.cutoff),
                         (None, 'training_result_known_after_split'))
        bad = deepcopy(self.fixture)
        bad['measurement']['markets'][self.key]['probability'] = .99
        self.assertEqual(self.score(bad)[1], 'archived_probability_mismatch')
        bad = deepcopy(self.fixture)
        bad['measurement']['probability_origins']['pre_market_statistics']['observed_at'] = '2026-12-04T17:00:00Z'
        self.assertEqual(self.score(bad)[1], 'missing_or_unverified_rates')
        bad = deepcopy(self.fixture)
        bad['measurement']['markets'][self.key]['quote_usable'] = False
        self.assertEqual(self.score(bad)[1], 'no_matched_contract')

    def test_fixture_weighting_and_training_choice_are_independent_of_holdout(self):
        rows = {}
        for day in range(1, 14):
            for i in range(20):
                scores = {str(w): (.2, .5) for w in WEIGHTS}
                scores['fair'] = scores['0.8']
                scores['0.9'] = (.19,.48) if day <= 8 else (.21,.51)
                rows[day,i] = (f'2026-11-{day:02d}', 3, scores)
        actual = compare(rows, '2026-11-09')
        self.assertEqual(actual['candidate'], .9)
        self.assertFalse(actual['criteria_met'])
        self.assertLess(actual['validation_gain_vs_current']['0.9']['log_loss']['interval'][1], 0)
        first = ('2026-12-01', 10, {'0.8': (.2,.4)})
        second = ('2026-12-01', 1, {'0.8': (.4,.6)})
        self.assertAlmostEqual(summarize([first,second])['scores']['0.8']['brier'], .3)

    def test_review_keeps_one_unchanged_kickoff_but_excludes_real_reschedules(self):
        first = 'auditarchive/prematch_2026-12-04_v7.json'
        next_day = 'auditarchive/prematch_2026-12-05_v7.json'
        archives = {first: {'fixtures': {'same': self.fixture, 'moved': self.fixture}},
                    next_day: {'fixtures': {'same': self.fixture, 'moved': {
                        **self.fixture, 'kickoff': '2026-12-05T20:00:00Z'}}}}
        def copy_day(storage, bucket, root, index, paths, **options):
            path = root / paths[0]
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps(archives[paths[0]]))
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2026, 12, 8, 12, tzinfo=timezone.utc)
        capture = StringIO()
        with patch('v7_weight_review.datetime', Clock), patch.dict('os.environ', R2_BUCKET='test'), \
                patch('gold_storage.client'), patch('gold_storage.restore_subset', side_effect=copy_day), \
                patch('gold_storage.previous_manifest', return_value={p:{'sha256':'a'*64} for p in archives}), \
                redirect_stdout(capture):
            main()
        report = json.loads(capture.getvalue().split('V7_WEIGHT_REVIEW=')[1])
        self.assertEqual((report['first_day'], report['validation_from']), ('2026-11-10', '2026-12-03'))
        self.assertEqual((report['repeated_fixture_ids'], report['conflicting_fixture_ids']), (2,1))
        self.assertEqual(report['validation']['fixtures'], 1)
        self.assertFalse(report['criteria_met'])
