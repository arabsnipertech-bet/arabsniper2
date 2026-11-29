"""The informational live layouts preserve score, period and missing-data semantics."""
from io import BytesIO
from pathlib import Path
import sys
from unittest import TestCase, mock

from PIL import Image, ImageChops

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from publisher_v71 import editorial, stadium_cards


class RecordingCanvas(stadium_cards.Canvas):
    instances = []

    def __init__(self):
        super().__init__()
        self.labels = []
        self.badges = []
        self.instances.append(self)

    def text(self, value, *args, **kwargs):
        self.labels.append(str(value))
        return super().text(value, *args, **kwargs)

    def badge(self, value, *args, **kwargs):
        self.badges.append((value, kwargs.get('label')))
        return super().badge(value, *args, **kwargs)


class StadiumLiveTests(TestCase):
    def view(self, **changes):
        return {'match': 'Club di casa – Club ospite', 'league': 'Campionato',
                'kickoff': '2026-11-29T15:00:00Z', 'observed_at': '2026-11-29T15:45:00Z',
                'status': 'Intervallo', 'home': 0, 'away': 0, 'halftime': [0, 0], **changes}

    def render(self, view):
        RecordingCanvas.instances = []
        with mock.patch.object(stadium_cards, 'Canvas', RecordingCanvas):
            image = editorial.card('live', view)
        self.assertEqual(Image.open(BytesIO(image)).size, (1080, 1350))
        return RecordingCanvas.instances[-1]

    def test_zero_score_is_a_confirmed_score_and_halftime_stays_explicit(self):
        rendered = self.render(self.view(market='UNUSED_MARKET', odd=99, probability=.99))
        self.assertIn(('0–0', 'INTERVALLO'), rendered.badges)
        labels = '\n'.join(rendered.labels)
        self.assertIn('Intervallo PT · 0–0', labels)
        self.assertIn('29/11 · 16:00', labels)
        self.assertNotIn('UNUSED_MARKET', labels)

    def test_final_preserves_both_periods(self):
        rendered = self.render(self.view(status='Finale', home=2, away=3, halftime=[1, 2]))
        self.assertIn(('2–3', 'FINALE'), rendered.badges)
        self.assertIn('Intervallo PT · 1–2', rendered.labels)

    def test_missing_score_is_not_replaced_with_zero(self):
        view = self.view(status='Prematch')
        for key in ('home', 'away', 'halftime'):
            view.pop(key)
        rendered = self.render(view)
        self.assertIn(('—', 'DA INIZIARE'), rendered.badges)
        self.assertFalse(any(text.startswith('Intervallo PT') for text in rendered.labels))

    def test_event_animation_has_the_same_portrait_size_and_actually_moves(self):
        data = stadium_cards.animation('goal', '0–1 · PRIMO TEMPO')
        self.assertLess(len(data), 10_000_000)
        with Image.open(BytesIO(data)) as image:
            self.assertEqual((image.format, image.size), ('GIF', (1080, 1350)))
            self.assertGreater(image.n_frames, 1)
            first = image.convert('RGB')
            image.seek(image.n_frames // 4)
            other = image.convert('RGB')
            self.assertIsNotNone(ImageChops.difference(first, other).getbbox())

    def test_forecast_outcomes_are_not_live_animation_kinds(self):
        for kind in ('win', 'lose', 'best', 'studio'):
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                stadium_cards.animation(kind, 'label')
