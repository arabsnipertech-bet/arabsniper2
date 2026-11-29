"""Exercise the bounded campaign without reading secrets or contacting Telegram/R2."""
import ast
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime as RealDatetime, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase, mock
from zoneinfo import ZoneInfo

from PIL import Image
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))


class Clock(RealDatetime):
    instant = RealDatetime.fromisoformat('2026-11-29T11:45:00+00:00')

    @classmethod
    def now(cls, tz=None):
        value = cls.instant
        return value.astimezone(tz) if tz else value.replace(tzinfo=None)


class Store:
    def __init__(self, existing=None):
        self.state = {'posts': deepcopy(existing or {})}
        self.writes = []

    @contextmanager
    def cycle(self, now):
        yield True

    def load(self):
        pass

    def save(self):
        self.writes.append(deepcopy(self.state))


class GoldReminderGraphicTests(TestCase):
    def run_campaign(self, existing=None, response_status=200, mismatch=None,
                     instant='2026-11-29T11:45:00+00:00', request_changes=None, flags=None):
        workflow = yaml.safe_load((ROOT / '.github/workflows/gold-reminder-campaign.yml').read_text())
        code = workflow['jobs']['publish']['steps'][-1]['run']
        parsed = ast.parse(code)
        # Load definitions only, leaving the explicit main() invocation to this harness.
        parsed.body = [node for node in parsed.body if not isinstance(node, ast.Try)]
        env = {}
        exec(compile(parsed, '<gold-reminder-workflow>', 'exec'), env)
        store = Store(existing)
        fixed_time = RealDatetime.fromisoformat(instant)
        day = fixed_time.astimezone(ZoneInfo('Europe/Rome')).date().isoformat()
        env.update(datetime=Clock, Storage=lambda *args: store)
        posted = []

        def remote(request):
            url = request.full_url
            if url.endswith('/settings'):
                return {'success': True, 'result': {'bindings': [
                    {'name': 'TELEGRAM_TRIAL_ENABLED', 'text': 'true'}]}}
            method = url.rsplit('/', 1)[-1]
            replies = {
                'getMe': {'username': 'ArabSniperBot', 'id': 42},
                'getChat': {'type': 'channel', 'username': 'arabsniper_signals', 'id': -100123},
                'getChatMember': {'status': 'administrator', 'can_post_messages': True},
                'getChatMemberCount': 200,
                'getWebhookInfo': {'url': 'https://arabsniperbet.com/api/telegram-webhook',
                                   'pending_update_count': 0},
            }
            if method not in replies:
                self.fail('Unexpected remote operation: ' + method)
            return {'ok': True, 'result': replies[method]}

        def post(url, **kwargs):
            self.assertTrue(url.endswith('/sendPhoto'))
            self.assertFalse(kwargs['allow_redirects'])
            self.assertEqual(kwargs['timeout'], 25)
            filename, image, mime = kwargs['files']['photo']
            self.assertEqual((filename, mime), ('gold-information.jpg', 'image/jpeg'))
            with Image.open(BytesIO(image)) as decoded:
                self.assertEqual(decoded.size, (1080, 1350))
            fields = kwargs['data']
            posted.append(fields)
            result = {'chat': {'id': -100123}, 'message_id': 987, 'date': int(fixed_time.timestamp()),
                      'caption': fields['caption'], 'photo': [{'file_id': 'receipt-photo'}]}
            if mismatch == 'caption':
                result['caption'] = 'Unexpected caption'
            elif mismatch == 'photo':
                result['photo'] = []
            return SimpleNamespace(status_code=response_status, json=lambda: {'ok': True, 'result': result})

        env['remote'] = remote
        with TemporaryDirectory() as directory:
            previous = Path.cwd()
            try:
                os.chdir(directory)
                requests = Path('campaign-requests')
                requests.mkdir()
                payload = {'date': day, 'action': 'publish_gold_information',
                           'authorized_by': 'Bruno Pirolo via ChatGPT', 'campaign': 'gold-evergreen'}
                payload.update(request_changes or {})
                (requests / ('gold-' + day + '.json')).write_text(json.dumps(payload))
                with (mock.patch.dict(os.environ, {'BOT_TOKEN': '123:dummyNotReal', 'CF_TOKEN': 'dummy',
                         'R2_ACCESS_KEY_ID': 'dummy', 'R2_SECRET_ACCESS_KEY': 'dummy',
                         'GITHUB_STEP_SUMMARY': str(Path(directory) / 'summary.md'),
                         'TRIAL_DISABLED': 'false', 'PUBLISHER_DISABLED': 'false', **(flags or {})}),
                      mock.patch.object(Clock, 'instant', fixed_time),
                      mock.patch.object(env['boto3'], 'client', return_value=object()),
                      mock.patch.object(env['requests'], 'post', side_effect=post),
                      mock.patch('builtins.print')):
                    try:
                        env['main']()
                    except env['SafeFailure'] as exc:
                        return store, posted, str(exc)
            finally:
                os.chdir(previous)
        return store, posted, None

    def test_photo_keeps_caption_buttons_and_durable_receipt(self):
        store, posted, error = self.run_campaign()
        self.assertIsNone(error)
        self.assertEqual(len(posted), 1)
        fields = posted[0]
        self.assertLessEqual(len(fields['caption'].encode('utf-16-le')) // 2, 1024)
        self.assertIn('7 GIORNI', fields['caption'])
        self.assertIn('Una sola prova per email o account Telegram', fields['caption'])
        self.assertIn('nessun rinnovo automatico', fields['caption'])
        self.assertIn('Richiedibile senza scadenza', fields['caption'])
        keyboard = json.loads(fields['reply_markup'])['inline_keyboard']
        self.assertEqual(keyboard[0][0]['url'], 'https://t.me/ArabSniperBot')
        key = 'telegram/gold/2026-11-29'
        self.assertEqual(store.writes[0]['posts'][key]['status'], 'sending')
        self.assertEqual(store.state['posts'][key]['status'], 'sent')
        self.assertEqual(store.state['posts'][key]['receipt']['id'], '987')

    def test_existing_daily_receipt_does_not_send_another_photo(self):
        existing = {'telegram/gold/2026-11-29': {'status': 'sent', 'receipt': {'id': '900'}}}
        store, posted, error = self.run_campaign(existing)
        self.assertIsNone(error)
        self.assertEqual(posted, [])
        self.assertEqual(store.writes, [])

    def test_unconfirmed_delivery_is_never_retried(self):
        for response_status, mismatch in ((503, None), (200, 'caption'), (200, 'photo')):
            with self.subTest(response_status=response_status, mismatch=mismatch):
                store, posted, error = self.run_campaign(response_status=response_status, mismatch=mismatch)
                self.assertIn('reconcile before retrying', error)
                self.assertEqual(len(posted), 1)
                self.assertEqual(store.state['posts']['telegram/gold/2026-11-29']['status'], 'uncertain')

    def test_uncertain_journal_blocks_a_second_delivery(self):
        existing = {'telegram/gold/2026-11-29': {'status': 'uncertain'}}
        store, posted, error = self.run_campaign(existing)
        self.assertIn('no duplicate sent', error)
        self.assertEqual(posted, [])
        self.assertEqual(store.writes, [])

    def test_reminders_continue_across_months_years_and_rome_day_boundaries(self):
        for instant, day in (
                ('2026-11-30T23:45:00+00:00', '2026-12-01'),
                ('2026-12-25T11:45:00+00:00', '2026-12-25'),
                ('2026-12-31T23:45:00+00:00', '2027-01-01'),
                ('2027-03-28T22:45:00+00:00', '2027-03-29'),
                ('2030-11-29T11:45:00+00:00', '2030-11-29')):
            with self.subTest(day=day):
                store, posted, error = self.run_campaign(instant=instant)
                self.assertIsNone(error)
                self.assertEqual(len(posted), 1)
                self.assertIn(day[:4], posted[0]['caption'].splitlines()[0])
                self.assertEqual(store.state['posts']['telegram/gold/' + day]['status'], 'sent')
                self.assertLessEqual(len(posted[0]['caption'].encode('utf-16-le')) // 2, 1024)

    def test_push_filter_accepts_future_request_dates(self):
        w = yaml.safe_load((ROOT / '.github/workflows/gold-reminder-campaign.yml').read_text())
        trigger = w.get('on', w.get(True))
        self.assertEqual(trigger['push']['paths'], ['campaign-requests/gold-*.json'])

    def test_paused_promotions_and_unauthorized_requests_do_not_send(self):
        for options in ({'flags': {'TRIAL_DISABLED': 'true'}},
                        {'flags': {'PUBLISHER_DISABLED': 'true'}},
                        {'request_changes': {'authorized_by': 'unknown'}},
                        {'request_changes': {'campaign': 'expired-campaign'}},
                        {'request_changes': {'date': '2026-11-28'}}):
            with self.subTest(options=options):
                store, posted, error = self.run_campaign(**options)
                self.assertIsNotNone(error)
                self.assertEqual(posted, [])
                self.assertEqual(store.writes, [])
