"""Keep new captions factual and restyle existing messages without duplicating receipts."""
from copy import deepcopy
from datetime import datetime, timedelta
from io import BytesIO
from unittest import TestCase, mock

from PIL import Image

from test_publisher_v71 import LocalStore, NOW, pick
from publisher_v71 import delivery, editorial, restyle, selection, stadium_cards
from publisher_v71.channels import DeliveryError, Telegram
from publisher_v71.runner import first_publication


class InformationalRestyleTests(TestCase):
    def view(self):
        return {'free': selection.project_pick(pick(1), True),
                'previews': [selection.project_pick(pick(2))]}

    def legacy_post(self, kind='studio'):
        store = LocalStore()
        created = datetime.fromisoformat('2026-11-29T14:14:00+00:00')
        current = created + timedelta(hours=1, minutes=15)
        view = self.view()
        delivery.queue(store, kind, '2026-11-29/16/1', view, ['telegram'], created,
                       created + timedelta(minutes=40))
        post = next(iter(store.state['posts'].values()))
        post.update(text='LEGACY FORECAST · quota 1,91', status='sent',
                    receipt={'id': '425', 'at': selection.utc(created)})
        post.pop('publishes_forecast')
        post.pop('template_version')
        return store, post, current

    def test_both_fixture_formats_share_the_new_renderer_and_factual_copy(self):
        for kind in ('best', 'studio'):
            for channel in ('telegram', 'facebook'):
                with self.subTest(kind=kind, channel=channel):
                    view = self.view()
                    original = deepcopy(view)
                    text = editorial.message(kind, view, 'AS71-TEST', channel, now=NOW, trial_ok=True)
                    self.assertIn(view['free']['match'], text)
                    self.assertIn(view['free']['league'], text)
                    self.assertIn('🎯 Proposta gratuita aperta', text)
                    self.assertIn('Over 2,5 finale @ 1,91', text)
                    self.assertIn('🔒 Proposta Gold 1 · partita e selezione riservate', text)
                    self.assertNotIn(view['previews'][0]['match'], text)
                    for private in ('quota 1,91', 'Più probabile', 'stima V7', '10%'):
                        self.assertNotIn(private, text)
                    self.assertIn('senza carta, addebiti o rinnovo automatico', text)
                    self.assertEqual(view, original)
                    image = editorial.card(kind, view)
                    self.assertEqual(image, stadium_cards.card(kind, view))
                    self.assertEqual(Image.open(BytesIO(image)).size, (1080, 1350))
        with self.assertRaises(ValueError):
            editorial.card('unknown', {})

    def test_pending_legacy_caption_is_replaced_before_send_without_changing_marker(self):
        store = LocalStore()
        candidates = {str(i): pick(i) for i in (1, 2)}
        delivery.queue(store, 'best', 'group', self.view(), ['telegram'], NOW, NOW + timedelta(minutes=20))
        post = next(iter(store.state['posts'].values()))
        post.update(text='LEGACY FORECAST', publishes_forecast=True, template_version='old')
        marker = post['marker']
        service = mock.Mock()
        service.send.return_value = {'id': '426', 'at': selection.utc(NOW)}
        delivery.attempt(store, post, service, candidates, lambda: NOW, mock.Mock())
        self.assertEqual(post['status'], 'sent')
        self.assertEqual(post['marker'], marker)
        self.assertNotIn('LEGACY FORECAST', post['text'])
        self.assertFalse(post['publishes_forecast'])
        service.send.assert_called_once()

    def test_long_unicode_caption_preserves_the_complete_eligibility_footer(self):
        view = self.view()
        view['free']['match'] = 'Squadra ⚽ ' * 90
        for kind in ('best', 'studio'):
            text = editorial.message(kind, view, 'AS71-UNICODE', 'telegram', now=NOW, trial_ok=True)
            self.assertLessEqual(len(text.encode('utf-16-le')) // 2, 1024)
            self.assertIn('per email o account Telegram', text)
            self.assertTrue(text.endswith('AS71-UNICODE'))
        view['previews'] = []
        self.assertEqual(Image.open(BytesIO(editorial.card('studio', view))).size, (1080, 1350))

    def test_sent_message_is_archived_and_updated_once_using_the_same_telegram_id(self):
        store, original, now = self.legacy_post()
        before = deepcopy(original)
        ids = restyle.plan(store, now, ['telegram'])
        self.assertEqual(len(ids), 1)
        post = store.state['posts'][ids[0]]
        self.assertEqual(original, before)
        self.assertEqual(store.immutable[post['original_archive']], before)
        self.assertEqual(post['edit_id'], '425')
        self.assertNotEqual(post['marker'], original['marker'])
        self.assertIsNone(delivery.can_send(post, now, {}))
        self.assertEqual(restyle.plan(store, now, ['telegram']), [])
        service = mock.Mock()
        service.send.return_value = {'id': '425', 'at': selection.utc(now)}
        delivery.attempt(store, post, service, {}, lambda: now, mock.Mock())
        self.assertEqual(post['status'], 'sent')
        self.assertFalse(post['publishes_forecast'])
        self.assertEqual(original, before)

    def test_format_edit_needs_a_target_and_does_not_bypass_expiry(self):
        store, _, now = self.legacy_post()
        post = store.state['posts'][restyle.plan(store, now, ['telegram'])[0]]
        self.assertEqual(delivery.can_send({**post, 'edit_id': None}, now, {}), 'invalid_graphic_update')
        self.assertEqual(delivery.can_send({**post, 'channel': 'facebook'}, now, {}), 'invalid_graphic_update')
        self.assertEqual(delivery.can_send(post, now + timedelta(hours=4), {}), 'expired')
        self.assertEqual(restyle.plan(store, now + timedelta(days=1), ['telegram']), [])

    def test_unconfirmed_edit_is_reconciled_without_a_second_send(self):
        store, original, now = self.legacy_post()
        post = store.state['posts'][restyle.plan(store, now, ['telegram'])[0]]
        service = mock.Mock()
        service.send.side_effect = DeliveryError('uncertain', 'response_lost')
        service.reconcile.return_value = None
        delivery.attempt(store, post, service, {}, lambda: now, mock.Mock())
        self.assertEqual(post['status'], 'uncertain')
        delivery.attempt(store, post, service, {}, lambda: now + timedelta(minutes=1), mock.Mock())
        self.assertEqual(service.send.call_count, 1)
        self.assertEqual(restyle.plan(store, now, ['telegram']), [])

    def test_unconfirmed_original_is_not_restyled(self):
        store, original, now = self.legacy_post()
        original['status'] = 'uncertain'
        self.assertEqual(restyle.plan(store, now, ['telegram']), [])
        self.assertEqual(store.immutable, {})

    def test_photo_edit_requires_confirmed_media_and_caption(self):
        service = Telegram('fake')
        post = {'kind': 'studio', 'format_only': True, 'edit_id': '425',
                'text': 'New informational caption', 'view': {}}
        response = {'chat': {'username': 'arabsniper_signals'}, 'message_id': 425,
                    'date': 1795968000, 'caption': post['text'], 'photo': [{'file_id': 'new-photo'}]}
        with mock.patch.object(service, 'call', return_value=response) as api:
            receipt = service.send(post, b'new-stadium-image')
        self.assertTrue(receipt['media_updated'])
        self.assertEqual(api.call_args.args[0], 'editMessageMedia')
        self.assertEqual(api.call_args.kwargs['files']['live_card'][1], b'new-stadium-image')

    def test_restyle_never_degrades_to_a_caption_only_update(self):
        service = Telegram('fake')
        post = {'kind': 'studio', 'format_only': True, 'edit_id': '425', 'text': 'New', 'view': {}}
        with mock.patch.object(service, 'call', side_effect=DeliveryError('rejected', 'telegram_http_400')) as api:
            with self.assertRaises(DeliveryError):
                service.send(post, b'image')
        self.assertEqual(api.call_count, 1)

    def test_information_only_receipt_does_not_certify_a_forecast_publication(self):
        store = LocalStore()
        delivery.queue(store, 'best', 'group', self.view(), ['telegram'], NOW, NOW + timedelta(minutes=20))
        post = next(iter(store.state['posts'].values()))
        post.update(status='sent', receipt={'id': '426', 'at': selection.utc(NOW)})
        group = {'id': 'group'}
        self.assertIsNone(first_publication(store, group))
        post.pop('publishes_forecast')  # Genuine legacy publication retains its original evidence.
        self.assertEqual(first_publication(store, group), NOW)
        post['publishes_forecast'] = False
        group['homepage_at'] = selection.utc(NOW + timedelta(minutes=1))
        self.assertEqual(first_publication(store, group), NOW + timedelta(minutes=1))
