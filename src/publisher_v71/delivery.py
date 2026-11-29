"""Persistent per-channel outbox. A lost response never causes an automatic resend."""
from datetime import timedelta

from multimarket_model import stamp
from v7_decision import fingerprint

from .channels import DeliveryError
from .editorial import FIXTURE_KINDS, TEMPLATE_VERSION, card, message
from .selection import LEAD, utc

MAX_ATTEMPTS = 3


def queue(store, kind, key, view, channels, now, until, *, edit=None):
    for channel in channels:
        post_id = f'{channel}/{kind}/{key}'
        if post_id in store.state['posts']:
            continue
        marker = 'AS71-' + fingerprint(post_id)[:16].upper()
        text = message(kind, view, marker, channel, now=now,
                       trial_ok=store.state['runtime'].get('trial_verified') is True)
        store.state['posts'][post_id] = {
            'id': post_id, 'channel': channel, 'kind': kind, 'key': key,
            'created_at': utc(now), 'expires_at': utc(until), 'view': view,
            'marker': marker, 'text': text,
            'status': 'ready', 'attempts': 0, 'edit_id': edit,
            **({'publishes_forecast': False, 'template_version': TEMPLATE_VERSION}
               if kind in FIXTURE_KINDS else {}),
        }


def can_send(post, now, candidates):
    if now >= stamp(post['expires_at']):
        return 'expired'
    if post.get('format_only'):
        if (post.get('channel') != 'telegram' or post.get('kind') not in FIXTURE_KINDS
                or not str(post.get('edit_id') or '').isdigit()):
            return 'invalid_graphic_update'
        return None
    if post['kind'] == 'best':
        view = post['view']
        for p in (view['free'], *view['previews']):
            latest = candidates.get(p['fixture_id'])
            if not latest or (latest['kickoff'], latest['category']) != (p['kickoff'], p['category']):
                return 'source_changed'
            if stamp(latest['expires_at']) <= now:
                return 'quote_expired'
        public = candidates[view['free']['fixture_id']]
        if (public['market'], public['odd'], public['probability']) != (
                view['free']['market'], view['free']['odd'], view['free']['probability']):
            return 'quote_or_decision_changed'
    if post['kind'] == 'studio':
        view = post['view']
        free = view['free']
        if candidates.get(free['fixture_id']) != free:
            return 'studio_source_changed'
        for row in view['previews']:
            current = candidates.get(row['fixture_id']) or {}
            if any(current.get(field) != value for field, value in row.items()):
                return 'studio_source_changed'
    if post['kind'] == 'agenda':
        for row in post['view']['fixtures']:
            if candidates.get(row['fixture_id']) != row:
                return 'agenda_source_changed'
    if post['kind'] == 'live' and post['view']['status'] == 'Prematch':
        if stamp(post['view']['kickoff']) - now < LEAD:
            return 'late_prematch'
    return None


def attempt(store, post, service, candidates, clock, emit):
    now = clock()
    if post['status'] in ('uncertain', 'sending'):
        try:
            receipt = service.reconcile(post, now)
        except Exception as exc:
            emit(post, 'reconcile_' + type(exc).__name__)
            return
        if not receipt:
            if post['status'] == 'sending':
                post.update(status='uncertain', reason='interrupted_after_claim')
                store.save()
            if now < stamp(post['expires_at']) + timedelta(hours=12):
                emit(post, 'receipt_unconfirmed')
            return
        post.update(status='sent', receipt=receipt)
        store.save()
        emit(post, 'reconciled')
        return
    if post['status'] not in ('ready', 'retry'):
        return
    if post.get('retry_at') and now < stamp(post['retry_at']):
        return
    blocked = can_send(post, now, candidates)
    if blocked:
        post.update(status='skipped', reason=blocked)
        store.save()
        emit(post, blocked)
        return

    try:
        if post['kind'] in FIXTURE_KINDS:
            updated = message(post['kind'], post['view'], post['marker'], post['channel'], now=now,
                              trial_ok=store.state['runtime'].get('trial_verified') is True)
            if (post['text'] != updated or post.get('template_version') != TEMPLATE_VERSION
                    or post.get('publishes_forecast') is not False):
                post.update(text=updated, template_version=TEMPLATE_VERSION, publishes_forecast=False)
                store.save()
        image = card(post['kind'], post['view'])
    except (OSError, ValueError) as exc:
        post.update(status='failed', reason='render_' + type(exc).__name__)
        store.save()
        emit(post, post['reason'])
        return
    now = clock()
    blocked = can_send(post, now, candidates)
    if blocked:
        post.update(status='skipped', reason=blocked)
        store.save()
        emit(post, blocked)
        return
    post.update(status='sending', attempts=post['attempts'] + 1, attempt_at=utc(now))
    store.save()
    try:
        receipt = service.send(post, image)
    except DeliveryError as exc:
        if exc.kind == 'retry' and post['attempts'] < MAX_ATTEMPTS:
            delay = max(exc.delay, 30 * (4 ** (post['attempts'] - 1)))
            post.update(status='retry', retry_at=utc(clock() + timedelta(seconds=delay)), reason=exc.reason)
        else:
            post.update(status='uncertain' if exc.kind == 'uncertain' else 'failed', reason=exc.reason)
        store.save()
        emit(post, post['status'] + '_' + exc.reason)
        return
    except Exception as exc:
        post.update(status='uncertain', reason='transport_' + type(exc).__name__)
        store.save()
        emit(post, post['reason'])
        return
    post.update(status='sent', receipt=receipt)
    store.save()
    emit(post, 'sent')
