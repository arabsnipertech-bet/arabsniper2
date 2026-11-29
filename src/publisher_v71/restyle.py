"""One-time, owner-authorized restyling of today's existing Telegram fixture cards."""
from datetime import timedelta

from multimarket_model import stamp
from v7_decision import fingerprint

from .delivery import queue
from .editorial import FIXTURE_KINDS, TEMPLATE_VERSION
from .selection import rome_day

CUTOVER_DAY = '2026-11-29'


def plan(store, now, channels):
    if 'telegram' not in channels or rome_day(now) != CUTOVER_DAY:
        return []
    queued = []
    for original_id, original in list(store.state['posts'].items()):
        if (original.get('channel') != 'telegram' or original.get('kind') not in FIXTURE_KINDS
                or original.get('status') != 'sent' or original.get('publishes_forecast') is False
                or original.get('edit_id') or not stamp(original.get('created_at'))
                or rome_day(stamp(original['created_at'])) != CUTOVER_DAY):
            continue
        receipt = original.get('receipt') or {}
        message_id = str(receipt.get('id') or '')
        if not message_id.isdigit():
            continue
        key = original['key'] + '/' + TEMPLATE_VERSION
        update_id = 'telegram/' + original['kind'] + '/' + key
        if update_id in store.state['posts']:
            continue
        # Preserve the exact original publication and receipt before changing its public presentation.
        archive = CUTOVER_DAY + '/graphics-before/' + fingerprint(original_id) + '.json'
        store.freeze(archive, original)
        queue(store, original['kind'], key, original['view'], ['telegram'], now,
              now + timedelta(hours=3), edit=message_id)
        post = store.state['posts'][update_id]
        post.update(format_only=True, original_post_id=original_id,
                    original_marker=original['marker'], original_archive=archive)
        queued.append(update_id)
    return queued
