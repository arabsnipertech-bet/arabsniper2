"""Canonical per-day fixture snapshot selection."""
from copy import deepcopy
from datetime import datetime
from zoneinfo import ZoneInfo

ROME = ZoneInfo('Europe/Rome')


def stamp(value):
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed if parsed.tzinfo is not None else None
    except (TypeError, ValueError):
        return None


def kickoff_day(match):
    fixture = match.get('fixture') or {}
    kickoff = stamp(fixture.get('kickoff'))
    return kickoff.astimezone(ROME).date().isoformat() if kickoff else None


def snapshot_time(match):
    analysis = match.get('multimarket') or {}
    v7 = (analysis.get('matrix') or {}).get('v7') or {}
    value = v7.get('captured_at') if v7.get('status') == 'published' else analysis.get('captured_at')
    captured = stamp(value)
    return captured


def _rank(match, index):
    fixture = match.get('fixture') or {}
    kickoff = stamp(fixture.get('kickoff'))
    captured = snapshot_time(match)
    analysis = match.get('multimarket') or {}
    valid = bool(kickoff and captured and captured < kickoff
                 and analysis.get('status') != 'no_prematch_snapshot')
    return (int(valid), captured.timestamp() if captured else float('-inf'), index)


def deduplicate_day(matches, date):
    """Keep one actual-kickoff-day record per fixture, preferring the latest valid prematch photo."""
    try:
        if datetime.strptime(str(date), '%Y-%m-%d').date().isoformat() != date:
            return []
    except (TypeError, ValueError):
        return []
    best = {}
    first_seen = {}
    for index, original in enumerate(matches or []):
        if not isinstance(original, dict):
            continue
        fixture = original.get('fixture') or {}
        fixture_id = fixture.get('fixture_id')
        if fixture_id is None or not str(fixture_id).strip() or kickoff_day(original) != date:
            continue
        key = str(fixture_id)
        rank = _rank(original, index)
        current = best.get(key)
        if current is None or rank > current[0]:
            best[key] = (rank, deepcopy(original))
            first_seen.setdefault(key, index)
    return [best[key][1] for key in sorted(best, key=first_seen.__getitem__)]
