"""Fast Scan selection distribution, deduplicated by fixture and Rome kickoff day."""
import json
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from audit_storage import read_store

try:
    ROME = ZoneInfo('Europe/Rome')
except Exception:  # Windows Python may not bundle the IANA database.
    ROME = None
BASES = ('CONVERGENZA', 'PREVALENZA_MERCATO', 'PREVALENZA_CAMPO', 'STUDIO')


def _parse_time(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _kickoff(match):
    fixture = match.get('fixture') or {}
    for value in (fixture.get('kickoff'), fixture.get('kickoff_utc'),
                  match.get('kickoff'), match.get('kickoff_utc')):
        parsed = _parse_time(value)
        if parsed:
            return parsed
    return None


def _photo_time(match):
    matrix = ((match.get('multimarket') or {}).get('matrix') or {})
    v7 = matrix.get('v7') or {}
    paths = v7.get('decision_paths') or {}
    values = (match.get('prematch_captured_at'), match.get('snapshot_at'),
              match.get('observed_at'), match.get('updated_at'),
              (match.get('multimarket') or {}).get('updated_at'),
              v7.get('captured_at'), paths.get('captured_at'),
              (paths.get('field') or {}).get('captured_at'),
              (paths.get('market') or {}).get('captured_at'))
    for value in values:
        parsed = _parse_time(value)
        if parsed:
            return parsed
    return datetime.min.replace(tzinfo=timezone.utc)


def _fixture_key(match, file_index, match_index):
    fixture = match.get('fixture') or {}
    value = fixture.get('fixture_id') or fixture.get('id') or match.get('fixture_id')
    return str(value) if value is not None else f'__anonymous_{file_index}_{match_index}'


def _rome_day(match, fallback):
    kickoff = _kickoff(match)
    if kickoff:
        if ROME is not None:
            return kickoff.astimezone(ROME).date().isoformat()
        # European DST fallback for hosts without system or packaged tzdata.
        from calendar import monthrange
        def last_sunday(year, month):
            final_day = monthrange(year, month)[1]
            return final_day - ((date(year, month, final_day).weekday() + 1) % 7)
        start = datetime(kickoff.year, 3, last_sunday(kickoff.year, 3), 1, tzinfo=timezone.utc)
        end = datetime(kickoff.year, 10, last_sunday(kickoff.year, 10), 1, tzinfo=timezone.utc)
        offset_hours = 2 if start <= kickoff < end else 1
        return (kickoff + timedelta(hours=offset_hours)).date().isoformat()
    try:
        return date.fromisoformat(str(fallback)).isoformat()
    except (TypeError, ValueError):
        return None


def _triad(match):
    multimarket = match.get('multimarket') or {}
    matrix = multimarket.get('matrix') or {}
    v7 = matrix.get('v7') or multimarket.get('v7') or {}
    triad = v7.get('triad') or match.get('triad') or {}
    return list(triad.values()) if isinstance(triad, dict) else list(triad or [])


def _tier(pick):
    value = pick.get('tier') or pick.get('selected_qualification', {}).get('tier') or ''
    return str(value).strip().upper().replace(' ', '_')


def _basis(pick):
    explanation = pick.get('choice_explanation') or {}
    origin = pick.get('decision_origin') or explanation.get('decision_origin')
    if origin == 'CONVERGENZA_AB':
        return 'CONVERGENZA'
    return origin or pick.get('decision_basis') or explanation.get('decision_basis')


def _check_contracts(picks, counts):
    """Audit the published contracts independently of their ranking, once per fixture."""
    from v7_decision import (GG, GG_BOTH, GOAL, UNDER25_CONFLICTS, UNDER25_FT, UNDER35_FT,
                             _coherence_spec, _result_sign, compatible, market_id)
    if len(picks) != 3:
        counts['unchecked'] += 1
        return
    contracts, signs = set(), set()
    for pick in picks:
        if _tier(pick) == 'NO_BET':
            continue
        spec = _coherence_spec(pick)
        if spec is None or _tier(pick) not in ('BLU', 'GOLD', 'PLATINUM'):
            counts['unchecked'] += 1
            return
        contracts.add(market_id(spec))
        signs.add(_result_sign(spec))
    try:
        impossible = bool(contracts) and not compatible(*sorted(contracts))
    except (ValueError, KeyError, TypeError):
        counts['unchecked'] += 1
        return
    counts['checked'] += 1
    counts['opposite_1_2'] += {'1', '2'} <= signs
    counts['under25_high'] += UNDER25_FT in contracts and bool(contracts & UNDER25_CONFLICTS)
    counts['under35_four'] += UNDER35_FT in contracts and bool(contracts & {GOAL['over35_ft'], GG_BOTH})
    counts['no_joint_win'] += impossible
    counts['under25_ft'] += UNDER25_FT in contracts
    counts['over15_pt'] += GOAL['over15_ht'] in contracts
    counts['gg_pt'] += GG in contracts


def _count_by_match_state(match, picks, as_of, counts):
    from v7_decision import TRACK_PAIR_POLICY
    from v7_triad import MARKET_FIRST_POLICY, market_first_active
    meta = match.get('fixture') or {}
    kickoff = _kickoff(match)
    if kickoff and kickoff > as_of and meta.get('status_short') in ('NS', 'TBD') and not meta.get('result'):
        scope = 'prematch'
    elif meta.get('result') or kickoff and kickoff <= as_of:
        scope = 'started'
    else:
        scope = 'other'
    checks = Counter()
    _check_contracts(picks, checks)
    counts.update(checks)
    counts[scope] += 1
    for key, value in checks.items():
        counts[scope + '_' + key] += value
    if scope == 'prematch' and picks:
        v7 = ((match.get('multimarket') or {}).get('matrix') or {}).get('v7') or {}
        paths = v7.get('decision_paths') or {}
        expected = MARKET_FIRST_POLICY if market_first_active(as_of) else TRACK_PAIR_POLICY
        counts['prematch_old_policy'] += paths.get('election_policy') != expected
        counts['prematch_field_measured'] += (paths.get('field') or {}).get('lambda_ft') is not None
    if not picks:
        counts['no_triad'] += 1
        counts[scope + '_no_triad'] += 1


def collect_daily_counts(data_dir, *, as_of=None):
    """Read day feeds, retain each fixture's latest photo, count on actual Rome date."""
    data_dir = Path(data_dir)
    at = _parse_time(as_of) if as_of else datetime.now(timezone.utc)
    if at is None:
        raise ValueError('Invalid Fast Scan observation time')
    selected = {}
    files = sorted(data_dir.glob('arab_quote_day*.json'))
    for file_index, path in enumerate(files):
        try:
            payload = read_store(path)
        except (OSError, ValueError):
            continue
        if not isinstance(payload, dict) or not isinstance(payload.get('matches'), list):
            continue
        fallback = payload.get('date')
        for match_index, match in enumerate(payload['matches']):
            if not isinstance(match, dict):
                continue
            key = _fixture_key(match, file_index, match_index)
            photo = _photo_time(match)
            candidate = (photo, file_index, match_index, match, fallback)
            previous = selected.get(key)
            if previous is None or candidate[:3] >= previous[:3]:
                selected[key] = candidate

    daily = {}
    for _, _, _, match, fallback in selected.values():
        day = _rome_day(match, fallback)
        if day is None:
            continue
        counts = daily.setdefault(day, Counter())
        counts['fixtures'] += 1
        picks = [pick for pick in _triad(match) if isinstance(pick, dict)]
        _count_by_match_state(match, picks, at, counts)
        for pick in picks:
            tier = _tier(pick)
            if tier == 'GOLD':
                counts['GOLD'] += 1
            elif tier == 'PLATINUM':
                counts['PLATINUM'] += 1
            elif tier == 'BLU':
                counts['BLU'] += 1
                basis = _basis(pick)
                counts['BLU_' + (basis if basis in BASES else 'NON_CLASSIFICATA')] += 1
            elif tier.startswith('NO_BET') or tier == 'NO BET':
                counts['NO_BET'] += 1
            else:
                counts['ALTRO'] += 1
            counts['SLOT'] += 1
    return {day: dict(counts) for day, counts in sorted(daily.items())}


def format_daily_count(day, counts):
    return (
        f"FAST_SELECTIONS date={day} fixtures={counts.get('fixtures', 0)} "
        f"slots={counts.get('SLOT', 0)} GOLD={counts.get('GOLD', 0)} "
        f"BLU={counts.get('BLU', 0)} "
        f"BLU_CONVERGENZA={counts.get('BLU_CONVERGENZA', 0)} "
        f"BLU_PREVALENZA_MERCATO={counts.get('BLU_PREVALENZA_MERCATO', 0)} "
        f"BLU_PREVALENZA_CAMPO={counts.get('BLU_PREVALENZA_CAMPO', 0)} "
        f"BLU_STUDIO={counts.get('BLU_STUDIO', 0)} "
        f"BLU_NON_CLASSIFICATA={counts.get('BLU_NON_CLASSIFICATA', 0)} "
        f"NO_BET={counts.get('NO_BET', 0)} PLATINUM={counts.get('PLATINUM', 0)} "
        f"ALTRO={counts.get('ALTRO', 0)} "
        f"CHECKED={counts.get('checked', 0)} UNCHECKED={counts.get('unchecked', 0)} "
        f"OPPOSITE_1_2={counts.get('opposite_1_2', 0)} UNDER25_HIGH={counts.get('under25_high', 0)} "
        f"UNDER35_FOUR={counts.get('under35_four', 0)} NO_JOINT_WIN={counts.get('no_joint_win', 0)} "
        f"PREMATCH={counts.get('prematch', 0)} PREMATCH_CHECKED={counts.get('prematch_checked', 0)} "
        f"PREMATCH_NO_TRIAD={counts.get('prematch_no_triad', 0)} PREMATCH_OLD_POLICY={counts.get('prematch_old_policy', 0)} "
        f"PREMATCH_FIELD_MEASURED={counts.get('prematch_field_measured', 0)} "
        f"PREMATCH_NO_JOINT_WIN={counts.get('prematch_no_joint_win', 0)} "
        f"PREMATCH_UNDER25_FT={counts.get('prematch_under25_ft', 0)} "
        f"PREMATCH_OVER15_PT={counts.get('prematch_over15_pt', 0)} "
        f"PREMATCH_GG_PT={counts.get('prematch_gg_pt', 0)} "
        f"STARTED={counts.get('started', 0)} STARTED_NO_JOINT_WIN={counts.get('started_no_joint_win', 0)} "
        f"OTHER={counts.get('other', 0)} OTHER_NO_JOINT_WIN={counts.get('other_no_joint_win', 0)} "
        f"NO_TRIAD={counts.get('no_triad', 0)}"
    )


def print_daily_counts(data_dir, logger=print, *, as_of=None):
    daily = collect_daily_counts(data_dir, as_of=as_of)
    if not daily:
        logger('FAST_SELECTIONS unavailable: nessun feed giornaliero valido')
        return daily
    for day, counts in daily.items():
        logger(format_daily_count(day, counts))
    return daily


def print_fast_selection_counts(data_dir, *, enabled, logger=print, as_of=None):
    """Emit Fast counts after the saved day feeds have been refreshed."""
    if not enabled:
        return {}
    return print_daily_counts(data_dir, logger=logger, as_of=as_of)

