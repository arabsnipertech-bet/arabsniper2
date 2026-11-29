"""Aggregate saved, individual badge decisions; never grant a badge or reprice."""
from collections import Counter
from multimarket_model import stamp
from opportunity_policy import goal_market
from platinum_policy import flow_rejections, LIMITS
from quote_sources import fresh
from v7_archive import valid_snapshot
from v7_probability import finite, price_identity, price_usable


def empty_funnel():
    return {key: Counter() for key in (
        'counts', 'slot_tiers', 'quote_statuses', 'provider_age_hours',
        'gold_rejections', 'gold_only_rejection', 'confirmation_rejections',
        'platinum_flow_rejections', 'gold_rule_revisions', 'by_role', 'by_market')}


def add_match(funnel, match, observed_at):
    """Read the sealed election before any diagnostic expiry changes its rows.

    Rejections overlap. Sole-rejection counts describe the saved decision, not
    an authorization to promote. Clock checks are reported separately at the
    diagnosis time. No fixture identity, price or forecast is exported.
    """
    count = funnel['counts']
    meta = match.get('fixture') or {}
    matrix = (match.get('multimarket') or {}).get('matrix') or {}
    snapshot = matrix.get('v7') or {}
    count['fixtures'] += 1
    if not valid_snapshot(snapshot, meta, observed_at):
        count['snapshot_missing_or_unverifiable'] += 1
        return
    count['verified_snapshots'] += 1
    sources = {row.get('id'): row for row in matrix.get('rows', [])}
    selected = {pick.get('source_market_id') for pick in (snapshot.get('triad') or {}).values() if pick}
    unselected = sum((row.get('opportunity') or {}).get('eligible') is True
                     for key, row in sources.items() if key not in selected)
    count['gold_eligible_unselected_markets'] += unselected
    count['fixtures_with_gold_eligible_unselected_market'] += bool(unselected)
    for role, pick in (snapshot.get('triad') or {}).items():
        if not pick:
            count['empty_slots'] += 1
            continue
        count['selected_slots'] += 1
        funnel['by_role'][role] += 1
        funnel['slot_tiers'][pick.get('tier') or 'missing'] += 1
        key = pick.get('market_id')
        row = (snapshot.get('markets') or {}).get(key)
        source = sources.get((row or {}).get('source_market_id'))
        if not row or not source:
            count['selected_record_or_source_missing'] += 1
            continue
        funnel['by_market'][key] += 1
        quote = row.get('quote') or {}
        if (str(quote.get('bookmaker_id')) != str(source.get('bookmaker_id'))
                or any(stamp(quote.get(field)) != stamp(source.get(field)) for field in
                       ('provider_updated_at', 'quote_observed_at'))):
            count['snapshot_source_quote_mismatch'] += 1
            continue
        confirmation = row.get('confirmation') or {}
        funnel['confirmation_rejections'].update(set(confirmation.get('qualification_reasons') or []))
        count['study_only'] += pick.get('study_only') is True
        count['observation_only'] += pick.get('observation_only') is True
        count['supported'] += row.get('supported') is True
        count['central_ev_positive'] += finite(row.get('ev')) and row['ev'] > 0
        count['prudent_ev_nonnegative'] += finite(row.get('ev_low')) and row['ev_low'] >= 0
        count['prudent_ev_at_least_two_percent'] += finite(row.get('ev_low')) and row['ev_low'] >= .02
        count['value_qualified'] += confirmation.get('value_qualified') is True
        usable = price_usable(source, observed_at, meta.get('kickoff'))
        same_price = (pick.get('source_market_id') == source.get('id')
                      and pick.get('odd') == row.get('odd') == source.get('odd')
                      and price_identity(source))
        status = source.get('quote_status') or 'missing'
        funnel['quote_statuses'][status] += 1
        count['same_operator_executable_reference'] += same_price
        count['quotes_still_usable_at_diagnosis'] += usable
        premium_clock = usable and fresh(source.get('provider_updated_at'), observed_at, meta.get('kickoff'))
        count['quotes_within_current_premium_clock'] += premium_clock
        retained = status == 'cached_stable' or source.get('prematch_stable') is True
        count['retained_slots'] += retained
        count['retained_slots_within_current_premium_clock'] += retained and premium_clock
        updated, now = stamp(source.get('provider_updated_at')), stamp(observed_at)
        hours = (now-updated).total_seconds()/3600 if updated and now else None
        age = ('missing' if hours is None else 'future' if hours < 0 else
               '0_to_1' if hours <= 1 else '1_to_6' if hours <= 6 else
               '6_to_12' if hours <= 12 else '12_to_24' if hours <= 24 else 'over_24')
        funnel['provider_age_hours'][age] += 1
        gold = source.get('opportunity') or {}
        funnel['gold_rule_revisions'][gold.get('rules_revision') or 'missing'] += 1
        audit = pick.get('selected_contract_badge') or {}
        reasons = set(audit['gold_reasons'] if 'gold_reasons' in audit else gold.get('reasons') or [])
        funnel['gold_rejections'].update(reasons)
        if len(reasons) == 1:
            funnel['gold_only_rejection'].update(reasons)
        count['source_gold_eligible'] += gold.get('eligible') is True
        if reasons == {'v7_quote_unusable'} and retained:
            count['sole_saved_gold_reason_is_retained_quote_veto'] += 1
            count['sole_cache_veto_and_current_premium_clock'] += premium_clock
            count['sole_cache_veto_current_clock_same_price_documented_value'] += (
                premium_clock and same_price and confirmation.get('value_qualified') is True
                and row.get('supported') is True and not row.get('opposite_conflict_flag'))
        flow = set(flow_rejections(source, snapshot['captured_at'], LIMITS['max_delta_pct'],
                                   selected_contract=goal_market(source) is None))
        persistence = (source.get('selected_movement') or {}).get('persistence')
        if persistence == 1.:
            flow.add('persistence_exactly_one')
        if finite(source.get('oci')) and source['oci'] >= LIMITS['secondary_oci']:
            flow.add('oci_at_least_50_secondary_to_gold')
        funnel['platinum_flow_rejections'].update(flow)

