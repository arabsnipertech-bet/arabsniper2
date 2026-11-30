"""Qualify an elected V7 contract from value and observed price evidence.

This module never calculates a forecast, changes an execution price or elects
a market. OCI and price direction are descriptive, not qualification scores.
"""
from copy import deepcopy
from datetime import timedelta
from math import isclose

from market_scope import canonical_market
from multimarket_model import fair, stamp
from opportunity_policy import evaluate, goal_market, GOLD_EV_LOW_FLOOR_PCT
from quote_sources import fresh
from v7_patterns import POLICY as EMPIRICAL_POLICY
from v7_probability import VERSION, finite, price_identity, price_usable, utc

POLICY_ID = 'SELECTED_VALUE_AND_PRICE_EVIDENCE_20261129_V1'
EVIDENCE_ID = 'OBSERVED_COMPLETE_PRICE_POINTS_V1'


def premium_until(updated, kickoff):
    updated, kickoff = stamp(updated), stamp(kickoff)
    if not updated or not kickoff:
        return None
    # Same existing clock: six hours until the final three hours, then one.
    return min(kickoff, max(updated+timedelta(hours=1),
               min(updated+timedelta(hours=6), kickoff-timedelta(hours=3))))


def _observations(source):
    evidence = source.get('price_observation_evidence') or {}
    if (evidence.get('id') == EVIDENCE_ID
            and evidence.get('source_market_id') == source.get('id')
            and canonical_market(evidence.get('spec') or {}) == canonical_market(source.get('spec') or {})):
        return evidence.get('observations') or []
    # Read older genuine endpoints without inventing intermediate observations.
    audit = source.get('audit_partitions') or {}
    if (canonical_market(audit.get('spec') or {}) != canonical_market(source.get('spec') or {})
            or str(audit.get('bookmaker_id')) != str(source.get('bookmaker_id'))
            or audit.get('bet_id') != source.get('bet_id')):
        return []
    return [dict(point, bookmaker_id=audit['bookmaker_id'], bet_id=audit['bet_id'],
                 spec=audit['spec'], complete=True)
            for name in ('opening','current') if isinstance(point := audit.get(name), dict)]


def price_corroboration(record, source, as_of, kickoff, required_low_pct):
    """Two fresh actual points; cache re-reads cannot become new observations."""
    from matrix_quotes import partition
    _, token, expected = partition(source['spec'])
    weights = source.get('sensitivity_weights') or []
    statistics = record.get('statistics')
    if (not expected or not weights or not finite(statistics) or not 0 < statistics <= 1
            or not all(isinstance(pair,(list,tuple)) and len(pair)==2
                       and all(finite(v) and 0 <= v <= 1 for v in pair)
                       and sum(pair) <= 1+1e-9 for pair in weights)):
        return dict(confirmed=False, observations=0, books=0, valid_until=None)
    now = stamp(as_of)
    valid = {}
    for point in _observations(source):
        provider, observed = stamp(point.get('provider_updated_at')), stamp(point.get('observed_at'))
        odds = point.get('odds') or {}
        if (point.get('complete') is not True or point.get('bookmaker_id') is None
                or point.get('bet_id') != source.get('bet_id')
                or canonical_market(point.get('spec') or {}) != canonical_market(source['spec'])
                or not provider or not observed or not provider <= observed <= now
                or not fresh(point.get('provider_updated_at'), as_of, kickoff)
                or set(odds) != expected or not all(finite(v) and v > 1 for v in odds.values())):
            continue
        _, margin = fair(odds)
        odd = odds[token]
        if (not finite(margin) or not 0 <= margin <= 8
                or statistics*odd < 1-1e-12
                or 100*min(w*(odd-1)-loss for w,loss in weights)+1e-5 < required_low_pct):
            continue
        identity = (str(point['bookmaker_id']), provider, observed)
        valid[identity] = (odd, premium_until(point['provider_updated_at'], kickoff))
    selected = (str(source.get('bookmaker_id')), stamp(source.get('provider_updated_at')),
                stamp(source.get('quote_observed_at')))
    own = valid.get(selected)
    alternatives = [(identity,value) for identity,value in valid.items()
                    if identity[0] != selected[0] or
                    identity[1] != selected[1] and identity[2] != selected[2]]
    if not own or own[0] != source.get('odd') or not alternatives:
        return dict(confirmed=False, observations=len(valid),
                    books=len({key[0] for key in valid}), valid_until=None)
    expiry = min(own[1], max(value[1] for _,value in alternatives))
    return dict(confirmed=True, observations=len(valid), books=len({key[0] for key in valid}),
                valid_until=utc(expiry), basis='distinct_fresh_provider_observations')


def evaluate_selected(role, pick, record, source, as_of, kickoff, sensitivity, limits, coherent):
    reasons = []
    odd, p, ev, low = (record.get(k) for k in ('odd','calibrated','ev','ev_low'))
    quote = record.get('quote') or {}
    if (source.get('probability_model') != VERSION or not price_usable(source,as_of,kickoff)
            or not fresh(source.get('provider_updated_at'),as_of,kickoff)):
        reasons.append('fresh_executable_quote')
    if (source.get('id') != pick.get('source_market_id') or source.get('id') != record.get('source_market_id')
            or not price_identity(source) or not finite(odd) or odd <= 1
            or pick.get('odd') != odd or source.get('odd') != odd
            or not finite(p) or not 0 < p <= 1 or pick.get('probability') != p
            or str(quote.get('bookmaker_id')) != str(source.get('bookmaker_id'))
            or any(stamp(quote.get(k)) != stamp(source.get(k)) for k in
                   ('quote_observed_at','provider_updated_at'))):
        reasons.append('execution_identity')
    if record.get('supported') is not True or source.get('v7_supported') is not True:
        reasons.append('history')
    floor, lower, upper = limits.get(role,(2.,0.,0.))
    if not finite(p) or not finite(odd) or not floor <= p <= 1 or not lower <= odd <= upper:
        reasons.append('slot_limits')
    if not coherent:
        reasons.append('coherence')
    # Evaluate the existing numeric/structural Gold profile without a flow bonus,
    # a flow veto, or the old OCI/persistence saturation surcharge.
    view = dict(source, statistical_pct=100*p if finite(p) else None,
                ev_pct=100*ev if finite(ev) else None, ev_low_pct=100*low if finite(low) else None,
                oci=None, historical_oci=False, selected_movement=None, prematch_stable=True)
    gold = evaluate(view)
    reasons.extend(reason for reason in gold['reasons'] if reason != 'market')
    if 'coherence' in (source.get('opportunity') or {}).get('reasons',[]):
        reasons.append('coherence')
    required = gold['entry_min_ev_low_pct'] + (GOLD_EV_LOW_FLOOR_PCT if goal_market(source) is None else 0.)
    if (not finite(ev) or ev <= 0 or not finite(low) or 100*low+1e-5 < required
            or low > ev+1e-6):
        reasons.append('sensitivity')
    if record.get('opposite_conflict_flag'):
        reasons.append('opposite_value_conflict')
    reasons = list(dict.fromkeys(reasons))
    platinum = list(reasons)
    statistics = record.get('statistics')
    if not finite(statistics) or not finite(odd) or statistics*odd < 1-1e-12:
        platinum.append('pre_market_statistics_do_not_support_price')
    if (sensitivity.get('complete') is not True or not finite(sensitivity.get('scenarios'))
            or sensitivity['scenarios'] <= 0 or sensitivity.get('verified_contexts') != sensitivity['scenarios']):
        platinum.append('sensitivity_not_fully_verified')
    weights = source.get('sensitivity_weights') or []
    if (not weights or not finite(odd) or not finite(low)
            or not all(isinstance(pair,(list,tuple)) and len(pair)==2
                       and all(finite(v) for v in pair) for pair in weights)
            or not isclose(min(w*(odd-1)-loss for w,loss in weights),low,rel_tol=0,abs_tol=1e-6)):
        platinum.append('sensitivity_price_not_reproducible')
    corroboration = price_corroboration(record,source,as_of,kickoff,required)
    if not corroboration['confirmed']:
        platinum.append('price_corroboration_missing')
    until = premium_until(source.get('provider_updated_at'),kickoff)
    return dict(policy_id=POLICY_ID, evaluated_at=as_of,
                gold_reasons=reasons, platinum_reasons=list(dict.fromkeys(platinum)),
                tier='BLU' if reasons else 'GOLD' if platinum else 'PLATINUM',
                gold_valid_until=utc(until) if not reasons else None,
                platinum_valid_until=corroboration['valid_until'] if not platinum else None,
                gold_min_ev_low_pct=required, price_corroboration=corroboration,
                oci_role='descriptive_only', provider_updated_at=source.get('provider_updated_at'),
                quote_observed_at=source.get('quote_observed_at'), bookmaker_id=source.get('bookmaker_id'))


def current_tier(tier, proof, as_of, *, historical=False):
    if not isinstance(proof,dict) or proof.get('policy_id') not in (POLICY_ID, EMPIRICAL_POLICY) or historical:
        return tier
    now = stamp(as_of)
    gold, platinum = stamp(proof.get('gold_valid_until')), stamp(proof.get('platinum_valid_until'))
    if tier not in ('GOLD','PLATINUM'):
        return tier
    if not now or not gold or now >= gold:
        return 'BLU'
    return 'GOLD' if tier == 'PLATINUM' and (not platinum or now >= platinum) else tier


def current_pick(pick, as_of, *, historical=False):
    tier = current_tier(pick.get('tier'),pick.get('selected_qualification'),as_of,historical=historical)
    if tier == pick.get('tier'):
        return pick
    result = deepcopy(pick)
    result.update(tier=tier, badge={'BLU':'◆ BLU','GOLD':'● GOLD'}[tier])
    if tier == 'BLU':
        result.update(study_only=True, observation_only=True)
    return result
