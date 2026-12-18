"""Versioned prematch factor catalogue and empirical certification."""
from hashlib import sha256

from multimarket_model import stamp
from v7_probability import finite

POLICY = 'v7-empirical-patterns-2'
EFFECTIVE = stamp('2026-11-30T00:00:00+01:00')
PERIOD = {'ht': ('ht', 'PT', 1.30), 'sh': ('st', 'ST', 1.50), 'ft': ('ft', 'FT', 2.65)}


def active(at):
    when = stamp(at)
    return when is not None and when >= EFFECTIVE


def triggered_factors(spec, rates, features, favorite=None):
    """Choose one pattern by a fixed order, independent of wins or sample size."""
    period = 'ht' if spec['kind'] == 'pt_btts_ft_total' else spec['period']
    suffix, tag, threshold = PERIOD[period]
    h, a = (rates.get(team + '_' + suffix) for team in ('home', 'away'))
    factors = []
    def add(code, label):
        factors.append({'id': code, 'label': label.replace('.', ',')})
    if all(finite(v) and v >= 0 for v in (h, a)):
        total = h + a
        add('lambda_' + suffix + ('_high' if total >= threshold else '_low'), f'λ {tag} {total:.2f}')
        if spec['kind'] == 'btts':
            weak = min(h, a)
            add('weak_at_least_one' if weak >= 1 else 'weak_below_one', f'λ squadra debole {weak:.2f}')
        elif total:
            symmetry = 4*h*a/total**2
            add('balanced' if symmetry >= .80 else 'asymmetric', f'Simmetria {tag} {100*symmetry:.0f}%')
        else:
            add('both_zero', f'Squadra debole {tag} a 0,00 gol attesi')
    margin, peak = features.get('margin_pct'), features.get('without_peak_pct')
    oci, persist = features.get('oci'), features.get('persistence')
    if finite(favorite) and 1.50 <= favorite <= 1.69:
        add('vulnerable_favorite', f'Favorita a {favorite:.2f}')
    elif finite(margin) and 0 <= margin <= 7.5:
        add('margin_65' if margin <= 6.5 else 'margin_75', f'Aggio {margin:.1f}%')
    elif finite(peak) and peak >= 80:
        add('peak_80', f'Tenuta senza picco {peak:.0f}%')
    elif features.get('oci_state') in ('current','neutral') and finite(oci) and 0 <= oci < 50:
        add('oci_0_50', f'OCI {oci:.0f}')
    elif finite(persist) and 0 < persist < 1:
        add('intermediate_flow', f'Persistenza {persist:.2f}')
    elif features.get('opposite_ev') is not None and features.get('opposite_conflict_flag') is False:
        add('no_opposite_conflict', 'Opposto verificato')
    return factors


def proposal_key(day, fixture_id, market):
    # Do not publish fixture IDs or link contracts across markets.
    return sha256(f'{day}|{fixture_id}|{market}'.encode()).hexdigest()


def macro_id(identifier):
    factors = identifier.split('+') if identifier else []
    return '+'.join(factors[:2]) if len(factors) >= 2 and all(factors[:2]) else None


def pattern(spec, rates, features, favorite=None):
    factors = triggered_factors(spec, rates, features, favorite)[:2]
    return macro_id('+'.join(f['id'] for f in factors)), factors


def cell(n=0, wins=0, odds_sum=0.):
    avg = odds_sum/n if n else None
    hit = 100*wins/n if n else None
    even = 100/avg if avg else None
    return dict(pattern_sample_n=n, pattern_wins=wins, pattern_avg_odd=avg,
                pattern_hit_rate_pct=hit, pattern_break_even_pct=even,
                pattern_hit_margin_pp=hit-even if n else None)


def certify(row, source, history, estimate=False):
    from opportunity_policy import empirical_gold_reasons
    from platinum_policy import empirical_platinum_reasons
    gold = empirical_gold_reasons(row, source, history, estimate)
    platinum = gold + empirical_platinum_reasons(row, history)
    return dict(policy_id=POLICY, tier='BLU' if gold else 'GOLD' if platinum else 'PLATINUM',
                gold_reasons=gold, platinum_reasons=platinum)


def relation(row, estimate=False):
    f = row['features']
    gain = row.get('price_upgrade_control_odd')
    upgrade = 100*(row['odd']/gain-1) if not estimate and finite(gain) and gain > 1 else None
    ev = None if estimate else row.get('ev')
    return dict(p_stat=row.get('statistics'), p_fair=row.get('fair'), p_cal=row.get('calibrated'),
                margin_pct=f.get('margin_pct'), ev=ev, price_upgrade_pct=upgrade,
                ev_state=('model_only' if estimate or ev is None else 'opposite_conflict'
                          if row.get('opposite_conflict_flag') else 'favorable' if ev > .01
                          else 'in_line' if ev >= -.01 else 'below_fair_price'),
                **{k:f.get(k) for k in ('fair_log_move','margin_log_move','paired_books','persistence',
                    'reversal','oci','oci_state','last_confirmed_oci','bookmakers_count')})


def certify_triad(row, source, history, origin, decision):
    """Certify a triad choice exactly as generation and audit must see it."""
    judged = {**row, 'decision_basis': decision['decision_basis'],
              'two_track_convergent': origin == 'CONVERGENZA_AB'}
    proof = certify(judged, source, history)
    arb = decision.get('two_engines') or {}
    if arb.get('policy_id') and decision.get('independent_tracks'):
        features = row.get('features') or {}
        proof['historical_checks'] = list(dict.fromkeys(proof['platinum_reasons']))
        gold = [r for r in proof['gold_reasons'] if r not in (
            'sample_20','margin_4pp','two_track_vs_market_band',
            'two_track_persistence_saturated_or_missing','two_track_oci_saturated_or_missing')]
        edge = row.get('vs_market_pp')
        if not finite(edge) or edge < .5 or edge > 15:
            gold.append('edge_missing_or_anomalous')
        if arb.get('label_id') != 'both':
            gold.append('dual_validation_required')
        oci = features.get('oci')
        if not finite(oci) or not 0 <= oci < 50 or features.get('oci_state') not in ('current','neutral'):
            gold.append('oci_unconfirmed')
        if features.get('reversal') is True:
            gold.append('reversal')
        platinum = gold + [r for r in proof['platinum_reasons'] if r in (
            'aggio_65','ft_over_drop','reversal_unverified')]
        if not finite(row.get('ev')) or row['ev'] <= 0:
            platinum.append('positive_ev_required')
        if not (finite(features.get('persistence')) and features['persistence'] > 0
                and (features.get('paired_books') or 0) >= 2 and finite(oci) and oci > 0):
            platinum.append('persistent_flow_required')
        if 'zona_trappola_campo' in arb.get('penalties', []):
            platinum.append('campo_trap')
        proof.update(gold_reasons=gold, platinum_reasons=platinum,
                     tier='BLU' if gold else 'GOLD' if platinum else 'PLATINUM')
    if not finite(row.get('ev')) or row['ev'] < 0:
        for gate in ('gold_reasons', 'platinum_reasons'):
            proof[gate].append('ev_negativo_o_assente')
        proof['tier'] = 'BLU'
    return proof
