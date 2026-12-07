"""Independent statistical-field and bookmaker-flow decision paths."""
import json
from math import isfinite

RULES_VERSION = 'V7_TWO_TRACK_FIELD_MARKET_20261207_V1'
NO_DATA = 'DATI_INSUFFICIENTI'


def finite(value):
    return type(value) in (int, float) and isfinite(value)


def build_field_verdict(profiles):
    from context_analysis import field_lambdas_without_peak
    rates = field_lambdas_without_peak(profiles or {})
    required = ('home_ht', 'away_ht', 'home_st', 'away_st', 'home_ft', 'away_ft')
    if not all(finite(rates.get(k)) and rates[k] >= 0 for k in required):
        return {'verdict': NO_DATA, 'basis': 'historical_without_peak', 'lambdas': rates}
    pt_home, pt_away = rates['home_ht'], rates['away_ht']
    st_home, st_away = rates['home_st'], rates['away_st']
    ft_home, ft_away = rates['home_ft'], rates['away_ft']
    pt, st, ft = pt_home + pt_away, st_home + st_away, ft_home + ft_away
    weaker = min(ft_home, ft_away)
    symmetry = 4 * pt_home * pt_away / (pt * pt) if pt > 0 else None
    share = pt / ft if ft > 0 else None
    if ft >= 2.65 and (weaker >= .90 or finite(symmetry) and symmetry >= .72):
        verdict = 'APERTA_EQUILIBRATA'
    elif pt >= 1.35 and finite(share) and share >= .44:
        verdict = 'RITMO_PT_ALTO'
    elif weaker < .85 or finite(symmetry) and symmetry < .65:
        verdict = 'DOMINIO_FAVORITA'
    elif ft <= 2.25:
        verdict = 'GARA_CHIUSA'
    else:
        verdict = 'NEUTRA'
    winner = '1' if ft_home > ft_away else '2' if ft_away > ft_home else None
    return {'verdict': verdict, 'basis': 'historical_without_peak',
            'lambda_pt': pt, 'lambda_st': st, 'lambda_ft': ft,
            'lambda_home': {'pt': pt_home, 'st': st_home, 'ft': ft_home},
            'lambda_away': {'pt': pt_away, 'st': st_away, 'ft': ft_away},
            'weaker_side_lambda': weaker, 'symmetry_pt': symmetry,
            'pt_share': share, 'field_winner': winner,
            'winner_margin': abs(ft_home - ft_away)}


def _spec(key, row):
    value = row.get('price_upgrade_control_market') or key
    try:
        return json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError):
        return {}


def _matches(records, kind, period, side=None, line=None):
    found = []
    for key, row in records.items():
        spec = _spec(key, row)
        if spec.get('kind') != kind or spec.get('period') != period:
            continue
        if side is not None and spec.get('side') != side:
            continue
        if line is not None and spec.get('line') != line:
            continue
        found.append((key, row, spec))
    return found


def _delta_values(row):
    features = row.get('features') or {}
    confirmation = row.get('confirmation') or {}
    values = []
    for value in (confirmation.get('opening_delta_pct'), features.get('opening_delta_pct'),
                  features.get('net_delta_pct'), features.get('delta_pct')):
        if finite(value) and value not in values:
            values.append(value)
    return values


def _delta(row):
    values = _delta_values(row)
    return values[0] if values else None


def _stable_or_down(row):
    values = _delta_values(row)
    if values:
        return all(value <= 0 for value in values)
    features = row.get('features') or {}
    return bool(row.get('quote_state') == 'stable' or features.get('opening_state') == 'stable'
                or features.get('latest_quote_retained') is True)


def _healthy(row):
    features = row.get('features') or {}
    margin, oci = features.get('margin_pct'), features.get('oci')
    return (finite(margin) and 0 <= margin <= 8 and finite(oci) and 0 <= oci < 50)


def _rising_without_confirmation(row):
    if not any(value > 2 for value in _delta_values(row)):
        return False
    label = (row.get('confirmation') or {}).get('label')
    return label == 'Rialzo senza conferma' or not (row.get('confirmation') or {}).get('value_qualified')


def _one(records, kind, period, side=None, line=None):
    rows = _matches(records, kind, period, side, line)
    return rows[0][1] if rows else {}


def classify_market(records):
    results = [item for item in _matches(records, 'result', 'ft')
               if item[2].get('side') in ('1', '2') and finite(item[1].get('odd'))]
    favorite_item = min(results, key=lambda item: (item[1]['odd'], item[2]['side']), default=None)
    favorite = {}
    if favorite_item:
        key, row, spec = favorite_item
        favorite = {'side': spec['side'], 'odd': row.get('odd'), 'delta_pct': _delta(row),
                    'margin_pct': (row.get('features') or {}).get('margin_pct'),
                    'oci': (row.get('features') or {}).get('oci'), 'source_market_id': row.get('source_market_id')}
    over25 = _one(records, 'total', 'ft', 'over', 2.5)
    over15pt = _one(records, 'total', 'ht', 'over', 1.5)
    ggpt = _one(records, 'btts', 'ht', 'yes')
    ggft = _one(records, 'btts', 'ft', 'yes')
    under25 = _one(records, 'total', 'ft', 'under', 2.5)
    closure_rows = [row for row in (over25, ggft, over15pt) if _rising_without_confirmation(row)]
    favorite_down_or_short = (finite(favorite.get('delta_pct')) and favorite['delta_pct'] < 0
                              or finite(favorite.get('odd')) and favorite['odd'] <= 1.45)
    ggpt_delta = _delta(ggpt)
    ggpt_oci = (ggpt.get('features') or {}).get('oci')
    over15pt_odd = over15pt.get('odd')
    contrarian = bool(finite(favorite.get('odd')) and 1.50 <= favorite['odd'] <= 1.69
        and finite(favorite.get('delta_pct')) and favorite['delta_pct'] < 0
        and ((finite(ggpt_delta) and ggpt_delta >= 5 and finite(ggpt_oci) and ggpt_oci < -50)
             or (finite(over15pt_odd) and 3.00 <= over15pt_odd <= 3.50
                 and any(value > 0 for value in _delta_values(over15pt)))))
    confirmed_goal = any(row and _healthy(row) and _stable_or_down(row)
                         and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
                         for row in (over25, over15pt))
    domain = bool(favorite_down_or_short and over25 and _healthy(over25)
                  and _stable_or_down(over25) and any(value > 0 for value in _delta_values(ggpt)))
    if contrarian:
        verdict = 'SOVRAPREZZO_CONTRARIAN'
    elif closure_rows:
        verdict = 'RIALZO_CHIUSURA'
    elif domain:
        verdict = 'DOMINIO_SENSO_UNICO'
    elif confirmed_goal:
        verdict = 'CONFERMA_GOL'
    else:
        verdict = NO_DATA
    return {'verdict': verdict, 'basis': 'same_prematch_snapshot_cross_market',
            'favorite': favorite,
            'markets': {
                'over25_ft': {'delta_pct': _delta(over25), 'odd': over25.get('odd'),
                              'margin_pct': (over25.get('features') or {}).get('margin_pct'),
                              'oci': (over25.get('features') or {}).get('oci')},
                'over15_pt': {'delta_pct': _delta(over15pt), 'odd': over15pt.get('odd'),
                              'margin_pct': (over15pt.get('features') or {}).get('margin_pct'),
                              'oci': (over15pt.get('features') or {}).get('oci')},
                'gg_pt': {'delta_pct': ggpt_delta, 'odd': ggpt.get('odd'), 'oci': ggpt_oci},
                'gg_ft': {'delta_pct': _delta(ggft), 'odd': ggft.get('odd')},
                'under25_ft': {'delta_pct': _delta(under25), 'odd': under25.get('odd')}},
            'healthy_aggio_limit_pct': 8.0, 'priority_aggio_pct': 6.5,
            'saturated_oci_floor': 50, 'closure_markets': len(closure_rows),
            'confirmed_goal_market': bool(confirmed_goal), 'contrarian_signal': bool(contrarian)}


def alignment(field, market):
    a, b = field.get('verdict'), market.get('verdict')
    if a == NO_DATA or b == NO_DATA:
        return 'DATI_INSUFFICIENTI'
    if a in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO') and b == 'CONFERMA_GOL':
        return 'CONVERGENZA_GOL'
    if a == 'DOMINIO_FAVORITA' and b == 'DOMINIO_SENSO_UNICO':
        return 'CONVERGENZA_DOMINIO'
    if a == 'GARA_CHIUSA' and b == 'RIALZO_CHIUSURA':
        return 'CONVERGENZA_GARA_CHIUSA'
    if b == 'SOVRAPREZZO_CONTRARIAN':
        return 'NICCHIA_CONTRARIAN'
    return 'DIVERGENZA'


def _edge_pp(row):
    fair = row.get('fair')
    probability = row.get('calibrated')
    return 100 * (probability - fair) if finite(probability) and finite(fair) else None


def candidate_allowed(role, event, row, field, market):
    verdict, bookmaker = field.get('verdict'), market.get('verdict')
    if verdict == NO_DATA or bookmaker == NO_DATA or not finite(row.get('odd')):
        return False
    try:
        spec = json.loads(event) if isinstance(event, str) else event
    except (TypeError, ValueError):
        return False
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    edge = _edge_pp(row)
    features = row.get('features') or {}
    margin = features.get('margin_pct')
    oci = features.get('oci')
    weak = field.get('weaker_side_lambda')
    weak_market = (finite(market.get('favorite', {}).get('odd'))
                   and market['favorite']['odd'] <= 1.45 and finite(weak) and weak < .85)
    if role == 'high_odds_shot':
        if kind == 'result' and side in ('1', '2'):
            return (3.00 <= row['odd'] <= 7.50 and row.get('supported') is True
                    and finite(edge) and edge >= 0 and field.get('field_winner') == side)
        if kind == 'btts' and period == 'ht' and side == 'yes':
            symmetrical = finite(field.get('symmetry_pt')) and field['symmetry_pt'] >= .72
            return (3.50 <= row['odd'] <= 6.50 and row.get('supported') is True
                    and (symmetrical or bookmaker == 'SOVRAPREZZO_CONTRARIAN')
                    and bookmaker in ('CONFERMA_GOL', 'SOVRAPREZZO_CONTRARIAN'))
        if kind == 'total' and period == 'ft' and side == 'over' and line == 3.5:
            return (finite(field.get('lambda_ft')) and field['lambda_ft'] >= 3.15
                    and finite(edge) and edge >= .5
                    and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
                    and bookmaker == 'CONFERMA_GOL')
        return False
    if kind == 'total' and period == 'ft' and side == 'under' and line == 2.5:
        return (verdict == 'GARA_CHIUSA' and bookmaker == 'RIALZO_CHIUSURA'
                and finite(edge) and 1.0 <= edge <= 6.0 and row['odd'] >= 1.60
                and finite(margin) and 0 <= margin <= 8.0)
    if period == 'sh' and ((kind == 'btts' and side == 'yes')
                           or (kind == 'total' and side == 'over' and line in (1.5, 2.5))):
        if not finite(edge) or edge < 0:
            return False
    if kind == 'btts' and period in ('ft', 'ht') and side == 'yes' and weak_market:
        if bookmaker != 'SOVRAPREZZO_CONTRARIAN':
            return False
    if kind == 'total' and side == 'over' and period == 'ft' and line == 3.5:
        return (finite(field.get('lambda_ft')) and field['lambda_ft'] >= 3.15
                and finite(edge) and edge >= .5
                and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
                and bookmaker == 'CONFERMA_GOL')
    if kind == 'result' and side in ('1', '2'):
        return (verdict == 'DOMINIO_FAVORITA' and field.get('field_winner') == side
                and bookmaker in ('DOMINIO_SENSO_UNICO', 'RIALZO_CHIUSURA'))
    if kind == 'total' and side == 'over' or kind == 'btts' and side == 'yes':
        if bookmaker == 'RIALZO_CHIUSURA':
            return False
        if bookmaker == 'CONFERMA_GOL' and verdict in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO'):
            if kind == 'total' and period == 'ft' and line == 2.5:
                return True
            if kind == 'btts' and period == 'ft':
                return not weak_market
            if kind == 'total' and period == 'ht' and line == 1.5:
                return (not row.get('opposite_conflict_flag')
                        and not (finite(row.get('opposite_ev')) and row['opposite_ev'] > 0))
            if period == 'sh':
                return True
        if (bookmaker == 'DOMINIO_SENSO_UNICO' and verdict == 'DOMINIO_FAVORITA'
                and kind == 'total' and period == 'ft' and line == 2.5):
            return True
    return False


def gold_gate_reasons(row):
    if not any(k in row for k in ('field_verdict', 'market_verdict', 'two_track_convergent')):
        return []
    reasons = []
    edge = row.get('vs_market_pp')
    if not finite(edge) or not .5 <= edge <= 6.0:
        reasons.append('two_track_vs_market_band')
    if row.get('two_track_convergent') is not True:
        reasons.append('two_track_no_convergence')
    spec = row.get('decision_spec') or {}
    goal = spec.get('side') in ('over', 'yes') and spec.get('kind') in ('total', 'btts')
    if goal and (row.get('confirmation') or {}).get('label') == 'Rialzo senza conferma':
        reasons.append('two_track_unconfirmed_rise')
    features = row.get('features') or {}
    margin, oci, persistence = features.get('margin_pct'), features.get('oci'), features.get('persistence')
    if not finite(margin) or margin > 8:
        reasons.append('two_track_aggio_8')
    if not finite(oci) or oci >= 50:
        reasons.append('two_track_oci_saturated_or_missing')
    if not finite(persistence) or persistence >= 1.0:
        reasons.append('two_track_persistence_saturated_or_missing')
    return reasons
