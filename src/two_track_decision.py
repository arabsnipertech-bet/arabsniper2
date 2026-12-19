"""Independent statistical-field and bookmaker-flow decision paths."""
import json
from math import isfinite

RULES_VERSION = 'V7_TWO_TRACK_ACCREDITATION_20261208_V3'
NO_DATA = 'DATI_INSUFFICIENTI'


def finite(value):
    return type(value) in (int, float) and isfinite(value)


def _profile_sample_counts(profiles):
    counts = {}
    for side in ('home', 'away'):
        profile = (profiles or {}).get(side) or {}
        ft_rows = profile.get('rows') if isinstance(profile.get('rows'), list) else []
        ht_rows = profile.get('ht_rows') if isinstance(profile.get('ht_rows'), list) else []
        ft_n = profile.get('sample')
        ht_n = profile.get('ht_sample')
        if not isinstance(ft_n, int) or isinstance(ft_n, bool):
            ft_n = len(ft_rows)
        if not isinstance(ht_n, int) or isinstance(ht_n, bool):
            ht_n = len(ht_rows)
        counts[side] = {'ft': max(0, ft_n), 'pt': max(0, ht_n)}
    return counts


def _accreditation(grade, score, reason, **details):
    return {'grade': grade, 'score': score, 'reason': reason, **details}


def accredit_field(field, profiles=None, row=None):
    """Grade the field path from its peak-clean rates and historical sample."""
    verdict = (field or {}).get('verdict')
    stored_counts = (((field or {}).get('accreditation') or {}).get('sample_counts')
                     if profiles is None else None)
    counts = stored_counts or _profile_sample_counts(profiles or {})
    solid = all(counts.get(side, {}).get('ft', 0) >= 4
                and counts.get(side, {}).get('pt', 0) >= 4
                for side in ('home', 'away'))
    structural = verdict in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO',
                             'DOMINIO_FAVORITA', 'GARA_CHIUSA')
    if structural and solid:
        return _accreditation('FORTE', 90, 'scenario_statistico_netto_campione_solido',
                              sample_solid=True, sample_counts=counts)
    if (structural or verdict == 'NEUTRA') and row:
        edge, margin = _edge_pp(row), (row.get('features') or {}).get('margin_pct')
        ft, pt = field.get('lambda_ft'), field.get('lambda_pt')
        intermediate = (structural or finite(ft) and 2.40 <= ft < 2.65
                        or finite(pt) and 1.25 <= pt < 1.35)
        if intermediate and finite(edge) and edge >= 0 and finite(margin) and 0 <= margin <= 8:
            reason = ('scenario_statistico_netto_campione_parziale' if structural
                      else 'fascia_statistica_intermedia_con_prezzo_sano')
            return _accreditation('MEDIO', 60 if structural else 50, reason,
                                  sample_solid=False, sample_counts=counts)
    return _accreditation('NEUTRO', 0,
                          'prove_statistiche_chiare_assenti' if verdict != NO_DATA else 'dati_statistici_assenti',
                          sample_solid=solid, sample_counts=counts)


def build_field_verdict(profiles, lambda_pt_normal=None):
    from context_analysis import field_lambdas_without_peak
    profiles = profiles or {}
    rates = field_lambdas_without_peak(profiles)
    required = ('home_ht', 'away_ht', 'home_st', 'away_st', 'home_ft', 'away_ft')
    if not all(finite(rates.get(k)) and rates[k] >= 0 for k in required):
        result = {'verdict': NO_DATA, 'basis': 'historical_without_peak', 'lambdas': rates}
        from interceptor import pt_volatility_context
        result['pt_volatility'] = pt_volatility_context(profiles, lambda_pt_normal)
        result['accreditation'] = accredit_field(result, profiles)
        return result
    pt_home, pt_away = rates['home_ht'], rates['away_ht']
    st_home, st_away = rates['home_st'], rates['away_st']
    ft_home, ft_away = pt_home+st_home, pt_away+st_away  # coherent: FT=PT+ST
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
    result = {'verdict': verdict, 'basis': 'historical_without_peak',
              'lambda_pt': pt, 'lambda_st': st, 'lambda_ft': ft,
              'lambda_home': {'pt': pt_home, 'st': st_home, 'ft': ft_home},
              'lambda_away': {'pt': pt_away, 'st': st_away, 'ft': ft_away},
              'weaker_side_lambda': weaker, 'symmetry_pt': symmetry,
              'pt_share': share, 'field_winner': winner,
              'winner_margin': abs(ft_home - ft_away)}
    from interceptor import pt_volatility_context
    result['pt_volatility'] = pt_volatility_context(profiles, lambda_pt_normal)
    result['accreditation'] = accredit_field(result, profiles)
    return result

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


def _stable_neutral_snapshot(records, favorite_item, over25, over15pt, ggpt):
    """Neutral means a complete, same-snapshot market with flat prices and OCI=0."""
    result_x = _one(records, 'result', 'ft', 'x')
    result_1 = _one(records, 'result', 'ft', '1')
    result_2 = _one(records, 'result', 'ft', '2')
    rows = [item[1] for item in (favorite_item, (None, result_x, None)) if item]
    rows.extend((result_1, result_2, over25, over15pt, ggpt))
    if not all(row and finite(row.get('odd')) for row in rows):
        return False
    for row in rows:
        delta = _delta(row)
        oci = (row.get('features') or {}).get('oci')
        if not finite(delta) or abs(delta) > .25 or not finite(oci) or abs(oci) > .01:
            return False
    return True


def _market_accreditation(verdict, complete, neutral_stable, evidence_rows):
    if neutral_stable:
        return _accreditation('NEUTRO', 0, 'quote_stabili_oci_nullo',
                              snapshot_complete=True, active_signal=False)
    if verdict == NO_DATA:
        return _accreditation('NEUTRO', 0, 'snapshot_cross_mercato_insufficiente',
                              snapshot_complete=complete, active_signal=False)
    coherent = [row for row in evidence_rows if row and
                finite((row.get('features') or {}).get('margin_pct')) and
                0 <= row['features']['margin_pct'] <= 8 and
                finite((row.get('features') or {}).get('oci'))]
    if verdict == 'SOVRAPREZZO_CONTRARIAN':
        coherent = [row for row in coherent
                    if finite((row.get('features') or {}).get('oci'))
                    and row['features']['oci'] < -50]
    else:
        coherent = [row for row in coherent
                    if 0 <= row['features']['oci'] < 50]
    active_move = any(any(abs(value) > .25 for value in _delta_values(row))
                      or any(finite(value) and abs(value) > .01
                             for value in ((row.get('features') or {}).get('oci'),))
                      for row in evidence_rows if row)
    if complete and coherent:
        return _accreditation('FORTE', 90, 'segnale_cross_mercato_attivo_coerente',
                              snapshot_complete=True, active_signal=True,
                              evidence_markets=len(coherent))
    if active_move and coherent:
        return _accreditation('MEDIO', 55, 'segnale_attivo_snapshot_parziale',
                              snapshot_complete=complete, active_signal=True,
                              evidence_markets=len(coherent))
    return _accreditation('NEUTRO', 0, 'segnale_cross_mercato_non_accreditato',
                          snapshot_complete=complete, active_signal=False)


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
    outcome_sides = {item[2].get('side') for item in _matches(records, 'result', 'ft')
                     if finite(item[1].get('odd'))}
    snapshot_complete = bool({'1', 'x', '2'} <= outcome_sides
        and over25 and finite(over25.get('odd')) and over15pt and finite(over15pt.get('odd'))
        and ggpt and finite(ggpt.get('odd')))
    neutral_stable = _stable_neutral_snapshot(records, favorite_item, over25, over15pt, ggpt)
    if contrarian:
        verdict = 'SOVRAPREZZO_CONTRARIAN'
        evidence_rows = [ggpt]
    elif closure_rows:
        verdict = 'RIALZO_CHIUSURA'
        evidence_rows = closure_rows
    elif domain:
        verdict = 'DOMINIO_SENSO_UNICO'
        evidence_rows = [over25, ggpt, favorite_item[1] if favorite_item else None]
    elif neutral_stable:
        verdict = 'NEUTRA'
        evidence_rows = []
    elif confirmed_goal:
        verdict = 'CONFERMA_GOL'
        evidence_rows = [row for row in (over25, over15pt)
                         if row and _healthy(row) and _stable_or_down(row)]
    else:
        verdict = NO_DATA
        evidence_rows = []
    market = {'verdict': verdict, 'basis': 'same_prematch_snapshot_cross_market',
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
            'snapshot_complete': snapshot_complete, 'neutral_stable': neutral_stable,
            'healthy_aggio_limit_pct': 8.0, 'priority_aggio_pct': 6.5,
            'saturated_oci_floor': 50, 'closure_markets': len(closure_rows),
            'confirmed_goal_market': bool(confirmed_goal), 'contrarian_signal': bool(contrarian)}
    market['accreditation'] = _market_accreditation(
        verdict, snapshot_complete, neutral_stable, evidence_rows)
    return market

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


def _grade_field(field, row):
    accreditation = (field or {}).get('accreditation') or {}
    grade = accreditation.get('grade')
    if grade in ('FORTE', 'MEDIO', 'NEUTRO'):
        if grade == 'NEUTRO':
            return accredit_field(field, row=row)
        return accreditation
    return accredit_field(field, row=row)


def _grade_market(market):
    accreditation = (market or {}).get('accreditation') or {}
    if accreditation.get('grade') in ('FORTE', 'MEDIO', 'NEUTRO'):
        return accreditation
    verdict = market.get('verdict')
    if verdict == 'NEUTRA' and market.get('neutral_stable'):
        return _accreditation('NEUTRO', 0, 'quote_stabili_oci_nullo', active_signal=False)
    if verdict in ('CONFERMA_GOL', 'DOMINIO_SENSO_UNICO', 'RIALZO_CHIUSURA',
                   'SOVRAPREZZO_CONTRARIAN'):
        return _accreditation('MEDIO', 55, 'verdetto_mercato_senza_qualita_verificata',
                              active_signal=True)
    return _accreditation('NEUTRO', 0, 'dati_mercato_assenti', active_signal=False)


def _concordant_paths(field, market):
    a, b = field.get('verdict'), market.get('verdict')
    if a in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO') and b == 'CONFERMA_GOL':
        return True
    if a == 'DOMINIO_FAVORITA' and b == 'DOMINIO_SENSO_UNICO':
        return True
    if a == 'GARA_CHIUSA' and b == 'RIALZO_CHIUSURA':
        return True
    return (b == 'SOVRAPREZZO_CONTRARIAN'
            and finite(field.get('symmetry_pt')) and field['symmetry_pt'] >= .72)


def _supports_field(role, spec, row, field, edge, market):
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    verdict = field.get('verdict')
    ft, pt = field.get('lambda_ft'), field.get('lambda_pt')
    weak = field.get('weaker_side_lambda')
    if kind == 'total' and period == 'ft' and side == 'under' and line == 2.5:
        return (verdict == 'GARA_CHIUSA' and finite(edge) and 1.0 <= edge <= 6.0
                and finite(row.get('odd')) and row['odd'] >= 1.60
                and finite((row.get('features') or {}).get('margin_pct'))
                and 0 <= row['features']['margin_pct'] <= 8
                and market.get('verdict') in ('RIALZO_CHIUSURA', 'NEUTRA', NO_DATA))
    if kind == 'result' and period == 'ft' and side in ('1', '2'):
        return verdict == 'DOMINIO_FAVORITA' and field.get('field_winner') == side
    if kind == 'total' and period == 'ft' and side == 'over' and line == 2.5:
        strong = verdict in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO') and finite(ft) and ft >= 2.65
        intermediate = (verdict == 'NEUTRA' and finite(ft) and 2.50 <= ft < 2.65
                        and finite(edge) and edge >= 0)
        return strong or intermediate
    if kind == 'total' and period == 'ht' and side == 'over' and line == 1.5:
        strong = verdict in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO') and finite(pt) and pt >= 1.35
        intermediate = (verdict == 'NEUTRA' and finite(pt) and pt >= 1.25
                        and finite(edge) and edge >= 0)
        return (strong or intermediate) and not row.get('opposite_conflict_flag') \
            and not (finite(row.get('opposite_ev')) and row['opposite_ev'] > 0)
    if kind == 'btts' and period == 'ft' and side == 'yes':
        return (verdict == 'APERTA_EQUILIBRATA' and finite(weak) and weak >= .85
                and row.get('supported') is True)
    return False


def _supports_market(role, spec, row, field, market, edge):
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    verdict = market.get('verdict')
    favorite = market.get('favorite') or {}
    if kind == 'result' and period == 'ft' and side in ('1', '2'):
        return (verdict in ('DOMINIO_SENSO_UNICO', 'RIALZO_CHIUSURA')
                and favorite.get('side') == side)
    if kind == 'total' and period == 'ft' and side == 'under' and line == 2.5:
        return verdict == 'RIALZO_CHIUSURA' and _supports_field(
            role, spec, row, field, edge, market)
    if kind == 'total' and period == 'ft' and side == 'over' and line == 2.5:
        return (verdict in ('CONFERMA_GOL', 'DOMINIO_SENSO_UNICO')
                and _stable_or_down(row)
                and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma')
    if kind == 'total' and period == 'ht' and side == 'over' and line == 1.5:
        return (verdict == 'CONFERMA_GOL' and _stable_or_down(row)
                and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
                and not row.get('opposite_conflict_flag')
                and not (finite(row.get('opposite_ev')) and row['opposite_ev'] > 0))
    if kind == 'btts' and period == 'ft' and side == 'yes':
        weak = field.get('weaker_side_lambda')
        weak_favorite = (finite(favorite.get('odd')) and favorite['odd'] <= 1.45
                         and finite(weak) and weak < .85)
        return (verdict == 'CONFERMA_GOL' and not weak_favorite
                and not _rising_without_confirmation(row))
    if role == 'high_odds_shot' and kind == 'btts' and period == 'ht' and side == 'yes':
        return verdict == 'SOVRAPREZZO_CONTRARIAN'
    if role == 'high_odds_shot' and kind == 'total' and period == 'ft' and side == 'over' and line == 3.5:
        return verdict == 'CONFERMA_GOL'
    return False


def candidate_decision(role, event, row, field, market):
    """Return a path basis only when a credited path supports this exact contract."""
    try:
        spec = json.loads(event) if isinstance(event, str) else event
    except (TypeError, ValueError):
        return {'allowed': False, 'decision_basis': 'NO_BET', 'reason': 'mercato_non_valido'}
    if not isinstance(spec, dict) or not finite(row.get('odd')):
        return {'allowed': False, 'decision_basis': 'NO_BET', 'reason': 'quota_non_eseguibile'}
    kind, period, side, line = (spec.get(k) for k in ('kind', 'period', 'side', 'line'))
    edge = _edge_pp(row)
    features = row.get('features') or {}
    margin, oci = features.get('margin_pct'), features.get('oci')
    if not finite(margin) or not 0 <= margin <= 8:
        return {'allowed': False, 'decision_basis': 'NO_BET', 'reason': 'aggio_fuori_soglia'}
    weak = field.get('weaker_side_lambda')
    favorite = market.get('favorite') or {}
    weak_favorite = (finite(favorite.get('odd')) and favorite['odd'] <= 1.45
                     and finite(weak) and weak < .85)
    if kind == 'btts' and period in ('ft', 'ht') and side == 'yes' and weak_favorite:
        if not (period == 'ht' and role == 'high_odds_shot'
                and market.get('verdict') == 'SOVRAPREZZO_CONTRARIAN'):
            return {'allowed': False, 'decision_basis': 'NO_BET',
                    'reason': 'gg_bloccato_favorita_sbilanciata'}
    goal_market = kind in ('total', 'btts') and side in ('over', 'yes')
    if goal_market and (row.get('confirmation') or {}).get('label') == 'Rialzo senza conferma':
        return {'allowed': False, 'decision_basis': 'NO_BET', 'reason': 'rialzo_senza_conferma'}
    if market.get('verdict') == 'RIALZO_CHIUSURA' and goal_market:
        return {'allowed': False, 'decision_basis': 'NO_BET', 'reason': 'mercato_gol_in_chiusura'}
    if period == 'sh' and (not finite(edge) or edge < 0):
        return {'allowed': False, 'decision_basis': 'NO_BET', 'reason': 'vs_mercato_secondo_tempo_negativo'}

    field_grade = _grade_field(field, row)
    market_grade = _grade_market(market)
    field_level, market_level = field_grade.get('grade'), market_grade.get('grade')
    aligned = _concordant_paths(field, market)
    if field_level in ('FORTE', 'MEDIO') and market_level in ('FORTE', 'MEDIO') and aligned:
        basis = 'CONVERGENZA'
    elif market_level == 'FORTE':
        basis = 'PREVALENZA_MERCATO'
    elif (field_level in ('FORTE', 'MEDIO') and market_level == 'NEUTRO'
          and market.get('neutral_stable') is True):
        basis = 'PREVALENZA_CAMPO'
    else:
        return {'allowed': False, 'decision_basis': 'NO_BET',
                'reason': 'entrambi_neutri_o_conflitto_non_risolto',
                'field_accreditation': field_grade, 'market_accreditation': market_grade}
    if (basis == 'PREVALENZA_CAMPO'
            and role in ('most_probable', 'recommended_alternative')
            and (not finite(edge) or edge < -.5)):
        return {'allowed': False, 'decision_basis': 'NO_BET',
                'reason': 'prezzo_statistico_sotto_meno_0_5pp',
                'field_accreditation': field_grade, 'market_accreditation': market_grade}

    field_support = _supports_field(role, spec, row, field, edge, market)
    market_support = _supports_market(role, spec, row, field, market, edge)

    if period == 'sh':
        # A match-wide goal signal alone does not accredit a second-half price.
        gg = kind == 'btts' and side == 'yes'
        st_goal = gg or (kind == 'total' and side == 'over' and line in (1.5, 2.5))
        st_history = (row.get('history_support') or {}).get('periods') or {}
        probability = row.get('statistics')
        allowed = (st_goal and basis == 'CONVERGENZA' and market.get('verdict') == 'CONFERMA_GOL'
                   and not (gg and finite(favorite.get('odd')) and favorite['odd'] <= 1.35)
                   and row.get('supported') is True and st_history.get('sh') == 'supported'
                   and finite(field.get('lambda_st')) and field['lambda_st'] > 0
                   and finite(probability) and 0 < probability <= 1 and probability * row['odd'] >= 1
                   and _healthy(row) and _stable_or_down(row))
    elif role == 'high_odds_shot':
        if kind == 'result' and period == 'ft' and side in ('1', '2'):
            allowed = (3.00 <= row['odd'] <= 7.50 and row.get('supported') is True
                       and finite(edge) and edge >= 0 and field.get('field_winner') == side
                       and field_level in ('FORTE', 'MEDIO')
                       and (basis == 'PREVALENZA_CAMPO' or market_support))
        elif kind == 'btts' and period == 'ht' and side == 'yes':
            symmetrical = finite(field.get('symmetry_pt')) and field['symmetry_pt'] >= .72
            contrarian = (market.get('verdict') == 'SOVRAPREZZO_CONTRARIAN'
                          and market_level == 'FORTE')
            allowed = (3.50 <= row['odd'] <= 6.50 and row.get('supported') is True
                       and finite(edge) and edge >= 0 and (symmetrical or contrarian)
                       and (symmetrical and basis != 'PREVALENZA_MERCATO' or market_support))
        elif kind == 'total' and period == 'ft' and side == 'over' and line == 3.5:
            allowed = (finite(field.get('lambda_ft')) and field['lambda_ft'] >= 3.15
                       and finite(edge) and edge >= .5 and field_level in ('FORTE', 'MEDIO')
                       and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
                       and (basis != 'PREVALENZA_MERCATO' or market_support))
        else:
            allowed = False
    elif kind == 'total' and period == 'ft' and side == 'over' and line == 3.5:
        allowed = (finite(field.get('lambda_ft')) and field['lambda_ft'] >= 3.15
                   and finite(edge) and edge >= .5 and field_level in ('FORTE', 'MEDIO')
                   and market.get('verdict') != 'RIALZO_CHIUSURA'
                   and (row.get('confirmation') or {}).get('label') != 'Rialzo senza conferma'
                   and (basis != 'PREVALENZA_MERCATO' or market_support))
    elif kind == 'total' and period == 'ft' and side == 'under' and line == 2.5:
        allowed = _supports_field(role, spec, row, field, edge, market) \
            and (basis != 'PREVALENZA_MERCATO' or market_support)
    else:
        allowed = field_support if basis == 'PREVALENZA_CAMPO' else market_support \
            if basis == 'PREVALENZA_MERCATO' else field_support and market_support

    reason = 'supporto_' + basis.lower() if allowed else 'mercato_non_coerente_con_il_binario_accreditato'
    if period == 'sh' and allowed:
        reason = 'convergenza_sulla_linea_secondo_tempo'
    return {'allowed': bool(allowed), 'decision_basis': basis if allowed else 'NO_BET',
            'reason': reason, 'field_accreditation': field_grade,
            'market_accreditation': market_grade, 'concordant_paths': aligned}


def candidate_allowed(role, event, row, field, market):
    return candidate_decision(role, event, row, field, market).get('allowed') is True

def gold_gate_reasons(row):
    if not any(k in row for k in ('field_verdict', 'market_verdict', 'two_track_convergent')):
        return []
    reasons = []
    edge = row.get('vs_market_pp')
    if not finite(edge) or not .5 <= edge <= 6.0:
        reasons.append('two_track_vs_market_band')
    if row.get('two_track_convergent') is not True:
        reasons.append('two_track_no_convergence')
    if row.get('decision_basis') is not None and row.get('decision_basis') != 'CONVERGENZA':
        reasons.append('two_track_non_convergent_basis')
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
