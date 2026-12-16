"""Two independent engines (market / statistics) and their arbiter.

Bruno's direction, 16/12/2026: no 80/20 or 90/10 blend as judge. The market
speaks alone (price vs same-book fair, movement, margin/aggio, OCI), the
statistics speak alone (Campo vs fair in bands, lambda, first-half rates).
When they agree the pick is doubly validated; when they disagree the arbiter
counts true validations instead of averaging probabilities.

Evidence behind the bands (historical replay, 14,259 complete contracts):
- Campo-fair +2..+5pp is the trap zone: ROI -15.0% on 674 cases -> demote.
- Campo-fair +5..+10pp at odds 2.8-4.0: ROI +14.1% on 123 cases -> strong.
- Same-book fair is a market reference. Value at the offered price is
  assessed using the independent Campo estimate against 1/odd.
- Margin (aggio) above 8%: worse everywhere, but a blind veto hurt the
  shadow simulation -> ranking penalty, not cancellation.
- Favourite-steam-vulnerable goal markets: ROI +29%, GG HT +88.9% ->
  enters the three choices with a clear label, official only when price,
  margin and movement also pass.
- High odds alone are not validated (2 FT 2.8-4.0 alone ROI -21.6%):
  Colpaccio needs one strong validation plus a second one, else NO BET.
"""
import json

from v7_probability import finite, stamp

POLICY = 'TWO_ENGINES_REVIEW_20261216'
START = stamp('2026-12-16T00:00:00+01:00')


def active(as_of):
    at = stamp(as_of)
    return at is not None and at >= START
MIN_ODD = 1.70
TRAP_LOW_PP, TRAP_HIGH_PP = 2.0, 5.0
STRONG_LOW_PP, STRONG_HIGH_PP = 5.0, 10.0
MARGIN_LIMIT_PCT = 8.0

LABELS = {
    'market': 'Validato mercato',
    'statistics': 'Validato statistiche',
    'both': 'Validato mercato + statistiche',
    'none': 'Senza validazione forte',
}

# Goal markets where the favourite-steam-vulnerable pattern may enter the
# three choices (first-half goals first, then full-time over 3.5).
STEAM_GOAL_SPECS = {
    ('btts', 'ht', 'yes'), ('total', 'ht', 'over'),
    ('total', 'ft', 'over'), ('btts', 'ft', 'yes'),
}


def campo_band(row):
    """Campo vs fair in percentage points, classified in the replay bands."""
    campo, fair = row.get('statistics'), row.get('fair')
    if not finite(campo) or not finite(fair):
        return None, 'unavailable'
    diff_pp = 100 * (campo - fair)
    if TRAP_LOW_PP <= diff_pp < TRAP_HIGH_PP:
        return diff_pp, 'trap'
    # The replay supports this band only at odds 2.8–4.0. Avoid treating
    # larger differences or other price bands as historically strong.
    odd = row.get('odd')
    if STRONG_LOW_PP <= diff_pp <= STRONG_HIGH_PP and finite(odd) and 2.8 <= odd <= 4.0:
        return diff_pp, 'strong'
    if diff_pp >= STRONG_LOW_PP:
        return diff_pp, 'unverified'
    if diff_pp >= 0:
        return diff_pp, 'mild'
    return diff_pp, 'against'


def _steam_vulnerable(row, event):
    if row.get('niche_id') != 'fav_home_pt_vulnerable':
        factors = {f.get('id') for f in row.get('factors_triggered') or [] if isinstance(f, dict)}
        if 'vulnerable_favorite' not in factors:
            return False
    try:
        spec = json.loads(event)
    except (TypeError, ValueError):
        return False
    if (spec.get('kind'), spec.get('period'), spec.get('side')) not in STEAM_GOAL_SPECS:
        return False
    if spec.get('kind') == 'total' and spec.get('period') == 'ft' and spec.get('line') not in (2.5, 3.5):
        return False
    if spec.get('kind') == 'total' and spec.get('period') == 'ht' and spec.get('line') not in (1.5, 2.5):
        return False
    return True


def assess(row, event, market, field, origin):
    """Count true validations from each engine separately. No blending."""
    odd, fair = row.get('odd'), row.get('fair')
    features = row.get('features') or {}
    diff_pp, band = campo_band(row)
    margin = market.get('margin_pct')
    if not finite(margin):
        margin = features.get('margin_pct')
    oci, oci_state = features.get('oci'), features.get('oci_state')
    steam = _steam_vulnerable(row, event)
    # market_track has already verified the operator, price and partition.
    confirmed_price = (finite(odd) and odd > 1 and market.get('bookmaker_id') is not None
                       and market.get('state') == 'confirmed')
    valid_margin = finite(margin) and 0 <= margin <= MARGIN_LIMIT_PCT
    valid_oci = oci_state in ('current', 'neutral') and finite(oci) and oci >= 0
    steam_confirmed = steam and confirmed_price and valid_margin

    market_validations, statistics_validations = [], []
    if confirmed_price:
        market_validations.append('movimento_coerente')
    if valid_margin:
        market_validations.append('aggio_valido')
    if valid_oci:
        market_validations.append('oci_valido')
    if band == 'strong' and field.get('state') != 'unavailable':
        statistics_validations.append('campo_fascia_forte')
    elif field.get('state') == 'price':
        statistics_validations.append('campo_sopra_prezzo')
    if steam_confirmed:
        statistics_validations.append('favorita_vulnerabile')

    convergence = ('movimento_coerente' in market_validations and bool(statistics_validations))
    strong = []
    if confirmed_price and valid_margin and valid_oci:
        strong.append('mercato_confermato')
    if 'campo_sopra_prezzo' in statistics_validations:
        strong.append('campo_sopra_prezzo')
    if 'campo_fascia_forte' in statistics_validations:
        strong.append('campo_fascia_forte')
    if steam_confirmed:
        strong.append('favorita_vulnerabile')

    penalties = []
    if band == 'trap':
        penalties.append('zona_trappola_campo')
    if finite(margin) and margin > MARGIN_LIMIT_PCT:
        penalties.append('aggio_alto')
    if market.get('state') == 'volatile':
        penalties.append('movimento_volatile')

    directional_market = 'movimento_coerente' in market_validations
    if directional_market and statistics_validations:
        label = 'both'
    elif directional_market:
        label = 'market'
    elif statistics_validations:
        label = 'statistics'
    else:
        label = 'none'

    # Arbiter score: validations count, strong ones weigh more, the trap
    # zone and a high margin demote. Probability itself is not blended here.
    score = (2 * len(strong) + len(market_validations) + len(statistics_validations)
             - 3 * ('zona_trappola_campo' in penalties)
             - 2 * ('aggio_alto' in penalties)
             - 1 * ('movimento_volatile' in penalties))
    return {
        'policy_id': POLICY,
        'label': LABELS[label],
        'label_id': label,
        'market_validations': market_validations,
        'statistics_validations': statistics_validations,
        'strong_validations': strong,
        'penalties': penalties,
        'campo_diff_pp': diff_pp,
        'campo_band': band,
        'margin_pct': margin if finite(margin) else None,
        'oci': oci if finite(oci) else None,
        'oci_state': oci_state,
        'steam_vulnerable': steam,
        'steam_confirmed': steam_confirmed,
        'convergence': convergence,
        'score': score,
    }


def colpaccio_validated(assessment):
    """High odds need one strong validation plus a second true validation."""
    strong = set(assessment['strong_validations'])
    market = set(assessment['market_validations'])
    stats = set(assessment['statistics_validations'])
    # A composite market validation already includes movement, margin and OCI.
    # Require evidence from the other engine when that composite is the only
    # strong validation. Do not count convergence as another observation.
    if not strong:
        return False
    if 'mercato_confermato' in strong and stats:
        return True
    if (strong.intersection({'campo_fascia_forte', 'campo_sopra_prezzo', 'favorita_vulnerabile'})
            and 'movimento_coerente' in market):
        return True
    return False


def official_allowed(role, assessment):
    """Gate for the official slot; alternatives stay visible regardless."""
    if assessment['campo_band'] == 'trap' and not assessment['strong_validations']:
        return False, 'Zona trappola Campo senza validazione forte'
    if role == 'high_odds_shot' and not colpaccio_validated(assessment):
        return False, 'Colpaccio senza validazione forte: NO BET'
    return True, None
