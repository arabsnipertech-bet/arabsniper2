"""Sessione giornaliera judge (Bruno design, approved 20/12/2026).

Goal: the most probable choices of the day's session, by kickoff time, to
build a single/double/multiple. Not long-period fair/ROI: unplayed picks
stay out of every count. Every match with a sensible binary quote gets a
proposal: without a proven relation it is BLU (evaluable, never promoted
into the automatic single/double/multiple). NO BET only when no sensible
binary quote exists (odd 1.70-5.00, verifiable fair, margin in cap).
Alternatives without a relation are STUDIO (first) then OSSERVAZIONE;
alternatives with a relation keep GOLD/PLATINUM.

Per match every available API quote is read. The probability shown is the
same-book fair probability (executable odd cleaned of the book margin).
V6 unified probability list: no reserved group slots. Over 2,5 FT and
every other binary market compete on equal terms; only incoherence,
near-duplicate family, reserved combo and contrary sign are exceptions,
with the reason written when an alternative outranks a main choice.
V7 PT/ST rule: Over 1,5 ST normally first; Over 1,5 PT main only
inside the agreed probability/odd/difference/ratio gate, PT Gold
only both drought + both prolific peaks at 2,30-2,99, one strong
drought without both peaks vetoes PT promotion, weak drought at
2,60-2,99 is shadow only.

GOLD = one specific proven relation, PLATINUM = two or more independent
relations. Relations are defined in advance and only these two promote:
- favorita_vulnerabile: home favourite 1.35-1.70 dropping strongly
  (1X2 fair +1.0pp or more) while conceding / with a vulnerable defence
  and an away side able to score (the documented steam niche), for goal
  markets. Historic replay: ROI +29%, GG PT +88.9% (two_engines).
- pt_volatilita: both teams scoreless in their last PT match(es) with a
  prolific PT peak history, statistical lambda PT floor and a good price.
  Historic study: 42 cases, 50.0% at 2.54, ROI +27.3% (18/12/2026).
- prezzo_movimento: coherent price and movement. Since 22/12/2026
  (Bruno, Boxing Day B) it is SUPPORT only, never a promoting relation:
  history did not show it separating winners from losers inside its odds
  band, yet it dominated Gold (60/84 Gold/Platinum selections 20/12).
  Alone it stays BLU (STUDIO/OSSERVAZIONE as an alternative, by
  position); beside one true relation the choice is GOLD, never
  PLATINUM from price+movement. It remains a visible secondary reason
  and a prospective tag. Since 29/12/2026 it is NOT an ordering
  preference either: support hid the higher-fair opposite side
  (Under 2,5 46% main over Over 2,5 51% alternative, Melbourne
  29/12) and let group-5 markets replace higher-priority groups.
  Only a true relation prefers inside a group. Ordering revised
  30/12/2026 (Bruno, Brisbane lesson): probability first. The order
  score is fair probability + a small 2pp bonus for a true relation
  only; price+movement support earns no bonus, the PT-rhythm bonus
  and the contrary-movement penalty are gone (a contrary movement
  still vetoes promotion and is written in the reason, it no longer
  reorders by itself). Main selections are the three most probable coherent choices from the
  unified list, shown in probability order; weak GG drops naturally. 1X2 is prudent: price
  and movement neither push a sign nor hide the contrary sign,
  which stays visible in the alternatives. Drought is written in
  full (who, how many matches, peak); drought without a peak is
  'digiuno senza conferma', never a signal. Low PT means are
  'medie PT basse', and 'primo tempo contrastante' when the market
  prices the first half less closed than the means. Bonuses order
  only: they never create a relation, Gold level or
  automatic-multiple entry.
  The old
  rule (price+movement promotes) is recorded in shadow for the Boxing
  Day comparison and is never shown as Gold.
Generic statistics, Campo above fair, convergence and OCI never promote:
history showed they do not discriminate. Campo is recorded for audit only.

Evidence regulation 21/12/2026, revised 27/12/2026 (recording only, NO
Gold promotion from any shadow arm):
- shadow A: same groups/coherence, but inside a group fair probability
  orders first and a TRUE proven relation only breaks the tie within
  2pp. Since 27/12 price+movement support earns no shadow A bonus: the
  earlier series credited support as if it were a relation, so the
  version bump marks a new series that must not be pooled with it;
- shadow B: the Over 0,5 PT + Over 0,5 ST combo with fair >= 48% and
  odd <= 1.95, recorded as its own prospective arm. Since 27/12 the
  combo is never a main selection while another sensible quote exists:
  it stays the reserved alternative, and only as the sole sensible
  quote does it appear as a main Blu proposal (propose always);
- shadow arms (27/12): Campo-vs-fair bands recorded per match with the
  shadow version (Over 3,5 FT, segno 1 only, tight combo, Over 2,5 FT
  in three Campo bands, Over 1,5 PT Campo >= +10pp tag, GG PT both
  scored frequency over the last 8 when Campo exists). Arms read every
  binary candidate with a verifiable fair/odd, even outside the visible
  odds band, so a specified fair range is not silently truncated;
- prospective tags prezzo_movimento / pt_volatilita on every recorded
  candidate, kept even when a contrary movement vetoes promotion, so the
  tag evidence settles separately from the level it did or did not earn.
Shadow/tags/arms never feed back into level, promoted or the automatic
single/double/multiple, and are never shown in Gold. Promotion needs
settled prospective cases in two halves first (auditor/triad_studies.py).

Only binary markets can be selected: for Asian/handicap/DNB contracts the
same-book fair is not a pure win probability (push/half settlement), so it
is not comparable in a session multiple. They are recorded as discarded.

1/1/2027 (Bruno, Western Sydney-Macarthur): an open reading must not
be dominated by Under/No Goal main choices. In an open match (field
verdict APERTA_EQUILIBRATA/RITMO_PT_ALTO, trimmed FT means >= 3,00 as
shown on the card, or lambda FT >= 2,65) with a sensible goal choice
(fair >= 35%, main-allowed), at most one Under/No Goal stays in the
main selections; the other slots go to the most probable coherent
choices in the usual priority order. If the goal choice is blocked
only by that one Under/No Goal and is within 12pp of it, they swap
(Western: Over 3,5 FT 44% replaces Under 3,5 FT 55% as main, the
Under stays a Studio alternative with the reason written). Probabilities
never change and no penalty is invented: composition only, bounded by
the 12pp swap gap; a much weaker goal choice does not replace a far
more probable Under. Closed/balanced matches keep pure probability
order. Every alternative more probable than the weakest main choice
carries a written reason (open match, incoherent with the mains,
second half more probable, goal timing differs, same market family),
or it is swapped into the mains by the rule above.

1/1/2027 (Bruno, Wellington-Newcastle): in an open match reading
'Ritmo PT alto', Under 1,5 PT must not sit as a main choice while
Over 1,5 PT at fair >= 40% and within 12pp of the Under is only an
alternative. They swap composition only: Over 1,5 PT enters the mains
as STUDIO da valutare (never Gold from this swap), Under 1,5 PT stays
a visible alternative with the reason written. Probabilities, odds
and ordering scores never change; below 40% or more than 12pp behind
the Under, the normal composition stands.

This module is the single judge: Fast (Python) and the proximity Worker
(proximity.mjs) implement exactly the same rules and are parity-tested.
"""
from itertools import product
from math import isfinite

POLICY = 'SESSIONE_GIORNALIERA_20270101_V11'
SHADOW_VERSION = 'SHADOW_EVIDENZA_20261231_V7'
# 30/12/2026 PT/ST rule (Bruno): Over 1,5 ST is normally first.
# Over 1,5 PT is a main choice only at fair >= 40%, odd 2,10-2,45,
# no more than 12pp below the same-match Over 1,5 ST and paying at
# least 1,30x the ST odd. PT Gold needs both teams in drought with
# both prolific peaks at odd 2,30-2,99. PT 35-40% stays a visible
# alternative; below 35% or 13pp+ below ST it is never main while
# another sensible choice exists. One team in strong drought
# without both peaks vetoes PT promotion. Weak drought at odd
# 2,60-2,99 is a recording-only shadow arm.
PT_MAIN_FAIR_MIN = 0.40
PT_MAIN_ODD_MIN, PT_MAIN_ODD_MAX = 2.10, 2.45
PT_MAIN_MAX_DIFF_PP = 12.0
PT_MAIN_MIN_ODD_RATIO = 1.30
PT_GOLD_ODD_MIN, PT_GOLD_ODD_MAX = 2.30, 2.99
PT_ALT_FAIR_MIN = 0.35
SHADOW_A_RELATION_TIE_PP = 2.0
SHADOW_B_COMBO_FAIR_MIN = 0.48
SHADOW_B_COMBO_ODD_MAX = 1.95
EVIDENCE_TAGS = ('prezzo_movimento', 'pt_volatilita')
ODD_MIN, ODD_MAX = 1.70, 5.00
MARGIN_MAX_PCT = 8.0
# Only Over 0,5 PT + Over 0,5 ST (halves_total .5/.5) gets the wider cap:
# its combined book margin is structurally higher than a single market.
COMBO_05_MARGIN_MAX_PCT = 10.5
MOVEMENT_MIN_PP = 0.5
MOVEMENT_VETO_PP = -1.0
# 30/12/2026: probability first, a true relation is a small bonus.
RELATION_ORDER_BONUS_PP = 2.0
# Market prices the first half less closed than low PT means when
# Over 1,5 PT fair reaches this (or Over 0,5 PT fair >= 68%).
PT_MARKET_OPEN_OVER15_FAIR = 0.35
PT_MARKET_OPEN_OVER05_FAIR = 0.68
PT_MEANS_LOW_MAX = 0.95
FAVORITE_DROP_MIN_PP = 1.0
# 1/1/2027 open-match composition (Bruno): see module docstring.
OPEN_FT_MEANS_MIN = 3.0
OPEN_LAMBDA_FT_MIN = 2.65
OPEN_GOAL_FAIR_MIN = 0.35
OPEN_SWAP_MAX_DIFF_PP = 12.0
OPEN_LOW_GOAL_MAIN_MAX = 1
JOINT_KINDS = {'halves_total', 'pt_ft_total', 'pt_btts_ft_total', 'both_halves'}
RELATION_LABELS = {
    'favorita_vulnerabile': 'Favorita in calo, difesa debole',
    'pt_volatilita': 'Digiuno entrambe, storia gol presente',
    'prezzo_movimento': 'Quota in calo',
}
GROUP_LABELS = {1: 'Over PT/ST', 2: 'GG PT/ST', 3: '1X2', 4: 'Combo', 5: 'Altre'}


def finite(value):
    return type(value) in (int, float) and isfinite(value)


def group_of(spec):
    kind, period, side = spec.get('kind'), spec.get('period'), spec.get('side')
    if kind == 'total' and side == 'over' and period in ('ht', 'sh'):
        return 1
    if kind == 'btts' and side == 'yes' and period in ('ht', 'sh'):
        return 2
    if kind == 'result' and period == 'ft':
        return 3
    if kind in JOINT_KINDS:
        return 4
    return 5


def is_binary(spec):
    kind, side, line = spec.get('kind'), spec.get('side'), spec.get('line')
    if kind in JOINT_KINDS:
        return True
    if kind == 'result':
        return side in ('1', 'x', '2')
    if kind == 'btts':
        return side in ('yes', 'no')
    if kind == 'total':
        return side in ('over', 'under') and finite(line) and line % 1 == 0.5
    return False


def _wins(spec, home_ht, away_ht, home_st, away_st):
    kind, period, side, line, extra = (spec.get('kind'), spec.get('period'),
                                       spec.get('side'), spec.get('line'), spec.get('extra'))
    scores = {'ht': (home_ht, away_ht), 'sh': (home_st, away_st),
              'ft': (home_ht + home_st, away_ht + away_st)}
    home, away = scores.get(period, scores['ft'])
    if kind == 'result':
        result = '1' if home > away else '2' if away > home else 'x'
        return result == side
    if kind == 'total':
        return home + away > line if side == 'over' else home + away < line
    if kind == 'btts':
        return (home > 0 and away > 0) == (side == 'yes')
    if kind == 'halves_total':
        return home_ht + away_ht > line and home_st + away_st > extra
    if kind == 'pt_ft_total':
        return home_ht + away_ht > line and home + away > extra
    if kind == 'pt_btts_ft_total':
        return home_ht > 0 and away_ht > 0 and home + away > line
    if kind == 'both_halves':
        home_both = home_ht > 0 and home_st > 0
        away_both = away_ht > 0 and away_st > 0
        return home_both if side == 'home' else away_both if side == 'away' else home_both and away_both
    return False


def coherent(specs):
    """True when one PT+ST scoreline settles every selection as a win."""
    specs = [s for s in specs if s]
    if len(specs) < 2:
        return True
    return any(all(_wins(spec, *score) for spec in specs)
               for score in product(range(5), repeat=4))


def is_over15(spec, period):
    return (spec.get('kind') == 'total' and spec.get('period') == period
            and spec.get('side') == 'over' and spec.get('line') == 1.5)


def _goal_market(spec):
    return ((spec.get('kind') == 'total' and spec.get('side') == 'over')
            or (spec.get('kind') == 'btts' and spec.get('side') == 'yes')
            or spec.get('kind') in JOINT_KINDS)


def _low_goal(spec):
    return ((spec.get('kind') == 'total' and spec.get('side') == 'under')
            or (spec.get('kind') == 'btts' and spec.get('side') == 'no'))


def period_means_total(means, period):
    """Trimmed period means total, same cross/sample rule as the card.

    Display (lateral-matrix meanValues): each side is the average of
    its trimmed scored and the opponent's trimmed conceded, a mean
    needs a retained sample >= 3, and a zero from a sample under 5
    (or no sample proof) is missing, never 0,00.
    """
    means = means or {}

    def value(entry, key):
        entry = entry or {}
        sample = entry.get('trimmed_sample')
        number = entry.get(key)
        if not finite(number) or number < 0:
            return None
        if finite(sample) and sample < 3:
            return None
        if number == 0 and (not finite(sample) or sample < 5):
            return None
        return number

    sides = []
    for side, other in (('home', 'away'), ('away', 'home')):
        scored = value((means.get(side) or {}).get(period), 'trimmed_scored')
        conceded = value((means.get(other) or {}).get(period),
                         'trimmed_conceded')
        if scored is None or conceded is None:
            return None
        sides.append((scored + conceded) / 2)
    return sum(sides)


def ft_means_total(means):
    return period_means_total(means, 'ft')


def pt_means_total(means):
    # The card's 'Ritmo PT alto' tag reads this trimmed observed PT
    # total; the session judge must read the same number, never the
    # PT lambda (Wellington 1/1/2027: media PT 1,50 on the card,
    # lambda PT 1,33 in the judge, so the swap never fired).
    return period_means_total(means, 'ht')


def open_match_context(context):
    """Open reading inputs shared by Fast and the Worker.

    Open when the field verdict is APERTA_EQUILIBRATA/RITMO_PT_ALTO,
    the trimmed FT means shown on the card reach 3,00 ('Aperta'), or
    lambda FT reaches 2,65 (the field-verdict open threshold).
    """
    context = context or {}
    lambda_ft = context.get('lambda_ft')
    if not finite(lambda_ft):
        lambda_pt = context.get('lambda_pt')
        if not finite(lambda_pt):
            lambda_pt = context.get('pt_means_total')
        lambda_st = context.get('lambda_st')
        lambda_ft = (lambda_pt + lambda_st
                     if finite(lambda_pt) and finite(lambda_st) else None)
    ft_means = context.get('ft_means_total')
    if not finite(ft_means):
        ft_means = ft_means_total(context.get('means'))
    verdict = context.get('field_verdict')
    is_open = bool(
        verdict in ('APERTA_EQUILIBRATA', 'RITMO_PT_ALTO')
        or (finite(ft_means) and ft_means >= OPEN_FT_MEANS_MIN)
        or (finite(lambda_ft) and lambda_ft >= OPEN_LAMBDA_FT_MIN))
    return {'open': is_open,
            'field_verdict': verdict if isinstance(verdict, str) else None,
            'ft_means_total': ft_means if finite(ft_means) else None,
            'lambda_ft': lambda_ft if finite(lambda_ft) else None}


def drought_detail(context):
    """Full drought picture: who, how many matches, peak (30/12/2026).

    Reads the pt_volatility context (home/away sample, drought, peak).
    confirmed = both drought with at least one peak team (the proven
    PT Volatilità relation); unconfirmed = both drought without a
    peak, written as 'digiuno senza conferma', never a signal.
    """
    pt = context.get('pt_volatility') or {}
    sides = {}
    for side, label in (('home', 'Casa'), ('away', 'Ospite')):
        entry = pt.get(side) or {}
        drought = entry.get('drought')
        sides[side] = {
            'label': label,
            'drought': int(drought) if finite(drought) else None,
            'peak': bool(entry.get('peak')),
        }
    both = bool(pt.get('both_drought'))
    peak_teams = pt.get('peak_teams')
    peak_teams = int(peak_teams) if finite(peak_teams) else sum(
        1 for v in sides.values() if v['peak'])
    if both and all(v['drought'] is not None for v in sides.values()):
        who = ' · '.join(
            f"{v['label']} digiuno PT {v['drought']} "
            + ('gara' if v['drought'] == 1 else 'gare')
            for v in sides.values())
    elif both:
        who = 'entrambe digiuno PT (gare non disponibili)'
    else:
        dry = [v for v in sides.values()
               if v['drought'] is not None and v['drought'] >= 1]
        who = (' · '.join(
            f"{v['label']} digiuno PT {v['drought']} "
            + ('gara' if v['drought'] == 1 else 'gare') for v in dry)
            if dry else None)
    peak_who = [v['label'] for v in sides.values() if v['peak']]
    # 31/12/2026 (Bruno): plain words for the goal history.
    if len(peak_who) >= 2 or (not peak_who and peak_teams >= 2):
        peak_text = 'Entrambe hanno già fatto partite con tanti gol'
    elif peak_who:
        peak_text = f'{peak_who[0]} ha già fatto partite con tanti gol'
    elif peak_teams:
        peak_text = 'Una squadra ha già fatto partite con tanti gol'
    else:
        peak_text = 'Nessuna storia con tanti gol'
    return {
        'both_drought': both,
        'home_drought': sides['home']['drought'],
        'away_drought': sides['away']['drought'],
        'home_peak': sides['home']['peak'],
        'away_peak': sides['away']['peak'],
        'peak_teams': peak_teams,
        'confirmed': bool(both and peak_teams >= 1),
        'strong': bool(both and peak_teams >= 2),
        'both_peak': bool(peak_teams >= 2),
        'one_strong': bool(
            sum(1 for v in sides.values()
                if v['drought'] is not None and v['drought'] >= 2) == 1),
        'weak_any': bool(
            any(v['drought'] == 1 for v in sides.values())
            and not any(v['drought'] is not None and v['drought'] >= 2
                        for v in sides.values())),
        'text': (who + ' · ' + peak_text) if who else None,
    }


def shadow_context(context):
    """31/12/2026 recording only: PT/ST timing + cup-final context.

    History did not support demoting Over 1,5 PT for second-half-heavy
    teams or PT/ST mismatch (lambda PT already carries the split), and
    cup finals are not testable in the archive. This records the
    context and extreme arms prospectively; it never changes level,
    order, reason or the automatic multiple. Missing context is inert.
    A cup final needs competition_type 'cup' and round exactly 'Final'
    (never a substring match that would include 'Semi-finals').
    """
    context = context or {}
    lambda_pt = context.get('lambda_pt')
    if not finite(lambda_pt):
        lambda_pt = context.get('pt_means_total')
    lambda_st = context.get('lambda_st')
    total = (lambda_pt + lambda_st
             if finite(lambda_pt) and finite(lambda_st) else None)
    share = lambda_pt / total if total and total > 0 else None

    def side_share(name):
        side = context.get(name) or {}
        pt, st = side.get('pt'), side.get('st')
        if finite(pt) and finite(st) and pt + st > 0:
            return pt / (pt + st)
        return None

    home_share, away_share = side_share('lambda_home'), side_share('lambda_away')
    mismatch = (abs(home_share - away_share)
                if home_share is not None and away_share is not None else None)
    competition_type = context.get('competition_type')
    round_name = context.get('round')
    cup_final = bool(
        isinstance(competition_type, str)
        and competition_type.strip().lower() == 'cup'
        and isinstance(round_name, str)
        and round_name.strip().lower() == 'final')
    return {
        'recording_only': True,
        'lambda_pt': lambda_pt if finite(lambda_pt) else None,
        'lambda_st': lambda_st if finite(lambda_st) else None,
        'pt_share': round(share, 4) if share is not None else None,
        'home_pt_share': (round(home_share, 4)
                          if home_share is not None else None),
        'away_pt_share': (round(away_share, 4)
                          if away_share is not None else None),
        'pt_st_mismatch': (round(mismatch, 4)
                           if mismatch is not None else None),
        'st_heavy': bool(share is not None and share < 0.38),
        'st_heavy_extreme': bool(share is not None and share < 0.35),
        'pt_heavy': bool(share is not None and share > 0.46),
        'pt_heavy_extreme': bool(share is not None and share > 0.52),
        'mismatch_strong': bool(mismatch is not None and mismatch >= 0.20),
        'competition_type': (competition_type
                             if isinstance(competition_type, str) else None),
        'round': round_name if isinstance(round_name, str) else None,
        'cup_final': cup_final,
    }


def coherence_context(context):
    """Visible PT/ST coherence (31/12/2026, Bruno), no penalty.

    Probability and ordering of coherent markets are unchanged.
    Only an Over 1,5 PT choice that contradicts when the teams
    score, or a cup final, is shown as Studio alternative, never
    Gold, with the short reason on the card.
    """
    sctx = shadow_context(context)
    notes = []
    if sctx['mismatch_strong']:
        notes.append('Squadre con tempi gol diversi')
    if sctx['st_heavy']:
        notes.append('Gol attesi più nel secondo tempo')
    if sctx['cup_final']:
        notes.append('Finale di coppa, prudenza')
    return {'incoherent': bool(notes), 'notes': notes, 'context': sctx}


def pt_reading(candidates, context):
    """First-half reading (30/12/2026): never 'PT chiuso'.

    Low PT means (context pt_means_total, else the statistical PT
    lambda) read 'medie PT basse'; when the market prices Over PT
    less closed than those means, 'primo tempo contrastante'.
    """
    pt = context.get('pt_volatility') or {}
    means = context.get('pt_means_total')
    if not finite(means):
        means = pt.get('lambda_pt')
    over15 = over05 = None
    for candidate in candidates or []:
        if not isinstance(candidate, dict):
            continue
        spec = candidate.get('spec') or {}
        fair = candidate.get('fair')
        if not finite(fair):
            continue
        if (spec.get('kind') == 'total' and spec.get('period') == 'ht'
                and spec.get('side') == 'over'):
            if spec.get('line') == 1.5:
                over15 = fair if over15 is None else max(over15, fair)
            elif spec.get('line') == 0.5:
                over05 = fair if over05 is None else max(over05, fair)
    market_open = bool(
        (over15 is not None and over15 >= PT_MARKET_OPEN_OVER15_FAIR)
        or (over05 is not None and over05 >= PT_MARKET_OPEN_OVER05_FAIR))
    low = finite(means) and means <= PT_MEANS_LOW_MAX
    if low and market_open:
        label = 'Primo tempo contrastante'
        text = label
    elif low:
        label = 'Medie PT basse'
        text = 'Medie PT basse'
    elif finite(means) and means >= 1.35:
        label = 'Ritmo PT alto'
        text = 'Ritmo PT alto'
    else:
        label = None
        text = None
    coherence = coherence_context(context)
    if coherence['notes']:
        text = ' · '.join(([text] if text else []) + coherence['notes'])
        label = label or coherence['notes'][0]
    open_ctx = open_match_context(context)
    return {'label': label, 'text': text,
            'open': open_ctx['open'],
            'field_verdict': open_ctx['field_verdict'],
            'ft_means_total': open_ctx['ft_means_total'],
            'lambda_ft': open_ctx['lambda_ft'],
            'coherence_notes': coherence['notes'],
            'pt_means_total': means if finite(means) else None,
            'market_open': market_open,
            'over15_pt_fair': over15, 'over05_pt_fair': over05,
            'contrastante': bool(low and market_open)}


def relations(candidate, context):
    """True promoting relations, plus price+movement as support only.

    Returns (relations, vetoed, tags, support, old_relations): relations
    promote (favorita_vulnerabile / pt_volatilita); support holds
    prezzo_movimento when present and never promotes alone or as the
    second Platinum relation; old_relations is the pre-22/12 set,
    recorded in shadow only.
    """
    spec = candidate['spec']
    odd, fair = candidate.get('odd'), candidate.get('fair')
    margin, movement = candidate.get('margin_pct'), candidate.get('movement_pp')
    found = []
    # Favourite dropping strongly + vulnerable defence, for goal markets.
    if (_goal_market(spec) and context.get('fav_vulnerable')
            and finite(context.get('favorite_movement_pp'))
            and context['favorite_movement_pp'] >= FAVORITE_DROP_MIN_PP):
        found.append('favorita_vulnerabile')
    # PT volatility: both dry in PT + prolific peak at a sane PT price.
    # No lambda floor: teams selected for peak+drought are strangled by an
    # average that removes the peak and penalises the drought (19/12).
    # PT book margin is structurally ~5.5-7%, so the price guard is
    # margin <= 7% instead of the generic edge >= 0.95 that never fires.
    pt = context.get('pt_volatility') or {}
    drought = drought_detail(context)
    if is_over15(spec, 'ht'):
        # V7: PT Gold only both drought + both prolific peaks,
        # in the historic 2,30-2,99 band.
        if (drought['both_drought'] and drought['both_peak']
                and finite(odd) and PT_GOLD_ODD_MIN <= odd <= PT_GOLD_ODD_MAX
                and finite(margin) and margin <= 7.0):
            found.append('pt_volatilita')
    elif (spec.get('period') == 'ht' and _goal_market(spec)
            and pt.get('both_drought') and (pt.get('peak_teams') or 0) >= 1
            and finite(margin) and margin <= 7.0):
        found.append('pt_volatilita')
    # One team in strong drought without both peaks: sterility,
    # not a release. It vetoes Over 1,5 PT promotion entirely;
    # the prospective tag below still records the context.
    pt_promotion_veto = bool(is_over15(spec, 'ht')
                             and drought['one_strong']
                             and not drought['both_peak'])
    # Coherent price + movement: SUPPORT only since 22/12/2026 (B).
    # Margin <= 6.5% (fair*odd >= ~0.94) keeps PT/GG markets reachable
    # while still discriminating against high-margin books.
    support = []
    if (finite(movement) and movement >= MOVEMENT_MIN_PP
            and not candidate.get('reversal')
            and finite(margin) and margin <= 6.5
            and finite(fair) and finite(odd) and fair * odd >= 0.94):
        support.append('prezzo_movimento')
    # Prospective evidence tags survive a veto: the tag is recorded and
    # settled on its own, it just earns no promotion here.
    tags = [r for r in found + support if r in EVIDENCE_TAGS]
    if (is_over15(spec, 'ht') and drought['both_drought']
            and drought['peak_teams'] >= 1
            and 'pt_volatilita' not in tags):
        tags.append('pt_volatilita')
    old_relations = found + support
    # A strong contrary movement vetoes every promotion: the market is
    # moving against the pick right now, whatever the context says.
    if finite(movement) and movement <= MOVEMENT_VETO_PP:
        return [], True, tags, [], []
    if pt_promotion_veto:
        return [], False, tags, support, old_relations
    return found, False, tags, support, old_relations


def _level(relation_ids):
    if len(set(relation_ids)) >= 2:
        return 'PLATINUM'
    if relation_ids:
        return 'GOLD'
    return 'BLU'


def is_combo_05(spec):
    return (spec.get('kind') == 'halves_total' and spec.get('side') == 'over'
            and spec.get('line') == 0.5 and spec.get('extra') == 0.5)


def margin_cap(spec):
    return COMBO_05_MARGIN_MAX_PCT if is_combo_05(spec) else MARGIN_MAX_PCT


def _public(candidate):
    return {key: candidate.get(key) for key in (
        'market_id', 'label', 'group', 'group_label', 'odd', 'fair', 'probability',
        'campo', 'margin_pct', 'movement_pp', 'level', 'relations',
        'support', 'tags', 'reason', 'drought', 'pt_st', 'pt_coherence')}


def judge(candidates, context=None):
    """One match -> up to three coherent selections + alternatives.

    candidates: dicts with spec, label, market_id, odd, fair, margin_pct,
    movement_pp, reversal, campo (audit only).
    context: fav_vulnerable, favorite_movement_pp, pt_volatility.
    """
    context = context or {}
    drought = drought_detail(context)
    reading = pt_reading(candidates, context)
    coherence = coherence_context(context)
    # Same-match Over 1,5 ST reference for the V7 PT/ST rule: the
    # most probable sensible ST quote, if one exists.
    st_ref = None
    for raw in candidates or []:
        if not isinstance(raw, dict) or not isinstance(raw.get('spec'), dict):
            continue
        if not is_over15(raw['spec'], 'sh'):
            continue
        odd, fair = raw.get('odd'), raw.get('fair')
        if (finite(odd) and ODD_MIN <= odd <= ODD_MAX
                and finite(fair) and 0 < fair < 1
                and not (finite(raw.get('margin_pct'))
                         and raw['margin_pct'] > MARGIN_MAX_PCT)
                and (st_ref is None or fair > st_ref['fair'])):
            st_ref = {'odd': odd, 'fair': fair}
    eligible, discarded = [], []
    for raw in candidates or []:
        if not isinstance(raw, dict) or not isinstance(raw.get('spec'), dict):
            continue
        candidate = dict(raw)
        spec = candidate['spec']
        candidate['tags'] = []
        candidate['support'] = []
        candidate['relations'] = []
        candidate['old_relations'] = []
        candidate['preference'] = False
        candidate['vetoed'] = False
        candidate['group'] = group_of(spec)
        candidate['group_label'] = GROUP_LABELS[candidate['group']]
        candidate['drought'] = None
        candidate['pt_st'] = None
        candidate['pt_coherence'] = None
        odd, fair = candidate.get('odd'), candidate.get('fair')
        reason = None
        if not is_binary(spec):
            reason = 'mercato non binario: fair non è probabilità di vincita'
        elif not finite(odd) or not ODD_MIN <= odd <= ODD_MAX:
            reason = 'quota fuori fascia 1,70–5,00'
        elif not finite(fair) or not 0 < fair < 1:
            reason = 'probabilità fair same-book mancante'
        elif finite(candidate.get('margin_pct')) and candidate['margin_pct'] > margin_cap(spec):
            cap = margin_cap(spec)
            reason = f"aggio sopra {cap:g}%".replace('.', ',')
        if reason:
            discarded.append({**candidate, 'discard_reason': reason})
            continue
        relation_ids, vetoed, tags, support, old_ids = relations(candidate, context)
        if is_over15(spec, 'ht') and coherence['incoherent']:
            candidate['pt_coherence'] = {
                'incoherent': True, 'notes': list(coherence['notes'])}
            relation_ids = []
        candidate['tags'] = tags
        candidate['relations'] = relation_ids
        candidate['support'] = support
        candidate['old_relations'] = old_ids
        # Ordering preference: true relation only. Price+movement
        # support is a label/tag, never precedence or bonus.
        candidate['preference'] = bool(relation_ids)
        candidate['vetoed'] = vetoed
        # 30/12/2026 probability first: fair + small true-relation
        # bonus only. No support bonus, no PT-rhythm bonus, no
        # contrary-movement penalty (veto still blocks promotion).
        score_pp = 100 * fair
        if relation_ids:
            score_pp += RELATION_ORDER_BONUS_PP
        candidate['order_score_pp'] = score_pp
        candidate['level'] = _level(relation_ids)
        candidate['probability'] = fair
        if is_over15(spec, 'ht'):
            diff_pp = (100 * (st_ref['fair'] - fair)
                       if st_ref else None)
            ratio = odd / st_ref['odd'] if st_ref else None
            main_allowed = bool(
                fair >= PT_MAIN_FAIR_MIN
                and PT_MAIN_ODD_MIN <= odd <= PT_MAIN_ODD_MAX
                and (diff_pp is None or diff_pp <= PT_MAIN_MAX_DIFF_PP)
                and (ratio is None or ratio >= PT_MAIN_MIN_ODD_RATIO))
            candidate['pt_st'] = {
                'st_odd': st_ref['odd'] if st_ref else None,
                'st_fair': st_ref['fair'] if st_ref else None,
                'diff_pp': round(diff_pp, 4) if diff_pp is not None else None,
                'odd_ratio': round(ratio, 4) if ratio is not None else None,
                'main_allowed': main_allowed,
                'gold_relation': 'pt_volatilita' in relation_ids,
                'one_strong_drought_veto': bool(
                    drought['one_strong'] and not drought['both_peak']),
            }
            # ST normally first: a non-Gold PT never outranks the
            # same-match ST on the relation bonus alone.
            if st_ref and 'pt_volatilita' not in relation_ids:
                candidate['order_score_pp'] = min(
                    candidate['order_score_pp'], 100 * st_ref['fair'] - 0.01)
        # Drought in full on PT goal markets: who, how many, peak.
        pt_goal = spec.get('period') == 'ht' and _goal_market(spec)
        if pt_goal and drought['text']:
            candidate['drought'] = drought
        # 31/12/2026 (Bruno): one short reason on the card, no
        # internal rules or repetitions. The drought detail (who,
        # how many matches, peak) always stays on PT goal markets:
        # it is the information the user asked to keep.
        drought_suffix = (' · ' + drought['text']
                          if pt_goal and drought['text'] else '')
        relation_text = []
        for relation_id in relation_ids:
            if relation_id == 'pt_volatilita' and drought['text']:
                relation_text.append(drought['text'])
            else:
                relation_text.append(RELATION_LABELS[relation_id])
        if vetoed:
            candidate['reason'] = 'Quota in salita' + drought_suffix
        elif relation_ids:
            candidate['reason'] = ' · '.join(relation_text)
            if drought_suffix and drought['text'] not in candidate['reason']:
                candidate['reason'] += drought_suffix
        else:
            candidate['reason'] = ('Solo probabilità, nessuna conferma'
                                   + drought_suffix)
        if candidate.get('pt_coherence'):
            candidate['level'] = 'STUDIO'
            candidate['reason'] = ('Da valutare · '
                                   + ' · '.join(coherence['notes'])
                                   + drought_suffix)
        eligible.append(candidate)

    def rank(candidate):
        # Inside a group: probability first (fair + 2pp true
        # relation), then fair. A veto blocks promotion only.
        return (-candidate['order_score_pp'],
                0 if candidate['preference'] else 1, -candidate['fair'],
                candidate['odd'], str(candidate.get('market_id')))

    def family(candidate):
        spec = candidate['spec']
        if spec.get('kind') == 'result':
            return ('result', spec.get('period'))
        if spec.get('kind') in JOINT_KINDS:
            return (spec.get('kind'), spec.get('line'), spec.get('extra'))
        return (spec.get('kind'), spec.get('period'), spec.get('side'))

    def pick(ordered, sink=None, apply_pt_rule=True, low_cap=None):
        # 30/12/2026 V6: one unified probability list. No reserved
        # group slots: Over 2,5 FT competes on equal terms with
        # Over PT/ST, GG and 1X2. Greedy by order score (fair + max
        # 2pp true relation), skipping only incoherent choices and
        # near-duplicates of the same market family. Combo Over 0,5
        # PT + Over 0,5 ST stays reserved alternative unless sole.
        picked, families = [], set()
        combo_sole = len(eligible) == 1
        for candidate in ordered:
            if len(picked) >= 3:
                break
            if is_combo_05(candidate['spec']) and not combo_sole:
                continue
            # V7 PT/ST: Over 1,5 PT main only inside the agreed
            # probability/odd/difference/ratio gate, unless it is
            # the sole sensible quote (propose always).
            if (apply_pt_rule and candidate.get('pt_st')
                    and not candidate['pt_st']['main_allowed']
                    and len(eligible) > 1):
                continue
            if (apply_pt_rule and candidate.get('pt_coherence')
                    and len(eligible) > 1):
                continue
            if family(candidate) in families:
                continue
            # 1/1/2027 open match: at most one Under/No Goal main.
            if (low_cap is not None and _low_goal(candidate['spec'])
                    and sum(1 for c in picked
                            if _low_goal(c['spec'])) >= low_cap):
                continue
            if coherent([c['spec'] for c in picked] + [candidate['spec']]):
                picked.append(candidate)
                families.add(family(candidate))
            elif sink is not None:
                sink.append({**candidate,
                             'discard_reason': 'incoerente con le selezioni'})
        return picked

    by_group = {group: sorted((c for c in eligible if c['group'] == group), key=rank)
                for group in (1, 2, 3, 4, 5)}
    ordered = sorted(eligible, key=rank)
    selections = pick(ordered, discarded)
    # 1/1/2027 (Bruno, Western Sydney-Macarthur): open reading, three
    # Under mains, Over choices only as Studio alternatives. In an
    # open match with a sensible goal choice, Under/No Goal never
    # dominates the mains: rebuild with at most one low-goal main,
    # probability order unchanged. If the goal choice is blocked
    # only by that one Under/No Goal within 12pp, swap them; the
    # demoted Under/No Goal stays visible with the reason written.
    # No goal choice, or a far weaker one: normal probability mains.
    open_ctx = open_match_context(context)
    open_applied = False
    normal_selections = list(selections)

    def main_allowed(candidate):
        return not (
            (is_combo_05(candidate['spec']) and len(eligible) > 1)
            or (candidate.get('pt_st')
                and not candidate['pt_st']['main_allowed']
                and len(eligible) > 1)
            or (candidate.get('pt_coherence') and len(eligible) > 1))

    def goal_choice(candidate):
        return (_goal_market(candidate['spec'])
                and not is_combo_05(candidate['spec'])
                and candidate['fair'] >= OPEN_GOAL_FAIR_MIN
                and main_allowed(candidate))

    if (open_ctx['open'] and len(eligible) > 1
            and sum(1 for c in selections
                    if _low_goal(c['spec'])) > OPEN_LOW_GOAL_MAIN_MAX
            and any(goal_choice(c) for c in eligible)):
        rebuilt = pick(ordered, low_cap=OPEN_LOW_GOAL_MAIN_MAX)
        if not any(goal_choice(c) for c in rebuilt):
            # Goal choice blocked by the single low-goal main: swap
            # only inside the bounded 12pp gap, never on a penalty.
            low_mains = [c for c in rebuilt if _low_goal(c['spec'])]
            for candidate in ordered:
                if not goal_choice(candidate) or candidate in rebuilt:
                    continue
                blockers = [c for c in rebuilt
                            if not coherent([c['spec'],
                                             candidate['spec']])
                            or family(c) == family(candidate)]
                if (blockers and all(_low_goal(c['spec'])
                                     for c in blockers)
                        and all(100 * (c['fair'] - candidate['fair'])
                                <= OPEN_SWAP_MAX_DIFF_PP
                                for c in blockers)):
                    kept = [c for c in rebuilt if c not in blockers]
                    candidate['open_swap'] = True
                    rebuilt = pick(
                        [candidate] + [c for c in ordered
                                       if c is not candidate],
                        low_cap=OPEN_LOW_GOAL_MAIN_MAX)
                    if candidate not in rebuilt:
                        rebuilt = kept
                    break
        if any(goal_choice(c) for c in rebuilt):
            selections = sorted(rebuilt, key=rank)
            open_applied = True
            for candidate in selections:
                if candidate.get('open_swap'):
                    candidate['reason'] = 'Partita aperta'
    # 1/1/2027 (Bruno, Wellington-Newcastle): open match reading
    # 'Ritmo PT alto' with Under 1,5 PT main and Over 1,5 PT only
    # alternative tells two opposite stories. Bounded composition
    # swap only: Over fair >= 40% and within 12pp of the Under
    # enters the mains as STUDIO (never Gold), the Under stays a
    # visible alternative with the reason written below.
    # Probabilities and odds are untouched.
    ritmo_pt_applied = False
    if (open_ctx['open'] and reading.get('label') == 'Ritmo PT alto'
            and len(eligible) > 1):
        under_pt = next(
            (c for c in selections
             if c['spec'].get('kind') == 'total'
             and c['spec'].get('period') == 'ht'
             and c['spec'].get('side') == 'under'
             and c['spec'].get('line') == 1.5), None)
        over_pt = next(
            (c for c in ordered
             if is_over15(c['spec'], 'ht')
             and c not in selections), None)
        if (under_pt is not None and over_pt is not None
                and over_pt['fair'] >= PT_MAIN_FAIR_MIN
                and 100 * (under_pt['fair'] - over_pt['fair'])
                <= OPEN_SWAP_MAX_DIFF_PP):
            kept = [c for c in selections if c is not under_pt]
            if (not any(family(c) == family(over_pt) for c in kept)
                    and coherent([c['spec'] for c in kept]
                                 + [over_pt['spec']])):
                over_pt['ritmo_pt_swap'] = True
                over_pt['relations'] = []
                over_pt['preference'] = False
                over_pt['level'] = 'STUDIO'
                over_pt['reason'] = 'Da valutare · Ritmo PT alto'
                if over_pt.get('drought') and drought['text']:
                    over_pt['reason'] += ' · ' + drought['text']
                under_pt['ritmo_pt_demoted'] = True
                under_pt['reserved_reason'] = (
                    'partita aperta, ritmo PT alto')
                selections = sorted(kept + [over_pt], key=rank)
                ritmo_pt_applied = True
    reading['open_applied'] = open_applied
    reading['ritmo_pt_applied'] = ritmo_pt_applied
    for candidate in selections:
        if is_combo_05(candidate['spec']):
            # Sole sensible quote exception: propose always, but Blu
            # even beside a true relation, so it never enters the
            # automatic single/double/multiple as Gold/Platinum.
            candidate['combo_sole_blu'] = True
            candidate['level'] = 'BLU'
            candidate['reason'] = 'Unica quota sensata'

    chosen_ids = {id(c) for c in selections}
    alternatives, alt_families = [], {family(c) for c in selections}
    for candidate in ordered:
        if len(alternatives) >= 3:
            break
        if id(candidate) in chosen_ids or family(candidate) in alt_families:
            continue
        if is_combo_05(candidate['spec']) and len(eligible) > 1:
            continue
        if coherent([c['spec'] for c in selections] + [candidate['spec']]):
            alternatives.append(candidate)
            alt_families.add(family(candidate))
    # A more probable choice skipped only for incoherence / family
    # duplicate stays visible as reserved alternative, reason written,
    # never silently below weaker main choices.
    weakest = min((c['fair'] for c in selections), default=None)
    if weakest is not None:
        for candidate in ordered:
            if id(candidate) in chosen_ids or candidate in alternatives:
                continue
            if candidate['fair'] <= weakest + 1e-9:
                continue
            if is_combo_05(candidate['spec']) and len(eligible) > 1:
                continue
            candidate['reserved_reason'] = 'alternativa riservata'
            alternatives.append(candidate)
    # Ritmo PT alto: a PT choice must be visible (main or reserved
    # alternative with reason), never hidden behind ST choices.
    if reading.get('label') == 'Ritmo PT alto' and not any(
            c['spec'].get('period') == 'ht'
            for c in selections + alternatives):
        for candidate in ordered:
            if candidate['spec'].get('period') != 'ht':
                continue
            if id(candidate) in chosen_ids:
                continue
            candidate['reserved_reason'] = 'scelta PT visibile'
            alternatives.append(candidate)
            break
    # V7: a PT choice kept out of the mains by the PT/ST gate
    # (35-40%, or Gold relation outside the main gate) stays a
    # visible reserved alternative with the reason on the card.
    for candidate in ordered:
        if not candidate.get('pt_st') or id(candidate) in chosen_ids:
            continue
        if candidate['pt_st']['main_allowed']:
            continue
        if candidate['fair'] < PT_ALT_FAIR_MIN and not candidate['relations']:
            continue
        candidate['reserved_reason'] = 'secondo tempo più probabile'
        if candidate not in alternatives:
            alternatives.append(candidate)
        break
    # Incoherent Over 1,5 PT stays visible as Studio alternative.
    for candidate in ordered:
        if not candidate.get('pt_coherence') or id(candidate) in chosen_ids:
            continue
        candidate['reserved_reason'] = 'coerenza PT/ST'
        if candidate not in alternatives:
            alternatives.append(candidate)
        break
    # Combo reserved alternative, reason written.
    for candidate in ordered:
        if not is_combo_05(candidate['spec']) or id(candidate) in chosen_ids:
            continue
        candidate['reserved_reason'] = 'alternativa combo'
        if candidate not in alternatives:
            alternatives.append(candidate)
        break
    # Contrary 1X2 sign visible.
    selected_sign = next((c['spec'].get('side') for c in selections
                          if c['group'] == 3), None)
    opposite = {'1': '2', '2': '1'}.get(selected_sign)
    contrary_sign = None
    for candidate in ordered:
        if candidate['group'] != 3 or id(candidate) in chosen_ids:
            continue
        if opposite and candidate['spec'].get('side') != opposite:
            continue
        if not opposite and not candidate.get('vetoed'):
            continue
        contrary_sign = candidate
        break
    if contrary_sign is not None:
        contrary_sign['contrary_sign'] = True
        if contrary_sign not in alternatives:
            alternatives.append(contrary_sign)
    # 1/1/2027: a low-goal main demoted by the open-match rule
    # stays visible as an alternative, reason written, never hidden.
    if open_applied:
        for candidate in normal_selections:
            if id(candidate) in chosen_ids:
                continue
            candidate['reserved_reason'] = 'partita aperta'
            candidate['open_demoted'] = True
            if candidate not in alternatives:
                alternatives.append(candidate)
    # 1/1/2027: the Under 1,5 PT demoted by the Ritmo PT alto swap
    # stays visible as an alternative, reason written, never hidden.
    if ritmo_pt_applied:
        for candidate in ordered:
            if not candidate.get('ritmo_pt_demoted'):
                continue
            if id(candidate) in chosen_ids:
                continue
            if candidate not in alternatives:
                alternatives.append(candidate)
    # 1/1/2027: an alternative more probable than the weakest main
    # choice is Studio da valutare with the reason written below,
    # never Osservazione non consigliata in silence.
    weakest_fair = min((c['fair'] for c in selections), default=None)
    if weakest_fair is not None:
        for candidate in alternatives:
            if (candidate['fair'] > weakest_fair + 1e-9
                    and not candidate.get('reserved_reason')):
                candidate['reserved_reason'] = (
                    'più probabile della principale più debole')
    # 31/12/2026 (Bruno): an incomplete positive signal is STUDIO
    # (da valutare); OSSERVAZIONE (non consigliata) only with no
    # signal at all. Incomplete positive = price support, drought
    # with a goal history, a PT choice kept out only by the PT/ST
    # gate, or a reserved alternative (combo / more probable /
    # Ritmo PT alto). A true relation keeps GOLD/PLATINUM.
    for candidate in alternatives:
        if candidate['relations']:
            continue
        incomplete_positive = bool(
            candidate.get('support')
            or candidate.get('reserved_reason')
            or (candidate.get('drought') and drought['peak_teams'] >= 1)
            or (candidate.get('pt_st')
                and not candidate['pt_st']['main_allowed']
                and candidate['fair'] >= PT_ALT_FAIR_MIN))
        if incomplete_positive:
            candidate['level'] = 'STUDIO'
            candidate['reason'] = 'Da valutare'
        else:
            candidate['level'] = 'OSSERVAZIONE'
            candidate['reason'] = 'Non consigliata'
    for candidate in alternatives:
        # Short card text only: the drought detail stays in full,
        # everything else is one brief note at most.
        # 1/1/2027: why a more probable choice is only alternative.
        more_probable = (weakest_fair is not None
                         and candidate['fair'] > weakest_fair + 1e-9)
        if candidate.get('ritmo_pt_demoted'):
            fragment = 'partita aperta, ritmo PT alto'
            if fragment not in candidate['reason']:
                candidate['reason'] += ' · ' + fragment
        elif candidate.get('open_demoted'):
            kind = ('No Goal' if candidate['spec'].get('kind') == 'btts'
                    else 'Under')
            fragment = f'partita aperta, {kind} in alternativa'
            if fragment not in candidate['reason']:
                candidate['reason'] += ' · ' + fragment
        elif more_probable and not candidate.get('pt_coherence') and not (
                candidate.get('pt_st')
                and not candidate['pt_st']['main_allowed']):
            if not coherent([c['spec'] for c in selections]
                            + [candidate['spec']]):
                fragment = 'incoerente con le principali'
            elif family(candidate) in {family(c) for c in selections}:
                fragment = 'stesso mercato di una principale'
            elif candidate.get('contrary_sign'):
                fragment = None
            else:
                fragment = 'scelta riservata'
            if fragment and fragment not in candidate['reason']:
                candidate['reason'] += ' · ' + fragment
        if candidate.get('contrary_sign'):
            candidate['reason'] += ' · segno contrario'
            if candidate.get('vetoed'):
                candidate['reason'] += ' · quota in salita'
        if candidate.get('drought') and drought['text']:
            if drought['text'] not in candidate['reason']:
                candidate['reason'] += ' · ' + drought['text']
        elif candidate.get('pt_st') and not candidate['pt_st']['main_allowed']:
            candidate['reason'] += ' · secondo tempo più probabile'
        if candidate.get('pt_coherence'):
            candidate['level'] = 'STUDIO'
            for note in candidate['pt_coherence']['notes']:
                if note not in candidate['reason']:
                    candidate['reason'] += ' · ' + note

    for candidate in ordered:
        if id(candidate) not in chosen_ids and candidate not in alternatives:
            if not any(d.get('market_id') == candidate.get('market_id')
                       and d.get('discard_reason') for d in discarded):
                discarded.append({**candidate,
                                  'discard_reason': 'alternativa più debole o duplicato di famiglia'})
    visible_ids = {c.get('market_id')
                   for c in selections + alternatives}
    seen_discarded = set()
    clean_discarded = []
    for candidate in discarded:
        key = (candidate.get('market_id'),
               candidate.get('discard_reason'))
        if candidate.get('market_id') in visible_ids:
            continue
        if key in seen_discarded:
            continue
        seen_discarded.add(key)
        clean_discarded.append(candidate)
    discarded = clean_discarded
    discarded.sort(key=lambda c: -(c['fair'] if finite(c.get('fair')) else 0))
    discard_counts = {}
    for candidate in discarded:
        key = candidate['discard_reason']
        discard_counts[key] = discard_counts.get(key, 0) + 1

    levels = [c['level'] for c in selections]
    level = ('PLATINUM' if 'PLATINUM' in levels else 'GOLD' if 'GOLD' in levels
             else 'BLU' if selections else 'NO_BET')
    no_bet_reason = None
    if level == 'NO_BET':
        no_bet_reason = 'Nessuna quota sensata'
    # --- Shadow evidence (recording only, 21/12/2026, rev. 27/12) ---
    # A (30/12/2026): pure probability order, no bonus at all, same
    # pick shape as visible, so A vs visible isolates the small
    # true-relation bonus alone. New shadow series version.
    def shadow_a_rank(candidate):
        return (-candidate['fair'], candidate['odd'],
                str(candidate.get('market_id')))

    shadow_ordered = sorted(eligible, key=shadow_a_rank)
    saved_scores = {id(c): c['order_score_pp'] for c in eligible}
    for candidate in eligible:
        candidate['order_score_pp'] = 100 * candidate['fair']
    try:
        shadow_a = pick(shadow_ordered, apply_pt_rule=False)
    finally:
        for candidate in eligible:
            candidate['order_score_pp'] = saved_scores[id(candidate)]
    # B: combo Over 0,5 PT + Over 0,5 ST, fair >= 48% and odd <= 1.95.
    # It stays where the visible judge put it (reserved alternative, or
    # sole-quote main Blu); B only records the subset prospectively.
    shadow_b = next((c for c in sorted(
        (c for c in eligible if is_combo_05(c['spec'])
         and c['fair'] >= SHADOW_B_COMBO_FAIR_MIN
         and c['odd'] <= SHADOW_B_COMBO_ODD_MAX),
        key=lambda c: (-c['fair'], c['odd'], str(c.get('market_id'))))), None)

    def shadow_public(candidate):
        # Level recomputed from true relations: a visible
        # STUDIO/OSSERVAZIONE alternative keeps its own level in the
        # shadow record; the sole-quote combo stays Blu everywhere.
        level = ('BLU' if candidate.get('combo_sole_blu')
                 else _level(candidate['relations']))
        return {**_public(candidate), 'level': level,
                'probability': candidate.get('fair')}

    # --- Shadow arms 27/12/2026: recording only, versioned, never Gold.
    # Pool: every binary candidate with verifiable fair/odd, even
    # outside the visible odds band/margin cap, so the specified fair
    # ranges (e.g. Over 2,5 FT fair up to 58%) are not truncated by the
    # visible 1,70 floor. Campo arms need a finite Campo; a contrary
    # movement veto does not erase the arm, like prospective tags.
    arm_pool = []
    seen_pool = set()
    for candidate in eligible + discarded:
        if id(candidate) in seen_pool:
            continue
        seen_pool.add(id(candidate))
        if (is_binary(candidate['spec']) and finite(candidate.get('fair'))
                and 0 < candidate['fair'] < 1
                and finite(candidate.get('odd')) and candidate['odd'] > 1):
            arm_pool.append(candidate)

    def _spec_is(candidate, kind, period, side=None, line=None):
        spec = candidate['spec']
        return (spec.get('kind') == kind and spec.get('period') == period
                and (side is None or spec.get('side') == side)
                and (line is None or spec.get('line') == line))

    def _campo_diff(candidate):
        campo = candidate.get('campo')
        return campo - candidate['fair'] if finite(campo) else None

    def _arm_pick(predicate):
        matches = [c for c in arm_pool if predicate(c)]
        matches.sort(key=lambda c: (-c['fair'], c['odd'],
                                    str(c.get('market_id'))))
        return matches[0] if matches else None

    def _band(candidate, fair_lo, fair_hi, diff_lo, diff_hi,
              diff_hi_inclusive=True):
        diff = _campo_diff(candidate)
        if diff is None or not fair_lo <= candidate['fair'] <= fair_hi:
            return False
        return (diff_lo <= diff <= diff_hi if diff_hi_inclusive
                else diff_lo <= diff < diff_hi)

    gg_context = (context.get('pt_volatility') or {})
    gg_last8 = {}
    for side in ('home', 'away'):
        entry = (gg_context.get(side) or {}).get('gg_pt_last8') or {}
        gg_last8[side] = {
            'sample': entry.get('sample') if finite(entry.get('sample')) else None,
            'frequency': (entry.get('frequency')
                          if finite(entry.get('frequency')) else None)}
    gg_frequency_ok = all(
        gg_last8[side]['sample'] is not None and gg_last8[side]['sample'] >= 4
        and gg_last8[side]['frequency'] is not None
        and gg_last8[side]['frequency'] >= 0.5
        for side in ('home', 'away'))

    sctx = shadow_context(context)
    arm_defs = [
        ('over35_ft_campo_forte',
         'Over 3,5 FT fair 22-38% e Campo-fair +5..+10pp',
         lambda c: _spec_is(c, 'total', 'ft', 'over', 3.5)
         and _band(c, .22, .38, .05, .10), None),
        ('segno1_campo',
         'Segno 1 FT fair 25-50% e Campo-fair +5..+10pp (mai segno 2)',
         lambda c: _spec_is(c, 'result', 'ft', '1')
         and _band(c, .25, .50, .05, .10), None),
        ('combo_05_stretta',
         'COMBO Over 0,5 PT + Over 0,5 ST fair 48-55% quota 1,70-1,90',
         lambda c: is_combo_05(c['spec']) and .48 <= c['fair'] <= .55
         and 1.70 <= c['odd'] <= 1.90, None),
        ('over25_ft_campo_0_2',
         'Over 2,5 FT fair 42-58% e Campo-fair 0..+2pp',
         lambda c: _spec_is(c, 'total', 'ft', 'over', 2.5)
         and _band(c, .42, .58, 0.0, .02, diff_hi_inclusive=False), None),
        ('over25_ft_campo_2_5',
         'Over 2,5 FT fair 42-58% e Campo-fair +2..+5pp (confronto)',
         lambda c: _spec_is(c, 'total', 'ft', 'over', 2.5)
         and _band(c, .42, .58, .02, .05, diff_hi_inclusive=False), None),
        ('over25_ft_campo_5_10',
         'Over 2,5 FT fair 42-58% e Campo-fair +5..+10pp',
         lambda c: _spec_is(c, 'total', 'ft', 'over', 2.5)
         and _band(c, .42, .58, .05, .10), None),
        ('over15_pt_campo_10plus',
         'Tag Over 1,5 PT con Campo-fair >= +10pp',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and _campo_diff(c) is not None and _campo_diff(c) >= .10, None),
        ('gg_pt_frequenza_ultime8',
         'GG PT: entrambe segnano nel PT in >=50% delle ultime 8 '
         '(entrambe le squadre, campione >=4) e Campo presente',
         lambda c: _spec_is(c, 'btts', 'ht', 'yes')
         and finite(c.get('campo')) and gg_frequency_ok,
         {'gg_pt_last8': gg_last8}),
        # 30/12/2026 recording only: probability order, strong
        # drought+peak, contrary sign, low means / open market.
        ('ordine_probabilita_pura',
         'Scelta più probabile in assoluto, probabilità pura senza bonus',
         lambda c: any(c is e for e in eligible), None),
        ('digiuno_forte_picco',
         'Over 1,5 PT: entrambe digiuno PT ed entrambe hanno già '
         'fatto partite con tanti gol',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and drought['strong'], {'drought': drought}),
        ('digiuno_debole_quota_260_299',
         'Over 1,5 PT: digiuno debole (una gara) senza digiuno '
         'forte, quota 2,60-2,99, solo shadow',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and drought['weak_any'] and 2.60 <= c['odd'] <= 2.99,
         {'drought': drought}),
        ('segno_contrario',
         'Segno 1X2 contrario alla selezione (o movimento contrario '
         'forte), sempre visibile in alternativa',
         lambda c: c is contrary_sign, None),
        ('medie_basse_mercato_aperto',
         'Over 1,5 PT: medie PT basse ma mercato meno chiuso '
         '(primo tempo contrastante)',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and reading['contrastante'], {'reading': reading}),
        # 31/12/2026 recording only, no penalty/demote (Bruno):
        # history contradicted an automatic PT/ST demote.
        ('over15_pt_st_heavy_extremo',
         'Over 1,5 PT: quota gol PT attesi sotto 35% del totale, '
         'solo shadow senza penalità',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and sctx['st_heavy_extreme'], {'context': sctx}),
        ('over15_pt_pt_heavy_extremo',
         'Over 1,5 PT: quota gol PT attesi sopra 52% del totale, '
         'solo shadow senza promozione',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and sctx['pt_heavy_extreme'], {'context': sctx}),
        ('over15_pt_mismatch_pt_st',
         'Over 1,5 PT: squadre con tempi gol molto diversi, '
         'solo shadow senza penalità',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and sctx['mismatch_strong'], {'context': sctx}),
        ('over15_pt_finale_coppa',
         'Over 1,5 PT in finale di coppa (turno Final esatto), '
         'solo shadow senza penalità',
         lambda c: _spec_is(c, 'total', 'ht', 'over', 1.5)
         and sctx['cup_final'], {'context': sctx}),
    ]
    shadow_arms = []
    for arm_id, rule, predicate, extra in arm_defs:
        chosen = _arm_pick(predicate)
        diff = _campo_diff(chosen) if chosen else None
        shadow_arms.append({
            'arm': arm_id, 'rule': rule, 'version': SHADOW_VERSION,
            'recording_only': True,
            'selection': shadow_public(chosen) if chosen else None,
            'campo_minus_fair_pp': (round(100 * diff, 4)
                                    if diff is not None else None),
            **(extra or {}),
        })

    # Old rule in shadow (22/12/2026 B): price+movement promoted to
    # Gold, and to Platinum beside one true relation. Same visible
    # choices (ordering preference unchanged), old labels recorded for
    # the Boxing Day comparison; never shown as Gold.
    def old_public(candidate, old_level):
        return {**_public(candidate), 'level': old_level,
                'relations': list(candidate['old_relations'])}
    old_weak_seen = 0
    old_alternatives = []
    for candidate in alternatives:
        if candidate['old_relations']:
            old_alternatives.append(
                old_public(candidate, _level(candidate['old_relations'])))
        else:
            old_weak_seen += 1
            old_alternatives.append(old_public(
                candidate, 'STUDIO' if old_weak_seen == 1 else 'OSSERVAZIONE'))
    old_levels = [_level(c['old_relations']) for c in selections]
    old_match_level = ('PLATINUM' if 'PLATINUM' in old_levels
                       else 'GOLD' if 'GOLD' in old_levels
                       else 'BLU' if selections else 'NO_BET')
    old_selections = [old_public(c, _level(c['old_relations']))
                      for c in selections]
    # Bug fix 27/12/2026: this compared the visible selections with
    # themselves, so it was always False. Compare old levels/relations
    # (selections + alternatives + match level) with the visible ones.
    def _signature(entries, match_level):
        return (match_level, [(e.get('market_id'), e.get('level'),
                                tuple(e.get('relations') or []))
                               for e in entries])
    visible_signature = _signature(
        [_public(c) for c in selections] + [_public(c) for c in alternatives],
        level)
    old_signature = _signature(old_selections + old_alternatives,
                               old_match_level)
    shadow_old = {
        'rule': 'vecchia regola: prezzo+movimento promuove Gold/Platinum',
        'level': old_match_level,
        'selections': old_selections,
        'alternatives': old_alternatives,
        'differs_from_visible': old_signature != visible_signature,
    }
    shadow = {
        'version': SHADOW_VERSION,
        'recording_only': True,
        'shadow_a': {
            'rule': 'ordine probabilità pura, nessun bonus '
                    '(visibile: relazione vera +2pp, supporto nessun bonus)',
            'selections': [shadow_public(c) for c in shadow_a],
            'differs_from_visible': ([c.get('market_id') for c in shadow_a]
                                     != [c.get('market_id') for c in selections]),
        },
        'shadow_b': {
            'rule': 'combo Over 0,5 PT + Over 0,5 ST fair>=48% quota<=1,95',
            'selection': shadow_public(shadow_b) if shadow_b else None,
            'visible_slot': ('selection' if any(c is shadow_b for c in selections)
                             else 'alternative'
                             if any(c is shadow_b for c in alternatives) else None),
        },
        'tags': sorted({tag for c in eligible for tag in c.get('tags') or []}),
        'context': sctx,
        'shadow_old': shadow_old,
        'arms': shadow_arms,
    }
    return {
        'policy': POLICY,
        'reading': reading,
        'drought': drought,
        'shadow': shadow,
        'level': level,
        'promoted': level in ('GOLD', 'PLATINUM'),
        'selections': [_public(c) for c in selections],
        'alternatives': [_public(c) for c in alternatives],
        'no_bet_reason': no_bet_reason,
        'discarded_counts': discard_counts,
        'discarded': [{**_public(c), 'discard_reason': c['discard_reason']}
                      for c in discarded[:5]],
        'candidates_read': len(candidates or []),
        'eligible': len(eligible),
    }
