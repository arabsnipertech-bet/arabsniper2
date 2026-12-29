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
Market priority groups: 1 Over PT/ST, 2 GG PT/ST, 3 1X2, 4 combo,
5 other binary markets (only above a weak/NO BET slot). Inside a group the
highest fair probability with an executable odd in 1.70-5.00 wins; a
candidate carrying a proven relation is preferred inside its group so the
relation is never hidden behind a slightly higher weak fair.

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
  Only a true relation prefers inside a group. Ordering is a bounded
  coherence score, revised 29/12 after the real Melbourne board:
  fair + 10pp for a true relation + 5pp for a PT goal market when the
  field reading is RITMO_PT_ALTO - contrary movement capped at 10pp.
  Contrary movement therefore penalises without exiling a sensible
  35-46% choice behind a 23% long shot (Over 1,5 PT 35%/-2,4pp and
  Over 1,5 ST 46% contrary both lost to Over 2,5 ST 23%/-0,6pp when
  vetoed ranked absolutely last). Bonuses order only: they never
  create a relation, Gold level or automatic-multiple entry.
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

This module is the single judge: Fast (Python) and the proximity Worker
(proximity.mjs) implement exactly the same rules and are parity-tested.
"""
from itertools import product
from math import isfinite

POLICY = 'SESSIONE_GIORNALIERA_20261229_V4'
SHADOW_VERSION = 'SHADOW_EVIDENZA_20261227_V3'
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
RELATION_ORDER_BONUS_PP = 10.0
PT_RHYTHM_ORDER_BONUS_PP = 5.0
CONTRARY_ORDER_PENALTY_CAP_PP = 10.0
FAVORITE_DROP_MIN_PP = 1.0
JOINT_KINDS = {'halves_total', 'pt_ft_total', 'pt_btts_ft_total', 'both_halves'}
RELATION_LABELS = {
    'favorita_vulnerabile': 'Favorita in calo, difesa vulnerabile',
    'pt_volatilita': 'PT Volatilità: digiuno e picco',
    'prezzo_movimento': 'Prezzo e movimento coerenti',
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


def _goal_market(spec):
    return ((spec.get('kind') == 'total' and spec.get('side') == 'over')
            or (spec.get('kind') == 'btts' and spec.get('side') == 'yes')
            or spec.get('kind') in JOINT_KINDS)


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
    if (spec.get('period') == 'ht' and _goal_market(spec)
            and pt.get('both_drought') and (pt.get('peak_teams') or 0) >= 1
            and finite(margin) and margin <= 7.0):
        found.append('pt_volatilita')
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
    old_relations = found + support
    # A strong contrary movement vetoes every promotion: the market is
    # moving against the pick right now, whatever the context says.
    if finite(movement) and movement <= MOVEMENT_VETO_PP:
        return [], True, tags, [], []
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
        'support', 'tags', 'reason')}


def judge(candidates, context=None):
    """One match -> up to three coherent selections + alternatives.

    candidates: dicts with spec, label, market_id, odd, fair, margin_pct,
    movement_pp, reversal, campo (audit only).
    context: fav_vulnerable, favorite_movement_pp, pt_volatility.
    """
    context = context or {}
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
        candidate['tags'] = tags
        candidate['relations'] = relation_ids
        candidate['support'] = support
        candidate['old_relations'] = old_ids
        # Ordering preference: true relation only (29/12/2026).
        # Price+movement support is a label/tag, never precedence.
        candidate['preference'] = bool(relation_ids)
        candidate['vetoed'] = vetoed
        # Bounded coherence score for ordering inside a group only.
        score_pp = 100 * fair
        if relation_ids:
            score_pp += RELATION_ORDER_BONUS_PP
        if (context.get('field_verdict') == 'RITMO_PT_ALTO'
                and spec.get('period') == 'ht' and _goal_market(spec)):
            score_pp += PT_RHYTHM_ORDER_BONUS_PP
        movement = candidate.get('movement_pp')
        if finite(movement) and movement < 0:
            score_pp -= min(-movement, CONTRARY_ORDER_PENALTY_CAP_PP)
        candidate['order_score_pp'] = score_pp
        candidate['level'] = _level(relation_ids)
        candidate['probability'] = fair
        if vetoed:
            candidate['reason'] = 'Movimento contrario forte · proposta Blu'
        elif relation_ids:
            candidate['reason'] = ' + '.join(
                [RELATION_LABELS[r] for r in relation_ids]
                + ['supporto: ' + RELATION_LABELS[r].lower() for r in support])
        elif support:
            candidate['reason'] = ('Proposta Blu: ' + RELATION_LABELS[support[0]].lower()
                                   + ' (supporto, non Gold)')
        else:
            candidate['reason'] = 'Proposta Blu: nessuna relazione provata'
        eligible.append(candidate)

    def rank(candidate):
        # Inside a group: bounded coherence score first (fair, true
        # relation / PT-rhythm ordering bonuses, capped contrary
        # penalty), then fair probability. A veto still blocks every
        # promotion; it no longer exiles a sensible choice behind a
        # low-probability long shot.
        return (-candidate['order_score_pp'],
                0 if candidate['preference'] else 1, -candidate['fair'],
                candidate['odd'], str(candidate.get('market_id')))

    def pick(by_group, sink=None):
        # Groups 1-4 in priority order, one coherent candidate each.
        # Other markets: with a relation they replace a Blu slot (never a
        # Gold/Platinum one); without a relation they still fill an empty
        # slot as Blu, so a sensible quote always yields a proposal.
        # sink=None (shadow) records no discards: shadow never pollutes
        # the visible discarded counts.
        picked = []
        # Combo Over 0,5 PT + Over 0,5 ST (27/12/2026): never a main
        # selection while another sensible quote exists; it stays the
        # reserved alternative below. Sole sensible quote: main Blu.
        combo_sole = len(eligible) == 1
        for group in (1, 2, 3, 4):
            if len(picked) >= 3:
                break
            for candidate in by_group[group]:
                if is_combo_05(candidate['spec']) and not combo_sole:
                    continue
                if coherent([c['spec'] for c in picked] + [candidate['spec']]):
                    picked.append(candidate)
                    break
                if sink is not None:
                    sink.append({**candidate,
                                 'discard_reason': 'incoerente con le selezioni'})
        for candidate in by_group[5]:
            if len(picked) >= 3 and not candidate['preference']:
                break
            weak = [c for c in picked if not c['preference']]
            if len(picked) < 3:
                if coherent([c['spec'] for c in picked] + [candidate['spec']]):
                    picked.append(candidate)
                    break
            elif weak:
                target = weak[-1]
                rest = [c for c in picked if c is not target]
                if (candidate['order_score_pp'] > target['order_score_pp']
                        and coherent([c['spec'] for c in rest] + [candidate['spec']])):
                    picked[picked.index(target)] = candidate
                    if sink is not None:
                        sink.append({**target, 'discard_reason':
                                     'Blu, sostituita da Altre con relazione'})
                    break
        picked.sort(key=lambda c: c['group'])
        return picked

    by_group = {group: sorted((c for c in eligible if c['group'] == group), key=rank)
                for group in (1, 2, 3, 4, 5)}
    selections = pick(by_group, discarded)
    for candidate in selections:
        if is_combo_05(candidate['spec']):
            # Sole sensible quote exception: propose always, but Blu
            # even beside a true relation, so it never enters the
            # automatic single/double/multiple as Gold/Platinum.
            candidate['combo_sole_blu'] = True
            candidate['level'] = 'BLU'
            candidate['reason'] = ('Proposta Blu: COMBO Over 0,5 primo tempo '
                                   '+ Over 0,5 secondo tempo, unica quota sensata')

    chosen_ids = {id(c) for c in selections}
    alternatives = []
    for group in (1, 2, 3, 4, 5):
        for candidate in by_group[group]:
            if id(candidate) in chosen_ids:
                continue
            rest = [c for c in selections if c['group'] != group]
            if coherent([c['spec'] for c in rest] + [candidate['spec']]):
                alternatives.append(candidate)
                break
    alternatives.sort(key=lambda c: (-c['order_score_pp'],
                                     0 if c['preference'] else 1,
                                     c['group'], -c['fair']))
    alternatives = alternatives[:3]
    # The Over 0,5 PT + Over 0,5 ST combo is a named proposal: when it is
    # eligible and coherent it stays visible as an alternative instead of
    # being cut by the three-alternative slice.
    for candidate in by_group[4]:
        if not is_combo_05(candidate['spec']) or id(candidate) in chosen_ids:
            continue
        if candidate in alternatives:
            break
        rest = [c for c in selections if c['group'] != 4]
        if coherent([c['spec'] for c in rest] + [candidate['spec']]):
            alternatives.append(candidate)
        break
    # Alternatives without a true relation: first STUDIO, then
    # OSSERVAZIONE (price+movement support alone lands here, by
    # position). With a true relation they keep GOLD/PLATINUM.
    weak_seen = 0
    for candidate in alternatives:
        if candidate['relations']:
            continue
        weak_seen += 1
        support_note = (' · supporto prezzo e movimento, non Gold'
                        if candidate['support'] else
                        ': nessuna relazione provata')
        if weak_seen == 1:
            candidate['level'] = 'STUDIO'
            candidate['reason'] = 'Alternativa Studio' + support_note
        else:
            candidate['level'] = 'OSSERVAZIONE'
            candidate['reason'] = 'Alternativa in osservazione' + support_note

    for group in (1, 2, 3, 4, 5):
        for candidate in by_group[group]:
            if id(candidate) not in chosen_ids and candidate not in alternatives:
                if not any(d is candidate or d.get('market_id') == candidate.get('market_id')
                           and d.get('discard_reason') for d in discarded):
                    discarded.append({**candidate,
                                      'discard_reason': 'gruppo già rappresentato o alternativa più debole'})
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
        no_bet_reason = ('NO BET: nessuna quota binaria sensata in fascia 1,70–5,00 '
                         'con fair verificabile e aggio in soglia')
    # --- Shadow evidence (recording only, 21/12/2026, rev. 27/12) ---
    # A: fair orders first inside a group; a TRUE proven relation is
    # only a 2pp tie-break (adjusted fair = fair + 2pp with a true
    # relation, relation first on an exact tie). Price+movement support
    # earns no bonus since 27/12 (new shadow series version). Same
    # groups/coherence/group-5/combo rule as the visible pick, so A vs
    # visible isolates the ordering alone.
    def shadow_a_rank(candidate):
        true_relation = bool(candidate['relations'])
        adjusted = candidate['fair'] + (SHADOW_A_RELATION_TIE_PP / 100
                                         if true_relation else 0)
        return (-adjusted, 0 if true_relation else 1,
                -candidate['fair'], candidate['odd'],
                str(candidate.get('market_id')))

    shadow_by_group = {group: sorted((c for c in eligible if c['group'] == group),
                                     key=shadow_a_rank)
                       for group in (1, 2, 3, 4, 5)}
    shadow_a = pick(shadow_by_group)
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
            'rule': 'ordine fair, solo relazione vera spareggio entro 2pp '
                    '(supporto prezzo+movimento senza bonus)',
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
        'shadow_old': shadow_old,
        'arms': shadow_arms,
    }
    return {
        'policy': POLICY,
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
