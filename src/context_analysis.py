"""Context model v3. Statistical forecasts never consume bookmaker probabilities.

Coefficients are explicit experimental choices, not fitted or validated accuracy.
All evidence uses at most eight official matches and four valid HT observations.
"""
from statistics import mean, median
from copy import deepcopy
from multimarket_model import SPECS, COMBOS, number, stamp, fair, goal_probabilities, quote_benchmarks

MODEL_ID = 'context-goals-v3.4'
OCI_METHOD = 'oci-as-intermediate-persistence-v1'
PRIMARY_MARKETS = {('over15_ht','over'), ('over25_ht','over'), ('over25_ft','over'), ('over35_ft','over'), ('gg_ht','yes')}
CONFIG = {'history': 8, 'form': 4, 'halftime': 4, 'correction_per_goal': .02,
          'correction_cap': .05, 'minimum_context_reference': 3,
          'max_quote_age_hours': 6, 'agreement_pp': 10,
          'favorite_guard_min_pct': 60, 'favorite_guard_gap_pp': 25,
          'selection_policy': 'five-goal-markets-v1', 'primary_min_odd': 1.5, 'halftime_conflict_pp': 20, 'experimental': True, 'book_weight_in_statistics': 0}


def avg(values):
    values = [v for v in values if number(v) is not None]
    return mean(values) if values else None


def select_history(rows, as_of, season=None):
    now = stamp(as_of)
    selected = []
    for r in rows:
        when = stamp(r.get('kickoff'))
        # Date-only legacy records are accepted only on strictly earlier days.
        before = when < now if when and now else bool(now and str(r.get('date', '')) < now.date().isoformat() and r.get('date'))
        if not before or r.get('friendly') or 'friendl' in str(r.get('league','')).lower():
            continue
        if season is not None and str(r.get('season')) != str(season):
            continue
        ft = r.get('research_ft') or {}
        scored, conceded = ft.get('scored'), ft.get('conceded')
        if scored is None or conceded is None:
            continue
        selected.append({**r, 'team_goals_ft': scored, 'team_conceded_ft': conceded})
    selected.sort(key=lambda r: r.get('kickoff') or r.get('date',''), reverse=True)
    seen = set()
    return [r for r in selected if not (r.get('fixture_id') in seen or seen.add(r.get('fixture_id')))][:8]


def series(rows, field):
    return [float(r[field]) for r in rows if number(r.get(field)) is not None]


def trend(rows, field, width):
    if len(rows) < 2*width or any(number(r.get(field)) is None for r in rows[:2*width]):
        return None
    return mean(series(rows[:width], field))-mean(series(rows[width:2*width], field))


def opportunities(rows, direction):
    """xG takes precedence; shots are never added as another independent vote."""
    for kind in ('xg', 'shots_on_target'):
        field = f'team_{kind}_{direction}'
        values = series(rows, field)
        if values:
            return {'source': kind, 'sample': len(values), 'mean': mean(values),
                    'trend': trend(rows, field, 4), 'field': field,
                    'goal_conversion': sum(series([r for r in rows if number(r.get(field)) is not None],
                        'team_goals_ft' if direction == 'for' else 'team_conceded_ft')) / sum(values) if sum(values)>0 else None}
    return {'source': 'unavailable', 'sample': 0, 'mean': None, 'trend': None}


def profile(rows, side):
    ht = [r for r in rows if r.get('halftime_available') and all(number(r.get(k)) is not None for k in ('team_goals_ht','team_conceded_ht'))][:4]
    ctx = [r for r in rows if r.get('side') == side]
    result = {'sample':len(rows), 'context_sample':len(ctx), 'ht_sample':len(ht),
              'rows':rows, 'ht_rows':ht, 'context_side':side,
              'opponent_strength':'unavailable_before_historical_fixture',
              'opportunities':{d:opportunities(rows,d) for d in ('for','against')}}
    for period, pool in [('ft',rows),('ht',ht)]:
        for direction, field in [('for',f'team_goals_{period}'),('against',f'team_conceded_{period}')]:
            vals=series(pool,field); context=series([r for r in pool if r.get('side')==side],field)
            result[f'{direction}_{period}'] = {'mean':avg(vals),'context_mean':avg(context),
                'sample':len(vals),'context_sample':len(context),
                'frequency':avg([int(v>0) for v in vals]), 'trend':trend(pool,field,4 if period=='ft' else 2),
                'without_peak':avg(sorted(vals)[:-1]) if len(vals)>1 else None,
                'last':vals[0] if vals else None,
                'last_two':vals[:2]}
    return result


def correction(p, direction):
    field='team_goals_ft' if direction=='for' else 'team_conceded_ft'
    ctx=[r for r in p['rows'] if r.get('side')==p['context_side']]
    opposite=[r for r in p['rows'] if r.get('side')!=p['context_side']]
    out={'relative':0.,'active':False,'reason':'campione_contesto_insufficiente','reference_n':max(0,len(ctx)-1)}
    if len(ctx)<4 or not opposite: return out
    reference=mean(series(ctx[1:],field)); other=mean(series(opposite,field)); last=ctx[0][field]
    gap=reference-last; mixed=.6*reference+.4*other; distance=abs(reference-mixed)
    attenuation=.25 if distance<=.2 else .5 if distance<=.5 else 1.
    opp=p['opportunities'][direction]; t=opp['trend']
    confirmation=.5 if t is None else 1. if t*gap>=0 else 0.
    # A consistently low-conceding defence is not assigned a goal-due bonus.
    if direction=='against' and reference<.75 and gap>0:
        confirmation=0.
    relative=max(-.05,min(.05,.02*gap))*attenuation*confirmation
    return {**out,'active':True,'reason':'ipotesi_scarto_media_sperimentale',
            'reference_mean':reference,'opposite_mean':other,'reference_60_40':mixed,
            'last':last,'gap':gap,'attenuation':attenuation,'opportunity_confirmation':confirmation,
            'relative':relative}


def component(p, direction, period):
    v=p[f'{direction}_{period}']; n=v['sample']; cn=v['context_sample']
    if not n: return None,0.,{}
    # Context influence is proportional to its actual coverage within the window.
    cw=cn/n
    value=cw*v['context_mean']+(1-cw)*v['mean'] if cn else v['mean']
    xg_weight=0.
    if period=='ft':
        o=p['opportunities'][direction]
        if o['source']=='xg':
            xg_weight=.25*o['sample']/8
            value=(1-xg_weight)*value+xg_weight*o['mean']
    quality=(n/(8 if period=='ft' else 4))*(.5+.5*cw)
    return value,quality,{'context_weight':cw,'context_n':cn,'n':n,'quality_weight':quality,'xg_weight':xg_weight,'value':value}


def estimate(home, away, league):
    rates={}; details={}; raw={}
    for side, attack, defense in [('home',home,away),('away',away,home)]:
        for period in ('ft','ht'):
            a,qa,da=component(attack,'for',period); d,qd,dd=component(defense,'against',period)
            if qa+qd:
                value=((a or 0)*qa+(d or 0)*qd)/(qa+qd)
                wa=qa/(qa+qd)
            else: value=None; wa=None
            indirect=False
            if period=='ht' and value is None and league.get('ht_sample',0)>0 and league.get('avg_total_ft',0)>0:
                ratio=league.get('avg_total_ht',0)/league['avg_total_ft']
                if 0<ratio<1 and rates.get(f'{side}_ft') is not None:
                    value=raw[f'{side}_ft']*ratio; indirect=True
            key=f'{side}_{period}'; raw[key]=value
            ca=correction(attack,'for'); cd=correction(defense,'against')
            correction_value=(wa*ca['relative']+(1-wa)*cd['relative']) if wa is not None and period=='ft' else 0
            rates[key]=max(.001,value*(1+correction_value)) if value is not None else None
            details[key]={'attack':da,'defense':dd,'attack_weight':wa,
                          'defense_weight':1-wa if wa is not None else None,
                          'uncorrected_goals':value,'correction_relative':correction_value,
                          'attack_correction':ca if period=='ft' else None,
                          'defense_correction':cd if period=='ft' else None,'indirect':indirect}
    # Keep the four rates coherent without treating missing halftime as zero.
    for side in ('home','away'):
        if rates[side+'_ft'] is not None and rates[side+'_ht'] is not None:
            rates[side+'_ht']=min(rates[side+'_ht'],rates[side+'_ft'])
            raw[side+'_ht']=min(raw[side+'_ht'],raw[side+'_ft'])
    def vector(r):
        return [r['home_ht'],r['away_ht'],r['home_ft']-r['home_ht'],r['away_ft']-r['away_ht']] if all(v is not None for v in r.values()) else None
    return vector(rates),vector(raw),details


def favorite_path(history):
    """Compare home/away within each complete 1X2 observation; ties are neutral."""
    if not all(set(h.get('odds', {})) == {'1', 'x', '2'} for h in history):
        return None
    def leader(odds):
        return None if odds['1'] == odds['2'] else '1' if odds['1'] < odds['2'] else '2'
    values=[leader(h['odds']) for h in history]
    previous=None;changes=[]
    for h, value in zip(history, values):
        if value is None: continue
        if previous is not None and previous != value:
            changes.append({'from':previous,'to':value,'observed_at':h['observed_at']})
        previous=value
    return {'initial':values[0], 'current':values[-1], 'changes':changes,
            'net_switch':bool(values[0] and values[-1] and values[0]!=values[-1])}


def favorite_consensus(rows):
    eligible=[r['favorite_path'] for r in rows if r.get('favorite_path') is not None]
    transitions={k:sum(r['net_switch'] and (r['initial'],r['current'])==k for r in eligible)
                 for k in [('1','2'),('2','1')]}
    direction=max(transitions,key=transitions.get)
    n=transitions[direction]
    return {'paired_books':len(eligible),'agreeing_books':n,
            'confirmed':n>=2 and n>len(eligible)/2,
            'from':direction[0] if n else None,'to':direction[1] if n else None,
            'books_with_historical_switch':sum(bool(r['changes']) for r in eligible)}


def persistence_component(value):
    return 15. if 0 < value < 1 else 0.


def congruence_triggers(profiles, means, rates, prices, opening, current, opening_share):
    """Prematch predicates only. A trigger never changes a probability or a price."""
    from opportunity_policy import numeric

    def minimum(value, floor):
        return numeric(value) and value >= floor

    def between(value, low, high):
        return numeric(value) and low <= value <= high

    away, home = profiles.get('away', {}), profiles.get('home', {})
    ft = rates['home_ft'] + rates['away_ft']
    ht = rates['home_ht'] + rates['away_ht']
    pt_share = rates['home_ht']/ht if ht else None
    favorite = (between(prices['home'].get('odd'), 1.35, 1.70)
                and minimum(rates['home_ht'], .75)
                and (minimum(away.get('for_ft', {}).get('without_peak'), .85)
                     or minimum(away.get('for_ht', {}).get('without_peak'), .35))
                and (minimum(home.get('against_ft', {}).get('xg_mean'), 1.)
                     or minimum(means.get('home', {}).get('ht', {}).get('conceded'), .45)))
    balanced = (bool(opening and current) and between(current.get('1'), 2.10, 2.90)
                and between(current.get('2'), 2.10, 2.90)
                and (current['1']-opening['1'])*(current['2']-opening['2']) < 0
                and between(pt_share, .45, .55) and numeric(opening_share)
                and abs(pt_share-opening_share) > 1e-9)
    gg, over, ht_over = (prices[k] for k in ('gg_ht', 'over25_ft', 'over15_ht'))
    gg_delta, over_delta = (r.get('features', {}).get('net_delta_pct') for r in (gg, over))
    gg_oci = gg.get('features', {}).get('oci')
    conversion = (numeric(gg_delta) and gg_delta > 0 and numeric(over_delta) and over_delta < 0
                  and between(over.get('odd'), 1.75, 2.25))
    observed_ht = [team.get('for_ht', {}) for team in (home, away)]
    robust = (all(numeric(team.get(key)) for team in observed_ht for key in ('mean', 'without_last'))
              and sum(t['without_last'] for t in observed_ht) >= .8*sum(t['mean'] for t in observed_ht))
    rebound = ht >= 1.35 and robust and between(ht_over.get('odd'), 3., 3.5)
    rebound_gg = (ht >= 1.35 and robust and minimum(gg.get('odd'), 5.5)
                  and minimum(gg_delta, 5.) and numeric(gg_oci) and gg_oci < -50)
    symmetry = (ft >= 2.85 and all(rates[key] >= floor for key, floor in
                (('home_ht', .55), ('away_ht', .50), ('home_st', .65), ('away_st', .60)))
                and all(minimum(means.get(side, {}).get('st', {}).get('sample'), 3)
                        for side in ('home', 'away')))
    return dict(fav_home_pt_vulnerable=favorite, balanced_1x2_inversion=balanced,
                pt_st_symmetry_11_22=symmetry, conversion=conversion,
                rebound=rebound, rebound_gg=rebound_gg)


def movement(books, side, include_previous=True):
    """Same operators over the same observation window; no aggregate mix shift."""
    paired=[]
    for b in books:
        h=b.get('trace',[])
        if len(h)<2: continue
        start,end=stamp(h[0]['observed_at']),stamp(h[-1]['observed_at'])
        if not start or not end or end<=start: continue
        paired.append((b,h,start,end))
    if not paired: return {'schema_version':3,'available_books':len(books),'history_books':0,'recovered_books':0,'confirmed':False,'paired_books':0,'agreeing_books':0,'reason':'storico_comparabile_assente'}
    # Use one common window (one hour tolerance), not incomparable first dates.
    candidates=paired[:]
    anchor=max(p[2] for p in paired)
    paired=[p for p in paired if abs((p[2]-anchor).total_seconds())<=3600]
    end=max(p[3] for p in paired)
    paired=[p for p in paired if abs((p[3]-end).total_seconds())<=3600]
    # Recover older histories only when actual observations overlap the same window.
    # Choose by coverage, never by movement direction or eventual result.
    latest_end=max(p[3] for p in candidates)
    recent=[p for p in candidates if (latest_end-p[3]).total_seconds()<=3600]
    common_end=min(p[3] for p in recent)
    recovered=[]
    for b,h,start,end in recent:
        window=[x for x in h if anchor<=stamp(x['observed_at'])<=common_end]
        if len(window)<2: continue
        start,end=stamp(window[0]['observed_at']),stamp(window[-1]['observed_at'])
        if (start-anchor).total_seconds()<=3600 and (common_end-end).total_seconds()<=3600 and end>start:
            recovered.append((b,window,start,end))
    recovered_count=max(0,len(recovered)-len(paired))
    if recovered_count: paired=recovered
    rows=[]
    for b,h,start,end in paired:
        points=[x['odds'][side] for x in h]; signs=[1 if y>x else -1 for x,y in zip(points,points[1:]) if y!=x]
        reversal=any(x!=y for x,y in zip(signs,signs[1:])); turn=0
        nonflat=[(i,1 if y>x else -1) for i,(x,y) in enumerate(zip(points,points[1:])) if x!=y]
        for (i,s),(j,t) in zip(nonflat,nonflat[1:]):
            if s!=t: turn=j
        delta=(points[-1]-points[turn])/points[turn]*100
        fp,margin=fair(h[-1]['odds']); op,om=fair(h[0]['odds'])
        fair_delta=(fp[side]-op[side])*100
        legp,legmargin=fair(h[turn]['odds'])
        leg_delta=(fp[side]-legp[side])*100
        fair_steps=[fair(x['odds'])[0][side] for x in h[-4:]]
        directions=[1 if y>x else -1 for x,y in zip(fair_steps,fair_steps[1:]) if abs(y-x)>=.001]
        persistence=max(directions.count(1),directions.count(-1))/len(directions) if directions and len(h)>=3 else 0.
        hours=max((end-stamp(h[turn]['observed_at'])).total_seconds()/3600,.25)
        rows.append({'leg_fair_delta_pp':leg_delta,'hours':hours,'persistence':persistence,'bookmaker':b['bookmaker'],'bookmaker_id':b.get('bookmaker_id'),'initial':points[0],'current':points[-1],
            'turning':points[turn] if reversal else None,'reversal':reversal,'delta_pct':delta,
            'fair_delta_pp':fair_delta,'margin_delta_pp':margin-om,'observed_from':start.isoformat(),
            'observed_to':end.isoformat(), 'sequence':points,
            'net_delta_pct':(points[-1]/points[0]-1)*100,
            'leg_from':h[turn]['observed_at'],
            'fair_initial_pct':op[side]*100,'fair_current_pct':fp[side]*100,
            'first_observed_fair_pct':fair(b['trace'][0]['odds'])[0][side]*100,
            'first_observed_odd':b['trace'][0]['odds'][side],
            'margin_initial_pct':om,'margin_current_pct':margin,
            'favorite_path':favorite_path(h)})
    direction=lambda r: 1 if r['delta_pct']>0 else -1 if r['delta_pct']<0 else 0
    counts={s:sum(direction(r)==s for r in rows) for s in (-1,1)}
    sign=max(counts,key=counts.get); agreeing=[r for r in rows if direction(r)==sign]
    confirmed=len(agreeing)>=2 and len(agreeing)>len(rows)/2
    selected=agreeing if confirmed else rows
    amplitude=median(abs(r['delta_pct']) for r in selected) if selected else 0
    oci=None
    if confirmed:
        delta=median(r['leg_fair_delta_pp'] for r in agreeing)
        hours=median(r['hours'] for r in agreeing)
        persistence=median(r['persistence'] for r in agreeing)
        persistence_weight=persistence_component(persistence)
        absolute=(min(abs(delta)/4,1)*40+len(agreeing)/len(rows)*25+
                  min(abs(delta)/hours/1.5,1)*10+persistence_weight+min(len(rows)/8,1)*10)
        oci=0 if abs(delta)<.10 else absolute*(1 if delta>0 else -1)
    result = {'schema_version':3,'available_books':len(books),'history_books':len(candidates),'recovered_books':recovered_count,'window_method':'common_observations' if recovered_count else 'original_aligned_starts','oci':oci,'oci_method':OCI_METHOD,
        'fair_direction_coherent':bool(confirmed and all(r['leg_fair_delta_pp']*sign<0 for r in agreeing)),
        'confirmed':confirmed,'paired_books':len(rows),'agreeing_books':len(agreeing),
        'direction':('up' if sign>0 else 'down') if confirmed else None,
        'arrow':('↑' if sign>0 else '↓') if confirmed else None,
        'has_direction_reversal':any(r['reversal'] for r in agreeing) if confirmed else False,
        'favorite_switch':favorite_consensus(rows),
        'color':'red' if amplitude>=8 else 'yellow' if amplitude>=3 else 'green',
        'amplitude_pct':amplitude,'median_drop_pct':-median(r['delta_pct'] for r in selected) if selected else None,
        'median_fair_delta_pp':median(r['fair_delta_pp'] for r in selected) if selected else None,
        'median_overround_delta_pp':median(r['margin_delta_pp'] for r in selected) if selected else None,
        'operators':rows,'reason':'consenso_multi_operatore' if confirmed else 'nessuna_maggioranza_multi_operatore'}
    # Compare OCI only with a preceding observation on the same operator cohort.
    result['oci_previous']=None
    if include_previous and confirmed:
        earliest_end=min(end for _,_,_,end in paired)
        candidates=[stamp(hh['observed_at']) for _,h,_,_ in paired for hh in h
                    if stamp(hh['observed_at']) < earliest_end]
        if candidates:
            cutoff=max(candidates)
            old_books=[dict(b,trace=[hh for hh in h if stamp(hh['observed_at'])<=cutoff]) for b,h,_,_ in paired]
            prior=movement(old_books, side, include_previous=False)
            if prior.get('confirmed') and {r['bookmaker'] for r in prior.get('operators',[])}=={r['bookmaker'] for r in rows}:
                result['oci_previous']=prior['oci']
                result['oci_previous_at']=cutoff.isoformat()
    return result



def market_label(key, side):
    label=SPECS[key][4] if key in SPECS else COMBOS[key][0]
    if key=='1x2_ft': return {'1':'Vittoria casa','x':'Pareggio','2':'Vittoria ospite'}[side]
    if side in ('under','no'):
        return label+' — non realizzata' if key in COMBOS else label.replace('Over','Under').replace('sì','no').replace('almeno 2 gol','meno di 2 gol')
    return label



def select_proposal(rows):
    """Compare probability and price without excluding the less likely outcome.

    Guard thresholds are explicit provisional controls, not fitted probabilities.
    A major 1X2 conflict uses book references for each specific market;
    raw statistical probabilities remain visible, never rewritten as book estimates.
    """
    result=[r for r in rows if r['market']=='1x2_ft' and r.get('book_probability_pct') is not None and r.get('bookmakers_count',0)>=2]
    favorite=max(result,key=lambda r:r['book_probability_pct']) if len(result)==3 else None
    guard=bool(favorite and favorite['selection'] in ('1','2') and
        favorite.get('statistical_pct') is not None and
        favorite['book_probability_pct']-favorite['statistical_pct']>=CONFIG['favorite_guard_gap_pp'])
    diagnostic={'status':'major_conflict' if guard else 'no_major_conflict',
        'opponent_strength_adjusted':False,
        'reason':'Forza degli avversari storici non normalizzata: copertura del campione e affidabilità sono distinte.'}
    if guard:
        diagnostic.update(favorite=favorite['selection'],statistical_pct=favorite['statistical_pct'],book_probability_pct=favorite['book_probability_pct'])
    for r in rows:
        r['research_candidate']=False
        peers=[x for x in rows if x['market']==r['market'] and x is not r]
        p,b=r.get('statistical_pct'),r.get('book_probability_pct')
        ht_market='ht' in r['market'] or '_sh' in r['market']
        fragile=bool(ht_market and (r.get('halftime_sample_fragile') or p is not None and b is not None and abs(p-b)>=CONFIG['halftime_conflict_pp']))
        book_priority=bool((guard or fragile) and b is not None and r.get('bookmakers_count',0)>=2)
        stats_leads=p is not None and all(x.get('statistical_pct') is not None and p>=x['statistical_pct'] for x in peers)
        book_leads=b is not None and all(x.get('book_probability_pct') is not None and b>=x['book_probability_pct'] for x in peers)
        r['primary_eligible']=p is not None or b is not None
        r['statistical_reliability']='fragile_halftime' if fragile else 'context_conflict' if guard else 'opponent_strength_unadjusted'
        r['evidence_blocks']['goals']=1 if stats_leads else -1 if p is not None else 0
        # Proximity is descriptive; it never contributes a favorable vote by itself.
        r['evidence_blocks']['book']=1 if stats_leads and book_leads and r.get('bookmakers_count',0)>=2 else -1 if b is not None and not book_leads else 0
        r['support_score']=sum(r['evidence_blocks'].values())
        r['pros']=[v for v in r['pros'] if not v.startswith(('Book senza margine','Frequenza di riferimento'))]
        r['cons']=[v for v in r['cons'] if not v.startswith(('Book senza margine','Frequenza di riferimento'))]
        if b is not None:
            (r['pros'] if book_leads else r['cons']).append(f"Book senza margine {b:.1f}%: {'esito più probabile' if book_leads else 'preferisce un altro esito'} nello stesso mercato.")
        directional=stats_leads and book_leads and r.get('bookmakers_count',0)>=2
        if directional and not guard and not fragile:
            r['source']='statistica e bookmaker';r['source_reason']='Entrambe le fonti preferiscono questo esito nello stesso mercato. Percentuali separate, senza bonus.'
        else:
            r['source']='analisi bookmaker' if b is not None and (book_priority or p is None or r.get('coverage',0)<.375) else 'analisi statistica' if p is not None else 'non disponibile'
            r['source_reason']='Fonti non concordi sulla direzione; nessuna conferma dedotta dalla sola vicinanza delle percentuali.' if p is not None and b is not None else 'Proposta basata sulla sola fonte disponibile.'
        if guard:
            r['cons'].insert(0,'Forte divergenza sulla favorita 1X2; medie storiche non corrette per forza degli avversari. Statistica da trattare come diagnostica.')
            r['primary_eligible']=bool(book_priority)
            r['source_reason']='Prevale il bookmaker per questo mercato: il modello contraddice nettamente la favorita 1X2 e non normalizza la forza degli avversari. Nessuna previsione automatica di goleada.'
        if fragile:
            r['cons'].insert(0,'Stima PT fragile: campione breve con componente nulla o forte scarto dal book. Zero gol osservati non significa impossibilità di segnare.')
            r['source_reason']='Riferimento bookmaker sul mercato specifico; stima statistica PT mantenuta come diagnostica, senza media fra le due fonti.' if book_priority else 'Stima PT fragile senza consenso bookmaker sufficiente; non utilizzabile come proposta principale.'
            if not book_priority:r['primary_eligible']=False
        if book_priority:
            r['evidence_blocks']={'book':1 if book_leads else -1}
            r['support_score']=r['evidence_blocks']['book']
        # A vote count is not a probability, and the likelier opposite is not a veto.
        attach_price_assessment(r)
    candidates=[r for r in rows if r['primary_eligible'] and r['price_assessment']['reference_probability_pct'] is not None
                and not (r['market'] in COMBOS and r['selection']=='no')]
    candidates.sort(key=price_rank)
    selected=pick_for_price(candidates,CONFIG['primary_min_odd'])
    if selected:
        for r in candidates:r['research_candidate']=(r['market'],r['selection'])==(selected['market'],selected['selection'])
    return candidates,diagnostic


def attach_price_assessment(row):
    p,b=row.get('statistical_pct'),row.get('book_probability_pct')
    fragile=row.get('statistical_reliability') in ('fragile_halftime','context_conflict')
    book_ok=b is not None and row.get('bookmakers_count',0)>=2
    stats_ok=p is not None and not fragile and row.get('coverage',0)>=.5
    if stats_ok and book_ok:
        ref=min(p,b);source='lower_of_two_estimates'
        note='Confronto con la minore delle due stime disponibili: non è un intervallo di confidenza né una probabilità calibrata.'
    elif stats_ok:
        ref=p;source='statistics_only';note='Solo modello statistico sperimentale; vantaggio non validato.'
    elif book_ok:
        ref=b;source='book_only';note='Confronto di prezzo basato sul book: non dimostra un vantaggio indipendente sul mercato.'
    elif b is not None and p is None and not fragile:
        ref=b;source='limited_book';note='Un solo operatore: confronto di prezzo esplorativo, senza consenso multi-book.'
    elif p is not None and not fragile:
        ref=p;source='limited_statistics';note='Campione statistico limitato: ipotesi esplorativa, convenienza non verificata.'
    else:
        ref=None;source='unavailable';note='Nessuna stima utilizzabile per il confronto probabilità/quota.'
    if ref is not None:row.setdefault('probabilities',{})['selection_reference']=ref/100
    odd=number(row.get('odd'));priced=odd is not None and odd>1
    ratio=ref/100*odd if ref is not None and priced else None
    independent=source in ('lower_of_two_estimates','statistics_only')
    row['price_assessment']={'reference_probability_pct':ref,'reference_source':source,
        'break_even_probability_pct':100/odd if priced else None,
        'reference_fair_odd':100/ref if ref is not None and ref>0 else None,
        'return_index':ratio,'estimated_return_pct':(ratio-1)*100 if ratio is not None else None,
        'status':'unvalidated_positive_estimate' if independent and ratio is not None and ratio>1 else 'market_comparison_only' if source=='book_only' else 'exploratory',
        'validated_advantage':False,'note':note}


def price_rank(row):
    a=row['price_assessment'];value=a['return_index'];p=a['reference_probability_pct'] or 0
    return (value is None,-value if value is not None else 0,-row.get('coverage',0),-p,row['market'],row['selection'])


def pick_for_price(candidates, minimum):
    qualified=[r for r in candidates if minimum==0 or number(r.get('odd')) is not None and r['odd']>=minimum]
    chosen=qualified[0] if qualified else candidates[0] if candidates else None
    if chosen is None:return None
    result=deepcopy(chosen)
    result['requested_min_odd']=minimum
    result['price_preference_met']=bool(qualified)
    result['proposal_note']='Migliore ipotesi nel confronto probabilità/quota; convenienza non dimostrata.' if qualified else 'Nessuna quota soddisfa la preferenza: mostrata la migliore ipotesi disponibile, anche sotto soglia o senza quota.'
    return result



def pick_goal_proposal(candidates, minimum):
    """Separate a theoretical edge from a no-edge, likelihood-based fallback."""
    pool=[r for r in candidates if (r['market'],r['selection']) in PRIMARY_MARKETS]
    qualified=[r for r in pool if minimum==0 or number(r.get('odd')) is not None and r['odd']>=minimum]
    available=qualified or pool
    positive=[r for r in available if r['price_assessment']['status']=='unvalidated_positive_estimate']
    if positive:
        ranked=sorted(positive,key=price_rank)
    else:
        ranked=sorted(available,key=lambda r: (-(r['price_assessment']['reference_probability_pct'] or 0),price_rank(r)))
    chosen=pick_for_price(ranked,minimum)
    if chosen:
        chosen['selection_mode']='theoretical_edge' if positive else 'likelihood_without_demonstrated_edge'
        if not positive:
            chosen['proposal_note']='Convenienza non dimostrata: ipotesi più probabile tra quelle nella fascia richiesta.' if qualified else 'Convenienza non dimostrata e quota preferita non disponibile: ipotesi più probabile tra quelle disponibili.'
    return chosen


def over25_signals(rows, as_of):
    """Versioned observed rules; probabilities remain separately calibrated inputs."""
    indexed={(r['market'],r['selection']):r for r in rows}
    def move(market, side): return indexed.get((market,side),{}).get('movement') or {}
    def confirmed(m):
        n,a=number(m.get('paired_books')),number(m.get('agreeing_books'))
        return m.get('confirmed') is True and n is not None and a is not None and a>=2 and a>n/2
    def change(m):
        a,b=number(m.get('oci')),number(m.get('oci_previous'))
        return a-b if confirmed(m) and a is not None and b is not None else None
    one,two,over=move('1x2_ft','1'),move('1x2_ft','2'),move('over25_ft','over')
    c1,c2=change(one),change(two)
    active=[]
    if c2 is not None and c2<0:
        active.append('A')
        if c1 is not None and c1>0: active.append('B')
        amp=number(over.get('amplitude_pct'))
        if confirmed(over) and over.get('direction')=='down' and amp is not None and abs(amp)>=3: active.append('C')
    return {'version':'oci-over25-v1','captured_at':as_of,'rules':active,
            'oci_1_change':c1,'oci_2_change':c2,'probability_bonus':0}


def _without_peak(values):
    values = [float(value) for value in values if number(value) is not None and number(value) >= 0]
    if len(values) < 2:
        return None
    return mean(sorted(values)[:-1])


def field_lambdas_without_peak(profiles):
    """Build team scoring intensities from historical scores only, excluding each peak."""
    def component(profile, direction, period):
        if period in ('ft', 'ht'):
            pool = profile.get('rows', []) if period == 'ft' else profile.get('ht_rows', [])
            field = f'team_goals_{period}' if direction == 'for' else f'team_conceded_{period}'
            values = [row.get(field) for row in pool]
        else:
            pool = profile.get('ht_rows', [])
            ft_field = 'team_goals_ft' if direction == 'for' else 'team_conceded_ft'
            ht_field = 'team_goals_ht' if direction == 'for' else 'team_conceded_ht'
            values = []
            for row in pool:
                ft, ht = row.get(ft_field), row.get(ht_field)
                if number(ft) is not None and number(ht) is not None and ft >= ht:
                    values.append(ft - ht)
        return _without_peak(values)

    rates = {}
    for team, opponent in (('home', 'away'), ('away', 'home')):
        own, opposing = profiles.get(team) or {}, profiles.get(opponent) or {}
        for period in ('ht', 'st', 'ft'):
            attack = component(own, 'for', period)
            defence = component(opposing, 'against', period)
            rates[f'{team}_{period}'] = (attack + defence) / 2 if attack is not None and defence is not None else None
    return rates


def evaluate(match, as_of, quotes=None):
    meta=match.get('fixture',{}); stats=match.get('statistics',{})
    profiles={s:profile(select_history(stats.get(s,{}).get('last_matches',[]),as_of,meta.get('season')),s) for s in ('home','away')}
    rates,uncorrected,weights=estimate(profiles['home'],profiles['away'],stats.get('league',{}))
    probs=goal_probabilities(rates) if rates else {}
    baseline=goal_probabilities(uncorrected) if uncorrected else {}
    # Missing halves must not erase valid FT estimates, nor generate fake PT data.
    if not rates and all(weights[s+'_ft']['uncorrected_goals'] is not None for s in ('home','away')):
        ft=[weights[s+'_ft']['uncorrected_goals'] for s in ('home','away')]
        adjusted=[v*(1+weights[s+'_ft']['correction_relative']) for v,s in zip(ft,('home','away'))]
        for dest,values in [(probs,adjusted),(baseline,ft)]:
            calculated=goal_probabilities([0.,0.,*values])
            dest.update({k:v for k,v in calculated.items() if k.endswith('_ft')})
    league=stats.get('league',{})
    league_reference={}
    if league.get('sample',0)>0:
        lh,la=number(league.get('avg_home_goals')),number(league.get('avg_away_goals'))
        hh,ah=number(league.get('avg_home_ht')),number(league.get('avg_away_ht'))
        if None not in (lh,la,hh,ah) and 0<=hh<=lh and 0<=ah<=la:
            league_reference=goal_probabilities([hh,ah,lh-hh,la-ah])
            if not league.get('ht_sample'): league_reference={k:v for k,v in league_reference.items() if k.endswith('_ft')}

    now=stamp(as_of); valid={}
    kickoff=stamp(meta.get('kickoff'))
    max_age_hours=1 if now and kickoff and 0<(kickoff-now).total_seconds()<=3*3600 else CONFIG['max_quote_age_hours']
    for key,books in (quotes or {}).items():
        valid[key]=[b for b in books if stamp(b.get('provider_updated_at')) and now and
                    0<=(now-stamp(b['provider_updated_at'])).total_seconds()<=max_age_hours*3600]
    benchmarks=quote_benchmarks(valid,as_of); rows=[]
    available=quote_benchmarks({k:[b for b in v if stamp(b.get("provider_updated_at"))] for k,v in (quotes or {}).items()},as_of)
    for key in [*SPECS,*COMBOS]:
        for side in SPECS[key][3] if key in SPECS else ('yes','no'):
            bench=benchmarks.get(key,{}); books=bench.get('books',[])
            p=probs.get(key,{}).get(side); bp=bench.get('probabilities',{}).get(side)
            priced=sorted(books,key=lambda b:(b['odds']['1' if key=='1x2_ft' else side],str(b.get('bookmaker','')))); quote=deepcopy(priced[(len(priced)-1)//2]) if priced else None
            if quote: quote.pop('trace',None)
            odd=quote['odds'][side] if quote else None
            # Preserve a real provider price for display even when too old for signals.
            fallback=sorted(available.get(key,{}).get('books',[]),key=lambda b:(b['provider_updated_at'],str(b.get('bookmaker',''))),reverse=True)
            display_quote=deepcopy(quote or (fallback[0] if fallback else None))
            if display_quote: display_quote.pop('trace',None)

            pro=[]; con=[]; missing=[]; blocks={}
            ht='ht' in key or '_sh' in key
            n=min(profiles[s]['ht_sample' if ht else 'sample'] for s in profiles)
            if p is not None:
                pro.append(f"Modello gol: {p*100:.1f}% per questo esito; campione {'PT' if ht else 'FT'} minimo {n}.")
                reference=league_reference.get(key,{}).get(side)
                blocks['goals']=1 if reference is not None and p>reference+.02 else -1 if reference is not None and p<reference-.02 else 0
                if reference is not None:
                    (pro if p>=reference else con).append(f'Frequenza di riferimento del modello campionato: {reference*100:.1f}%; confronto specifico del mercato.')
            else: missing.append('Probabilità statistica non calcolabile con i dati disponibili.')
            if not ht and n<8: missing.append(f'Campione FT: {profiles["home"]["sample"]}/8 casa, {profiles["away"]["sample"]}/8 ospite.')
            if ht and n<4: missing.append(f'Copertura PT: {profiles["home"]["ht_sample"]}/4 casa, {profiles["away"]["ht_sample"]}/4 ospite; eventuale stima indiretta indicata nei pesi.')
            if bp is not None:
                agreement=p is not None and abs(p-bp)<=.10
                (pro if agreement else con if p is not None else pro).append(f"Book senza margine {bp*100:.1f}% su {len(books)} operatori"+(': concordanza entro 10 punti.' if agreement else '.'))
                blocks['book']=1 if agreement else -1 if p is not None else 1
            else: missing.append('Quota completa e recente del mercato non disponibile.')
            if key in COMBOS:
                missing.append('Combinazione stimata assumendo indipendenza tra tempi; dipendenza non calibrata.')
            period='ht' if ht else 'ft'; positive=side in ('over','yes'); considered=['home','away']
            if key=='home15_ft': considered=['home']
            elif key=='away15_ft': considered=['away']
            elif key=='1x2_ft' and side!='x': considered=['home' if side=='1' else 'away']
            ts=[profiles[s]['for_'+period]['trend'] for s in considered]
            if all(t is not None for t in ts):
                supportive=sum(ts)>=0 if positive or key=='1x2_ft' else sum(ts)<=0
                blocks['form']=1 if supportive else -1
                (pro if supportive else con).append('Produzione recente '+('coerente' if supportive else 'in contrasto')+' con la direzione scelta; confronto '+('2 contro 2 PT.' if ht else '4 contro 4 FT.'))
            else: missing.append('Trend recente non confrontabile su due blocchi completi.')
            os=[profiles[s]['opportunities']['for'] for s in considered]
            if not ht and all(o['trend'] is not None for o in os):
                # xG and shots are unlike units: compare directions, never sum magnitudes.
                directions=[(1 if o['trend']>0 else -1 if o['trend']<0 else 0)*(1 if positive else -1) for o in os]
                supportive=all(t>=0 for t in directions)
                contrary=all(t<=0 for t in directions) and any(t<0 for t in directions)
                blocks['opportunities']=1 if supportive else -1 if contrary else 0
                (pro if supportive else con).append('Occasioni create '+('confermano' if supportive else 'non confermano' if contrary else 'danno indicazioni miste su')+' la direzione: xG prioritari, altrimenti tiri in porta.')
            elif ht: missing.append('Occasioni FT non usate come prova specifica del primo tempo.')
            else: missing.append('Trend occasioni non disponibile su otto gare complete.')
            if key in ('gg_ht','gg_ft'):
                f=[profiles[s]['for_'+period]['frequency'] for s in profiles]
                if all(v is not None for v in f):
                    (pro if min(f)>=.5 and side=='yes' else con if side=='yes' else pro).append(f"Segna almeno un gol: casa {f[0]*100:.0f}%, ospite {f[1]*100:.0f}% nel campione; GG richiede entrambe.")
            sensitivity=any(v['mean'] and v['without_peak'] is not None and abs(v['mean']-v['without_peak'])/v['mean']>.3 for s in considered for v in [profiles[s]['for_'+period]])
            if sensitivity: con.append('Media sensibile alla partita più prolifica; nessun risultato rimosso.'); blocks['form']=min(blocks.get('form',0),0)
            source='statistica e bookmaker' if p is not None and bp is not None and abs(p-bp)<=.10 else 'analisi statistica' if p is not None and n>=3 else 'analisi bookmaker' if bp is not None else 'analisi statistica' if p is not None else 'non disponibile'
            if key=='1x2_ft':
                # Direction of a result is relative to the opponent, not total goals.
                blocks.pop('opportunities',None)
                ft_home=weights['home_ft']['uncorrected_goals']; ft_away=weights['away_ft']['uncorrected_goals']
                if ft_home is not None and ft_away is not None:
                    relative=ft_home-ft_away
                    blocks['goals']=1 if (side=='1' and relative>.15 or side=='2' and relative<-.15 or side=='x' and abs(relative)<=.15) else -1
                httrend=profiles['home']['for_ft']['trend']; attrend=profiles['away']['for_ft']['trend']
                blocks.pop('form',None)
                if httrend is not None and attrend is not None and side!='x':
                    blocks['form']=1 if (httrend-attrend)*(1 if side=='1' else -1)>=0 else -1
                pro=[t for t in pro if not t.startswith(('Produzione recente','Occasioni create'))]
                con=[t for t in con if not t.startswith(('Produzione recente','Occasioni create'))]
                if ft_home is not None and ft_away is not None:
                    pro.append(f'Confronto gol attesi FT prima delle correzioni: casa {ft_home:.2f}, ospite {ft_away:.2f}.')
            score=sum(blocks.values()); quality=n/(4 if ht else 8)
            source_reason=('Le due fonti sono entro 10 punti; nessun aumento delle percentuali.' if source=='statistica e bookmaker' else f'Prevale la statistica per la disponibilità del campione ({n} osservazioni minime); la divergenza resta visibile.' if source=='analisi statistica' and bp is not None else 'Proposta basata sui dati statistici disponibili; confronto bookmaker assente.' if source=='analisi statistica' else 'Prevale il bookmaker perché il campione statistico è assente o inferiore a tre osservazioni.' if source=='analisi bookmaker' else 'Nessuna fonte utilizzabile.')
            rows.append({'market':key,'selection':side,'label':market_label(key,side),
                'probability_pct':round(p*100,3) if p is not None else None,'statistical_pct':round(p*100,3) if p is not None else None,
                'book_probability_pct':round(bp*100,3) if bp is not None else None,
                'probabilities':{'statistics':p,'without_correction':baseline[key][side]} if p is not None else {},
                'display_quote':display_quote,'display_odd':display_quote['odds'][side] if display_quote else None,'quote_status':'recent' if quote else 'stale' if display_quote else 'missing',
                'odd':odd,'quote':quote,'bookmakers_count':len(books),'source':source,'source_reason':source_reason,
                'expected_value_pct':round((p*odd-1)*100,3) if p is not None and odd else None,
                'research_candidate':False,'reasons':[],'pros':pro[:3],'cons':con[:3],'missing':missing,
                'halftime_sample_fragile':bool(ht and any(weights[s+'_ht'].get('uncorrected_goals')==0 for s in ('home','away'))),
                'evidence_blocks':blocks,'support_score':score,'coverage':quality,'movement':movement(books,side),'reference_probability_pct':round(league_reference[key][side]*100,2) if key in league_reference else None})
    from statistics_coverage import profile_coverage
    data_quality = {side: profile_coverage(p['rows']) for side,p in profiles.items()}
    for r in rows:
        r['data_quality'] = data_quality
        r['missing'].extend(f"{side}: occasioni disponibili su {q['opportunity_matches']}/{q['sample']} gare."
                            for side,q in data_quality.items() if q['opportunity_matches'] < q['sample'])
    signals=over25_signals(rows,as_of)
    for r in rows:
        if (r['market'],r['selection'])==('over25_ft','over'):
            r['over25_signals']=deepcopy(signals)
    trap=favorite_context(profiles,benchmarks,rows)
    candidates,diagnostic=select_proposal(rows)
    candidates=[r for r in candidates if (r['market'],r['selection']) in PRIMARY_MARKETS]
    selected=pick_goal_proposal(candidates,CONFIG['primary_min_odd'])
    for r in rows:
        r['research_candidate']=bool(selected and (r['market'],r['selection'])==(selected['market'],selected['selection']))
    diagnostic['primary_scope']='five_goal_markets'
    proposals={str(limit):pick_goal_proposal(candidates,limit) for limit in (0,1.4,1.5,1.8,2)}
    for p in profiles.values():
        p['history_ids']=[r['fixture_id'] for r in p.pop('rows')]; p['ht_history_ids']=[r['fixture_id'] for r in p.pop('ht_rows')]
    return {'model_id':MODEL_ID,'status':'experimental','captured_at':as_of,'config':CONFIG,
            'data_quality':data_quality,'over25_signals':signals,'quote_max_age_hours':max_age_hours,
            'rates':{'statistics':rates,'without_correction':uncorrected},'weights':weights,
            'proposals_by_min_odd':proposals,'selection_diagnostic':diagnostic,'profiles':profiles,'favorite_context':trap,'features':{},'markets':rows,'best_candidate':deepcopy(proposals[str(CONFIG['primary_min_odd'])]),
            'ranked_hypotheses':[r['market']+'::'+r['selection'] for r in candidates],
            'notes':['Coefficienti sperimentali da verificare negli audit.','Il digiuno non rende un gol dovuto.','Book e statistica restano separati.']}


def favorite_context(profiles, benchmarks, markets):
    b=benchmarks.get('1x2_ft',{})
    if b.get('bookmakers_count',0)<2: return {'status':'unavailable','reason':'Meno di due operatori 1X2 recenti.'}
    fairp=b['probabilities']; pick=max(('1','2'),key=lambda k:fairp[k])
    if fairp[pick]<.60: return {'status':'not_triggered','reason':'Nessuna favorita netta al 60% senza margine.'}
    favorite='home' if pick=='1' else 'away'; underdog='away' if pick=='1' else 'home'
    f,u=profiles[favorite],profiles[underdog]
    movement_row=next(r for r in markets if r['market']=='1x2_ft' and r['selection']==pick)
    mv=movement_row['movement']; drop=mv.get('confirmed') and mv.get('direction')=='down'
    opp=u['opportunities']['for']
    available=f['ht_sample']==4 and u['ht_sample']==4 and opp['trend'] is not None
    if not available: return {'status':'unavailable','favorite':favorite,'drop_confirmed':bool(drop),'reason':'Servono 4 PT validi per squadra e trend occasioni dello sfavorito.'}
    clean=f['against_ft']['last']==0; drought=u['for_ft']['last']==0
    supported=clean and drought and opp['trend']>=0 and u['for_ht']['frequency']>=.5 and f['against_ht']['frequency']>=.5
    return {'status':'signal' if supported else 'not_triggered','favorite':favorite,'underdog':underdog,
            'drop_confirmed':bool(drop),'favorite_fair_pct':fairp[pick]*100,
            'reason':'Possibile gol PT dello sfavorito: favorita a porta inviolata, sfavorita a digiuno e riscontri PT/occasioni.' if supported else 'Condizioni statistiche del segnale non tutte presenti.',
            'note':'Segnale contestuale: non implica GG PT né Over 1,5 PT e non aggiunge probabilità.'}
