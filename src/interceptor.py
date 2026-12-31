"""Interceptor weekend: Bruno primary markets, anomaly score, one pick/match."""
import json
from v7_probability import finite

POLICY='INTERCEPTOR_PT_INTERCETTATE_20261219_V8'
PT_MARKETS={'over15_ht','gg_ht','over25_ht'}
PT_LAMBDA_FLOOR={'over15_ht':0.90,'gg_ht':0.90,'over25_ht':1.20}
# key -> (label, lo, hi, strong_only, priority)
MARKETS={
 'over15_ht':('Over 1,5 PT',2.00,2.99,False,0),
 'over35_ft':('Over 3,5 FT',3.00,3.99,False,1),
 'gg_ht':('GG PT',4.00,5.99,True,2),
 'away_ft':('2 FT',3.00,4.99,False,3),
 'over25_ht':('Over 2,5 PT',3.00,5.50,True,4),
 'over25_ft':('Over 2,5 FT',2.00,99.0,True,5), # secondary: pick only if Forte gated
}
def market_key(spec):
    k,p,s,l=spec.get('kind'),spec.get('period'),spec.get('side'),spec.get('line')
    if k=='total' and s=='over' and p=='ht' and l==1.5:return 'over15_ht'
    if k=='total' and s=='over' and p=='ht' and l==2.5:return 'over25_ht'
    if k=='total' and s=='over' and p=='ft' and l==3.5:return 'over35_ft'
    if k=='total' and s=='over' and p=='ft' and l==2.5:return 'over25_ft'
    if k=='btts' and p=='ht' and s=='yes':return 'gg_ht'
    if k=='result' and p=='ft' and s=='2':return 'away_ft'
    return None

def pt_volatility_context(profiles,lambda_pt=None):
    """Bruno PT volatility inputs: both teams scoreless last PT match(es),
    with a prolific peak in their PT history. Peak uses the study definition
    (robust peak_reduction > .15), falling back to mean-without-peak."""
    teams={}
    for side in ('home','away'):
        profile=(profiles or {}).get(side) or {}
        prof=profile.get('for_ht') or {}
        sample=prof.get('sample'); drought=prof.get('drought')
        reduction=prof.get('peak_reduction')
        if not finite(reduction) and finite(prof.get('mean')) and finite(prof.get('without_peak')):
            reduction=prof['mean']-prof['without_peak']
        # Shadow arm 27/12/2026 (recording only): in this team's last
        # 8 matches with a known HT score, how often did BOTH teams
        # score in the first half. Rows are the sealed history already
        # supplied for PT Volatilità; no new provider call.
        paired=[r for r in profile.get('rows') or []
                if isinstance(r,dict) and r.get('halftime_available') is True
                and finite(r.get('team_goals_ht'))
                and finite(r.get('team_conceded_ht'))][:8]
        gg_frequency=(sum(1 for r in paired
                          if r['team_goals_ht']>0 and r['team_conceded_ht']>0)
                      /len(paired) if paired else None)
        teams[side]={'sample':sample if finite(sample) else None,
                     'drought':drought if finite(drought) else None,
                     'peak_reduction':round(reduction,4) if finite(reduction) else None,
                     'peak':bool(finite(sample) and sample>=4 and finite(reduction) and reduction>.15),
                     'frequency':prof.get('frequency') if finite(prof.get('frequency')) else None,
                     'gg_pt_last8':{'sample':len(paired),
                                    'frequency':round(gg_frequency,4)
                                    if gg_frequency is not None else None}}
    available=all(t['sample'] is not None and t['sample']>=4 and t['drought'] is not None for t in teams.values())
    return {'available':available,'lambda_pt':lambda_pt if finite(lambda_pt) else None,'lambda_source':'statistical_rates_normal',
            'home':teams['home'],'away':teams['away'],
            'both_drought':bool(available and all(t['drought']>=1 for t in teams.values())),
            'peak_teams':sum(t['peak'] for t in teams.values())}

def _pt_volatility(key,odd,fair,context):
    if key not in PT_MARKETS or not isinstance(context,dict):return None
    floor=PT_LAMBDA_FLOOR[key]; lam=context.get('lambda_pt')
    price_edge=fair*odd if finite(fair) and finite(odd) else None
    active=bool(context.get('both_drought') and (context.get('peak_teams') or 0)>=1
                and price_edge is not None and price_edge>=0.95
                and finite(lam) and lam>=floor)
    home,away=context.get('home') or {},context.get('away') or {}
    def _dry(side,label):
        n=side.get('drought')
        return f"{label} digiuno PT {int(n)} {'gara' if n==1 else 'gare'}" if finite(n) else None
    who=[x for x in (_dry(home,'Casa'),_dry(away,'Ospite')) if x]
    peak_who=[label for label,side in (('Casa',home),('Ospite',away)) if side.get('peak')]
    peak_text=('Entrambe hanno già fatto partite con tanti gol' if len(peak_who)>=2
               else f'{peak_who[0]} ha già fatto partite con tanti gol' if peak_who
               else 'Nessuna storia con tanti gol')
    drought_text=(' · '.join(who)+' · '+peak_text) if who else None
    return {'active':active,'strong':bool(active and context.get('peak_teams')==2),
            'both_drought':bool(context.get('both_drought')),'peak_teams':context.get('peak_teams'),
            'drought_text':drought_text,
            'unconfirmed':bool(context.get('both_drought') and not (context.get('peak_teams') or 0)),
            'lambda_pt':lam if finite(lam) else None,'lambda_source':context.get('lambda_source'),'lambda_floor':floor,
            'price_edge':round(price_edge,4) if price_edge is not None else None,
            'home':context.get('home'),'away':context.get('away')}

def _missing(key,score,proofs,campo,fair,margin_pct,movement_pp,price_support,pt_vol=None,gg_gate=False,forte_gate=False,over15_gate=False):
    if key in ('gg_ht','over25_ht') and not gg_gate and not forte_gate:
        campo_diff=100*(campo-fair) if finite(campo) and finite(fair) else None
        if campo_diff is None:
            return 'manca statistica verificabile per la doppia prova GG/Over 2,5 PT'
        if campo_diff<-10:
            return 'statistica troppo contraria (oltre 10 punti sotto il fair) per GG/Over 2,5 PT'
        return 'mancano due prove buone indipendenti per GG/Over 2,5 PT (PT Volatilità contesto, movimento, steam, prezzo buono mercato)'
    if key=='away_ft':
        return 'manca doppia validazione 2 FT'
    if key=='over25_ft' and score<4:
        return 'Over 2,5 FT secondario: Forte solo eccezionale con punteggio 4 e cancelli'
    if key in PT_MARKETS and not over15_gate and not (pt_vol and pt_vol.get('active')):
        if not pt_vol:return 'manca PT Volatilità: digiuno PT e partite con tanti gol nella storia non verificabili'
        if not pt_vol.get('both_drought'):return 'manca PT Volatilità: entrambe digiuno PT'
        if not pt_vol.get('peak_teams'):return 'manca PT Volatilità: nessuna partita con tanti gol nella storia'
        if pt_vol.get('price_edge') is None or pt_vol['price_edge']<0.95:return 'manca PT Volatilità: prezzo fair×quota sotto 0,95'
        return 'manca PT Volatilità: lambda PT sotto soglia minima'
    if finite(campo) and finite(fair):
        diff=100*(campo-fair)
        if 2<=diff<5 and key in ('away_ft','over25_ft'):
            return 'statistica in zona trappola +2..+5 sopra il fair'
        if diff<0:
            return 'statistica sotto il fair'
    if not price_support:
        if finite(margin_pct) and margin_pct>5:
            return 'prezzo non abbastanza vicino al fair: aggio sopra 5%'
        if finite(movement_pp) and movement_pp<-0.2:
            return 'quota salita: movimento contrario'
        return 'manca la prova prezzo vicino al fair con aggio basso'
    if not finite(movement_pp) or movement_pp<0.5:
        return 'manca movimento vero a favore o convergenza'
    return 'manca una seconda prova vera'

def score_candidate(spec,odd,fair,campo,margin_pct=None,movement_pp=None,steam=False,price_better=None,pt_context=None):
    key=market_key(spec)
    if not key:return None
    label,lo,hi,strong_only,prio=MARKETS[key]
    base={'market':key,'label':label,'odd':odd,'priority':prio,'fair':fair,'campo':campo,
          'margin_pct':margin_pct,'movement_pp':movement_pp,'probability':campo if finite(campo) and 0<=campo<=1 else None,'tags':[]}
    if not finite(odd) or not lo<=odd<=hi:
        return {**base,'score':0,'level':'no_bet','proofs':[],'eligible':False,
                'reason':'Quota fuori fascia '+label}
    if finite(margin_pct) and margin_pct>8:
        return {**base,'score':0,'level':'no_bet','proofs':[],'eligible':False,
                'reason':'Aggio sopra 8%'}
    if finite(movement_pp) and movement_pp<=-0.5:
        return {**base,'score':0,'level':'no_bet','proofs':[],'eligible':False,
                'reason':'Movimento contrario forte'}
    score=0.0;proofs=[];families=set()
    campo_diff=100*(campo-fair) if finite(campo) and finite(fair) else None
    # Audit 17/12 + historic small steam sample: steam is support only.
    # It never makes a Forte alone and is ignored when Campo strongly
    # disagrees (Ajax: Campo about -22pp under fair).
    steam_support=bool(steam and key!='away_ft'
                       and (campo_diff is None or campo_diff>=-10))
    if steam_support:
        score+=1;proofs.append('Steam favorita vulnerabile (supporto)');families.add('steam')
    # Reachable live price support, calibrated on the historical primary
    # bands: fair*odd>=0.95 alone was common and not profitable, so it is
    # only +1 and needs low margin plus no strong rise in the quote. It can
    # support another proof, never validate a pick by itself.
    price_support=bool(finite(fair) and finite(margin_pct) and margin_pct<=5
                       and fair*odd>=0.95
                       and (not finite(movement_pp) or movement_pp>=-0.2))
    if price_better is True and finite(margin_pct) and margin_pct<=5:
        price_support=True
    if price_support:
        score+=1;proofs.append('Prezzo vicino al fair, aggio basso');families.add('market_price')
    # V8 (Bruno 19/12): GG PT / Over 2,5 PT can be Intercettata with two
    # good independent proofs, not only Forte. Their book margin is
    # structurally ~5.5-7% and fair*odd 0.92-0.95, so the generic price
    # proof (edge>=0.95, margin<=5) never fires there (0/81 candidates
    # 20/12): a market-specific good price is support only and needs a
    # signal proof beside it. V8 points never promote to Forte.
    v8_points=0.0;v8_families=set()
    price_good_market=bool(key in ('gg_ht','over25_ht') and not price_support
                           and finite(fair) and fair*odd>=0.94
                           and finite(margin_pct) and margin_pct<=6.5
                           and (not finite(movement_pp) or movement_pp>=-0.2))
    if price_good_market:
        score+=1;v8_points+=1;v8_families.add('market_price')
        proofs.append('Prezzo buono per il mercato (fair×quota ≥0,94, aggio ≤6,5%)');families.add('market_price')
    pt_vol=_pt_volatility(key,odd,fair,pt_context)
    if pt_vol and pt_vol['active']:
        score+=2 if pt_vol['strong'] else 1.5
        proofs.append(('PT Volatilità forte: ' if pt_vol['strong'] else 'PT Volatilità: ')+(pt_vol.get('drought_text') or 'entrambe digiuno PT, partite con tanti gol nella storia'))
        families.add('pt_volatility')
    elif key in ('gg_ht','over25_ht') and pt_vol and pt_vol.get('both_drought') and (pt_vol.get('peak_teams') or 0)>=1:
        # Digiuno+picco context without the lambda/edge floor that made
        # PT Volatilità unreachable on GG/Over 2,5 PT; second proof and
        # the Campo veto below keep it from validating alone.
        score+=1.5;v8_points+=1.5;v8_families.add('pt_volatility')
        proofs.append('PT Volatilità contesto: '+(pt_vol.get('drought_text') or 'entrambe digiuno PT, partite con tanti gol nella storia'));families.add('pt_volatility')
    # V5 PT engine: Campo above fair is not a PT proof (trap in study);
    # lambda PT is only the volatility floor above, never a rising score.
    if campo_diff is not None and key not in PT_MARKETS:
        diff=campo_diff
        if 5<=diff<=10:
            score+=1.5;proofs.append('Campo forte +5..+10');families.add('campo')
        elif diff>10:
            # Extreme Campo was inverted on 17/12 and historically fair
            # beats Campo: record it, weak support only, never a Forte
            # promotion by itself.
            score+=0.5;proofs.append('Campo estremo oltre +10 da verificare')
        elif diff>=0:score+=0.5;proofs.append('Campo sopra fair')
        if 2<=diff<5 and key in ('away_ft','over25_ft'):
            score-=2;proofs.append('Trappola Campo +2..+5')
    movement_support=bool(finite(movement_pp) and movement_pp>=0.5)
    if movement_support:
        score+=0.5;proofs.append('Movimento vero a favore');families.add('market_movement')
    convergence=bool(key not in PT_MARKETS and movement_support and campo_diff is not None and campo_diff>=0)
    if convergence:
        # Recorded for weekend shadow measurement, no extra points:
        # convergence did not discriminate on 17/12.
        proofs.append('Convergenza mercato/statistiche (registrata)')
    # Balance correction before Night 18/12: Forte opens at 2.5, but
    # only through the gates. Steam is never enough alone and is already
    # ignored against contrary Campo; extreme Campo needs true movement.
    market_real=price_support or movement_support
    independent=len(families)>=2
    extreme_campo=key not in PT_MARKETS and campo_diff is not None and campo_diff>10
    forte_threshold=4 if key=='over25_ft' else 2.5
    # Forte is judged on pre-V8 proofs only: the new GG/Over 2,5 PT
    # proofs open Intercettata, they do not loosen Forte.
    forte_score=score-v8_points
    forte_gate=bool(forte_score>=forte_threshold and len(families-v8_families)>=2 and market_real
                    and not (extreme_campo and not movement_support))
    # V4: 2 FT is a Colpaccio and needs true double validation to be
    # Intercettata; one proof or extreme Campo alone stays Osservata.
    away_gate=bool(key=='away_ft' and score>=2 and independent and market_real
                   and campo_diff is not None and 0<=campo_diff<=10)
    # V8 GG/Over 2,5 PT Intercettata: score>=2 from at least two
    # independent families, at least one signal family (PT context,
    # steam or true movement; price+movement alone is both-market and
    # stays out), real market support, and Campo not strongly contrary
    # (same -10pp line that already ignores steam). Simulation 19/12:
    # without the Campo veto 8 weak GG/Over 2,5 PT entered on 20/12
    # with Campo -13..-18pp; with it, 3 GG PT and 0 Over 2,5 PT.
    gg_gate=bool(key in ('gg_ht','over25_ht') and score>=2 and independent
                 and families & {'pt_volatility','steam','market_movement'}
                 and (market_real or price_good_market)
                 and campo_diff is not None and campo_diff>=-10)
    # V8 Over 1,5 PT: good price + good movement is Intercettata even
    # without both teams drought (already true via score 1.5; explicit
    # gate so the reason is recorded and cannot regress silently).
    over15_gate=bool(key=='over15_ht' and price_support and movement_support)
    if forte_gate:level='forte'
    elif key=='away_ft' and away_gate:level='intercettata'
    elif gg_gate or over15_gate:level='intercettata'
    elif key!='away_ft' and score>=1.5 and not strong_only:level='intercettata'
    elif score>=1:level='osservata'
    else:level='no_bet'
    missing=_missing(key,score,proofs,campo,fair,margin_pct,movement_pp,price_support,pt_vol,
                     gg_gate=gg_gate,forte_gate=forte_gate,over15_gate=over15_gate)
    reason=None if level in ('forte','intercettata') else (
        'Osservata, non validata: '+missing if level=='osservata' else 'Prove insufficienti: '+missing)
    return {**base,'score':round(score,2),'level':level,'proofs':proofs,'reason':reason,
            'missing_proof':missing,'price_support':price_support,'eligible':True,'tags':['PT Volatilità'] if pt_vol and pt_vol['active'] else [],'pt_volatility':pt_vol,
            'shadow':{'policy':POLICY,'families':sorted(families),
                      'campo_diff_pp':round(campo_diff,2) if campo_diff is not None else None,
                      'steam':bool(steam),'steam_support':steam_support,
                      'movement_support':movement_support,'convergence':convergence,
                      'extreme_campo':extreme_campo,'market_real':market_real,
                      'independent_families':len(families),'forte_gate':forte_gate,'away_gate':away_gate,'pt_volatility':pt_vol,
                      'gg_gate':gg_gate,'over15_price_movement_gate':over15_gate,
                      'price_good_market':price_good_market,'forte_score':round(forte_score,2)}}

def _alternative(candidate):
    alt=dict(candidate)
    alt['display_level']=candidate['level'] if candidate['level'] in ('forte','intercettata') else 'osservata'
    alt['validated']=candidate['level'] in ('forte','intercettata')
    if not alt['validated'] and not str(alt.get('reason') or '').startswith('Osservata'):
        alt['reason']='Osservata, non validata: '+(alt.get('missing_proof') or 'prove insufficienti')
    return alt

def _rank(candidate):
    # True Bruno primaries rank before secondary Over 2.5 FT. The
    # secondary can be the pick only when it is Forte through the gates;
    # otherwise it stays an alternative/context line.
    secondary=candidate['market']=='over25_ft'
    demoted_away=candidate['market']=='away_ft' and candidate['level']=='osservata'
    if candidate['level']=='forte':tier=0
    elif not secondary and candidate['level']=='intercettata':tier=1
    elif not secondary and not demoted_away and candidate['level']=='osservata' and candidate['score']>=1:tier=2
    elif demoted_away:tier=2.5
    elif secondary and candidate['level'] in ('intercettata','osservata'):tier=3
    elif not secondary:tier=4
    else:tier=5
    vol=candidate.get('pt_volatility') or {}
    return (tier,0 if vol.get('strong') else 1 if vol.get('active') else 2,-candidate['score'],-len(candidate['proofs']),candidate['priority'])

def intercept(candidates, missing_markets=None):
    """One pick/match; always up to two primary alternatives when available."""
    valid=[c for c in candidates if c]
    ranked=sorted(valid,key=_rank)
    eligible=[c for c in ranked if c.get('eligible')]
    # V8: the pick inside the three existing selections is only a
    # validated Forte/Intercettata. A weak Osservata is never the pick:
    # it stays a labelled alternative under a motivated NO BET.
    chosen=next((c for c in eligible if c['level'] in ('forte','intercettata')),None)
    alternatives=[_alternative(c) for c in eligible if c is not chosen][:2]
    if not chosen:
        if eligible:
            best=eligible[0]
            reason=(f"NO BET: miglior primario {best['label']} @{best['odd']:.2f} "
                    f"punteggio {best['score']:.1f}; {best.get('missing_proof') or 'prove insufficienti'}")
        elif ranked:
            best=sorted(ranked,key=lambda c:c['priority'])[0]
            reason=f"NO BET: nessun primario in fascia; più vicino {best['label']} @{best['odd']:.2f}, {best['reason'].lower()}"
        elif missing_markets:
            reason=('NO BET: quota primaria mancante o non verificabile ('
                    + ', '.join(missing_markets)
                    + '); partita mantenuta in lettura, recupero al prossimo ciclo')
        else:
            reason='NO BET: nessun mercato primario in fascia'
        if missing_markets and 'quota primaria mancante' not in reason:
            reason += '; quota primaria mancante o non verificabile (' + ', '.join(missing_markets) + '), recupero al prossimo ciclo'
        return {'policy':POLICY,'level':'no_bet','pick':None,'alternatives':alternatives,'candidates':eligible,
                'missing_primary_markets':list(missing_markets or []),
                'no_bet_reason':reason}
    return {'policy':POLICY,'level':chosen['level'],'pick':chosen,'alternatives':alternatives,'candidates':eligible,
            'no_bet_reason':None}
