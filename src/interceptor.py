"""Interceptor weekend: Bruno primary markets, anomaly score, one pick/match."""
import json
from v7_probability import finite

POLICY='INTERCEPTOR_WEEKEND_BALANCED_20261218_V4'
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

def _missing(key,score,proofs,campo,fair,margin_pct,movement_pp,price_support):
    if key in ('gg_ht','over25_ht') and score<2.5:
        return 'manca la prova forte: questo mercato entra solo come Forte'
    if key=='away_ft':
        return 'manca doppia validazione 2 FT'
    if key=='over25_ft' and score<4:
        return 'Over 2,5 FT secondario: Forte solo eccezionale con punteggio 4 e cancelli'
    if finite(campo) and finite(fair):
        diff=100*(campo-fair)
        if 2<=diff<5 and key in ('over15_ht','away_ft','over25_ht','over25_ft'):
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

def score_candidate(spec,odd,fair,campo,margin_pct=None,movement_pp=None,steam=False,price_better=None):
    key=market_key(spec)
    if not key:return None
    label,lo,hi,strong_only,prio=MARKETS[key]
    base={'market':key,'label':label,'odd':odd,'priority':prio,'fair':fair,'campo':campo,
          'margin_pct':margin_pct,'movement_pp':movement_pp,'probability':campo if finite(campo) and 0<=campo<=1 else None}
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
    if campo_diff is not None:
        diff=campo_diff
        if 5<=diff<=10:
            score+=1.5;proofs.append('Campo forte +5..+10');families.add('campo')
        elif diff>10:
            # Extreme Campo was inverted on 17/12 and historically fair
            # beats Campo: record it, weak support only, never a Forte
            # promotion by itself.
            score+=0.5;proofs.append('Campo estremo oltre +10 da verificare')
        elif diff>=0:score+=0.5;proofs.append('Campo sopra fair')
        if 2<=diff<5 and key in ('over15_ht','away_ft','over25_ht','over25_ft'):
            score-=2;proofs.append('Trappola Campo +2..+5')
    movement_support=bool(finite(movement_pp) and movement_pp>=0.5)
    if movement_support:
        score+=0.5;proofs.append('Movimento vero a favore');families.add('market_movement')
    convergence=bool(movement_support and campo_diff is not None and campo_diff>=0)
    if convergence:
        # Recorded for weekend shadow measurement, no extra points:
        # convergence did not discriminate on 17/12.
        proofs.append('Convergenza mercato/statistiche (registrata)')
    # Balance correction before Night 18/12: Forte opens at 2.5, but
    # only through the gates. Steam is never enough alone and is already
    # ignored against contrary Campo; extreme Campo needs true movement.
    market_real=price_support or movement_support
    independent=len(families)>=2
    extreme_campo=campo_diff is not None and campo_diff>10
    forte_threshold=4 if key=='over25_ft' else 2.5
    forte_gate=bool(score>=forte_threshold and independent and market_real
                    and not (extreme_campo and not movement_support))
    # V4: 2 FT is a Colpaccio and needs true double validation to be
    # Intercettata; one proof or extreme Campo alone stays Osservata.
    away_gate=bool(key=='away_ft' and score>=2 and independent and market_real
                   and campo_diff is not None and 0<=campo_diff<=10)
    if forte_gate:level='forte'
    elif key=='away_ft' and away_gate:level='intercettata'
    elif key!='away_ft' and score>=1.5 and not strong_only:level='intercettata'
    elif score>=1:level='osservata'
    else:level='no_bet'
    missing=_missing(key,score,proofs,campo,fair,margin_pct,movement_pp,price_support)
    reason=None if level in ('forte','intercettata') else (
        'Osservata, non validata: '+missing if level=='osservata' else 'Prove insufficienti: '+missing)
    return {**base,'score':round(score,2),'level':level,'proofs':proofs,'reason':reason,
            'missing_proof':missing,'price_support':price_support,'eligible':True,
            'shadow':{'policy':POLICY,'families':sorted(families),
                      'campo_diff_pp':round(campo_diff,2) if campo_diff is not None else None,
                      'steam':bool(steam),'steam_support':steam_support,
                      'movement_support':movement_support,'convergence':convergence,
                      'extreme_campo':extreme_campo,'market_real':market_real,
                      'independent_families':len(families),'forte_gate':forte_gate,'away_gate':away_gate}}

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
    return (tier,-candidate['score'],-len(candidate['proofs']),candidate['priority'])

def intercept(candidates, missing_markets=None):
    """One pick/match; always up to two primary alternatives when available."""
    valid=[c for c in candidates if c]
    ranked=sorted(valid,key=_rank)
    eligible=[c for c in ranked if c.get('eligible')]
    chosen=next((c for c in eligible if _rank(c)[0]<=2.5),None)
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
        return {'policy':POLICY,'level':'no_bet','pick':None,'alternatives':alternatives,
                'missing_primary_markets':list(missing_markets or []),
                'no_bet_reason':reason}
    return {'policy':POLICY,'level':chosen['level'],'pick':chosen,'alternatives':alternatives,
            'no_bet_reason':None}
