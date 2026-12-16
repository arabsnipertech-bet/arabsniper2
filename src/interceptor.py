"""Interceptor weekend: Bruno primary markets, anomaly score, one pick/match."""
import json
from v7_probability import finite

POLICY='INTERCEPTOR_WEEKEND_20261219'
# key -> (label, lo, hi, strong_only, priority)
MARKETS={
 'over15_ht':('Over 1,5 PT',2.00,2.99,False,0),
 'over35_ft':('Over 3,5 FT',3.00,3.99,False,1),
 'gg_ht':('GG PT',4.00,5.99,True,2),
 'away_ft':('2 FT',3.00,4.99,False,3),
 'over25_ht':('Over 2,5 PT',3.00,5.50,True,4),
 'over25_ft':('Over 2,5 FT',2.00,99.0,True,5), # exception score>=4 below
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

def score_candidate(spec,odd,fair,campo,margin_pct=None,movement_pp=None,steam=False,price_better=None):
    key=market_key(spec)
    if not key:return None
    label,lo,hi,strong_only,prio=MARKETS[key]
    if not finite(odd) or not lo<=odd<=hi:
        return {'market':key,'label':label,'odd':odd,'score':0,'level':'no_bet','proofs':[],'reason':'Quota fuori fascia '+label,'priority':prio}
    if finite(margin_pct) and margin_pct>8:
        return {'market':key,'label':label,'odd':odd,'score':0,'level':'no_bet','proofs':[],'reason':'Aggio sopra 8%','priority':prio}
    if finite(movement_pp) and movement_pp<=-0.5:
        return {'market':key,'label':label,'odd':odd,'score':0,'level':'no_bet','proofs':[],'reason':'Movimento contrario forte','priority':prio}
    score=0.0;proofs=[]
    if steam and key!='away_ft':
        score+=3;proofs.append('Steam favorita vulnerabile')
    # Live price proof: explicit flag, else fair*odd>1 (historical definition)
    if price_better is None:price_better=finite(fair) and fair*odd>1
    if price_better:
        score+=2;proofs.append('Prezzo migliore del fair')
    if finite(campo) and finite(fair):
        diff=100*(campo-fair)
        if 5<=diff<=10:score+=2;proofs.append('Campo forte +5..+10')
        elif diff>10:score+=1;proofs.append('Campo sopra fair oltre +10')
        elif diff>=0:score+=0.5;proofs.append('Campo sopra fair')
        if 2<=diff<5 and key in ('over15_ht','away_ft','over25_ht','over25_ft'):
            score-=2;proofs.append('Trappola Campo +2..+5')
    if finite(movement_pp) and movement_pp>=0.5:
        score+=0.5;proofs.append('Movimento vero a favore')
    # convergence: market movement + statistics
    if finite(movement_pp) and movement_pp>=0.5 and finite(campo) and finite(fair) and campo>=fair:
        score+=0.5;proofs.append('Convergenza mercato/statistiche')
    threshold=4 if key=='over25_ft' else 3 if strong_only else 2
    if score>=3 and score>=threshold:level='forte'
    elif score>=2 and not strong_only and key!='over25_ft':level='intercettata'
    elif score>=1:level='osservata'
    else:level='no_bet'
    reason=None if level!='no_bet' else 'Prove insufficienti'
    if level=='osservata':reason='Osservata, non validata: manca una prova vera'
    return {'market':key,'label':label,'odd':odd,'score':round(score,2),'level':level,'proofs':proofs,'reason':reason,'priority':prio,'fair':fair,'campo':campo}

def intercept(candidates):
    """candidates: scored dicts. One pick/match, alternatives max2, observed fill."""
    valid=[c for c in candidates if c]
    ranked=sorted(valid,key=lambda c:(-c['score'],-len(c['proofs']),c['priority']))
    pick=next((c for c in ranked if c['level'] in ('forte','intercettata')),None)
    observed=next((c for c in ranked if c['level']=='osservata'),None)
    chosen=pick or observed
    alts=[c for c in ranked if c is not chosen and c['level'] in ('forte','intercettata','osservata')][:2]
    if not chosen:
        reason=ranked[0]['reason'] if ranked else 'Nessun mercato primario in fascia'
        return {'policy':POLICY,'level':'no_bet','pick':None,'alternatives':[],'no_bet_reason':reason}
    return {'policy':POLICY,'level':chosen['level'],'pick':chosen,'alternatives':alts,'no_bet_reason':None}
