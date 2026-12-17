"""Sports editorial selection independent of betting markets, prices and tiers."""
import math,json,subprocess
from pathlib import Path
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
ROME=ZoneInfo('Europe/Rome')
MAJOR={('England','Premier League'),('Spain','La Liga'),('Italy','Serie A'),('Germany','Bundesliga'),('France','Ligue 1')}
NEXT={('Netherlands','Eredivisie'),('Portugal','Primeira Liga'),('Belgium','Jupiler Pro League'),('Turkey','Süper Lig'),('Brazil','Serie A'),('Argentina','Liga Profesional Argentina'),('USA','Major League Soccer'),('Japan','J1 League')}
def moment(v):
    try:
        d=datetime.fromisoformat(v.replace('Z','+00:00'));return d if d.tzinfo else None
    except (ValueError,TypeError,AttributeError):return None
def number(v):return type(v) in (int,float) and math.isfinite(v) and v>=0
def priority(f):
    pair=(f.get('country'),f.get('league'))
    return 0 if pair in MAJOR else 1 if pair in NEXT else 2

def model_probabilities(assessment):
    result={}
    for row in (assessment.get('matrix') or {}).get('rows',[]):
        spec=row.get('spec') or {};value=row.get('statistical_pct')
        if not number(value) or value>100 or spec.get('period',row.get('period'))!='ft':continue
        kind,side,line=spec.get('kind'),spec.get('side'),spec.get('line')
        key=side if kind=='result' and side in ('1','x','2') else 'over25' if kind in ('total','asian_total') and side=='over' and line==2.5 else 'gg' if kind=='btts' and side=='yes' else None
        if key and key not in result:result[key]=value
    return result
def probability_lines(p):
    v=p.get('probabilities') or {}
    def pct(key):return f"{v[key]:.1f}%".replace('.',',') if number(v.get(key)) and v[key]<=100 else 'n.d.'
    return [f"Prob. modello FT: 1 {pct('1')} · X {pct('x')} · 2 {pct('2')}",
            f"Prob. modello FT: Over 2,5 {pct('over25')} · GG {pct('gg')}"]

def attach_proposals(picks,board,now):
    if not picks:return picks
    ids={p['id'] for p in picks}
    matches=[m for m in board.get('matches',[]) if str((m.get('fixture') or {}).get('fixture_id')) in ids]
    script=Path(__file__).with_name('social_proposals.cjs')
    output=subprocess.check_output(['node',str(script)],input=json.dumps(dict(matches=matches,now=now.timestamp()*1000)),text=True,timeout=20)
    proposals=json.loads(output)
    for pick in picks:pick['proposal']=proposals.get(pick['id'])
    return picks

def proposal_lines(p):
    v=p.get('proposal') or {}
    if not v.get('label'):return ['Proposta non disponibile nella Gold']
    return [v['title']+': '+v['label'], 'Quota '+fmt(v.get('odd'))+' · '+v['note']]

def select(board,now,start,end,excluded=()):
    updated=moment(board.get('updated_at'))
    if board.get('date')!=now.astimezone(ROME).date().isoformat() or not updated or not timedelta(0)<=now-updated<=timedelta(minutes=90):return []
    rows={}
    for m in board.get('matches',[]):
        f=m.get('fixture') or {};a=m.get('multimarket') or {};r=a.get('rates') or {};profiles=a.get('profiles') or {}
        fid=str(f.get('fixture_id') or '');kick=moment(f.get('kickoff'));at=moment(a.get('captured_at'))
        if not fid.isdigit() or fid in excluded or not kick or not now<kick or not start<=kick<=end or f.get('status_short')!='NS' or f.get('result'):continue
        if not at or not timedelta(0)<=now-at<=timedelta(minutes=90) or not f.get('match') or not f.get('league') or not f.get('country'):continue
        if not all(number(r.get(s+'_ft')) for s in ('home','away')):continue
        sample={s:(profiles.get(s,{}).get('for_ft',{}).get('sample') or 0) for s in ('home','away')}
        if min(sample.values())<4:continue
        detail={}
        for side in ('home','away'):
            p=profiles.get(side,{})
            ht=r.get(side+'_ht')
            detail[side]=dict(ft=r[side+'_ft'],pt=ht if number(ht) and ht<=r[side+'_ft'] and (p.get('for_ht',{}).get('sample') or 0)>=4 else None,
                scored=p.get('for_ft',{}).get('mean'),conceded=p.get('against_ft',{}).get('mean'),sample=sample[side])
        row=dict(id=fid,fixture_id=fid,match=f['match'],country=f['country'],league=f['league'],kickoff=f['kickoff'],captured_at=a['captured_at'],analysis=detail,probabilities=model_probabilities(a),league_priority=priority(f))
        if fid not in rows or at>moment(rows[fid]['captured_at']):rows[fid]=row
    chosen=sorted(rows.values(),key=lambda p:(p['league_priority'],-min(x['sample'] for x in p['analysis'].values()),-moment(p['captured_at']).timestamp(),p['kickoff'],p['id']))[:4]
    return attach_proposals(chosen,board,now)
def fmt(v):return f'{v:.2f}'.replace('.',',') if number(v) else 'n.d.'
def caption(post):
    picks=post['picks'];lines=[f"📊 ArabSniper · Proposte Gold delle {post['slot']}"]
    if not picks:return lines[0]+'\nNessuna nuova proposta con dati sufficienti e aggiornati nella fascia prevista.'
    pick=picks[0]
    lines.append('🎯 Proposta gratuita aperta\n'+pick['match']+' · '+moment(pick['kickoff']).astimezone(ROME).strftime('%H:%M')+'\n'+'\n'.join(proposal_lines(pick)))
    for index,_row in enumerate(post.get('reserved',[])[:2],1):
        lines.append(f'🔒 Proposta Gold {index} · partita e selezione riservate')
    live=post.get('sports_live')
    if live:lines.append('📡 LIVE SPORTIVO DEL GIORNO: '+live['match']+' · '+moment(live['kickoff']).astimezone(ROME).strftime('%H:%M')+'. Seguiremo gol, intervallo e finale.')
    lines+=['Dalla pagina Gold: statistiche, probabilità e migliore opzione del software nella grafica. Gol attesi: medie del modello, non risultati esatti.','🎁 Gold gratis 7 giorni: scrivi /prova a @ArabSniperBot','18+ · Le analisi non garantiscono risultati. Orari italiani.']
    return '\n\n'.join(lines)
def render(post,path):
    from PIL import Image,ImageDraw
    from social_card import font,paragraph
    im=Image.new('RGB',(1080,1920),'#091925');d=ImageDraw.Draw(im)
    d.text((50,35),'ArabSniperBet',font=font(39,'bold'),fill='#F5F3EB')
    d.text((50,105),'PROPOSTE GOLD',font=font(39,'serif'),fill='#EAC070')
    d.text((50,165),post['day']+' · '+post['slot']+' · ORARI ITALIANI',font=font(23,'mono'),fill='#77DCD2')
    for i,p in enumerate(post['picks']):
        y=235+i*380;a=p['analysis'];h=a['home'];v=a['away']
        d.line((50,y,1030,y),fill='#425868',width=2)
        paragraph(d,50,y+18,p['country']+' · '+p['league']+' · '+moment(p['kickoff']).astimezone(ROME).strftime('%H:%M'),23,970,34)
        paragraph(d,50,y+65,p['match'],36,970,58,'bold')
        pt=f"{fmt(h['pt'])} / {fmt(v['pt'])}";st=f"{fmt(h['ft']-h['pt'] if h['pt'] is not None else None)} / {fmt(v['ft']-v['pt'] if v['pt'] is not None else None)}"
        text=f"Gol attesi casa / ospite: {fmt(h['ft'])} / {fmt(v['ft'])}\nPT: {pt} · ST: {st}\nMedie segnati/subiti: casa {fmt(h['scored'])}/{fmt(h['conceded'])} · ospite {fmt(v['scored'])}/{fmt(v['conceded'])}\nCampioni FT: {h['sample']} / {v['sample']} gare · dati {moment(p['captured_at']).astimezone(ROME):%H:%M}"
        for line_no,line in enumerate(text.split('\n')+probability_lines(p)):
            paragraph(d,50,y+125+line_no*29,line,22,970,28)
        for line_no,line in enumerate(proposal_lines(p)):
            paragraph(d,50,y+305+line_no*30,line,23,970,29,'bold' if line_no==0 else 'regular')
    if len(post['picks'])==1:
        for index,_row in enumerate(post.get('reserved',[])[:2]):
            y=650+index*150
            d.rounded_rectangle((50,y,1030,y+125),radius=18,fill='#162B39',outline='#EAC070',width=3)
            paragraph(d,80,y+22,f'🔒 PROPOSTA GOLD {index+1}',34,900,45,'bold')
            paragraph(d,80,y+72,'Partita e selezione riservate',27,900,40)
        paragraph(d,50,980,'🎁 Gold gratis 7 giorni · /prova a @ArabSniperBot',34,980,55,'bold')
    if not post['picks']:paragraph(d,50,300,caption(post),42,960,700)
    paragraph(d,50,1780,'Gol attesi: stime, non certezze. PT/ST: primo/secondo tempo. Medie storiche FT su campioni disponibili; n.d. = dato insufficiente.',23,970,100)
    im.save(path,format='JPEG',quality=92)
