"""Render original archived Gold slots and acquired scores; never run a model."""
import argparse
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import sys
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo

from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
from lateral_matrix import settle_spec
from v7_archive import checked_score

TZ=ZoneInfo('Europe/Rome')
ROLES=(('most_probable','Più probabile'),('recommended_alternative','Consigliata'),('high_odds_shot','Colpaccio'))
NAVY='#081324';PANEL='#10223A';GOLD='#E6C26B';WHITE='#F0F5FC';MUTED='#AABBD0';LINE='#28405B'
GREEN='#76D4A8';RED='#FF969B';AMBER='#E6C26B'
W,H=A4

for name,file in (('GoldSans','DejaVuSans.ttf'),('GoldBold','DejaVuSans-Bold.ttf')):
    pdfmetrics.registerFont(TTFont(name,'/usr/share/fonts/truetype/dejavu/'+file))


def number(value, places=2):
    return f'{value:.{places}f}'.replace('.',',') if isinstance(value,(int,float)) else 'non registrata'


def when(value):
    try:
        return datetime.fromisoformat(value.replace('Z','+00:00')).astimezone(TZ).strftime('%d/%m/%Y %H:%M')
    except (ValueError,TypeError,AttributeError):
        return 'non registrata'


def score_text(result,period):
    a,b=result.get('home_'+period),result.get('away_'+period)
    return f'{a} - {b}' if type(a) is int and type(b) is int else 'non acquisito'


def prices_1x2(row):
    values=[]
    for side in ('1','x','2'):
        value=next((r for r in row.get('selected_matrix_rows',[]) if
                    (r.get('spec') or {}).get('kind')=='result' and
                    (r.get('spec') or {}).get('period')=='ft' and
                    str((r.get('spec') or {}).get('side')).lower()==side),{})
        first=value.get('first_odd') or value.get('opening_odd')
        current=value.get('odd')
        compact=lambda n:number(n) if isinstance(n,(int,float)) else '—'
        values.append(side.upper()+' '+compact(first)+' → '+compact(current))
    return '1X2 prima / ultima prematch:   '+'    '.join(values)


def para(c,text,x,y,width,size=10,color=WHITE,bold=False,leading=None):
    style=ParagraphStyle('text',fontName='GoldBold' if bold else 'GoldSans',fontSize=size,
        leading=leading or size*1.35,textColor=colors.HexColor(color),alignment=TA_LEFT)
    p=Paragraph(escape(str(text)).replace('\n','<br/>'),style)
    _,height=p.wrap(width,1000)
    p.drawOn(c,x,y-height)
    return y-height


def base(c,date,page,total):
    c.setFillColor(colors.HexColor(NAVY));c.rect(0,0,W,H,fill=1,stroke=0)
    para(c,'ARABSNIPERBET / GOLD',32,H-28,W-64,11,GOLD,True)
    c.setStrokeColor(colors.HexColor(LINE));c.line(32,34,W-32,34)
    para(c,f'Foto storica {date[8:10]}/{date[5:7]}/{date[:4]} · dati acquisiti al 7 dicembre 2026',32,25,W-110,7,MUTED)
    c.setFont('GoldSans',8);c.setFillColor(colors.HexColor(MUTED));c.drawRightString(W-32,17,f'{page} / {total}')


def chosen(row,role):
    v7=row['v7'];s=(v7.get('triad') or {}).get(role)
    committed=(v7.get('triad_commitments') or {}).get(role)
    if s and s.get('tier')=='NO_BET' and (not s.get('market_id') or s.get('quote_state')=='no_offer'):
        return {'empty':True,'tier':'NO_BET','reason':s.get('no_bet_reason') or 'Nessuna proposta'},{}
    pick=s or committed
    if not pick:
        return {'empty':True,'reason':'Nessuna proposta prematch registrata'},{}
    pick=dict(pick)
    record=(v7.get('markets') or {}).get(pick.get('market_id')) or {}
    pick['saved_at']=pick.get('captured_at') or v7.get('captured_at')
    pick['label']=pick.get('label') or record.get('label') or 'Mercato non registrato'
    current=pick['saved_at']==v7.get('captured_at')
    p=pick.get('probability')
    if p is None and isinstance(pick.get('probability_pct'),(int,float)):
        p=pick['probability_pct']/100
    if p is None and current:
        p=record.get('calibrated')
    pick['p']=p
    fair=pick.get('selected_market_fair_pct')
    if fair is None and current and isinstance(record.get('fair'),(int,float)):
        fair=100*record['fair']
    pick['market_fair_pct']=fair
    pick['quote']=pick.get('quote') or (record.get('quote') if current else {}) or {}
    pick['origin']=record.get('origin_badge') if current else None
    pick['frozen']=not s and bool(committed)
    return pick,record


def outcome(row,pick):
    if pick.get('empty'):
        return 'NESSUNA PROPOSTA',MUTED
    if row.get('score_conflict'):
        return 'RISULTATO DA VERIFICARE',AMBER
    result=checked_score(row.get('result') or {})
    if result.get('status') in ('CANC','ABD','AWD','WO'):
        return 'ANNULLATA / DA VERIFICARE',MUTED
    if result.get('status') not in ('FT','AET','PEN'):
        return ('RINVIATA' if result.get('status')=='PST' else 'ESITO NON ACQUISITO'),AMBER
    try:
        weights=settle_spec(json.loads(pick['market_id']),result)
    except (KeyError,ValueError,TypeError):
        weights=None
    if weights is None:
        return 'ESITO NON ACQUISITO',AMBER
    win,loss=weights
    if win==1 and loss==0:return 'VINTA',GREEN
    if win==0 and loss==1:return 'PERSA',RED
    if win==loss==0:return 'RIMBORSATA',MUTED
    if win>0 and loss==0:return 'PARZIALMENTE VINTA',GREEN
    if loss>0 and win==0:return 'PARZIALMENTE PERSA',RED
    return 'ESITO MISTO',AMBER


def slot(c,row,role,title,top):
    x=32;boxw=W-64;boxh=154
    c.setFillColor(colors.HexColor(PANEL));c.roundRect(x,top-boxh,boxw,boxh,8,fill=1,stroke=0)
    pick,record=chosen(row,role)
    para(c,title,x+14,top-12,190,12,WHITE,True)
    label,tone=outcome(row,pick)
    c.setFont('GoldBold',9);c.setFillColor(colors.HexColor(tone));c.drawRightString(W-47,top-23,label)
    tier=pick.get('tier') or ('NESSUNA PROPOSTA' if pick.get('empty') else row['v7'].get('tier')) or 'non registrato'
    if tier=='NO_BET':tier='NO BET'
    tag=tier+(' · Studio' if pick.get('study_only') else '')
    para(c,tag,x+14,top-32,boxw-28,8,GOLD)
    if pick.get('empty'):
        para(c,pick['reason'],x+14,top-59,boxw-28,13,MUTED)
        return
    titletext=pick['label']
    if isinstance(pick.get('odd'),(int,float)) and pick['odd']>1:
        titletext+='  |  Quota '+number(pick['odd'])
    elif pick.get('quote_state')=='model_estimate':
        titletext+='  |  Quota equa '+number(pick.get('model_fair_odd') or record.get('model_fair_odd'))
    else:titletext+='  |  Quota non registrata'
    bottom=para(c,titletext,x+14,top-49,boxw-28,13,WHITE,True)
    p=pick.get('p');fair=pick.get('market_fair_pct')
    probability='P V7 '+(number(100*p,1)+'%' if isinstance(p,(int,float)) else 'non registrata')
    delta=('vs Mercato '+('+' if 100*p-fair>=0 else '')+number(100*p-fair,1)+' pp'
           if isinstance(p,(int,float)) and isinstance(fair,(int,float)) else 'vs Mercato non registrato')
    para(c,probability+'   ·   '+delta,x+14,bottom-5,boxw-28,9,MUTED)
    q=pick.get('quote') or {}
    first=q.get('first_odd');first=q.get('opening_odd') if first is None else first
    quote='Prima quota '+number(first)+'  ·  Bookmaker '+str(q.get('bookmaker') or 'non registrato')
    para(c,quote,x+14,top-103,boxw-28,8,MUTED)
    para(c,'Scelta registrata: '+when(pick.get('saved_at'))+(' · quota congelata' if pick.get('frozen') else ''),
         x+14,top-120,boxw-28,8,MUTED)
    note=pick.get('origin') or pick.get('no_bet_reason') or ''
    if note:para(c,note,x+14,top-137,boxw-28,8,GOLD)


def cover(c,date,rows,report,total,has_data=False):
    base(c,date,1,total)
    display=f'{int(date[-2:])} dicembre 2026'
    para(c,'Foto storica Gold',32,H-76,W-64,30,WHITE,True)
    para(c,display,32,H-123,W-64,24,GOLD,True)
    para(c,'Proposte prematch originali e risultati acquisiti',32,H-165,W-64,12,MUTED)
    finals=sum(not r.get('score_conflict') and (r.get('result') or {}).get('status') in ('FT','AET','PEN') and
               all(type((r.get('result') or {}).get(k)) is int for k in ('home_ft','away_ft')) for r in rows)
    halves=sum(not r.get('score_conflict') and all(type((r.get('result') or {}).get(k)) is int for k in ('home_ht','away_ht')) for r in rows)
    blocks=[('PARTITE',str(len(rows))),('FINALI ACQUISITI',str(finals)),('PRIMI TEMPI ACQUISITI',str(halves))]
    bw=(W-84)/3
    for i,(label,value) in enumerate(blocks):
        x=32+i*(bw+10);c.setFillColor(colors.HexColor(PANEL));c.roundRect(x,H-286,bw,76,6,fill=1,stroke=0)
        para(c,label,x+12,H-224,bw-24,8,MUTED)
        para(c,value,x+12,H-245,bw-24,24,GOLD,True)
    text=("Ogni scheda conserva l'ultima pubblicazione prematch verificabile della partita, con quota, probabilità e classificazione registrate allora. "
          "Le selezioni non sono state ricalcolate dopo il risultato.\n\n"
          "I punteggi provengono dalle ricevute dell'archivio e dalla cache risultati già acquisita. "
          "Un esito mancante resta non acquisito; un mercato NO BET o in studio conserva la sua classificazione. "
          "Il riscontro VINTA/PERSA descrive il mercato mostrato e non certifica una giocata effettuata.\n\n"
          "Questa è una ricomposizione visiva dei dati storici Gold, non una schermata salvata sul sito quel giorno. "
          "L'archivio consultabile dall'interfaccia può essere ancora in aggiornamento.")
    para(c,text,32,H-322,W-64,11,MUTED,leading=17)
    para(c,'Estrazione: '+when(report.get('generated_at'))+' · fuso Europe/Rome',32,175,W-64,9,MUTED)
    para(c,'Controllo fonti: SHA-256 dei salvataggi e validità temporale prematch verificati.',32,151,W-64,9,MUTED)
    if has_data:
        para(c,'Dati originali di supporto inclusi come allegato al PDF (JSON compresso).',32,127,W-64,9,MUTED)
    if not rows:
        para(c,'Nessuna fotografia prematch verificabile recuperata per questa data. Il documento non contiene proposte ricostruite.',
             32,115,W-64,12,AMBER,True)
    c.showPage()


def render(report,out,source_dir=None):
    out.mkdir(parents=True,exist_ok=True)
    statistics={}
    for date in report['dates']:
        rows=sorted((r for r in report['records'] if r['date']==date),key=lambda r:(
            datetime.fromisoformat(r['fixture']['kickoff'].replace('Z','+00:00')).timestamp(),
            str(r['fixture']['fixture_id'])))
        path=out/f'Gold_{date}_con_risultati.pdf'
        c=canvas.Canvas(str(path),pagesize=A4,pageCompression=1)
        c.setTitle('ArabSniperBet Gold - '+date+' - risultati acquisiti al 7 dicembre 2026')
        c.setAuthor('ArabSniperBet')
        data_path=source_dir/f'Gold_{date}_dati.json.gz' if source_dir else None
        has_data=bool(data_path and data_path.is_file())
        total=1+len(rows);cover(c,date,rows,report,total,has_data)
        outcomes=Counter()
        for i,row in enumerate(rows,2):
            base(c,date,i,total)
            f=row['fixture'];v7=row['v7'];result=checked_score(row.get('result') or {})
            name=f.get('match') or (' - '.join(str(f.get(k) or '') for k in ('home','away'))).strip(' -') or 'Fixture '+str(f['fixture_id'])
            para(c,name,32,H-67,W-64,18,WHITE,True)
            competition=f.get('league') or f.get('league_name') or f.get('competition') or ''
            if isinstance(competition,dict):competition=competition.get('name') or ''
            para(c,str(f.get('country') or '')+' · '+str(competition)+' · '+when(f.get('kickoff')),32,H-119,W-64,9,MUTED)
            para(c,'Fotografia prematch: '+when(row.get('published_at'))+' · modello '+str(row.get('model_id') or v7.get('version')),
                 32,H-138,W-64,8,MUTED)
            para(c,prices_1x2(row),32,H-153,W-64,7.5,MUTED)
            c.setFillColor(colors.HexColor(PANEL));c.roundRect(32,H-221,W-64,56,6,fill=1,stroke=0)
            para(c,'FINALE 90\'',46,H-174,180,8,MUTED)
            para(c,score_text(result,'ft'),46,H-190,210,18,GOLD,True)
            para(c,'PRIMO TEMPO',230,H-174,170,8,MUTED)
            para(c,score_text(result,'ht'),230,H-190,170,18,GOLD,True)
            para(c,str(result.get('status') or 'NON ACQUISITO'),W-155,H-184,108,10,MUTED,True)
            top=H-236
            for role,title in ROLES:
                slot(c,row,role,title,top)
                outcomes[outcome(row,chosen(row,role)[0])[0]]+=1
                top-=165
            para(c,'ID partita '+str(f['fixture_id'])+' · Impronta prematch '+str(v7.get('sha256') or '')[:20]+'…',32,92,W-64,8,MUTED)
            status_note=('Risultati discordanti tra le fonti: riscontro sospeso.' if row.get('score_conflict') else
                         'I punteggi mancanti non sono stati completati con stime.')
            para(c,status_note,32,74,W-64,8,MUTED)
            c.showPage()
        c.save()
        if has_data:
            from pypdf import PdfReader,PdfWriter
            import os
            raw=data_path.read_bytes()
            writer=PdfWriter(clone_from=str(path));writer.add_attachment(data_path.name,raw)
            temporary=path.with_suffix('.with-data.pdf')
            with temporary.open('wb') as stream:writer.write(stream)
            os.replace(temporary,path)
            assert PdfReader(path).attachments[data_path.name][0]==raw
        statistics[date]=dict(matches=len(rows),pages=total,market_outcomes=dict(outcomes),file=str(path))
    return statistics


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('source',type=Path);parser.add_argument('output',type=Path)
    args=parser.parse_args();report=json.loads(args.source.read_text())
    summary=render(report,args.output,args.source.parent)
    print(json.dumps(summary,ensure_ascii=False,indent=2))
