/* Presentation of saved V7 qualifications, shared by Gold and Explorer.
   Never recalculates probabilities, admission, tiers or historical labels. */
(function(root){
 'use strict';
 const labels={documented_value:'Valore documentato',statistical_recovery:'Recupero statistico',
  contrarian_study:'Studio GG PT contrarian',study:'Studio',observation:'In osservazione'};
 const reasons={quote_unusable:'quota utilizzabile non documentata',statistics_unsupported:'supporto statistico insufficiente',
  same_book_reference_missing:'riferimento dello stesso operatore non verificato',margin_missing:'aggio non disponibile',
  margin_out_of_range:'aggio fuori dai limiti della qualifica',ev_missing:'EV non disponibile',ev_negative:'EV centrale negativo',
  ev_low_missing:'scenario prudente non disponibile',ev_low_negative:'scenario prudente negativo',study_only:'selezione in studio'};
 const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const finite=v=>typeof v==='number'&&Number.isFinite(v);
 const isProbability=v=>finite(v)&&v>=0&&v<=1;
 const percent=v=>(v>0?'+':'')+(100*v).toLocaleString('it-IT',{maximumFractionDigits:1,minimumFractionDigits:1})+'%';
 const probability=v=>(100*v).toLocaleString('it-IT',{maximumFractionDigits:1,minimumFractionDigits:1})+'%';
 const number=v=>v.toLocaleString('it-IT',{maximumFractionDigits:2,minimumFractionDigits:2});
 function savedEvidence(value,context){
  const f=value.selection_facts||{},a=context.evidence||{};
  if((f.evidence_protocol||context.evidence_protocol)!=='V7_RESEARCH_TRACE_20261125_V1')return [];
  const kind=f.kind||context.spec?.kind||value.kind||value.spec_kind;
  const period=kind==='pt_btts_ft_total'?'ht':f.period||context.spec?.period||value.period;
  const tag=({ht:'PT',sh:'ST',ft:'FT'})[period];
  const count=side=>f['sample_'+side]??(period==='sh'?a.observed_goal_samples?.[side]?.st:a.sample_sizes?.[side]?.['for_'+period]);
  const valid=v=>Number.isInteger(v)&&v>=0;
  const home=count('home'),away=count('away'),lines=[];
  if(tag&&(valid(home)||valid(away)))lines.push('Campioni '+tag+': casa '+(valid(home)?home:'non registrato')+', ospite '+(valid(away)?away:'non registrato')+'.');
  const peak=f.without_peak??a.without_peak;
  lines.push('Tenuta senza picco: '+(peak===true?'verificata':peak===false?'non verificata':'non registrata')+'.');
  const paired=f.paired_books??a.flow_fields?.paired_books,agreeing=f.agreeing_books??a.flow_fields?.agreeing_books;
  lines.push('Bookmaker confrontabili: '+(valid(paired)?paired:'non registrato')+'; concordi: '+(valid(agreeing)?agreeing:'non registrato')+'.');
  return lines;
 }
 function numericalReferences(value,context,type){
  const f=value.selection_facts||{},s=context.spec||{},stats=context.statistics||{};
  const kind=f.kind||s.kind||value.kind||value.spec_kind;
  const period=kind==='pt_btts_ft_total'?'ht':f.period||s.period||value.period||({PT:'ht',ST:'sh',FT:'ft'})[value.horizon];
  const suffix=({ht:'ht',sh:'st',ft:'ft'})[period],tag=({ht:'PT',sh:'ST',ft:'FT'})[period];
  const home=f.lambda_home??stats['home_'+suffix],away=f.lambda_away??stats['away_'+suffix];
  let statistical=null;
  if(['halves_total','both_halves','pt_ft_total'].includes(kind)){
   const first=f.lambda_pt??(finite(stats.home_ht)&&finite(stats.away_ht)?stats.home_ht+stats.away_ht:null);
   const tail=kind==='pt_ft_total'?'ft':'st';
   const second=f['lambda_'+tail]??(finite(stats['home_'+tail])&&finite(stats['away_'+tail])?stats['home_'+tail]+stats['away_'+tail]:null);
   if(finite(first)&&finite(second))statistical='λ stat PT/'+(tail==='ft'?'FT':'ST')+' '+number(first)+'/'+number(second);
  }else if(tag&&finite(home)&&finite(away)&&home>=0&&away>=0)statistical=['result','btts','dnb','handicap','pt_btts_ft_total'].includes(kind)?
   'λ stat '+tag+' C/O '+number(home)+'/'+number(away):'λ stat '+tag+' '+number(home+away);
  else if(finite(f.lambda_pt)&&finite(f.lambda_st))statistical='λ stat PT/ST '+number(f.lambda_pt)+'/'+number(f.lambda_st);
  const p=value.probability??value.calibrated,ev=value.ev,q=value.confirmation||{};
  const chance=finite(p)&&p>=0&&p<=1?'P V7 '+probability(p):null;
  const margin=f.margin_pct??value.features?.margin_pct;
  const cost=finite(margin)&&margin>=0&&margin<=8?'Aggio '+margin.toLocaleString('it-IT',{minimumFractionDigits:1,maximumFractionDigits:1})+'%':null;
  const delta=q.opening_delta_pct??f.opening_delta_pct??value.features?.opening_delta_pct;
  const movement=q.flow_confirmed===true&&finite(delta)&&delta<=-2?'Quota ↓ '+probability(Math.abs(delta)/100):null;
  const valueRef=finite(ev)?'EV '+percent(ev):null;
  return [statistical,chance,valueRef||cost].filter(Boolean).slice(0,3);
 }
 function describe(value,context={}){
  const q=value?.confirmation;
  if(!q||typeof q!=='object')return null;
  // Older snapshots can expose explicit original flags, never inferred gates.
  let type=q.qualification_type||(q.observation_only===false&&q.statistical_recovery===true?'statistical_recovery':
   q.observation_only===false&&q.value_qualified===true?'documented_value':q.contrarian_study===true?'contrarian_study':
   q.observation_only===true?'observation':null);
  if(q.observation_only===true&&['documented_value','statistical_recovery'].includes(type))type='observation';
  if(!labels[type])return null;
  const attention=(Array.isArray(q.qualification_reasons)?q.qualification_reasons:[]).map(key=>reasons[key]).filter(Boolean);
  const ev=value.ev,facts=numericalReferences(value,context,type);
  const detail=[labels[type]+'.',finite(ev)?'EV originale '+percent(ev)+'.':'',
   ...savedEvidence(value,context),
   ...attention.map(v=>v+'.'),type==='statistical_recovery'?'Il recupero statistico non certifica valore economico positivo.':'',
   ['study','observation','contrarian_study'].includes(type)?'Spunto in osservazione, distinto da una proposta qualificata.':'',
   type==='documented_value'?'Il livello Gold applica requisiti separati.':''].filter(Boolean).join(' ');
  const label=['study','observation','contrarian_study'].includes(type)?'Osservazione':labels[type];
  return {type,label,facts,summary:facts.join(' · '),reasons:attention,detail};
 }
 // Keep the execution contract in the snapshot. Only a regulation-time
 // selected-team -0.5 handicap has exactly the same outcome as a win.
 function proposalLabel(label,spec){
  if(spec?.kind!=='handicap')return label;
  if(spec.period!=='ft'||spec.line!==-0.5)return null;
  return ({home:'1 FT',away:'2 FT'})[spec.side]||null;
 }
 function choiceReason(value,type){
  const p=value.probability??value.calibrated,odd=value.odd;
  if(type==='documented_value'&&finite(p)&&finite(odd)&&odd>1&&p*odd>1)
   return 'Probabilità stimata del '+probability(p)+', sopra il '+probability(1/odd)+' richiesto dalla quota.';
  if(type==='statistical_recovery')return 'Lo storico delle squadre sostiene questa scelta anche al prezzo attuale.';
  if(type==='contrarian_study')return 'Le statistiche suggeriscono un gol per squadra nel primo tempo. Scelta in osservazione.';
  if(type==='study'||type==='observation')return 'Esito in osservazione'+(finite(p)?' con una probabilità stimata del '+probability(p):'')+'.';
  return '';
 }
 function binarySettlement(spec){
  return ['result','btts','dc','score','halves_total','both_halves','pt_ft_total','pt_btts_ft_total'].includes(spec?.kind)
   ||(['total','asian_total','team_total','handicap'].includes(spec?.kind)&&finite(spec.line)&&Math.abs(spec.line)%1===.5);
 }
 function breakEven(odd,spec){
  return finite(odd)&&odd>1&&(spec===undefined||binarySettlement(spec))?1/odd:null;
 }
 function comparisonScale(value,context={}){
  const spec=context.spec?.kind?context.spec:{...context.spec,kind:value.kind||value.spec_kind};
  const p=value.probability??value.calibrated,odd=value.odd;
  const threshold=breakEven(odd,spec);
  if(threshold===null||!isProbability(p)||value.quote_state==='model_estimate')return '';
  return '<div class="cockpit-scale"><div class="cockpit-track" aria-hidden="true"><i style="left:'+100*threshold+
   '%"></i><b style="left:'+100*p+'%"></b></div><div class="cockpit-key"><span>● V7 '+probability(p)+
   '</span><span>│ Soglia quota '+probability(threshold)+'</span></div></div>';
 }
 const empiricalReasons={real_price:'quota equa del modello',multi_book:'meno di due bookmaker',
  sample_20:'campione inferiore a 20',sample_25:'campione inferiore a 25',
  margin_4pp:'vantaggio storico inferiore a 4 pp',margin_8pp:'vantaggio storico inferiore a 8 pp',
  margin_9pp:'vantaggio storico inferiore a 9 pp',without_peak_80:'tenuta senza picco sotto l’80% o non documentata',
  stat_fair_gap:'scarto Campo–P fair oltre 15 pp o non verificabile',aggio_75:'aggio oltre 7,5% o non disponibile',
  aggio_8:'aggio oltre 8% o non disponibile',
  aggio_65:'aggio oltre 6,5% o non disponibile',opposite_value_conflict:'EV favorevole sul lato opposto',
  current_oci_below_50:'OCI corrente sotto 50 non verificato',ft_over_drop:'calo quota almeno del 5%',
  reversal_unverified:'assenza di inversione non verificata',intermediate_persistence:'persistenza fuori fascia'};
 function empiricalChoice(explanation,context={}){
  const c=explanation.certification||{}, m=explanation.mathematics_market||{};
  const n=c.pattern_sample_n, wins=c.pattern_wins;
  const fmt=(v,d=1)=>finite(v)?v.toLocaleString('it-IT',{maximumFractionDigits:d,minimumFractionDigits:d}):'n.d.';
  const prob=v=>finite(v)?fmt(100*v)+'%':'n.d.';
  const tier=context.tier||c.tier;
  const status={model_only:'Stima senza prezzo eseguibile',opposite_conflict:'Conflitto con l’opposto',
   favorable:'Equilibrio favorevole',in_line:'Prezzo in linea',below_fair_price:'Prezzo sotto la quota equa'};
  const factors=(explanation.factors_triggered||[]).map(f=>f.label).join(' + ');
  const from=['','Confluenza in fascia','Miglior scelta quotata in fascia','Migliore stima V7'][explanation.fallback_level]||'';
  const parts=['P stat '+prob(m.p_stat),'P fair '+prob(m.p_fair),'P V7 '+prob(m.p_cal),
   'Aggio '+(finite(m.margin_pct)?fmt(m.margin_pct)+'%':'n.d.'),'EV '+prob(m.ev)];
  const gain=finite(m.price_upgrade_pct)?' · Upgrade AH −0,5 +'+fmt(m.price_upgrade_pct)+'%':'';
  const detailFlow=['OCI '+ociReading(m.oci,m.oci_state,m.last_confirmed_oci),
   'Finestra confrontabile · variazione log della P fair '+fmt(m.fair_log_move,3),'variazione log dell’aggio '+fmt(m.margin_log_move,3),
   'bookmaker confrontabili '+fmt(m.paired_books,0),'persistenza '+fmt(m.persistence,2),
   'inversione '+(m.reversal===true?'sì':m.reversal===false?'no':'n.d.')].join(' · ');
  const history=finite(n)&&n>0?'Resa '+fmt(c.pattern_hit_rate_pct)+'% ('+wins+'/'+n+') · break-even '+
   fmt(c.pattern_break_even_pct)+'% ('+(c.pattern_hit_margin_pp>=0?'+':'')+fmt(c.pattern_hit_margin_pp)+' pp) · quota media '+fmt(c.pattern_avg_odd,2):
   'Pattern in raccolta · 0 proposte chiuse';
  const reasons=tier==='BLU'?c.gold_reasons:tier==='GOLD'?c.platinum_reasons:[];
  const why=context.expired||tier!==c.tier?'Validità della quota scaduta':(reasons||[]).map(r=>empiricalReasons[r]).filter(Boolean).join(' · ');
  const label=tier==='NO_BET'?'⊘ NO BET':tier==='BLU'?'Studio BLU':'Certificata '+tier;
  const head='<strong>Fattori in confluenza</strong><p>'+esc(factors||'Fattori disponibili insufficienti')+'</p>';
  const body=head+'<strong>Matematica e mercato</strong><p>'+esc(parts.join(' · '))+'<br>'+
   esc((status[m.ev_state]||'')+gain)+'<br>'+esc(detailFlow)+'</p><strong>'+esc(label)+'</strong><p>'+
   esc(history)+(why?'<br>'+esc(why):'')+'</p>';
  return context.presentation==='gold'?'<details class="v7-choice-explanation"><summary title="'+esc(factors+' · '+history)+'">'+
   esc(label)+' · Perché questa scelta</summary><small>'+esc(from)+'</small>'+body+'</details>':
   '<section class="v7-choice-explanation" aria-label="Perché questa scelta"><small>'+esc(from)+'</small>'+body+'</section>';
 }
 function render(value,context){
  if(['v7-empirical-patterns-1','v7-empirical-patterns-2'].includes(value?.choice_explanation?.policy_id))return empiricalChoice(value.choice_explanation,context);
  const q=describe(value,context);if(!q)return '';
  return (q.facts.length?'<div class="v7-qualification" data-qualification="'+esc(q.type)+'" aria-label="'+esc(q.label)+'">'+
   '<strong class="v7-qualification-label">Perché questa scelta</strong><span class="v7-qualification-text">'+
   esc(choiceReason(value,q.type))+' '+q.facts.filter(v=>!context?.compactFacts||!v.startsWith('λ stat')).map(v=>'<span>'+esc(v)+'</span>').join('')+'</span>'+comparisonScale(value,context)+'</div>':'')+
   '';
 }
 function help(){return '<details class="v7-numbers-help"><summary>Che cos’è l’EV?</summary><p>Per un contratto con vincita o perdita piena, il pareggio è 1 / quota e l’EV stimato è P V7 × quota − 1. A quota 2,10 e P V7 del 50% l’EV è +5%. Le liquidazioni con rimborsi o mezzi esiti usano i rispettivi pesi di vincita e perdita.</p><p>BLU indica una proposta in osservazione. GOLD richiede almeno 20 proposte chiuse dello stesso pattern e 4 punti sopra il pareggio storico. PLATINUM richiede almeno 25 proposte e un vantaggio storico di 8 o 9 punti secondo la quota, con controlli più stretti sul mercato. I livelli descrivono il riscontro disponibile al momento della selezione.</p></details>';}

 function lambdaValues(row,ctx){
  const f=row.selection_facts||{}, spec=ctx.spec||{};
  const factor=row.choice_explanation?.factors_triggered?.find(v=>/^lambda_(ht|st|ft)_(high|low)$/.test(v.id));
  const period=factor?.id.split('_')[1]||({ht:'ht',sh:'st',ft:'ft'})[
   spec.kind==='pt_btts_ft_total'?'ht':spec.period||f.period];
  const tag=({ht:'PT',st:'ST',ft:'FT'})[period];
  const valid=v=>finite(v)&&v>=0;
  const pair=(h,a)=>valid(h)&&valid(a)?[h,a]:null;
  const ratesPair=r=>pair(r?.['home_'+period],r?.['away_'+period]);
  const model=ratesPair(ctx.rates);
  const saved=factor?.label?.match(/^λ (PT|ST|FT) (\d+(?:[,.]\d+)?)$/);
  const calibrated=model?model[0]+model[1]:saved&&saved[1]===tag?Number(saved[2].replace(',','.')):null;
  const rawPair=ratesPair(ctx.statistics)||(f.period===({ht:'ht',st:'sh',ft:'ft'})[period]?pair(f.lambda_home,f.lambda_away):null);
  const rawTotal=f['lambda_'+({ht:'pt',st:'st',ft:'ft'})[period]];
  const statistical=rawPair?rawPair[0]+rawPair[1]:valid(rawTotal)?rawTotal:null;
  return {tag,calibrated,statistical,rawPair};
 }
 function lambdaDetails(row,ctx={}){
  const {tag,calibrated,statistical,rawPair}=lambdaValues(row,ctx);
  const text=v=>finite(v)?tag+' '+number(v):'n.d.';
  const split=rawPair&&['result','handicap','dnb','dc'].includes(ctx.spec?.kind)?
   ' · C/O '+rawPair.map(number).join(' / '):'';
  let note='';
  if(finite(calibrated)&&finite(statistical)){
   const delta=calibrated-statistical;
   note='Scarto λ V7 rispetto a λ Campo '+(delta>0?'+':'')+number(delta)+' gol';
  }
  return '<div class="ck-lambda-detail"><div><span>λ V7 (gol attesi del modello)</span> '+text(calibrated)+
   '</div><div><span>λ Campo (prima delle quote)</span> '+text(statistical)+split+'</div>'+
   (note?'<small>'+note+'</small>':'')+'</div>';
 }
 function chips(row,ctx={}){
  const fmt=(v,d=1)=>v.toLocaleString("it-IT",{maximumFractionDigits:d});
  const e=row.choice_explanation||{}, m=e.mathematics_market||{}, c=e.certification||{};
  const f=row.selection_facts||row.features||{};
  const {tag,calibrated}=lambdaValues(row,ctx);
  const motor=(finite(calibrated)?'✓ ':'')+'λ V7'+(tag?' '+tag:'')+' '+(finite(calibrated)?number(calibrated):'n.d.');
  const margin=m.margin_pct??f.margin_pct;
  const price=e.price_basis==='model_fair'||row.quote_state==='model_estimate'?'Quota Equa V7':
   finite(m.price_upgrade_pct)&&m.price_upgrade_pct>0?'AH −0,5 +'+fmt(m.price_upgrade_pct)+'%':
   ctx.showMargin===false?null:finite(margin)?'Aggio '+fmt(margin)+'%':'Aggio n.d.';
  const history=ctx.tier==='NO_BET'?(row.no_bet_reason==='EV negativo'?'Prezzo sfavorevole':row.no_bet_reason||'Solo lettura'):['GOLD','PLATINUM'].includes(ctx.tier)&&finite(c.pattern_hit_rate_pct)&&c.pattern_sample_n>0?
   'Resa '+fmt(c.pattern_hit_rate_pct,0)+'% · '+c.pattern_wins+'/'+c.pattern_sample_n:
   !e.policy_id?'Storico n.d.':c.pattern_sample_n<20?'Pattern in raccolta':'Storico disponibile';
  return '<div class="ck-chips">'+[motor,price,history].map((value,i)=>value===null?'':'<span'+(i===0&&finite(calibrated)?' class="ck-lambda-v7"':'')+' title="'+['Gol attesi V7 usati per calcolare le probabilità','Mercato','Storico'][i]+'">'+esc(value)+'</span>').join('')+'</div>';
 }
 function profile(ft,pt,one,two){
  const between=(v,a,b)=>finite(v)&&v>=a&&v<=b;
  const fav=one>1&&two>1?Math.min(one,two):null;
  const label=between(fav,1.50,1.70)&&pt>=1.25?'🎯 Favorita vulnerabile':
   ft>=2.90||pt>=1.35?'⚡ Gara aperta':between(one,2.10,3.10)&&between(two,2.10,3.10)?
   '⚖️ Equilibrio':finite(ft)&&ft>=0&&ft<2.35?'🛡️ Ritmo contenuto':'';
  return label?'<small class="ck-profile">'+label+'</small>':'';
 }
 // Display bands in percentage points: outer amber limits and inner green limits.
 const marketBands={
  most_probable:[-2.5,0,4.5,7],
  recommended_alternative:[-1.5,.5,5,7.5],
  high_odds_shot:[0,1,4.5,6.5]
 };
 const decimal=v=>v.toLocaleString('it-IT',{minimumFractionDigits:1,maximumFractionDigits:1});
 const points=v=>{
  const rounded=Number(v.toFixed(1))||0;
  return (rounded>0?'+':'')+decimal(rounded)+' pp';
 };
 function ociReading(value,state,previous){
  if(state==='stale_cleared')return 'Scaduto · ultimo movimento azzerato';
  if(state==='historical')return finite(previous)?decimal(previous)+' · storico':'mancante';
  if(state==='missing'||!finite(value))return 'mancante';
  if(value===0)return '0 · neutro';
  return (value>0?'+':'')+decimal(value)+(state==='current'?' · aggiornato':' · osservato');
 }
 function marketGap(role,p,fairPct,odd,spec){
  const bands=marketBands[role];
  if(!Array.isArray(bands))return '';
  let value='—',tone='neutral',why='';
  if(isProbability(p)&&finite(fairPct)&&fairPct>=0&&fairPct<=100){
   // Remove binary conversion noise at exact bounds before formatting the label.
   const delta=Number((100*p-fairPct).toFixed(12));
   const [low,greenLow,greenHigh,high]=bands;
   if(role==='high_odds_shot'&&(odd>=8||p<.18)){
    tone=delta>=0&&delta<=4?'amber':'red';
   }else if(role==='high_odds_shot'&&!(finite(odd)&&odd>1)){
    tone='neutral';
   }else tone=delta<low||delta>high?'red':delta>=greenLow&&delta<=greenHigh?'green':'amber';
   if(tone==='green'){
    const threshold=breakEven(odd,spec);
    if(threshold===null||p-threshold<=1e-12){
     tone='amber';
     why=threshold===null?' · soglia della quota non verificabile':' · P V7 al pareggio o sotto il pareggio della quota';
    }
   }
   value=points(delta);
  }
  const band={green:'verde',amber:'giallo',red:'rosso',neutral:'dato assente'}[tone];
  return '<span class="mx-market-gap" data-tone="'+tone+'" title="P V7 meno P fair, in punti percentuali · '+band+why+'">vs Mercato '+value+'</span>';
 }
 function priceMetrics(p,odd,margin,spec){
  const threshold=breakEven(odd,spec);
  const delta=threshold!==null&&isProbability(p)?100*(p-threshold):null;
  const knownMargin=finite(margin)&&margin>=0;
  const friction=knownMargin&&margin>6.5+1e-10;
  const marginText=!knownMargin?'—':friction&&Number(margin.toFixed(1))===6.5?'&gt; 6,5%':decimal(margin)+'%';
  return '<small class="mx-price-metrics"><span class="mx-price-gap"'+(delta!==null&&delta<-1e-10?' data-below-parity':'')+
   ' title="P V7 meno 1 / quota per esiti a vincita o perdita piena">vs Pareggio '+(delta===null?'—':points(delta))+
   (threshold===null?'':' · soglia '+probability(threshold))+'</span>'+
   '<span class="mx-book-margin"'+(friction?' data-margin-friction':'')+
   ' title="Aggio dello stesso bookmaker · attrito oltre il 6,5%">Aggio '+marginText+
   (friction&&Number(margin.toFixed(1))!==6.5?' · oltre 6,5%':'')+'</span></small>';
 }
 const api=Object.freeze({marketGap,priceMetrics,ociReading,describe,render,help,proposalLabel,chips,profile,lambdaDetails});
 if(typeof module==='object'&&module.exports)module.exports=api;
 root.ArabV7Qualification=api;
})(typeof globalThis==='object'?globalThis:this);
