/* Universal prematch observation. Live scores never overwrite frozen estimates. */
(function(root){
 'use strict';
 const MODEL='lateral-matrix-v5.0',V7='arabsniper-v7.0';
 const competition=typeof module==='object'&&module.exports?require('./competition-scope.js'):globalThis.ArabCompetitionScope;
 const qualifications=typeof module==='object'&&module.exports?require('./gold-explorer-qualification.js'):globalThis.ArabV7Qualification;
 const POLICY='gold-goals-v6.1',SCOPE=competition.id;
 const RULES_REVISION='v7-prudence-v1';
 const acceptedScope=competition.accepts;
 const acceptedPolicy=d=>[POLICY,'gold-goals-v6','gold-goals-v5','gold-goals-v4','gold-goals-v3','gold-goals-v2'].includes(d?.policy_id);
 const MIN_P={over15_ht:40,over25_ht:18,gg_ht:26,over25_ft:48,over35_ft:35};
 const V6_MIN_P={over15_ht:35,gg_ht:30,over25_ft:30,over35_ft:30};
 const ODDS_MIN={over15_ht:2.1,over25_ht:4.5,gg_ht:3.5,over25_ft:1.70,over35_ft:2.1};
 const PREVIOUS_MIN_P={over15_ht:45,gg_ht:40,over25_ft:35,over35_ft:35};
 const dedicatedPolicy=id=>[POLICY,'gold-goals-v6','gold-goals-v5'].includes(id);
 const ODDS_MAX={over15_ht:3.5,over25_ht:7.5,over25_ft:2.6,gg_ht:5.5,over35_ft:4.5};
 // Display-only monitoring. These limits never enter the Gold scoring policy.
 const MARKET_SIGNAL=Object.freeze({min_oci:30,max_delta_pct:-2,max_margin_pct:9,min_persistence:.5,min_agreeing_books:2});
 const LEGACY_PLATINUM_POLICY='platinum-flow-v1',PLATINUM_POLICY='platinum-flow-v1.1';
 const PLATINUM=Object.freeze({...MARKET_SIGNAL,max_delta_pct:-3,min_ev_low_pct:2});
 const LEGACY_PLATINUM_VALUE={min_odd:2.5,min_ev_pct:10,min_high_odds_ev_pct:-15};
 const MARKET_SIGNAL_TEXT='Radar di Mercato · Statistica debole o assente · Solo studio';
 const LEGACY_MAX={over15_ht:3.5,over25_ft:3.5,gg_ht:5.5,over35_ft:5.5};
 const priced=r=>['recent','cached_stable'].includes(r?.quote_status);
 const isCombo=r=>r.spec?.kind==='halves_total'&&r.spec.line===.5&&r.spec.extra===.5;
 // A model-only combo is an estimate, not a failed bookmaker quote download.
 const isJoint=s=>['halves_total','pt_ft_total','pt_btts_ft_total','both_halves'].includes(s?.kind);
 const missingQuote=r=>!priced(r)&&(!isJoint(r.spec)||r.combo?.price_available===true);
 const ST_GOLD={over15_sh:[45,1.55,2.15],gg_sh:[32,2.15,3.5],over25_sh:[16,3.5,7.5]};
 const state={category:'all',family:'all',period:'all',phase:'all',sort:'time',search:''};
 const INACTIVE=['PST','CANC','ABD'];
 const PREMATCH_WINDOW_MS=120*3600000;
 const observedFixtures=new Set();
 const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const num=(v,n=1)=>typeof v==='number'&&Number.isFinite(v)?v.toLocaleString('it-IT',{minimumFractionDigits:n,maximumFractionDigits:n}):'—';
 const pct=v=>typeof v==='number'&&Number.isFinite(v)?num(v)+'%':'—';
 const signed=v=>typeof v==='number'&&Number.isFinite(v)?(v>0?'+':'')+num(v):'—';
 const openingChange=r=>r.prematch_stable?0:Number.isFinite(r.opening_delta_pct)?r.opening_delta_pct:
  r.delta_basis==='last_leg'?null:r.delta_pct;
 const ociLabel=r=>qualifications.ociReading(r?.oci,r?.oci_state,r?.last_confirmed_oci);
 const originLabels={fav_home_pt_vulnerable:'Favorita PT',balanced_1x2_inversion:'Inversione 1X2',
  bookmaker_shift_rebound:'Rimbalzo PT',pt_st_symmetry_11_22:'Simmetria 1°+2°T'};
 const hasOrigin=value=>typeof value?.origin_badge==='string'&&value.origin_badge.trim()&&
  typeof value.origin_tooltip==='string'&&value.origin_tooltip.trim();
 // Reuse the published explanation for its exact source. Older snapshots and
 // equivalent lines from another source use the numbers on their own row.
 function marketOrigin(row,{rates={},record,signal,niche,conversion=false,expired=false}={}){
  if(!expired){
   const saved=[signal,row,record].find(hasOrigin);
   if(saved){
    // Main card shows trimmed means, not lambda. Preserve the published
    // explanation/probability while removing lambda values from old payloads.
    const badge=saved.origin_badge.replace(/\s*\(λ[^)]*\)/g,'').replace(/\s*\([0-9]+,[0-9]+-[0-9]+,[0-9]+\)/g,'').trim();
    const tooltip=saved.origin_tooltip
     .replace(/\(λ[^)]*\)/g,'')
     .replace(/λ\s*(?:1°T|2°T|90′|totale|Casa|Ospite)?\s*[0-9]+,[0-9]+(?:\s*·\s*(?:Casa|Ospite)\s*[0-9]+,[0-9]+)?/g,'')
     .replace(/\s+·\s*\./g,'.').replace(/\s{2,}/g,' ').replace(/^[.·\s]+/,'').trim();
    if(badge&&tooltip)return {origin_badge:badge,origin_tooltip:tooltip};
   }
  }
  const spec=row.spec||{},kind=spec.kind||row.family,period=spec.period||row.period;
  const pair=(a,b)=>Number.isFinite(a)&&Number.isFinite(b);
  const total=(a,b)=>pair(a,b)?a+b:null;
  const half=(second,full,first)=>Number.isFinite(second)?second:pair(full,first)&&full>=first?full-first:null;
  const {home_ht,away_ht,home_ft,away_ft}=rates||{};
  const homeSt=half(rates?.home_st,home_ft,home_ht),awaySt=half(rates?.away_st,away_ft,away_ht);
  const ht=total(home_ht,away_ht),st=total(homeSt,awaySt),ft=total(home_ft,away_ft);
  const h=num(ht,2),s=num(st,2),f=num(ft,2),home=num(home_ft,2),away=num(away_ft,2);
  const probability=Number.isFinite(record?.calibrated)?100*record.calibrated:row.statistical_pct;
  const fair=num(record?.model_fair_odd??row.fair_odd,2);
  const comparison=(record||row.probability_model===V7?'Prob. V7 ':'Prob. prematch ')+pct(probability)+' → Quota equa '+fair+'.';
  const result=(label,text)=>({origin_badge:label,origin_tooltip:text+' '+comparison});
  const nicheId=signal?.niche_id||record?.niche_id||niche||
   Object.keys(originLabels).find(key=>originLabels[key]===signal?.niche_label);
  switch(nicheId){
   case 'fav_home_pt_vulnerable':return result(originLabels[nicheId],
    'Favorita casa con spinta precoce e difesa vulnerabile nei primi 45′ contro un ospite incisivo.');
   case 'balanced_1x2_inversion':return result(originLabels[nicheId],
    'Quote 1 e 2 in equilibrio con movimento incrociato dall’apertura. Peso gol 1°T della casa '+pct(ht>0?100*home_ht/ht:null)+'.');
   case 'bookmaker_shift_rebound':return result(originLabels[nicheId],conversion?
    'Mercato 1°T in risalita su base offensiva solida e compressione sul finale.':
    'Mercato 1°T osservato per il rimbalzo su base offensiva solida e il confronto con il finale.');
   case 'pt_st_symmetry_11_22':return result(originLabels[nicheId],
    'Alto volume atteso distribuito tra 1° e 2° tempo.');
  }
  const odd=record?record.odd:row.odd;
  if(!expired&&signal?.quote_state!=='model_estimate'&&priced(row)&&row.quote_source!=='synthetic_combo'&&
     row.quote_executable!==false&&Number.isFinite(odd)&&odd>1){
   const move=record?.features||{},first=record?.quote?.first_odd??row.first_odd??row.opening_odd;
   const delta=move.opening_delta_pct??row.opening_delta_pct??(Number.isFinite(first)&&first>1?100*(odd/first-1):null);
   const oci=Object.hasOwn(move,'oci')?move.oci:row.historical_oci?null:row.oci;
   const ev=Number.isFinite(record?.ev)?100*record.ev:row.ev_pct,low=Number.isFinite(record?.ev_low)?100*record.ev_low:row.ev_low_pct;
   const tier=signal?.tier??record?.tier??(row.platinum?.eligible?'PLATINUM':row.opportunity?.eligible?'GOLD':null);
   const change=Number.isFinite(delta)?signed(delta)+'%':'—',evPct=Number.isFinite(ev)?signed(ev)+'%':'—';
   if(Number.isFinite(oci)&&oci>0&&!row.historical_oci&&(tier==='PLATINUM'||oci>=30&&Number.isFinite(delta)&&delta<=-3+1e-9)){
    const books=num(move.agreeing_books??row.agreeing_books,0)+'/'+num(move.paired_books??row.paired_books,0);
    return result('Flusso OCI '+signed(oci),'Calo quota '+change+' dall’apertura ('+num(first,2)+' → '+num(odd,2)+
     '). Operatori concordi '+books+' · EV '+evPct+'.');
   }
   if(Number.isFinite(ev)&&(tier==='GOLD'||ev>0&&Number.isFinite(low)&&low>=0)){
    if(Number.isFinite(oci)&&oci<0)return result('Valore Contrarian','Quota bookmaker '+num(odd,2)+' · EV '+evPct+
     ' · EV prudente '+(Number.isFinite(low)?signed(low)+'%':'—')+' · OCI '+signed(oci)+'.');
    const margin=move.margin_pct??row.selected_margin_pct;
    return result('Valore +EV ('+pct(ev)+')','Quota bookmaker '+num(odd,2)+' sopra la quota equa · Aggio '+
     (Number.isFinite(margin)?pct(margin):'non disponibile')+'.');
   }
   if(Number.isFinite(delta)&&Math.abs(delta)>=2.5-1e-9)return result(delta>0?'Rialzo senza conferma':'Quota in calo, conferma insufficiente',
    'Variazione dalla prima osservata '+num(first,2)+' a '+num(odd,2)+' ('+change+') · OCI '+ociLabel({oci})+'. Il solo movimento non qualifica la proposta.');
  }
  if(isJoint(spec))return result('Incrocio 1°T+2°T','Probabilità congiunta dalle distribuzioni del 1° e 2° tempo.');
  if(period==='ht')return kind==='btts'?result('Bilanciamento 1°T',
   'Entrambe le squadre hanno spinta offensiva nei primi 45′.'):
   result('Ritmo 1°T','Volume gol atteso nei primi 45′.');
  if(period==='sh')return kind==='btts'?result('Spinta Ripresa 2°T',
   'Entrambe le squadre hanno spinta offensiva nella ripresa.'):
   result('Dinamica 2°T','Volume gol atteso nella ripresa.');
  if(kind==='btts')return result("Indice GG 90'",'Marcatura congiunta sui 90′.');
  if(['result','dnb','handicap'].includes(kind))return result("Forza 90'",'Equilibrio offensivo sui 90′.');
  return result("Volume 90'",'Volume gol atteso sui 90′.');
 }
 function originsForMatch(match,v7){
  const bySource=new Map(Object.values(v7?.markets||{}).map(record=>[record.source_market_id,record]));
  const rates=v7?.rates||match.multimarket?.rates;
  const conversion=v7?.signals?.observations?.conversion===true;
  return row=>{
   const equivalent=row.spec?.kind==='asian_total'&&row.spec.line%1===.5?
    row.id.replace('"kind":"asian_total"','"kind":"total"'):row.id;
   return marketOrigin(row,{rates,record:bySource.get(row.id),niche:v7?.markets?.[equivalent]?.niche_id,conversion});
  };
 }
 function originBadge({origin_badge,origin_tooltip}){
  return '<button type="button" class="mx-origin-badge" data-mx-origin-tooltip="'+esc(origin_tooltip)+
   '" aria-expanded="false">'+esc(origin_badge)+'</button>';
 }
 let originTrigger=null,originPopup=null,originPinned=false,originTimer,originBound=false;
 const originButton=event=>event.target.closest?.('[data-mx-origin-tooltip]');
 function closeOrigin(){
  clearTimeout(originTimer);
  originTrigger?.setAttribute('aria-expanded','false');
  originTrigger?.removeAttribute('aria-describedby');
  originPopup?.remove();
  originTrigger=originPopup=null;
  originPinned=false;
 }
 function positionOrigin(){
  if(!originTrigger)return;
  const anchor=originTrigger.getBoundingClientRect();
  const {clientWidth:width,clientHeight:height}=document.documentElement;
  if(!originTrigger.isConnected||!anchor.width||anchor.bottom<0||anchor.top>height){closeOrigin();return;}
  const {offsetWidth:w,offsetHeight:h}=originPopup,pad=8,gap=6;
  const below=anchor.bottom+gap;
  const top=below+h<=height-pad||anchor.top-h-gap<pad?below:anchor.top-h-gap;
  originPopup.style.left=Math.max(pad,Math.min(anchor.left+(anchor.width-w)/2,width-w-pad))+'px';
  originPopup.style.top=Math.max(pad,Math.min(top,height-h-pad))+'px';
 }
 function showOrigin(button,pin=false){
  clearTimeout(originTimer);
  if(originTrigger===button){originPinned||=pin;return;}
  closeOrigin();
  originTrigger=button;
  originPinned=pin;
  originPopup=document.createElement('div');
  originPopup.className='mx-origin-tooltip';
  originPopup.id='mx-origin-tooltip';
  originPopup.setAttribute('role','tooltip');
  originPopup.textContent=button.dataset.mxOriginTooltip;
  const topLayer=typeof originPopup.showPopover==='function';
  if(topLayer)originPopup.setAttribute('popover','manual');
  (button.closest('dialog')||document.body).append(originPopup);
  if(topLayer)originPopup.showPopover();
  button.setAttribute('aria-expanded','true');
  button.setAttribute('aria-describedby',originPopup.id);
  positionOrigin();
 }
 function bindOriginTooltips(){
  if(originBound||typeof document==='undefined')return;
  originBound=true;
  document.addEventListener('pointerover',event=>{
   if(event.pointerType!=='mouse')return;
   if(originPopup?.contains(event.target)){clearTimeout(originTimer);return;}
   const button=originButton(event);
   if(button&&(!originPinned||button===originTrigger))showOrigin(button);
  });
  document.addEventListener('pointerout',event=>{
   if(event.pointerType!=='mouse'||!originTrigger||originPinned||originTrigger.matches(':focus-visible'))return;
   if(!originTrigger.contains(event.target)&&!originPopup.contains(event.target))return;
   if(originTrigger.contains(event.relatedTarget)||originPopup.contains(event.relatedTarget))return;
   clearTimeout(originTimer);
   originTimer=setTimeout(closeOrigin,150);
  });
  document.addEventListener('focusin',event=>{
   const button=originButton(event);
   if(button?.matches(':focus-visible'))showOrigin(button);
   else if(originTrigger&&event.target!==originTrigger)closeOrigin();
  });
  document.addEventListener('pointerdown',event=>{
   if(originTrigger&&!originTrigger.contains(event.target)&&!originPopup.contains(event.target))closeOrigin();
  },true);
  document.addEventListener('click',event=>{
   const button=originButton(event);
   if(!button)return;
   event.stopPropagation();
   if(originTrigger===button&&originPinned)closeOrigin();
   else showOrigin(button,true);
  },true);
  document.addEventListener('keydown',event=>{
   if(event.key!=='Escape'||!originTrigger)return;
   event.preventDefault();
   event.stopPropagation();
   closeOrigin();
  },true);
  document.addEventListener('scroll',positionOrigin,true);
  root.addEventListener?.('resize',positionOrigin);
 }
 const FAMILIES={all:'Mercati utili', '1x2':'1X2',totals:'Over / Under',btts:'Goal / No Goal',combo:'Combo',asian:'Riferimenti asiatici'};
 const CATEGORIES={all:'Tutte (incl. No Bet)',playable:'Giocabili',premium:'Gold / Platinum',blu:'Blu',gold:'Gold',platinum:'Platinum',studio:'Studio',saved:'Osservate',market_signal:'Radar di Mercato',combo:'Combo',convergence:'Convergenza',divergence:'Contrarian',lateral:'Riferimenti asiatici',value:'Criteri di valore',no_quote:'Quote da aggiornare'};
 const STATUS={mature:'CONVERGENZA STATISTICA',contrarian:'DIVERGENZA STATISTICA',lateral:'LATERALE',value_watch:'VALORE IN OSSERVAZIONE',limited_data:'STORICO LIMITATO',no_edge:'PREZZO SENZA VANTAGGIO',no_quote:'SOLO STATISTICA',previous_version:'VERSIONE PRECEDENTE'};
 const QUALITY={supported:'Storico presente',limited:'Storico limitato',prior_dominant:'Una squadra con dati mancanti',prior_only:'Solo valori di riferimento'};
 const REASONS={market:'mercato escluso',probability:'stima bassa',price:'quota fuori range',stale:'quota da aggiornare',history:'storico insufficiente',ht_history:'meno di 4 PT per squadra',adapter:'quota da verificare',margin:'aggio oltre limite',edge:'criterio di valore non raggiunto',sensitivity:'criterio prudente non raggiunto',coherence:'stime incoerenti'};
 Object.assign(REASONS,{yield_floor:'quota sotto il minimo previsto',oci_negative:'OCI < −20',odds_rising:'salita quota >2%',suspicious_divergence:'divergenza non confermata',margin_missing:'aggio assente',ht_oci:'OCI PT < +15',structural_missing:'statistiche mancanti',isolated_peak:'media senza ultima <80%',ht_symmetry:'PT asimmetrici',ht_expected:'gol attesi PT bassi',ht_frequency:'frequenza PT <75%',v7_quote_unusable:'quota prematch non verificabile',v7_unavailable:'stima V7 non disponibile'});
 const allowedMatch=m=>m.gold_scope?.allowed===true&&competition.allows(m.gold_scope.policy_id,m.fixture?.country,m.fixture?.league);
 function scopePayload(p){
  const report=p._gold_triad_reserves;
  const fixtures=report?.protocol==='gold-triad-reserves-v1'&&report.date===p.date?report.fixtures:null;
  const matches=(p.matches||[]).filter(allowedMatch).map(match=>{
   const slots=fixtures?.[String(match.fixture?.fixture_id)];
   return slots?{...match,_gold_studio_reserves:{asOf:report.as_of,slots}}:match;
  });
  return {...p,matches,gold_scope:{...(p.gold_scope||{}),ready:acceptedScope(p.gold_scope?.policy_id)}};
 }
 function goalMarket(r){
  const s=r.spec||{};
  if(s.extra!=null)return null;
  if(s.period==='sh'){
   if(s.kind==='btts'&&s.side==='yes'&&s.line==null)return 'gg_sh';
   if(['total','asian_total'].includes(s.kind)&&s.side==='over'){
    if(s.line===1.5)return 'over15_sh';
    if(s.line===2.5)return 'over25_sh';
   }
   return null;
  }
  return s.kind==='btts'&&s.period==='ht'&&s.side==='yes'&&s.line==null?'gg_ht':['total','asian_total'].includes(s.kind)&&s.side==='over'?(s.period==='ht'&&s.line===1.5?'over15_ht':s.period==='ht'&&s.line===2.5?'over25_ht':s.period==='ft'&&s.line===2.5?'over25_ft':s.period==='ft'&&s.line===3.5?'over35_ft':null):null;}
 const minProbability=r=>r.opportunity?.policy_id===POLICY?(ST_GOLD[goalMarket(r)]?.[0]??MIN_P[goalMarket(r)]??30):r.opportunity?.policy_id==='gold-goals-v6'?(V6_MIN_P[goalMarket(r)]??30):r.opportunity?.policy_id==='gold-goals-v5'?(PREVIOUS_MIN_P[goalMarket(r)]??35):35;
 const maxOdd=r=>r.opportunity?.policy_id===POLICY?(ST_GOLD[goalMarket(r)]?.[2]??ODDS_MAX[goalMarket(r)]??7.5):['gold-goals-v6','gold-goals-v5','gold-goals-v4'].includes(r.opportunity?.policy_id)?(LEGACY_MAX[goalMarket(r)]??3.5):3.5;
 const minOdd=r=>r.opportunity?.policy_id===POLICY?Math.max(ST_GOLD[goalMarket(r)]?.[1]??ODDS_MIN[goalMarket(r)]??1.70,Number.isFinite(r.opportunity.odds_min)?r.opportunity.odds_min:0):1.4;
 function coreMarket(s={}){
  if(isJoint(s)){
   if(s.period!=='ft')return false;
   if(s.kind==='halves_total')return s.side==='over'&&s.line===.5&&s.extra===.5;
   if(s.kind==='pt_ft_total')return s.side==='over'&&s.line===1.5&&s.extra===2.5;
   if(s.kind==='pt_btts_ft_total')return s.side==='yes'&&s.line===2.5&&s.extra==null;
   return s.side==='both'&&s.line==null&&s.extra==null;
  }
  if(!s||s.extra!=null)return false;
  if(s.kind==='result')return s.period==='ft'&&['1','x','2'].includes(s.side)&&s.line==null;
  if(s.kind==='dnb')return s.period==='ft'&&['1','2'].includes(s.side)&&s.line==null;
  if(s.kind==='btts')return ['ft','ht','sh'].includes(s.period)&&['yes','no'].includes(s.side)&&s.line==null;
  if(!Number.isFinite(s.line))return false;
  if(s.kind==='total')return ['over','under'].includes(s.side)&&(s.period==='ft'?[1.5,2.5,3.5]:s.period==='ht'?[.5,1.5,2.5,3.5]:s.period==='sh'?[.5,1.5,2.5]:[]).includes(s.line);
  if(s.kind==='asian_total')return ['over','under'].includes(s.side)&&(s.period==='ft'?[1.5,1.75,2,2.25,2.5,2.75,3,3.25,3.5]:s.period==='ht'?[.5,1,1.25,1.5,1.75,2,2.5,3.5]:s.period==='sh'?[.5,1.5,2.5]:[]).includes(s.line);
  return s.kind==='handicap'&&s.period==='ft'&&['home','away'].includes(s.side)&&[-1,-.75,-.5,-.25,0,.25,.5,.75,1].includes(s.line);
 }
 const phase=(m,now=Date.now())=>{
  const f=m.fixture||{},s=f.result?.status||f.live?.status||f.status_short;
  if(['FT','AET','PEN'].includes(s))return 'finished';
  if(['CANC','PST','ABD','SUSP','WO','AWD'].includes(s))return 'other';
  return Date.parse(f.kickoff)>now?'upcoming':'live';
 };
 function inactiveWithoutAnalysis(m){
  const f=m.fixture||{},a=m.multimarket||{},matrix=a.matrix||{};
  if(!INACTIVE.includes(f.result?.status||f.live?.status||f.status_short))return false;
  return !a.markets?.length&&!matrix.rows?.length&&matrix.v7?.status!=='published'&&
   !m._gold_history?.verified_prematch&&!Object.values(m.triad||{}).some(p=>['GOLD','PLATINUM'].includes(p?.tier));
 }
 function rowsOf(m){
  if(m.multimarket?.matrix)return (m.multimarket.matrix.rows||[]).filter(r=>coreMarket(r.spec)).map(r=>{
   if(r.spec?.kind!=='handicap'||r.quote_adapter_version===2)return r;
   const clean={...r};
   for(const key of ['odd','first_odd','last_odd','ev_pct','ev_low_pct','ev_high_pct','oci','oci_previous','margin_pct','margin_delta_pp','delta_pct','persistence','speed_pp_per_hour','amplitude_pct'])clean[key]=null;
   return {...clean,quote_status:'invalid_adapter',category:'no_quote',market_behavior:'unavailable',margin_band:'unavailable',margin_trend:'unavailable',paired_books:0,agreeing_books:0,category_reason:'Quota handicap della versione precedente: associazione da aggiornare'};
  });
  return (m.multimarket?.markets||[]).filter(r=>['over25_ft','over35_ft','over15_ht','over25_ht','gg_ht'].includes(r.market)).map(r=>({...r,id:r.market+'::'+r.selection,
    family:r.market?.includes('gg')?'btts':'totals',period:r.market?.endsWith('_ht')?'ht':'ft',
    quote_status:r.quote_status||'missing',first_odd:r.quote?.movement?.first_odds?.[r.selection],
    bookmaker:r.quote?.bookmaker,category:'previous_version',quality:'limited'}));
 }
 function tierMatches(category,tier){
  if(category==='playable')return ['BLU','GOLD','PLATINUM'].includes(tier);
  if(category==='premium')return ['GOLD','PLATINUM'].includes(tier);
  return category!=='blu'||tier==='BLU';
 }
 function matchingRows(m,options=state,now=Date.now(),lifecycle=phase){
  const all=rowsOf(m),tierOptions={now,archived:lifecycle(m,now)!=='upcoming',kickoff:m.fixture?.kickoff,monitoring:m.multimarket?.matrix?.quote_monitoring};
  if(options.category==='saved'&&!observedFixtures.has(String(m.fixture?.fixture_id)))return [];
  const v7=publishedView(m,now);
  if(['playable','premium','blu'].includes(options.category)){
   return Object.values(v7?.triad||{}).filter(p=>p&&tierMatches(options.category,p.signal.tier))
    .map(p=>p.source).filter(r=>(options.family==='all'||options.family===r.family)&&(options.period==='all'||options.period===r.period));
  }
  if(v7&&['gold','platinum','studio','market_signal'].includes(options.category)){
   const wanted=options.category==='market_signal'?(v7.triad?'blu':'radar'):options.category;
   if(wanted!==v7.tier)return [];
   const relevant=v7.triad?Object.values(v7.triad).filter(Boolean).map(p=>p.source):v7.primary?[v7.primary.source]:all;
   return (relevant.length?relevant:all).filter(r=>(options.family==='all'||options.family===r.family)&&
    (options.period==='all'||options.period===r.period));
  }
  if(['gold','studio'].includes(options.category)){
   const tone=cockpitTier(m,{phase:match=>lifecycle(match,now)}).tone;
   if(options.category==='gold'&&tone!=='gold'||options.category==='studio'&&tone!=='studio')return [];
  }
  const platinum=allowedMatch(m)?platinumSignals(all,tierOptions):[];
  const studyRows=options.category==='market_signal'&&!tierOptions.archived&&Array.isArray(tierOptions.monitoring?.studio_ideas)
   ?all.filter(row=>tierOptions.monitoring.studio_ideas.some(idea=>idea.spec?.kind===row.spec?.kind&&idea.spec?.side===row.spec?.side&&idea.spec?.period===row.spec?.period&&idea.spec?.line===row.spec?.line)):[];
  const frozen=m._gold_history?.version==='gold-history-v1'?m._gold_history:null;
  const historicalIds=frozen&&(options.category==='platinum'?frozen.platinum_ids:options.category==='market_signal'?frozen.radar_ids:null);
  const source=Array.isArray(historicalIds)?all.filter(r=>historicalIds.includes(r.id)):options.category==='platinum'?platinum:options.category==='market_signal'?(allowedMatch(m)&&!platinum.length?[...marketSignals(all,tierOptions),...monitoringRows(all,tierOptions),...studyRows]:[]):all;
  return source.filter(r=>{
   if(options.family!=='all'&&r.family!==options.family)return false;
   if(options.period!=='all'&&r.period!==options.period)return false;
   if(options.category==='combo')return v7?.triad?isJoint(r.spec)&&priced(r)&&r.quote_executable===true:isCombo(r)&&comboActive(r);
   if(options.category==='convergence')return r.market_behavior==='convergence';
   if(options.category==='divergence')return r.market_behavior==='divergence';
   if(options.category==='lateral')return r.family==='asian';
   if(options.category==='value')return r.ev_pct>0&&priced(r);
   if(options.category==='no_quote')return missingQuote(r);
   return true;
  });
 }
 function selectMatches(payload,options=state,now=Date.now(),lifecycle=phase){
  const seen=new Set();
  return (payload.matches||[]).filter(m=>{
   const f=m.fixture||{},id=String(f.fixture_id);
   if(!f.fixture_id||seen.has(id)||!allowedMatch(m))return false;
   seen.add(id);
   if(options.phase!=='all'&&lifecycle(m,now)!==options.phase)return false;
   if(options.search&&![f.match,f.league,f.country].join(' ').toLocaleLowerCase().includes(options.search.toLocaleLowerCase()))return false;
   return matchingRows(m,options,now,lifecycle).length>0||(options.category==='all'&&options.family==='all'&&options.period==='all');
  }).sort((a,b)=>{
   const inactive=Number(inactiveWithoutAnalysis(a))-Number(inactiveWithoutAnalysis(b));
   if(inactive)return inactive;
   if(['oci','odd'].includes(options.sort)){
    const key=options.sort==='oci'?'oci':'odd';
    const score=m=>Math.max(-Infinity,...rowsOf(m).map(r=>Number.isFinite(r[key])?r[key]:-Infinity));
    const d=score(b)-score(a);if(d)return d;
   }
   if(options.sort==='value'){
    const score=m=>bestOpportunity(rowsOf(m))?.ev_low_pct??-100;
    const d=score(b)-score(a);if(d)return d;
   }
   return (Date.parse(a.fixture.kickoff)||0)-(Date.parse(b.fixture.kickoff)||0)||String(a.fixture.fixture_id).localeCompare(String(b.fixture.fixture_id));
  });
 }
 function badge(row){
  const behavior=row.market_behavior;
  return '<span class="mx-badge mx-'+esc(row.category||'no_quote')+'">'+esc(STATUS[row.category]||'IN OSSERVAZIONE')+'</span>'+
   (behavior==='convergence'&&row.category!=='mature'?'<span class="mx-behavior">↘ Convergenza</span>':behavior==='divergence'&&row.category!=='contrarian'?'<span class="mx-behavior">↗ Divergenza</span>':'');
 }
 function calibrationDelta(r){
  const c=r.calibration;
  return c?.version==='adaptive-calibration-v5.1'&&Number.isInteger(c.n)&&c.n>=50&&Number.isFinite(c.threshold_delta_pp)
   ?Math.max(-.5,Math.min(2.5,c.threshold_delta_pp)):0;
 }
 function adaptiveValue(r,floor){
  const delta=calibrationDelta(r);
  return Number.isFinite(r.ev_pct)&&r.ev_pct>=Math.max(0,floor+delta)&&(!delta||
    (Number.isFinite(r.edge_pp)&&r.edge_pp>=delta&&(delta>=0||r.ev_pct>0)));
 }
 function v61Valid(r,now,archived){
  const d=r.opportunity;if(d?.policy_id!==POLICY)return true;
  const m=goalMarket(r),margin=r.selected_margin_pct,delta=openingChange(r);
  if(!d.structural_supported||!d.market_checks_passed||!Number.isFinite(margin)||margin<0||margin>8||r.oci< -20||delta>2+1e-9)return false;
  if(d.rules_revision===RULES_REVISION){
   if(!Number.isFinite(r.ev_low_pct)||!Number.isFinite(d.min_ev_low_pct)||r.ev_low_pct+1e-9<d.min_ev_low_pct)return false;
  }else{
   const book=Number.isFinite(r.selected_market_fair_pct)?r.selected_market_fair_pct:Number.isFinite(margin)&&margin> -100&&r.odd>1?100/r.odd/(1+margin/100):r.market_fair_pct;
   const floors={over15_ht:2,over25_ht:0,over25_ft:2,over35_ft:1,gg_ht:-1};
   if(m==='over25_ht'&&(!Number.isFinite(r.oci)||r.oci<15))return false;
   if(Number.isFinite(book)&&r.statistical_pct-book>15+1e-9&&!(delta<0&&r.oci>0))return false;
   if(r.ev_low_pct<floors[m]+(margin>=6.5?1.5:0))return false;
  }
  if(!adaptiveValue(r,m==='gg_ht'?6:0)||d.stability?.status==='retained')return false;
  if(r.quote_status==='cached_stable'){
   const at=Date.parse(r.cache_source_at),end=Date.parse(r.cache_expires_at);
   if(!Number.isFinite(at)||!Number.isFinite(end)||end-at!==12*3600000||(!archived&&(now<at||now>end)))return false;
  }
  return true;
 }
 function comboReasons(row){
  const c=row?.combo;
  if(c?.policy_id!==POLICY)return 'Valutazione assente';
  const teams=row.goal_evidence?.teams||{};
  const rates=[['PT',c.lambda_ht,1.15],['ST',c.lambda_sh,1.40]].filter(([,value,floor])=>!Number.isFinite(value)||value<floor)
   .map(([period,value,floor])=>Number.isFinite(value)?period+' '+num(value,2)+' < '+num(floor,2):'Gol '+period+' assenti').join(' · ');
  const descriptions={
   combo_probability:'stima <56%',
   combo_rates:rates||'Gol attesi insufficienti',
   combo_goalless:'gare a zero FT casa/ospite '+num(teams.home?.ft?.goalless_matches,0)+'/'+num(teams.away?.ft?.goalless_matches,0)+' (max 1)',
   combo_oci:Number.isFinite(c.over25_ft_oci)?'OCI '+signed(c.over25_ft_oci)+' < −10':'OCI assente'
  };
  return (c.reasons||[]).map(code=>descriptions[code]||'Controllo non superato').join(' · ')||'Criteri non superati';
 }
 const comboActive=row=>row?.combo?.policy_id===POLICY&&row.combo.active===true&&row.statistical_pct>=56;
 function comboTone(row){
  if(comboActive(row))return 'active';
  const c=row?.combo,teams=row?.goal_evidence?.teams;
  if(c?.policy_id!==POLICY||!teams||!Number.isFinite(row.statistical_pct)||row.statistical_pct>100)return 'inactive';
  // Display-only proximity: never relax eligibility, ranking or backend flags.
  const controls=[[row.statistical_pct,56,2],[c.lambda_ht,1.15,.05],[c.lambda_sh,1.40,.05],[c.over25_ft_oci,-10,2]];
  const close=controls.every(([value,floor,tolerance])=>Number.isFinite(value)&&value+1e-9>=floor-tolerance);
  const below=controls.some(([value,floor])=>value+1e-9<floor);
  const scoring=['home','away'].every(side=>{const n=teams[side]?.ft?.goalless_matches;return Number.isInteger(n)&&n>=0&&n<=1;});
  const known=(c.reasons||[]).every(reason=>['combo_probability','combo_rates','combo_oci'].includes(reason));
  return close&&below&&scoring&&known?'near':'inactive';
 }
 function comboText(rows){
  const row=rows.find(isCombo);
  if(!row)return '<br><span class="mx-combo-inactive">Combo PT+ST · Dati assenti</span>';
  const tone=comboTone(row),active=tone==='active',tag=active?'strong':'span';
  const name=active?'★ Combo Consigliata':tone==='near'?'Combo vicina · non attiva':'Combo non attiva';
  const title=tone==='near'?'Vicino alle soglie: massimo 2 punti % di probabilità, 0,05 gol PT/ST e 2 punti OCI. Gare a zero già nei limiti.':active?'Tutti i criteri Combo superati. La quota equa è calcolata dal modello.':comboReasons(row);
  return '<br><'+tag+' class="mx-combo-'+tone+'" title="'+esc(title)+'">'+name+': Over 0,5 PT + Over 0,5 ST · Stima '+pct(row.statistical_pct)+' · <b>Equa '+num(row.fair_odd,2)+'</b> · '+
   (priced(row)?'<b>'+(row.quote_source==='synthetic_combo'?'Quota sintetica PT × ST ':'Quota book ')+num(row.odd,2)+'</b>':'Quota book n.d.')+(active?'':'<br>'+esc(comboReasons(row)))+'</'+tag+'>';
 }
 function extraGoalText(rows){
  const row=rows.find(r=>r.spec?.kind==='total'&&goalMarket(r)==='over25_ht');
  const extra=row?'<br>Over 2,5 PT · Stima '+pct(row.statistical_pct)+' · Equa '+num(row.fair_odd,2)+' · '+
   (priced(row)?(row.quote_status==='cached_stable'?'Quota cache ':'Quota book ')+num(row.odd,2):'Quota n.d.')+
   ' · '+(!priced(row)?'Non valutabile':row.opportunity?.eligible?'Idoneo':esc((row.opportunity?.reasons||[]).slice(0,2).map(code=>REASONS[code]||code).join(' · ')||'Valutazione assente')):'';
  return (extra+comboText(rows)).replace(/^<br>/,'');
 }
 function quoteAvailability(row){
  if(row.quote_status==='invalid_adapter')return 'Associazione quota da aggiornare';
  if(row.quote_status==='stale')return 'Ultima quota '+num(row.last_odd,2)+' · non valida per la proposta';
  return 'Quota del mercato non ricevuta';
 }
 function bestOpportunity(rows,{now=Date.now(),archived=false}={}){
  // The backend is the single scoring authority. Old/malformed decisions fail
  // closed; no frontend fallback to longshot EV or limited-history candidates.
  return rows.filter(r=>{
   const d=r.opportunity;
   const hold=d?.stability,retained=acceptedPolicy(d)&&d.policy_id!=='gold-goals-v2'&&hold?.version==='gold-stability-v1'&&hold.status==='retained';
   const start=Date.parse(hold?.last_strict_at),end=Date.parse(hold?.expires_at);
   const validHold=retained&&Number.isFinite(start)&&Number.isFinite(end)&&end>start&&end-start<=90*60000&&
    (archived||now>=start&&now<=end)&&d.strict_eligible===false&&
    Number.isFinite(d.entry_min_ev_pct)&&Number.isFinite(d.entry_min_ev_low_pct)&&
    d.min_ev_pct>=Math.max(.5,d.entry_min_ev_pct-1)&&d.min_ev_low_pct>=Math.max(-.5,d.entry_min_ev_low_pct-1);
   return acceptedPolicy(d)&&(d.policy_id===POLICY||archived)&&v61Valid(r,now,archived)&&d.eligible===true&&(!retained||validHold)&&Number.isInteger(d.rank)&&d.rank>0&&
    priced(r)&&r.quality==='supported'&&Number.isFinite(r.odd)&&r.odd>=minOdd(r)&&r.odd<=maxOdd(r)&&
    Number.isFinite(d.min_probability_pct)&&Number.isFinite(r.statistical_pct)&&r.statistical_pct>=Math.max(minProbability(r),d.min_probability_pct)&&r.statistical_pct<=100&&
    Number.isFinite(r.ev_pct)&&r.ev_pct>=d.min_ev_pct&&Number.isFinite(r.ev_low_pct)&&(d.policy_id===POLICY||validHold||r.ev_low_pct>0)&&r.ev_low_pct>=d.min_ev_low_pct&&
    goalMarket(r)!==null&&(!dedicatedPolicy(d.policy_id)||!['over15_ht','over25_ht','gg_ht'].includes(goalMarket(r))||d.ht_history_supported===true);
  }).sort((a,b)=>a.opportunity.rank-b.opportunity.rank||String(a.id).localeCompare(String(b.id)))[0]||null;
 }
 function marketSignals(rows,{now=Date.now(),archived=false,monitoringClosed=false}={}){
  // Never replace an official proposal or reinterpret a started fixture.
  if(archived||monitoringClosed||bestOpportunity(rows,{now,archived}))return [];
  const signals=rows.filter(r=>flowSignalValid(r,MARKET_SIGNAL,now)).sort((a,b)=>b.oci-a.oci||a.delta_pct-b.delta_pct||String(a.id).localeCompare(String(b.id)));
  // Equivalent Asian half-lines remain a single monitored goal market.
  const seen=new Set();return signals.filter(r=>{const key=goalMarket(r);if(seen.has(key))return false;seen.add(key);return true;});
 }
 function monitoringRows(rows,options={}){
  const m=options.monitoring;
  if(!m||m.version!=='quote-monitoring-v1'||m.study_only!==true||options.archived||options.monitoringClosed||bestOpportunity(rows,options)||platinumSignals(rows,options).length)return [];
  const confirmed=new Set(marketSignals(rows,options).map(r=>r.id)),ids=new Set(m.row_ids||[]);
  return rows.filter(r=>ids.has(r.id)&&!confirmed.has(r.id));
 }
 function flowSignalValid(r,limits,now){
   const move=r.selected_movement;
   // Shared quote checks only; statistical quality never enters this predicate.
   if(!goalMarket(r)||!priced(r)||!Number.isFinite(r.odd)||r.odd<=1)return false;
   if(r.quote_status==='cached_stable'){
    const at=Date.parse(r.cache_source_at),end=Date.parse(r.cache_expires_at);
    if(!Number.isFinite(at)||!Number.isFinite(end)||now<at||now>end)return false;
   }
   if(r.historical_oci||!Number.isFinite(r.oci)||r.oci===0||r.oci<limits.min_oci||r.oci>100||
      !Number.isFinite(r.selected_margin_pct)||r.selected_margin_pct<0||r.selected_margin_pct>limits.max_margin_pct||
      !Number.isFinite(r.first_odd)||r.first_odd<=1||typeof r.bookmaker!=='string'||!r.bookmaker.trim()||
      !Number.isFinite(openingChange(r))||openingChange(r)>limits.max_delta_pct+1e-9||
      Math.abs(openingChange(r)-100*(r.odd/r.first_odd-1))>.01)return false;
   return r.movement_confirmed===true&&r.fair_direction_coherent===true&&
    Number.isInteger(r.paired_books)&&Number.isInteger(r.agreeing_books)&&r.paired_books>=limits.min_agreeing_books&&
    r.agreeing_books>=limits.min_agreeing_books&&r.agreeing_books<=r.paired_books&&r.agreeing_books>r.paired_books/2&&
    Number.isFinite(move?.delta_pct)&&move.delta_pct<=limits.max_delta_pct+1e-9&&
    Number.isFinite(move.fair_delta_pp)&&move.fair_delta_pp>0&&
    Number.isFinite(move.persistence)&&move.persistence>=limits.min_persistence&&move.persistence<=1&&move.reversal===false;

 }
 function platinumSignals(rows,{now=Date.now(),archived=false,monitoringClosed=false,kickoff=null}={}){
  const start=Date.parse(kickoff);
  const candidates=rows.filter(r=>{
   const d=r.platinum,at=Date.parse(d?.evaluated_at);
   const legacy=(archived||monitoringClosed)&&d?.policy_id===LEGACY_PLATINUM_POLICY;
   if((d?.policy_id!==PLATINUM_POLICY&&!legacy)||d.eligible!==true||!Number.isInteger(d.rank)||d.rank<1||
      !Number.isFinite(at)||at>now||(Number.isFinite(start)&&at>=start))return false;
   if(!flowSignalValid(r,PLATINUM,archived||monitoringClosed?at:now))return false;
   if(d.rules_revision===RULES_REVISION){
    return r.ev_pct>0&&adaptiveValue(r,0)&&Number.isFinite(r.ev_low_pct)&&r.ev_low_pct>=PLATINUM.min_ev_low_pct;
   }
   const prior=LEGACY_PLATINUM_VALUE;
   return adaptiveValue(r,prior.min_ev_pct)||
    (r.odd>=prior.min_odd&&(legacy||
     (Number.isFinite(r.ev_pct)&&r.ev_pct>=prior.min_high_odds_ev_pct+Math.max(0,calibrationDelta(r))&&(calibrationDelta(r)<=0||r.edge_pp>=calibrationDelta(r)))||
     (r.ev_pct==null&&r.statistical_pct==null)));
  }).sort((a,b)=>a.platinum.rank-b.platinum.rank||String(a.id).localeCompare(String(b.id)));
  const seen=new Set();return candidates.filter(r=>{const key=goalMarket(r);if(seen.has(key))return false;seen.add(key);return true;});
 }
 const MONITORED_GOALS={
  over15_ht:'Over 1,5 PT',over25_ht:'Over 2,5 PT',over25_ft:'Over 2,5 FT',
  over35_ft:'Over 3,5 FT',gg_ht:'GG PT',combo_ht_sh:'Combo Over 0,5 PT + Over 0,5 ST'
 };
 function formingPressure(r,{now=Date.now(),kickoff,archived=false,monitoringClosed=false}={}){
  const end=Date.parse(kickoff),at=Date.parse(r?.provider_updated_at),seen=Date.parse(r?.quote_observed_at);
  const s=r?.spec||{};
  if(!r||archived||monitoringClosed||!Number.isFinite(end)||now>=end||!priced(r)||!Number.isFinite(r.odd)||r.odd<=1||
     r.quote_executable===false||r.quality!=='supported'||!(goalMarket(r)||isJoint(r.spec)||(s.kind==='result'&&s.period==='ft')))return false;
  const cache=Date.parse(r.cache_source_at),expiry=Date.parse(r.cache_expires_at);
  const fresh=r.quote_status==='cached_stable'?expiry-cache===12*3600000&&cache<=now&&now<=expiry:
   Number.isFinite(at)&&at<=now&&now-at<=(end-now<=3*3600000?1:6)*3600000;
  return fresh&&(!Number.isFinite(seen)||seen<=now)&&Number.isFinite(r.ev_pct)&&r.ev_pct>0&&
   Number.isInteger(r.agreeing_books)&&Number.isInteger(r.paired_books)&&r.paired_books>=2&&r.agreeing_books<=r.paired_books&&
   r.agreeing_books/r.paired_books>=.6&&Number.isFinite(r.speed_pp_per_hour)&&r.speed_pp_per_hour>=.8&&
   ((Number.isFinite(r.oci)&&Math.abs(r.oci)>=25&&Math.abs(r.oci)<40)||(Number.isFinite(r.fair_delta_pp)&&Math.abs(r.fair_delta_pp)>=1.2));
 }
 function visibleStudyIdeas(ideas){
  ideas=ideas.filter(i=>!i.suppressed&&(!i.market?.startsWith('1x2_')||
   Number.isFinite(i.odd)&&i.odd>1&&i.odd<=4.5&&Number.isFinite(i.poisson_pct)&&
   i.poisson_pct>=(i.market==='1x2_x'||i.odd>3.6?35:32)&&
   (Number.isFinite(i.market_fair_pct)&&i.market_fair_pct>=18&&(i.poisson_pct-i.market_fair_pct<=18||Number.isFinite(i.delta_pct)&&i.delta_pct<=-3))&&
   (!(i.market==='1x2_x'||i.odd>4)||Number.isFinite(i.delta_pct)&&i.delta_pct<=-2.5)));
  const alternatives=ideas.some(i=>i.type!=='studio_combo_1x2_over25'||Number.isFinite(i.odd)&&i.odd>1);
  ideas=ideas.filter(i=>i.type!=='studio_combo_1x2_over25'||Number.isFinite(i.odd)&&i.odd>1||
   !alternatives&&Number.isFinite(i.blended_pct)&&i.blended_pct>48);

  return ideas;
 }
 function bestStudyIdea(ideas){
  return visibleStudyIdeas(ideas).find(i=>i.best_study===true&&Number.isFinite(i.poisson_pct)&&i.poisson_pct>=32&&i.poisson_pct<=100&&Number.isFinite(i.odd)&&i.odd>1
   &&i.quality==='supported'&&i.quote_executable===true&&['recent','cached_stable'].includes(i.quote_status)
   &&Number.isFinite(i.ev_low_pct)&&i.ev_low_pct>=0&&i.odd*i.poisson_pct>100
   &&(!i.star_gate||i.star_gate.eligible===true));
 }
 function starredStudyRow(m){
  const ideas=m.multimarket?.matrix?.quote_monitoring?.studio_ideas;
  const best=Array.isArray(ideas)?bestStudyIdea(ideas):null;
  if(!best?.spec?.kind||!best.spec.period||!best.spec.side)return null;
  return rowsOf(m).find(row=>row.spec&&Object.keys({...row.spec,...best.spec}).every(key=>row.spec[key]===best.spec[key]))||null;
 }
 function studyDefaultRow(m,now=Date.now()){
  if(m.multimarket?.status==='no_prematch_snapshot'||m._gold_history&&!m._gold_history.verified_prematch)return null;
  const starred=starredStudyRow(m);
  if(starred)return starred;
  // Display-only default for upcoming matches. Never backfill historical decisions.
  if(m._gold_history||phase(m,now)!=='upcoming')return null;
  const kickoff=Date.parse(m.fixture?.kickoff);
  const candidates=rowsOf(m).filter(r=>{
   if(!goalMarket(r)||r.quality!=='supported'||r.quote_executable!==true||!priced(r)||
      !Number.isFinite(r.odd)||r.odd<=1||!Number.isFinite(r.statistical_pct)||r.statistical_pct<=0||r.statistical_pct>100)return false;
   const at=Date.parse(r.provider_updated_at),seen=Date.parse(r.quote_observed_at);
   const cache=Date.parse(r.cache_source_at),expiry=Date.parse(r.cache_expires_at);
   const fresh=r.quote_status==='cached_stable'?expiry-cache===12*3600000&&cache<=now&&now<=expiry:
    Number.isFinite(at)&&at<=now&&now-at<=(kickoff-now<=3*3600000?1:6)*3600000;
   return fresh&&(!Number.isFinite(seen)||seen<=now);
  });
  const cautious=r=>Number.isFinite(r.low_pct)&&r.low_pct>=0&&r.low_pct<=r.statistical_pct?r.low_pct:0;
  return candidates.sort((a,b)=>cautious(b)-cautious(a)||b.statistical_pct-a.statistical_pct||String(a.id).localeCompare(String(b.id)))[0]||null;
 }
 function studyIdeaPanel(ideas){
  ideas=visibleStudyIdeas(ideas);
  const best=bestStudyIdea(ideas);
  const badge=best?'<strong class="mx-badge mx-market-signal" data-best-study>⭐ Miglior Spunto: '+esc(best.label)+' a '+num(best.odd,2)+'</strong>':'';
  const secondary=new Map();
  for(const idea of ideas){
   const key=idea.market||idea.label;
   if(best&&key===(best.market||best.label))continue;
   if(!secondary.has(key)||idea.type==='studio_ht_flow_forcing')secondary.set(key,idea);
  }
  const rows=Array.from(secondary.values(),i=>{
   const note=i.type==='studio_ht_flow_forcing'?'pressione book, statistica debole':
    i.type==='studio_combo_1x2_over25'?'combo correlata':i.type==='studio_1x2_value_flow'?(i.real_flow===true&&Number.isFinite(i.delta_pct)&&i.delta_pct<0&&(i.delta_pct<=-2||i.fair_delta_pp>=1.5)?'valore e flusso':'valore statistico'):
    i.study_note==='goal_context'?'scenario gol':
    i.historical_oci?'flusso osservato in precedenza':'flusso gol';
   const quote=Number.isFinite(i.odd)&&i.odd>1?'Quota '+num(i.odd,2):'Quota non disponibile';
   return '<li>'+esc(i.label)+' · '+quote+' ('+note+')</li>';
  });
  return '<section class="mx-timing" data-study-ideas>'+badge+(rows.length?'<ul>'+rows.join('')+'</ul>':'')+'</section>';
 }
 function monitoringPanel(rows,monitor,history,context,options={}){
  const key=r=>isCombo(r)?'combo_ht_sh':goalMarket(r);
  const quoted=rows.filter(r=>key(r)&&priced(r)&&Number.isFinite(r.odd)&&r.odd>1);
  const waiting=new Map((monitor.waiting_markets||[]).filter(m=>Object.hasOwn(MONITORED_GOALS,m.market)).map(m=>[m.market,m.reason]));
  const ready=new Set(quoted.filter(r=>!waiting.has(key(r))).map(key));
  const pressure=monitor.radar_state==='radar_watch'&&rows.find(r=>r.id===monitor.watch_id&&formingPressure(r,options));
  if(pressure){
   const s=pressure.spec,market=s.kind==='result'?({'1':'1 · Casa','x':'X · Pareggio','2':'2 · Ospite'}[s.side]):pressure.label;
   const movement=Number.isFinite(pressure.oci)?'OCI '+signed(displayOci(pressure).value):'Variazione P fair nella finestra osservata '+signed(pressure.fair_delta_pp)+' pp';
   return '<aside class="mx-best mx-best-market" data-radar-state="radar_watch"><span class="mx-badge mx-market-signal">RADAR WATCH · FLUSSO IN FORMAZIONE</span><h4>Pressione in formazione su '+esc(market)+'</h4><p>'+movement+' · '+pressure.agreeing_books+'/'+pressure.paired_books+' operatori concordi · '+num(pressure.speed_pp_per_hour,1)+' pp/ora.</p><p>Solo studio · nessuna proposta confermata.</p>'+history+timingContext(context)+'</aside>';
  }
  const fallback=monitor.radar_state==='radar_watch'?(monitor.priced_core?.some(k=>k.endsWith('_ht'))&&monitor.priced_core?.some(k=>k.endsWith('_ft'))&&monitor.priced_markets>=20?'balanced':'waiting_quotes'):monitor.radar_state;
  const titles={balanced:'Mercato in equilibrio · Monitoraggio attivo',waiting_quotes:'In attesa di quote',observing_flow:'Movimento di mercato · Monitoraggio attivo'};
  const title=titles[fallback]||(ready.size?'Quote disponibili · flusso da confermare':quoted.length?'Quote presenti · nessun mercato gol idoneo al Radar':'In attesa di quote sui mercati gol');
  const state=ready.size&&waiting.size?'partial_quotes':monitor.state;
  const issues=Array.from(waiting,([market,reason])=>{
   const offers=quoted.filter(r=>key(r)===market);
   const detail=offers.length&&offers.every(r=>Number.isFinite(r.selected_margin_pct)&&r.selected_margin_pct>9+1e-9)?'aggio oltre il 9%':
    offers.length?'aggio o coppia da verificare':reason==='stale'?'quota da aggiornare':reason==='incomplete_or_invalid_pair'?'coppia da verificare':'quota mancante';
   return esc(MONITORED_GOALS[market])+' · '+detail;
  });
  return '<aside class="mx-best mx-best-market" data-market-monitoring="'+esc(state)+'" data-radar-state="'+esc(fallback||state)+'"><span class="mx-section-title">RADAR BLU · MONITORAGGIO</span><h4>'+title+'</h4><span class="mx-badge mx-market-signal">SOLO STUDIO</span><p>'+ready.size+' dei 6 mercati gol hanno una quota idonea. Il flusso richiesto dal Radar è ancora da confermare.</p>'+
   (issues.length?'<p>'+issues.join('<br>')+'</p>':'')+history+timingContext(context)+'</aside>';
 }
 function poissonEstimate(row={}){
  // Frozen V5 rows predate blending, or retain the untouched statistical base.
  const base=row.calibration_base||row;
  const p=base.statistical_pct;
  const probability=Number.isFinite(p)&&p>=0&&p<=100?p:null;
  const spec=row.spec||{};
  const binary=spec.kind==='result'||spec.kind==='btts'||isCombo(row)||
   (['total','asian_total'].includes(spec.kind)&&Number.isFinite(spec.line)&&spec.line%1===.5);
  const fair=Number.isFinite(base.fair_odd)&&base.fair_odd>=1?base.fair_odd:
   binary&&probability>0?100/probability:null;
  return {probability,fair};
 }
 function studyObservation(row,study,ociOnly=false){
  if(!study||!['recent','cached_stable','stale','missing'].includes(row.quote_status)||(!ociOnly&&priced(row)))return null;
  const start=Date.parse(study.kickoff),now=study.now??Date.now();
  const snapshots=[row.cached_quote,row.study_flow];
  if(!priced(row)&&Number.isFinite(row.last_odd))snapshots.push({...row,odd:row.last_odd});
  let last=null,time=-Infinity;
  for(const source of snapshots){
   if(!source||!Number.isFinite(source.odd)||source.odd<=1||!(source.bookmaker_id||source.bookmaker)||(ociOnly&&!Number.isFinite(source.oci)))continue;
   const seen=Date.parse(source.quote_observed_at),provider=Date.parse(source.provider_updated_at);
   if(!Number.isFinite(seen)||!Number.isFinite(provider)||!Number.isFinite(start)||provider>seen||seen>=start||seen>now||seen<=time)continue;
   last=source;time=seen;
  }
  if(!last)return null;
  const first=last.first_odd,delta=Number.isFinite(first)&&first>1?100*(last.odd/first-1):null;
  const contract=last.contract_id??last.source_market_id??last.market_id??row.contract_id??row.source_market_id??row.id;
  return {...last,...(contract==null?{}:{contract_id:last.contract_id??contract}),delta_pct:Number.isFinite(last.delta_pct)?last.delta_pct:delta};
 }
 function studyHeader(study){
  const teams=['home','away'].map(side=>{
   const fields=[];
   for(const [period,tag] of [['ft','FT'],['ht','PT']]){
    const p=study.profiles?.[side]?.['for_'+period];
    if(Number.isFinite(p?.xg_mean)&&p.xg_mean>=0&&p.xg_sample>0)fields.push('xG medio '+tag+' '+num(p.xg_mean,2)+' ('+num(p.xg_sample,0)+' gare)');
    if(Number.isFinite(p?.shots_mean)&&p.shots_mean>=0)fields.push('tiri in porta medi '+tag+' '+num(p.shots_mean,1));
   }
   return fields.length?'<p><b>'+esc(study[side]||(side==='home'?'Casa':'Ospite'))+'</b> · '+esc(fields.join(' · '))+'</p>':'';
  }).join('');
  return '<section class="mx-study-base" aria-label="Analisi Statistica di Base"><h4>Analisi Statistica di Base</h4><span>In osservazione · stime Poisson prematch</span>'+
   (teams||'<p>xG e tiri in porta non disponibili nello storico osservato.</p>')+'</section>';
 }
 // Descriptive display only. Never overwrite the OCI used by policy/selection.
 function displayOci(row={}){
  if(row.prematch_stable===true)return {value:0,label:'Quota stabile · nessun movimento confermato'};
  if(Number.isFinite(row.oci))return {value:row.oci,label:'Movimento delle quote · '+(row.paired_books??'—')+' bookmaker'};
  const m=row.selected_movement||{},start=Date.parse(m.observed_from),end=Date.parse(m.observed_to);
  if(row.paired_books!==1)return {value:null,label:row.paired_books>1?'Consenso multi-book insufficiente':'Servono due rilevazioni confrontabili'};
  const hours=Number.isFinite(row.movement_hours)?row.movement_hours:
   Number.isFinite(row.speed_pp_per_hour)&&row.speed_pp_per_hour>0?Math.abs(m.fair_delta_pp)/row.speed_pp_per_hour:
   m.reversal===false?Math.max((end-start)/3600000,.25):m.fair_delta_pp===0?.25:null;
  if(row.quote_source==='synthetic_combo'||!Number.isFinite(start)||!Number.isFinite(end)||end<=start||
     ![m.fair_delta_pp,m.persistence,hours].every(Number.isFinite)||hours<=0||m.persistence<0||m.persistence>1)
   return {value:null,label:'Storico completo del singolo bookmaker non disponibile'};
  const delta=m.fair_delta_pp;
  const persistenceWeight=row.oci_method==='oci-as-intermediate-persistence-v1'?
   (m.persistence>0&&m.persistence<1?15:0):m.persistence*15;
  const amplitude=Math.min(Math.abs(delta)/4,1)*40+25+Math.min(Math.abs(delta)/hours/1.5,1)*10+persistenceWeight+10/8;
  return {value:Math.abs(delta)<.10?0:amplitude*Math.sign(delta),label:'Singolo bookmaker · consenso multi-book non confermato'};
 }
 function ociHistory(row,helpers={},v7){
  const last=row.last_confirmed_oci;
  if(!Number.isFinite(last?.value)||!Number.isFinite(Date.parse(last.observed_at)))return '';
  const reasons={storico_comparabile_assente:'Rilevazioni confrontabili insufficienti',
   nessuna_maggioranza_multi_operatore:'Consenso tra bookmaker insufficiente'};
  const reason=row.quote_status==='stale'?'Quota scaduta':row.quote_status==='missing'?'Quota non disponibile':reasons[row.oci_unavailable_reason];
  const rebound=v7?.niches?.bookmaker_shift_rebound||[];
  const signal=goalMarket(row)==='gg_ht'&&v7?.status==='published'?
   '<small>Effetto molla · '+(rebound.some(id=>v7.markets?.[id]?.source_market_id===row.id)?'confermato nello snapshot':'assente nello snapshot')+'</small>':'';
  return (!Number.isFinite(row.oci)?'<small>OCI corrente non confermato'+(reason?' · '+esc(reason):'')+'</small>':'')+
   '<small>Ultimo OCI confermato <b>'+signed(last.value)+'</b> · '+
   esc(helpers.timestamp?.(last.observed_at)||last.observed_at)+'</small>'+signal;
 }
 function quoteAudit(row={},asOf=Date.now()){
  const quote=row.quote&&typeof row.quote==='object'?row.quote:{};
  const bookmakerId=row.bookmaker_id??quote.bookmaker_id;
  const firstBook=row.first_bookmaker_id??quote.first_bookmaker_id??bookmakerId;
  const lastBook=row.last_bookmaker_id??quote.last_bookmaker_id??bookmakerId;
  const contract=row.contract_id??quote.contract_id??row.bet_id??quote.bet_id??row.source_market_id??quote.market_id??row.id;
  const firstContract=row.first_contract_id??quote.first_contract_id??contract;
  const lastContract=row.last_contract_id??quote.last_contract_id??contract;
  const firstOdd=Number.isFinite(row.first_odd)?row.first_odd:quote.first_odd;
  const lastOdd=Number.isFinite(row.odd)?row.odd:quote.odd;
  const firstAt=row.first_observed_at??quote.first_observed_at;
  const lastAt=row.quote_observed_at??quote.quote_observed_at??row.provider_updated_at??quote.provider_updated_at;
  const start=Date.parse(firstAt),end=Date.parse(lastAt),now=Number.isFinite(asOf)?asOf:Date.now();
  const confirmed=Number.isFinite(firstOdd)&&firstOdd>1&&Number.isFinite(lastOdd)&&lastOdd>1&&
   Number.isFinite(start)&&Number.isFinite(end)&&start<end&&firstBook!=null&&lastBook!=null&&
   String(firstBook)===String(lastBook)&&firstContract!=null&&lastContract!=null&&
   String(firstContract)===String(lastContract);
  const minutes=Number.isFinite(end)?Math.max(0,Math.floor((now-end)/60000)):null;
  const age=minutes==null?'Età non verificabile':minutes<60?minutes+' min':Math.floor(minutes/60)+'h '+(minutes%60)+'m';
  return {confirmed,bookmaker:row.bookmaker||quote.bookmaker||'Bookmaker non specificato',
   bookmakerId,lastAt,age,ageMinutes:minutes,stale:minutes!=null&&minutes>=240,
   reason:confirmed?'Movimento confermato':'Conferma non verificabile · seconda quota omologa non disponibile'};
 }
 function freshnessMarkup(row,asOf=Date.now()){
  const audit=quoteAudit(row,asOf),observed=audit.lastAt?triadTime(audit.lastAt):'non disponibile';
  return '<small class="mx-quote-freshness'+(audit.stale?' is-stale':'')+'" data-quote-age="'+
   (audit.ageMinutes==null?'unknown':audit.ageMinutes)+'" data-quote-confirmed="'+audit.confirmed+'">'+
   esc(audit.bookmaker)+' · ultimo aggiornamento '+observed+' · Età quota '+esc(audit.age)+' · '+esc(audit.reason)+'</small>';
 }
 function movementSignal(row,saved=false){
  const proof=quoteAudit(row);
  if(!proof.confirmed)return '<div class="mx-net mx-net-unknown" data-movement-confirmation="unverified"><b>Conferma non verificabile</b><small>Seconda quota omologa sullo stesso contratto e bookmaker non disponibile.</small></div>';
  const fromOpening=row.opening_delta_pct??row.delta_pct;
  const delta=(priced(row)||saved)&&Number.isFinite(fromOpening)?fromOpening:null;
  const magnitude=delta==null?null:Math.abs(delta),level=magnitude==null?'unknown':magnitude>=8?'red':magnitude>=3?'yellow':'green';
  const direction=delta==null?'Storico assente':Math.abs(delta)<.005?'Invariata':delta<0?'Discesa':'Salita';
  const arrow=delta==null?'—':Math.abs(delta)<.005?'→':delta<0?'↓':'↑';
  return '<div class="mx-net mx-net-'+level+'" data-movement-confirmation="verified" aria-label="'+esc(direction+(delta==null?'':' '+signed(delta)+'%'))+'"><b>'+arrow+' '+(delta==null?'—':signed(delta)+'%')+'</b><small>'+direction+' · '+(level==='red'?'forte':level==='yellow'?'media':level==='green'?'lieve':'da osservare')+'</small></div>';
 }
 function quoteCell(row,title,helpers={},study=null){
  row=row||{};
  const saved=studyObservation(row,study),flow=saved||row,recent=priced(row);
  const older=study&&!Number.isFinite(flow.oci)?studyObservation(row,study,true):null;
  const pressure=older||flow;
  const band={low:'basso',medium:'intermedio',high:'alto'}[flow.margin_band]||'';
  const base=study?poissonEstimate(row):null;
  const statistics=base?'<span>Poisson prematch <b>'+pct(base.probability)+'</b></span><span>Quota equa Poisson <b>'+num(base.fair,2)+'</b></span>':
   '<span>Statistica <b>'+pct(row.statistical_pct)+'</b></span>';
  const priceLabel=saved?'Ultima osservata':row.quote_status==='cached_stable'?'Quota stabile da cache':recent?'Attuale':Number.isFinite(row.last_odd)?'Ultima quota · da confermare':'Quota non ricevuta';
  const observed=saved?flow.quote_observed_at:flow.provider_updated_at;
  const quoteAsOf=saved?(Date.parse(study?.captured_at||study?.as_of||flow.quote_observed_at)||Date.now()):Date.now();
  const proof=quoteAudit(flow,quoteAsOf);
  const movementLabel=proof.confirmed?displayOci(pressure).label:'Conferma non verificabile · seconda quota omologa non disponibile';
  return '<section class="mx-quote-cell"><h4>'+esc(title)+'</h4><div class="mx-quote-pair"><span title="Prima quota reale osservata presso lo stesso operatore; non apertura ufficiale">Prima osservata<b>'+num(flow.first_odd,2)+'</b></span><span>'+priceLabel+'<b>'+num(saved||recent?flow.odd:row.last_odd,2)+'</b></span></div>'+movementSignal(flow,!!saved)+freshnessMarkup(flow,quoteAsOf)+
   '<div class="mx-quote-metrics">'+statistics+'<span>'+(saved||older?'Ultimo OCI osservato':'OCI')+' <b>'+signed(displayOci(pressure).value)+'</b></span><span>Aggio mediano <b>'+pct(flow.margin_pct)+'</b> '+esc(band)+'</span><span>Δ aggio <b>'+signed(flow.margin_delta_pp)+' pt</b></span>'+
   (study&&row.quality&&QUALITY[row.quality]?'<span>'+esc(QUALITY[row.quality])+'</span>':'')+
   (study&&Number.isFinite(flow.speed_pp_per_hour)?'<span>Velocità <b>'+num(flow.speed_pp_per_hour,1)+' pp/ora</b></span>':'')+
   (study&&Number.isFinite(flow.fair_delta_pp)?'<span>Δ P fair nella finestra osservata <b>'+signed(flow.fair_delta_pp)+' pp</b></span>':'')+'</div>'+
   '<small class="mx-quote-source">'+(saved?'Flusso storico · ':!recent?esc(quoteAvailability(row))+' · ':'')+(study&&flow.quote_source==='synthetic_combo'?'Combo stimata · ':'')+esc(flow.bookmaker||'Fonte non disponibile')+(observed?' · '+esc(helpers.timestamp?.(observed)||observed):'')+'</small>'+
   '<small class="mx-quote-consensus">'+esc(movementLabel)+' · '+esc(pressure.agreeing_books??0)+'/'+esc(pressure.paired_books??0)+' operatori concordi'+(pressure.oci_previous==null?'':' · prima '+signed(pressure.oci_previous))+(older?' · '+esc(older.bookmaker||older.bookmaker_id)+' · '+esc(helpers.timestamp?.(older.quote_observed_at)||older.quote_observed_at):'')+'</small></section>';
 }
 function quoteBoard(rows,helpers,study=null){
  const find=(kind,period,side,line)=>{
   const exact=r=>r.period===period&&r.spec?.side===side&&(line==null||r.spec.line===line)&&r.spec.extra==null;
   const direct=rows.find(r=>r.spec?.kind===kind&&exact(r));
   if(kind!=='total'||priced(direct))return direct;
   return rows.find(r=>r.spec?.kind==='asian_total'&&exact(r)&&priced(r))||direct;
  };
  const goals=[['total','ht','over',1.5,'Over 1,5 PT'],['total','ft','over',2.5,'Over 2,5 FT'],['total','ft','over',3.5,'Over 3,5 FT'],['btts','ht','yes',null,'GG PT']];
  if(study)goals.splice(1,0,['total','ht','over',2.5,'Over 2,5 PT']);
  const combo=study&&rows.find(isCombo);
  return '<section class="mx-quote-board" aria-label="Quote 1X2 prima osservata e attuale">'+(study?studyHeader(study):'')+'<h4 class="mx-section-title">QUOTE 1 · X · 2 — PRIMA OSSERVATA E ATTUALE</h4><div class="mx-1x2">'+[['1','1 · Casa'],['x','X · Pareggio'],['2','2 · Ospite']].map(([s,l])=>quoteCell(find('result','ft',s),l,helpers,study)).join('')+'</div>'+
   '<details class="mx-more-quotes"><summary>Quote gol e altri indicatori</summary><div class="mx-goal-quotes">'+goals.map(([k,p,s,l,t])=>quoteCell(find(k,p,s,l),t,helpers,study)).join('')+(combo?quoteCell(combo,'Combo Over 0,5 PT + Over 0,5 ST',helpers,study):'')+'</div></details></section>';
 }
 function timingContext(context){
  if(!context)return '';
  const f=context.imbalance,active=context.pt_priority_active;
  const preference=context.preferred_pt_market==='over15_ht'?'Over 1,5 PT':context.preferred_pt_market==='gg_ht'?'Goal PT':'Over 1,5 PT / Goal PT';
  const setting=f?.regime==='balanced'?'Quote bilanciate · distanza 1–2 '+num(f.home_away_odds_gap,2):f?'Favorita '+(f.favorite_venue==='home'?'in casa':'in trasferta')+' · quota '+num(f.favorite_odd,2):'';
  const gaps=['home','away'].map(s=>{const t=context.trends?.[s],g=t?.venue?.ft;return g?.sufficient?'<small>'+(s==='home'?'Casa, in casa':'Ospite, fuori casa')+': media recente '+num(g.recent_mean,2)+' / riferimento '+num(g.reference_mean,2)+' · digiuno '+num(g.drought_matches,0)+' gare</small>':'';}).join('');
  return '<section class="mx-timing"><b>'+(active?'Ordine di valutazione: '+preference:'Confronto dei cinque mercati gol')+'</b>'+(setting?'<small>'+esc(setting)+'</small>':'')+gaps+(f?'<small>OCI 1X2 '+signed(f.oci)+' · aggio '+pct(f.margin_pct)+' · '+esc(f.bookmaker)+'</small>':'')+(active?'<small>Precedenza tra idonei · probabilità invariata.</small>':'')+'</section>';
 }
 function platinumPanel(rows,context,options,elite,best){
  const gold=best?'<details class="mx-method mx-platinum-gold"><summary>Giocata ufficiale Gold v6.1 · '+esc(best.label)+' · '+num(best.odd,2)+'</summary>'+opportunityPanel(rows,context,{...options,suppressPlatinum:true})+'</details>':'<p>Categoria Platinum · distinta dalle giocate Gold ufficiali.</p>';
  const caption=elite.platinum.rules_revision===RULES_REVISION?'Valore e flusso':'Quota &amp; Flusso Dominante';
  return '<aside class="mx-best mx-best-platinum" data-platinum-id="'+esc(elite.id)+'"><span class="mx-section-title">Top Pick · <strong>PLATINUM</strong> · '+caption+'</span><h4>'+esc(elite.label)+'</h4><span class="mx-badge mx-platinum"><strong>PLATINUM</strong></span><div class="mx-best-price">'+num(elite.odd,2)+'<small>'+(elite.quote_status==='cached_stable'?'Quota stabile da cache':'QUOTA OSSERVATA')+' · '+esc(elite.bookmaker)+'</small></div><dl>'+[
   ['OCI / variazione quota',signed(elite.oci)+' / '+signed(elite.delta_pct)+'%'],
   ['Aggio / operatori concordi',pct(elite.selected_margin_pct)+' / '+elite.agreeing_books+'/'+elite.paired_books],
   ['Persistenza del movimento',pct(100*elite.selected_movement.persistence)],
   ['Probabilità fair mercato',pct(operatorFair(elite))],
   ['Statistica',Number.isFinite(elite.statistical_pct)?pct(elite.statistical_pct):'Non disponibile']
  ].map(([label,value])=>'<div><dt>'+esc(label)+'</dt><dd>'+esc(value)+'</dd></div>').join('')+'</dl>'+gold+'<p>'+extraGoalText(rows)+'</p></aside>';
 }
 function opportunityPanel(rows,context,options={}){
  const best=bestOpportunity(rows,options),pricedCount=rows.filter(r=>priced(r)).length;
  const elite=!options.suppressPlatinum&&platinumSignals(rows,options)[0];
  if(elite&&(!best||!elite.platinum.secondary_to_gold))return platinumPanel(rows,context,options,elite,best);
  const checked=rows.filter(r=>goalMarket(r)!==null&&acceptedPolicy(r.opportunity)),counts={};
  for(const r of checked)for(const code of (!priced(r)?['stale']:r.opportunity.reasons||[]))counts[code]=(counts[code]||0)+1;
  const blockers=['oci_negative','odds_rising','suspicious_divergence','margin','margin_missing','stale'];
  const exclusions=Object.entries(counts).sort((a,b)=>{const priority=k=>blockers.includes(k)?blockers.indexOf(k):blockers.length;return priority(a[0])-priority(b[0])||b[1]-a[1]}).slice(0,3).map(([k,n])=>n+' '+(REASONS[k]||k)).join(' · ');
  const rulePolicy=best?.opportunity.policy_id||(checked.length&&checked.every(r=>r.opportunity.policy_id===checked[0].opportunity.policy_id)?checked[0].opportunity.policy_id:POLICY);
  const archive=rulePolicy===POLICY?'':'Proposta archiviata · '+esc(rulePolicy)+'<br>';
  const last=options.lastProposal;
  const history=!best&&last&&Number.isFinite(last.odd)?'<section class="mx-timing"><b>Ultima proposta pubblicata · '+esc(last.label||last.market_id)+'</b><strong>'+num(last.odd,2)+'</strong><small>'+esc(last.bookmaker||'')+' · '+esc(last.provider_updated_at||last.published_at||'')+'</small><small>'+(last.status==='withdrawn'?'Proposta ritirata: i dati aggiornati non superano più i criteri.':'In attesa di aggiornamento: conservata come riferimento, quota e validità attuali da confermare.')+'</small></section>':'';
  const ideas=options.monitoring?.studio_ideas;
  if(!best&&!options.archived&&!options.monitoringClosed&&Array.isArray(ideas)&&ideas.length&&
     (options.now??Date.now())<Date.parse(options.kickoff)){
   return '<aside class="mx-best mx-best-market"><span class="mx-section-title">RADAR BLU · MONITORAGGIO</span><span class="mx-badge mx-market-signal">SOLO STUDIO</span>'+studyIdeaPanel(ideas)+history+'</aside>';
  }
  const signals=!best&&!Array.isArray(ideas)?marketSignals(rows,options):[],watch=signals[0];
  if(watch)return '<aside class="mx-best mx-best-market" data-market-signal-id="'+esc(watch.id)+'"><span class="mx-section-title">RADAR DI MERCATO</span><h4>'+esc(watch.label)+'</h4><span class="mx-badge mx-market-signal">STUDIO / ALTA ATTENZIONE</span><p>'+MARKET_SIGNAL_TEXT+'</p><div class="mx-best-price">'+num(watch.odd,2)+'<small>'+(watch.quote_status==='cached_stable'?'Quota stabile da cache':'QUOTA OSSERVATA')+' · '+esc(watch.bookmaker)+'</small></div><dl>'+[
   ['Persistenza del movimento',pct(100*watch.selected_movement.persistence)],
   ['OCI / variazione quota',signed(watch.oci)+' / '+signed(watch.delta_pct)+'%'],
   ['Aggio / operatori concordi',pct(watch.selected_margin_pct)+' / '+watch.agreeing_books+'/'+watch.paired_books]
  ].map(([label,value])=>'<div><dt>'+esc(label)+'</dt><dd>'+esc(value)+'</dd></div>').join('')+'</dl><p><b>Solo studio · esclusa dalle giocate Gold ufficiali.</b></p>'+history+timingContext(context)+'<p>'+extraGoalText(rows)+'</p><small>'+signals.length+' '+(signals.length===1?'mercato in monitoraggio':'mercati in monitoraggio')+' · 0 proposte Gold</small></aside>';
  const waiting=!best&&monitoringRows(rows,options);
  if(waiting?.length||(!best&&options.monitoring?.radar_state&&!options.archived&&!options.monitoringClosed))return monitoringPanel(rows,options.monitoring,history,context,options);
  if(!best)return '<aside class="mx-best mx-best-empty"><span class="mx-section-title">MIGLIOR VALORE STIMATO</span><h4>'+(checked.length&&checked.every(r=>!priced(r))?'Quote da aggiornare':checked.length?'Nessuna proposta supera i criteri':'Valutazione da aggiornare')+'</h4>'+history+timingContext(context)+'<p>'+archive+extraGoalText(rows)+'</p><p>'+esc(exclusions||'Dati insufficienti')+'</p><small>'+rows.length+' esiti · '+pricedCount+' quote utilizzabili</small></aside>';
  const d=best.opportunity,signal=d.signal,tag=signal==='convergence'?'mature':signal==='contrarian'?'contrarian':'value_watch',displayLabel=goalMarket(best)==='gg_ht'?'Goal PT':best.label;
  const stability=d.stability?.status==='retained'?'<p class="mx-stability"><b>Proposta mantenuta in tolleranza</b><small>Piccola oscillazione dei valori. Validità massima fino alle '+esc(new Date(d.stability.expires_at).toLocaleTimeString('it-IT',{timeZone:'Europe/Rome',hour:'2-digit',minute:'2-digit'}))+' con quote aggiornate e limiti rispettati.</small></p>':'';
  return '<aside class="mx-best mx-best-stable" data-opportunity-id="'+esc(best.id)+'" data-opportunity-odd="'+best.odd+'" data-opportunity-max-odd="'+maxOdd(best)+'" data-opportunity-probability="'+best.statistical_pct+'"><span class="mx-section-title">MIGLIOR VALORE STIMATO</span><h4>'+esc(displayLabel)+'</h4><div class="mx-best-price">'+num(best.odd,2)+'<small>'+(best.quote_status==='cached_stable'?'Quota stabile da cache':'QUOTA ATTUALE')+' · '+esc(best.bookmaker||'')+'</small></div><span class="mx-badge mx-'+tag+'">'+esc(d.label)+'</span>'+stability+
   '<dl><div><dt>Statistica pura</dt><dd>'+pct(best.statistical_pct)+' · minimo '+pct(d.min_probability_pct)+'</dd></div><div><dt>Quota equa del modello</dt><dd>'+num(best.fair_odd,2)+'</dd></div><div><dt>OCI · precedente → attuale</dt><dd>'+signed(best.oci_previous)+' → '+signed(best.oci)+'</dd></div><div><dt>Aggio del bookmaker · variazione</dt><dd>'+pct(best.selected_margin_pct)+' · '+signed(best.selected_margin_delta_pp)+' pt</dd></div></dl>'+
   firstHalfEvidence(best)+timingContext(context)+'<p>'+archive+extraGoalText(rows)+'</p><small>'+new Set(checked.filter(r=>r.opportunity.eligible).map(goalMarket)).size+' mercati idonei</small></aside>';
 }
 function firstHalfEvidence(row){
  const e=row.ht_evidence;if(!e||!['over15_ht','over25_ht','gg_ht'].includes(goalMarket(row)))return '';
  return '<p class="mx-timing mx-first-half"><b>Riscontri del primo tempo</b>'+['home','away'].map(side=>{const t=e.teams?.[side]||{};return '<small>'+(side==='home'?'Casa':'Ospite')+': '+num(t.sample,0)+' PT · gol fatti/subiti '+num(t.scored_mean,2)+' / '+num(t.conceded_mean,2)+' · xG PT '+(t.xg_for_sample?num(t.xg_for_mean,2)+' su '+num(t.xg_for_sample,0)+' gare':'non disponibili')+'</small>';}).join('')+'</p>';
 }
 function price(row){
  if(!priced(row)){
   const historical=Number.isFinite(row.first_odd)&&row.first_odd>1&&Number.isFinite(row.last_odd)&&row.last_odd>1;
   return '<span class="mx-missing">'+(isCombo(row)?'Quota bookmaker non fornita':esc(quoteAvailability(row)))+'</span>'+
    (historical?'<small>Prima osservata '+num(row.first_odd,2)+' → ultima osservata '+num(row.last_odd,2)+
     ' · '+signed(100*(row.last_odd/row.first_odd-1))+'%</small>':'');
  }
  if(row.quote_source==='synthetic_combo')return '<span class="mx-price"><b>'+num(row.odd,2)+'</b></span><small>Quota sintetica PT × ST · '+esc(row.bookmaker)+'</small><small>Stima; quota Combo non offerta dal book</small>';
  const arrow=row.odd<row.first_odd?'↓':row.odd>row.first_odd?'↑':'→';
  const delta=row.opening_delta_pct??row.delta_pct;
  return (row.quote_status==='cached_stable'?'<small>Quota stabile da cache</small>':'')+'<span class="mx-price">'+num(row.first_odd,2)+' <i>'+arrow+'</i> <b>'+num(row.odd,2)+'</b></span><small>'+esc(row.bookmaker)+' · '+signed(delta)+'%</small>';
 }
 function marketRow(row,helpers={},options={}){
  const asian=['asian_total','handicap','dnb'].includes(row.spec?.kind);
  const d=row.opportunity,range=goalMarket(row)&&acceptedPolicy(d)?'<small title="'+esc('Quote '+num(minOdd(row),2)+'–'+num(maxOdd(row),2)+' · soglia '+pct(d.min_probability_pct))+'">'+(options.platinum?'Gold: ':'')+(d.eligible?'Idoneo':'Scartato · '+esc((d.reasons||[]).map(code=>REASONS[code]||code).join(' · ')||'criteri non superati'))+'</small>':'';
  const tone=isCombo(row)?comboTone(row):null;
  const base=options.study?poissonEstimate(row):null;
  const observed=studyObservation(row,options.study);
  const stats=base?'<strong>'+pct(base.probability)+'</strong><small>Poisson prematch · Quota equa '+num(base.fair,2)+' · '+esc(QUALITY[row.quality]||'Stima archiviata')+'</small>':
   '<strong>'+pct(row.statistical_pct)+'</strong><small>'+(row.probability_model===V7?'Quota equa V7':'Quota equa')+' '+num(row.fair_odd,2)+
   ' · '+esc(QUALITY[row.quality]||'Stima archiviata')+'</small>';
  const priceTime=observed?.quote_observed_at||row.provider_updated_at||row.quote_observed_at;
  const reading=options.study&&!Number.isFinite((observed||row).oci)?studyObservation(row,options.study,true):null;
  const flow=reading||observed||row;
  const quoteAsOf=options.study?(Number.isFinite(options.study.now)?options.study.now:
   Date.parse(options.study.captured_at||options.study.as_of||flow.quote_observed_at)||Date.now()):Date.now();
  const proof=quoteAudit(flow,quoteAsOf),oci=displayOci(flow);
  const confirmation=proof.confirmed?oci.label:'Conferma non verificabile · seconda quota omologa sullo stesso contratto e bookmaker non disponibile';
  const prices=observed?'<strong>'+num(observed.odd,2)+'</strong><small>Ultima osservata · prima osservata '+num(observed.first_odd,2)+
   (proof.confirmed?' · '+signed(observed.delta_pct)+'%':' · Conferma non verificabile')+'</small>':price(row);
  const comboReference=isCombo(row)&&row.probability_model!==V7;
  const studyFlowLabel=reading||observed?'Ultimo OCI osservato · '+esc(flow.bookmaker||flow.bookmaker_id)+' · '+esc(helpers.timestamp?.(flow.quote_observed_at)||flow.quote_observed_at):'OCI del mercato';
  return '<div class="mx-market-row" role="row"><div class="mx-market-name" role="cell"><b>'+esc(row.label)+'</b>'+(isCombo(row)?'<span class="mx-badge mx-combo-'+tone+'">'+(tone==='active'?'Combo Attiva':tone==='near'?'Sotto soglia · Vicina':row.combo?.policy_id===POLICY?'Sotto soglia':'Dati assenti')+'</span>'+(!comboActive(row)?'<small>'+esc(comboReasons(row))+'</small>':''):options.platinum?'<span class="mx-badge mx-platinum"><strong>PLATINUM</strong></span>':options.marketSignal?'<span class="mx-badge mx-market-signal" title="'+MARKET_SIGNAL_TEXT+'">Radar di Mercato · Solo studio</span>':badge(row))+range+'</div>'+
   '<div role="cell" data-title="Statistica">'+stats+(asian?'<small>Rimborsi inclusi nel valore</small>':'')+'</div>'+
   '<div role="cell" data-title="Prima → attuale">'+prices+freshnessMarkup(flow,quoteAsOf)+
   originBadge(marketOrigin(row,options))+'</div>'+
   '<div role="cell" data-title="OCI"><b>'+signed(comboReference&&!options.study?row.combo?.over25_ft_oci:oci.value)+'</b><small>'+esc(confirmation)+' · '+(options.study?studyFlowLabel+' · '+esc(flow.agreeing_books??0)+'/'+esc(flow.paired_books??0)+' operatori concordi'+(comboReference?' · Rif. Over 2,5 FT '+signed(row.combo?.over25_ft_oci):''):comboReference?'Riferimento Over 2,5 FT':esc(row.agreeing_books??0)+'/'+esc(row.paired_books??0)+' operatori concordi')+'</small>'+ociHistory(row,helpers,options.v7)+'</div>'+
   '<div role="cell" data-title="Aggio"><b>'+pct(row.selected_margin_pct)+'</b><small>'+(row.quote_source==='synthetic_combo'?'Massimo sui singoli PT/ST · '+(row.quote_provenance?.component_margins_pct||[]).map(pct).join(' / '):isCombo(row)&&!priced(row)?'Richiede una quota bookmaker':'Book selezionato · Δ '+signed(row.selected_margin_delta_pp)+' pt')+'</small>'+(!isCombo(row)?'<small>Mediana '+pct(row.margin_pct)+'</small>':'')+'</div>'+
   '<div role="cell" data-title="P fair"><b>'+pct(operatorFair(row))+'</b><small>Probabilità senza aggio dello stesso operatore</small></div></div>';
 }
 function teamProfiles(m){
  const a=m.multimarket||{},rates=publishedView(m)?.v7?.rates||a.rates;
  return '<div class="mx-teams">'+['home','away'].map(side=>{
   const ft=a.profiles?.[side]?.for_ft||{},def=a.profiles?.[side]?.against_ft||{},ht=a.profiles?.[side]?.for_ht||{};
   return '<section><h4>'+esc(m.fixture?.[side]||(side==='home'?'Casa':'Ospite'))+'</h4><dl>'+[
    ['Storico utilizzato',num(ft.sample,0)+' FT · '+num(ht.sample,0)+' PT'],['Attacco / difesa',num(ft.rate,2)+' / '+num(def.rate,2)],
    ['Gol medi / ultima',num(ft.mean,2)+' / '+num(ft.last,0)],['Media senza ultima',num(ft.without_last,2)],
    ['xG osservati',ft.xg_sample?num(ft.xg_mean,2)+' · '+ft.xg_sample+' gare':'Non disponibili'],
    ['xG primo tempo',ht.xg_sample?num(ht.xg_mean,2)+' · '+ht.xg_sample+' gare':'Non disponibili'],['Gare senza segnare',num(ft.drought,0)],['Gol attesi FT / PT',num(rates?.[side+'_ft'],2)+' / '+num(rates?.[side+'_ht'],2)]
    ].map(([k,v])=>'<div><dt>'+esc(k)+'</dt><dd>'+esc(v)+'</dd></div>').join('')+'</dl>'+
    (ft.under_conversion?'<p>Potenziale xG superiore ai gol realizzati.</p>':'')+(ft.peak_reduction>.15?'<p>Goleada recente ridimensionata.</p>':'')+'</section>';
  }).join('')+'</div>';
 }
 function operatorFair(row={}){
  if(Number.isFinite(row.selected_market_fair_pct))return row.selected_market_fair_pct;
  const margin=row.selected_margin_pct;
  return Number.isFinite(row.odd)&&row.odd>1&&Number.isFinite(margin)&&margin>=0?100/row.odd/(1+margin/100):null;
 }
 function observedMeans(a={}){
  if(a.observed_goal_means?.version==='observed-goal-means-v3')return a.observed_goal_means.teams;
  const teams={};
  for(const side of ['home','away']){
   const profiles=a.profiles?.[side]||{},history=a.inputs?.histories?.[side]||[];
   const paired=history.filter(r=>r.halftime_available===true&&['goals','conceded'].every(k=>['ft','ht'].every(p=>Number.isFinite(r['team_'+k+'_'+p]))&&r['team_'+k+'_ft']>=r['team_'+k+'_ht'])).slice(0,8);
   let retained=[];
   if(paired.length>=5){
    const order=paired.map((r,i)=>i).sort((x,y)=>(paired[x].team_goals_ft+paired[x].team_conceded_ft)-(paired[y].team_goals_ft+paired[y].team_conceded_ft));
    const drop=new Set([order[0],order[order.length-1]]);
    retained=paired.filter((r,i)=>!drop.has(i));
   }
   // Zero from a tiny trimmed sample is not a real 0,00 mean: null
   // (dash on the card), never an invented zero.
   const coherent=(period,kind)=>{if(!retained.length)return null;
    const value=retained.reduce((n,r)=>n+(period==='st'?r['team_'+kind+'_ft']-r['team_'+kind+'_ht']:r['team_'+kind+'_'+period]),0)/retained.length;
    return value===0&&retained.length<5?null:value;};
   const periodMeans=period=>{
    const rows=history.filter(r=>period==='ft'||r.halftime_available===true)
     .filter(r=>['goals','conceded'].every(k=>Number.isFinite(r['team_'+k+'_'+period])))
     .slice(0,period==='ft'?8:4);
    const profile=profiles['for_'+period]||{};
    const reduction=Number.isFinite(profile.peak_reduction)?profile.peak_reduction:
     Number.isFinite(profile.mean)&&Number.isFinite(profile.without_peak)?profile.mean-profile.without_peak:null;
    const meanOrNull=(value,sample)=>Number.isFinite(value)&&
     !(value===0&&sample<5)?value:null;
    return {sample:rows.length,
     scored:meanOrNull(rows.length?rows.reduce((n,r)=>n+r['team_goals_'+period],0)/rows.length:profile.mean,rows.length),
     conceded:meanOrNull(rows.length?rows.reduce((n,r)=>n+r['team_conceded_'+period],0)/rows.length:profiles['against_'+period]?.mean,rows.length),
     trimmed_scored:coherent(period,'goals'),trimmed_conceded:coherent(period,'conceded'),
     trimmed_sample:retained.length,
     drought:Number.isFinite(profile.drought)?profile.drought:null,
     peak:Boolean(profile.sample>=4&&Number.isFinite(reduction)&&reduction>.15),
     peak_reduction:Number.isFinite(reduction)?reduction:null};
   };
   const st=k=>paired.map(r=>r['team_'+k+'_ft']-r['team_'+k+'_ht']);
   const stMean=k=>{if(!paired.length)return null;
    const value=st(k).reduce((n,x)=>n+x,0)/paired.length;
    return value===0&&paired.length<5?null:value;};
   teams[side]={ht:periodMeans('ht'),ft:periodMeans('ft'),st:{sample:paired.length,
    scored:stMean('goals'),
    conceded:stMean('conceded'),
    trimmed_scored:coherent('st','goals'),trimmed_conceded:coherent('st','conceded'),
    trimmed_sample:retained.length}};
  }
  return teams;
 }
 function goalPanels(m){
  const a=m.multimarket||{},r=a.rates||{},means=observedMeans(a);
  const rate=(s,p)=>{const value=p==='ht'?r[s+'_ht']:Number.isFinite(r[s+'_ft'])&&Number.isFinite(r[s+'_ht'])&&r[s+'_ft']>r[s+'_ht']?r[s+'_ft']-r[s+'_ht']:null;
   return Number.isFinite(value)&&value>0?value:null;};
  const head='<thead><tr><th>Tempo</th><th>'+esc(m.fixture?.home||'Casa')+'</th><th>'+esc(m.fixture?.away||'Ospite')+'</th><th>Totale</th></tr></thead>';
  return '<div class="mx-goal-panels"><section class="mx-goal-panel"><h3>Gol attesi <small>λ · stima del modello</small></h3><table>'+head+'<tbody>'+['ht','st'].map(p=>{const home=rate('home',p),away=rate('away',p);return '<tr><th>'+(p==='ht'?'PT':'ST')+'</th><td>'+num(home,2)+'</td><td>'+num(away,2)+'</td><td>'+num(Number.isFinite(home)&&Number.isFinite(away)?home+away:null,2)+'</td></tr>';}).join('')+'</tbody></table><p>Stima media dei gol nel periodo. Può essere sbagliata; non è il risultato esatto previsto.</p></section>'+
   '<section class="mx-goal-panel"><h3>Medie gol <small>Fatti / subiti per gara</small></h3><table><thead><tr><th>Tempo</th><th>'+esc(m.fixture?.home||'Casa')+'</th><th>'+esc(m.fixture?.away||'Ospite')+'</th></tr></thead><tbody>'+['ht','st'].map(p=>'<tr><th>'+(p==='ht'?'PT':'ST')+'</th>'+['home','away'].map(s=>{const v=means?.[s]?.[p]||{};return '<td>'+num(v.scored,2)+' / '+num(v.conceded,2)+'<small>'+num(v.sample,0)+' gare osservate</small></td>';}).join('')+'</tr>').join('')+'</tbody></table><p>PT = primo tempo; ST = secondo tempo. Medie ST da punteggi PT e FT della stessa gara, a 90 minuti. Un dato mancante resta —.</p></section></div>';
 }
 const MATRIX_SECTIONS={targets:'Obiettivi gol',result:'1 · X · 2',ft:'Over / Under FT',ht:'Primo tempo',sh:'Secondo tempo',
  btts:'GG / NG',asian:'Asiatici',combo:'Combo'};
 let dialog=null,modalFixtureId=null,modalSection='targets',bodyOverflow='';
 function releaseModal(instance){
  if(dialog!==instance)return;
  if(originTrigger&&instance.contains(originTrigger))closeOrigin();
  const oldId=modalFixtureId;dialog=null;modalFixtureId=null;instance.remove();document.body.style.overflow=bodyOverflow;
  [...(host?.querySelectorAll('[data-mx-open]')||[])].find(e=>e.dataset.mxOpen===oldId)?.focus();
 }
 function closeModal(){const instance=dialog;if(!instance)return;instance.close();releaseModal(instance);}
 function sectionRows(rows,section){
  if(section==='targets')return rows.filter(r=>goalMarket(r)!==null||isJoint(r.spec)||
   r.probability_model===V7&&(r.spec?.kind==='btts'&&r.spec.side==='yes'||
    r.spec?.kind==='total'&&r.period==='ht'&&r.spec.line===3.5&&r.spec.side==='over'));
  if(section==='asian')return rows.filter(r=>r.family==='asian');
  if(section==='result')return rows.filter(r=>r.spec?.kind==='result');
  if(section==='btts')return rows.filter(r=>r.spec?.kind==='btts');
  if(section==='combo')return rows.filter(r=>isJoint(r.spec));
  return rows.filter(r=>r.period===section&&['total','btts'].includes(r.spec?.kind));
 }
 // Presentation-only instruments: no scoring, filtering or payload mutation.
 function cockpitTier(m,services={}){
  const history=m._gold_history;
  const v7=publishedView(m);
  if(v7){
   return {name:V7_TIERS[v7.tier],tone:['gold','platinum'].includes(v7.tier)?v7.tier:'studio',
    category:v7.tier,badge:v7.badge,row:v7.primary?.source||null};
  }
  if(history?.version==='gold-history-v1'){
   const row=rowsOf(m).find(r=>r.id===history.proposal_id)||null;
   return history.verified_prematch?{name:history.name||'STUDIO',tone:history.tone||'studio',row}:
    {name:'ARCHIVIO',tone:'studio',row:null};
  }
  const a=m.multimarket||{},rows=rowsOf(m);
  const options={archived:phase(m)!=='upcoming',monitoringClosed:(services.phase||phase)(m)!=='upcoming',kickoff:m.fixture?.kickoff,monitoring:a.matrix?.quote_monitoring};
  if(a.status==='no_prematch_snapshot')return {name:'STUDIO',tone:'studio',row:null};
  const elite=platinumSignals(rows,options)[0],gold=bestOpportunity(rows,options);
  if(elite&&(!gold||!elite.platinum.secondary_to_gold))return {name:'PLATINUM',tone:'platinum',row:elite};
  return gold?{name:'GOLD',tone:'gold',row:gold}:{name:'STUDIO',tone:'studio',row:null};
 }
 function historyProposal(m,services,options){
  const h=m._gold_history;
  if(h?.version!=='gold-history-v1')return opportunityPanel(rowsOf(m),m.multimarket?.matrix?.goal_context,options);
  const tier=cockpitTier(m,services),row=tier.row,market=row&&goalMarket(row);
  const f=root.ArabLive?.fixture?.(m)||m.fixture||{},status=f.live?.status||f.result?.status||f.status_short;
  const outcome=['CANC'].includes(status)?'Annullata': ['PST','ABD','AWD','WO','SUSP','INT'].includes(status)?'Da verificare · '+status:
    market?(services.outcome?.(m,market)||'Esito in attesa'):'Nessuna proposta ufficiale da valutare';
  return '<section class="mx-opportunity"><h3>Proposta prematch conservata</h3>'+
   (row?'<p><b>'+esc(row.label)+'</b> · quota '+num(row.odd,2)+' · '+esc(tier.name)+'</p><p data-live-slot="outcome" data-market="'+esc(market||'')+'">'+esc(outcome)+'</p>':
    '<p>'+(!h.verified_prematch?'Snapshot prematch non verificabile: nessun pronostico ricostruito dopo il risultato.':h.category==='radar'?'Radar Blu: osservazione di mercato, esclusa dalle proposte Gold.':'Solo Studio: nessuna proposta ufficiale salvata.')+'</p>')+
   '<small>Analisi del '+esc(services.timestamp?.(h.captured_at)||h.captured_at||'non disponibile')+'. Quote e probabilità originali, senza ricalcolo.</small></section>';
 }
 function instrument(label,value,min,max,suffix,note){
  const valid=Number.isFinite(value),ratio=valid?Math.max(0,Math.min(1,(value-min)/(max-min))):0;
  const ticks=Array.from({length:21},(_,i)=>'<line x1="24" y1="110" x2="'+(i%5===0?35:30)+'" y2="110" transform="rotate('+i*9+' 110 110)"/>').join('');
  return '<div class="mx-instrument'+(!valid?' mx-instrument-empty':'')+'"><svg viewBox="0 0 220 150" aria-hidden="true"><path class="mx-dial-track" d="M24 110 A86 86 0 0 1 196 110"/><path class="mx-dial-fill" pathLength="100" stroke-dasharray="'+ratio*100+' 100" d="M24 110 A86 86 0 0 1 196 110"/><g class="mx-dial-ticks">'+ticks+'</g>'+(valid?'<g class="mx-needle" transform="rotate('+ratio*180+' 110 110)"><path d="M38 110 L110 107 L110 113 Z"/><circle cx="110" cy="110" r="5"/></g>':'')+'<text x="24" y="132">'+min+'</text><text x="196" y="132" text-anchor="end">'+max+'</text></svg><strong>'+esc(valid?num(value)+(suffix||''):'—')+'</strong><b>'+esc(label)+'</b><small>'+esc(valid||label==='OCI'?note:'Dato non disponibile')+'</small></div>';
 }
 let instrumentId=null;
 const inlineInstruments=new Map();
 function cockpit(m,services={},inline=false,origin){
  const tier=cockpitTier(m,services),rows=rowsOf(m);
  const active=publishedView(m);
  const fid=String(m.fixture?.fixture_id),selectedId=inline?inlineInstruments.get(fid):instrumentId;
  const caption=active?.triad?'Più probabile':'Proposta '+tier.name;
  const studyDefault=!active&&!tier.row&&tier.tone==='studio'?studyDefaultRow(m):null;
  const row=rows.find(r=>r.id===selectedId)||tier.row||studyDefault;
  const statisticalDefault=studyDefault&&studyDefault!==starredStudyRow(m);
  const study=!active&&tier.tone==='studio'?{kickoff:m.fixture?.kickoff}:null;
  const saved=row&&studyObservation(row,study),flow=saved||row||{};
  const probability=row?(study&&!(statisticalDefault&&row===studyDefault)?poissonEstimate(row).probability:row.statistical_pct):null;
  const reading=(priced(row)||saved)?displayOci(flow):{value:null,label:'Quote e storico confrontabile non disponibili'};
  const oci=reading.value,margin=(priced(row)||saved)?flow.selected_margin_pct??flow.margin_pct:null;
  const sourceBadge=row?originBadge((origin||originsForMatch(m,active?.v7))(row)):'';
  return '<section class="mx-cockpit mx-tone-'+tier.tone+'"><div class="mx-cockpit-heading"><span class="mx-category">'+tier.name+'</span><span>ANALISI PREPARTITA</span></div>'+
   (!inline&&tier.row?'<div class="mx-official-reference" data-official-proposal><strong>'+esc(caption)+'</strong><span>'+esc(tier.row.label)+' · '+num(tier.row.odd,2)+'</span><small>Resta la proposta iniziale mentre esplori altri mercati.</small></div>':'')+'<label class="mx-instrument-select">Mercato visualizzato<select '+(inline?'data-mx-inline-instrument="'+esc(fid)+'"':'data-mx-instrument')+'><option value="">'+(tier.row?esc(caption)+' · '+esc(tier.row.label):studyDefault?(statisticalDefault?'Studio statistico · ':'Miglior spunto · ')+esc(studyDefault.label):'Scegli un mercato da osservare')+'</option>'+rows.map(r=>'<option value="'+esc(r.id)+'" '+(r.id===selectedId?'selected':'')+'>'+esc(r.label)+'</option>').join('')+'</select></label>'+
   (row?'<div class="mx-cockpit-pick"><div><small>'+(row===tier.row?esc(caption.toUpperCase()):row===studyDefault?(statisticalDefault?'STUDIO STATISTICO · VALORE NON CONFERMATO':'MIGLIOR SPUNTO · SOLO STUDIO'):'MERCATO IN OSSERVAZIONE')+'</small><h3>'+esc(row.label)+'</h3></div><div class="mx-cockpit-price"><small>'+(saved?'Prima osservata → ultima osservata':'Prima osservata → quota attuale')+'</small>'+(saved?'<span class="mx-price">'+num(flow.first_odd,2)+' → <b>'+num(flow.odd,2)+'</b></span><small>Storico · da confermare</small>':price(row))+sourceBadge+'</div></div>':'<p class="mx-cockpit-empty">Le analisi di studio restano consultabili: scegli il mercato per leggere i suoi indicatori.</p>')+
   (statisticalDefault&&row===studyDefault?'<p class="mx-cockpit-note" data-study-default>Mercato gol con la maggiore probabilità prudente disponibile; a parità, probabilità centrale. Stima disponibile per lo studio. Nessuna stella Radar o proposta Gold.</p>':'')+
   (!inline&&!active?goalPanels(m):'')+
   '<div class="mx-instruments">'+instrument('OCI',oci,-100,100,'',reading.label)+instrument('Probabilità modello',probability,0,100,'%','Stima statistica prematch')+instrument('Aggio',margin,0,20,'%','Più basso = minor margine')+'</div>'+
   (!inline?'<div class="mx-fair-reading"><b>P fair '+pct(operatorFair(row||{}))+'</b><span>Probabilità ricavata dalle quote dello stesso operatore, tolto il suo margine.</span><b>OCI '+signed(oci)+'</b><span>'+esc(reading.label)+'. '+(oci==null?'Movimento non disponibile.':oci>0?'Movimento concorde con questo mercato.':oci<0?'Movimento contrario a questo mercato.':'Nessuna direzione netta.')+' Scala −100 / +100, non probabilità di vittoria.</span><details><summary>Poisson, gol attesi e medie</summary><p>Le medie descrivono le gare osservate. Lambda stima i gol attesi nella partita. Poisson trasforma quei gol attesi in probabilità: se lambda è stimato male, anche le probabilità possono esserlo.</p></details></div>':'')+
   (row?'<div class="mx-cockpit-evidence">'+movementSignal(flow,!!saved)+'<div><small>OPERATORI CONCORDI</small><b>'+esc(flow.agreeing_books??'—')+' / '+esc(flow.paired_books??'—')+'</b></div><div><small>FONTE</small><b>'+esc(flow.bookmaker||'Non disponibile')+'</b><small>'+esc(services.timestamp?.(flow.quote_observed_at)||flow.quote_observed_at||'')+'</small></div></div>':'')+
   '<p class="mx-cockpit-note">OCI e aggio descrivono le quote, non la certezza dell’esito. I quadranti non modificano la probabilità. Aggio oltre 20% e OCI fuori scala conservano il valore numerico.</p></section>';
 }
 const V7_ROLES={lineare:'Lineare',alternativa:'Alternativa',colpaccio:'Colpaccio',studio:'Studio',
  radar_conversione:'Radar Conversione',radar_sorprese:'Radar Sorprese',radar_blu:'Radar Blu',gold:'Gold',platinum:'Platinum'};
 const V7_REASONS={conversione_gg_pt:'GG PT in salita e Over 2,5 FT in calo',
  alternativa_goal_1x2:'Mercato gol valutato dopo le esclusioni 1X2',
  probabilita_e_prezzo:'Probabilità e quota sostengono la selezione',prezzo_e_probabilita_propri:'Quota e probabilità valutate sul singolo mercato',
  quota_alta_e_riscontro_statistico:'Quota alta sostenuta dalla stima statistica',
  stima_prematch:'Stima statistica prima del calcio d’inizio',
  gg_pt_sale_over25_ft_scende:'Movimenti opposti su GG PT e Over 2,5 FT',
  quota_alta_in_salita:'Quota alta in salita, in osservazione'};
 const V7_TIERS={no_bet:'NO BET',gold:'GOLD',platinum:'PLATINUM',blu:'BLU',studio:'STUDIO',radar:'RADAR BLU'};
 const BADGES={no_bet:'⊘ NO BET',blu:'◆ BLU',gold:'● GOLD',platinum:'★ PLATINUM'};
 const DECISION_ORIGIN_BADGES={
  CONVERGENZA_AB:{label:'⚡ Convergenza A+B',tone:'convergenza-ab'},
  PREVALENZA_MERCATO:{label:'📈 Prevalenza Mercato',tone:'prevalenza-mercato'},
  PREVALENZA_CAMPO:{label:'📊 Prevalenza Campo',tone:'prevalenza-campo'},
  STUDIO:{label:'🔍 Studio',tone:'studio'}
 };
 function decisionOriginBadge(signal){
  const origin=DECISION_ORIGIN_BADGES[signal?.decision_origin];
  return origin?'<span class="mx-decision-origin" data-origin="'+esc(signal.decision_origin)+'">'+esc(origin.label)+'</span>':'';
 }
 const TRIAD={most_probable:'Più probabile',recommended_alternative:'Consigliata',high_odds_shot:'Colpaccio'};
 const MODEL_ESTIMATE='Stima V7 · in attesa di quote bookmaker';
 const quoteStateLabel=(signal,source)=>signal?.quote_state==='model_estimate'?MODEL_ESTIMATE:
  signal?.quote_state==='stable'?(source.first_odd===source.odd?'Stabile da apertura':'Ultima quota osservata · stabile'):
  signal?.quote_state==='moving'?'In movimento':'Quota osservata';
 const V7_HEADLINE='Miglior proposta rispetto alla quota';
 const v7Estimate=v=>pct(Number.isFinite(v)?100*v:null);
 function v7Snapshot(m,now){
  const v7=m.multimarket?.matrix?.v7;
  const start=Date.parse(m.fixture?.kickoff),observed=Date.parse(v7?.captured_at);
  return v7?.version===V7&&Number.isFinite(observed)&&observed<=now&&observed<start&&
   Date.parse(v7.kickoff)===start&&String(m.fixture?.fixture_id)===v7.fixture_id?v7:null;
 }
 function publishedView(m,now=Date.now()){
  const matrix=m.multimarket?.matrix;
  if(matrix?.publication_model!==V7&&matrix?.v7?.status!=='published')return null;
  const v7=v7Snapshot(m,now);
  if(v7?.status!=='published'||m._gold_history?.verified_prematch===false){
   const waiting=matrix?.v7_waiting_commitments;
   const commitments=m._gold_history?.verified_prematch!==false&&waiting?.fixture_id===String(m.fixture?.fixture_id)&&
    Date.parse(waiting.kickoff)===Date.parse(m.fixture?.kickoff)?waiting.slots:null;
   return {tier:'studio',commitments,triad:m.triad||commitments?Object.fromEntries(Object.keys(TRIAD).map(role=>[role,null])):null};
  }
  const sources=new Map(rowsOf(m).map(row=>[row.id,row]));
  const kickoff=Date.parse(v7.kickoff),archived=kickoff<=now;
  const pick=savedSignal=>{
   let signal=savedSignal;
   const proof=signal?.selected_qualification;
   const evidencePolicy=['SELECTED_VALUE_AND_PRICE_EVIDENCE_20261129_V1','v7-empirical-patterns-1'].includes(proof?.policy_id);
   if(evidencePolicy&&!archived&&['GOLD','PLATINUM'].includes(signal.tier)){
    if(!(now<Date.parse(proof.gold_valid_until))){
     signal={...signal,tier:'BLU',badge:BADGES.blu,study_only:true,observation_only:true};
    }else if(signal.tier==='PLATINUM'&&!(now<Date.parse(proof.platinum_valid_until))){
     signal={...signal,tier:'GOLD',badge:BADGES.gold};
    }
   }
   const record=v7.markets?.[signal?.market_id];
   const source=sources.get(signal?.source_market_id);
   if(!record||!source||source.probability_model!==V7||record.source_market_id!==source.id||
      !Number.isFinite(record.calibrated)||!(record.calibrated>=0&&record.calibrated<=1))return null;
   if(signal.quote_state==='model_estimate'){
    if(!['BLU','NO_BET'].includes(signal.tier)||signal.study_only!==true||signal.odd!==null||(record.odd!==null&&signal.choice_explanation?.price_basis!=='model_fair')||
       !Number.isFinite(record.model_fair_odd)||record.model_fair_odd<=1||
       record.model_fair_odd!==signal.model_fair_odd||signal.probability!==record.calibrated)return null;
    return {record,source,signal,reasons:signal.reasons||[]};
   }
   if(!priced(source)||source.quote_executable!==true||record.odd!==source.odd||signal.odd!==source.odd||
      !Number.isFinite(source.odd)||source.odd<=1||source.prematch_stable&&signal.tier!=='BLU'&&!evidencePolicy)return null;
   const at=Date.parse(source.provider_updated_at),seen=Date.parse(source.quote_observed_at);
   if(!(at<=seen&&seen<=Date.parse(v7.captured_at)))return null;
   if(!archived){
    const cached=source.quote_status==='cached_stable',expiry=Date.parse(source.cache_expires_at);
    const current=cached?now<=expiry:now-at<=(kickoff-now<=10800000?3600000:21600000);
    if(!current&&signal.tier==='BLU'&&now-at<=PREMATCH_WINDOW_MS){
     return {record,source,signal:{...signal,quote_state:'stable'},reasons:signal.reasons||[]};
    }
    if(!current||now-at>PREMATCH_WINDOW_MS){
     if(!Number.isFinite(record.model_fair_odd)||record.model_fair_odd<=1||
        signal.probability!==record.calibrated)return null;
     return {record:{...record,odd:null},source,expired:true,reasons:signal.reasons||[],
      signal:{...signal,tier:signal.tier==='NO_BET'?'NO_BET':'BLU',badge:signal.tier==='NO_BET'?BADGES.no_bet:BADGES.blu,odd:null,ev:null,study_only:true,quote_state:'model_estimate'}};
    }
   }
   return {record,source,signal,reasons:signal.reasons||[]};
  };
  if(v7.triad){
   const triad=Object.fromEntries(Object.keys(TRIAD).map(role=>[role,pick(v7.triad[role])]));
   const selected=Object.values(triad).filter(Boolean);
   const tier=['platinum','gold','blu','no_bet'].find(level=>selected.some(p=>p.signal.tier===level.toUpperCase()))
    ||(v7.tier==='BLU'?'blu':'studio');
   return {v7,triad,tier,badge:BADGES[tier],primary:triad.most_probable};
  }
  const primary=pick(v7.signals?.primary),recommended=pick(v7.signals?.consigliata),longshot=pick(v7.signals?.colpaccio);
  const tier=(primary||v7.tier==='radar')&&Object.hasOwn(V7_TIERS,v7.tier)?v7.tier:'studio';
  return {v7,tier,primary,recommended:primary?recommended:null,longshot};
 }
 function levelBadge(tier,badge){
  return badge&&Object.hasOwn(BADGES,tier)?'<span class="mx-level" data-tier="'+tier+'">'+esc(badge)+'</span>':'';
 }
 function matchBadge(tier){
  return levelBadge(tier.category,tier.badge)||'<span class="mx-category'+(tier.tone==='platinum'?' mx-tier-label':'')+'">'+esc(tier.name)+'</span>';
 }
 const FINISHED_SCORE=new Set(['FT','AET','PEN']);
 const VOID_SCORE=new Set(['CANC','ABD','AWD','WO']);
 const COMPLETED_HALF=new Set(['HT','2H','ET','BT','P',...FINISHED_SCORE]);
 const validPair=pair=>pair.every(n=>Number.isInteger(n)&&n>=0);
 function regulationScore(f){
  const l=f.live||{},r=f.result||{};
  if(FINISHED_SCORE.has(l.status)){
   const full=[l.fulltime?.home,l.fulltime?.away],goals=[l.goals?.home,l.goals?.away];
   if(validPair(full))return full;
   if(l.status==='FT'&&validPair(goals))return goals;
  }
  const saved=[r.home_ft,r.away_ft];
  return FINISHED_SCORE.has(r.status)&&validPair(saved)?saved:null;
 }
 function halftimeScore(m,f){
  const l=f.live||{},r=f.result||{};
  const half=root.ArabLive?.firstHalf?.(m);
  if(half?.status==='complete'&&typeof half.score==='string'&&/^\d+[–-]\d+$/.test(half.score))
   return half.score.split(/[–-]/).map(Number);
  const live=[l.halftime?.home,l.halftime?.away],saved=[r.home_ht,r.away_ht];
  if(COMPLETED_HALF.has(l.status)&&validPair(live))return live;
  return FINISHED_SCORE.has(r.status)&&validPair(saved)?saved:null;
 }
 function lineSettlement(value,line){
  const lower=Math.floor(line*2)/2,upper=Math.ceil(line*2)/2;
  if(value>upper)return 'won';
  if(value<lower)return 'lost';
  if(lower===upper)return 'void';
  return value===lower?'half_lost':value===upper?'half_won':'unverifiable';
 }
 function triadSettlement(m,spec){
  if(!m||!spec||!coreMarket(spec))return 'unverifiable';
  const f=root.ArabLive?.fixture?.(m)||m.fixture||{},l=f.live||{},r=f.result||{};
  const ft=regulationScore(f),status=ft?'FT':l.status||r.status||f.status_short;
  if(VOID_SCORE.has(status))return 'void';
  const {kind,period,side,line,extra}=spec;
  const ht=halftimeScore(m,f);
  if(kind==='halves_total'&&line===.5&&extra===.5&&COMPLETED_HALF.has(status)&&ht?.[0]===0&&ht[1]===0)return 'lost';
  if(!FINISHED_SCORE.has(status)){
   // Live, already decided by the current score: goals only grow, so an
   // Over/GG threshold reached is VINTA and an Under/GG-No already broken
   // is PERSA before the period ends. Undecided stays pending; a VAR
   // correction flips the badge back on the next live refresh.
   const liveGoals=[l.goals?.home,l.goals?.away];
   const cur=validPair(liveGoals)?liveGoals:null;
   const firstHalfDone=COMPLETED_HALF.has(status);
   const htCur=ht||(!firstHalfDone?cur:null);
   const shCur=firstHalfDone&&cur&&ht&&cur.every((n,i)=>n>=ht[i])?cur.map((n,i)=>n-ht[i]):null;
   const goalsNow=period==='ht'?htCur:period==='sh'?shCur:cur;
   const tot=p=>p[0]+p[1], bothNow=p=>p[0]>0&&p[1]>0;
   if(kind==='total'&&goalsNow&&Number.isFinite(line)){
    if(side==='over'&&tot(goalsNow)>line)return 'won';
    if(side==='under'&&tot(goalsNow)>line)return 'lost';
   }
   if(kind==='btts'&&goalsNow&&bothNow(goalsNow))return side==='yes'?'won':'lost';
   if(kind==='halves_total'&&htCur){
    if(firstHalfDone&&!(tot(htCur)>line))return 'lost';
    if(tot(htCur)>line&&shCur&&tot(shCur)>extra)return 'won';
   }
   if(kind==='pt_ft_total'&&htCur){
    if(firstHalfDone&&!(tot(htCur)>line))return 'lost';
    if(cur&&tot(htCur)>line&&tot(cur)>extra)return 'won';
   }
   if(kind==='pt_btts_ft_total'&&htCur){
    if(firstHalfDone&&!bothNow(htCur))return 'lost';
    if(cur&&bothNow(htCur)&&tot(cur)>line)return 'won';
   }
   if(kind==='both_halves'&&htCur){
    if(firstHalfDone&&!bothNow(htCur))return 'lost';
    if(bothNow(htCur)&&shCur&&bothNow(shCur))return 'won';
   }
   if(period!=='ht'||!COMPLETED_HALF.has(status))return 'pending';
  }
  const half=ht&&(!ft||ht.every((n,i)=>n<=ft[i]))?ht:null;
  const second=half&&ft?ft.map((n,i)=>n-half[i]):null;
  const goals=period==='ht'?half:period==='sh'?second:ft;
  if(!goals||isJoint(spec)&&!half)return 'unverifiable';
  const total=([home,away])=>home+away;
  const both=([home,away])=>home>0&&away>0;
  const decision=value=>value?'won':'lost';
  const [home,away]=goals;
  const result=home>away?'1':away>home?'2':'x';
  switch(kind){
   case 'halves_total': return decision(total(half)>line&&total(second)>extra);
   case 'pt_ft_total': return decision(total(half)>line&&total(ft)>extra);
   case 'pt_btts_ft_total': return decision(both(half)&&total(ft)>line);
   case 'both_halves': return decision(both(half)&&both(second));
   case 'total': return decision(side==='over'?total(goals)>line:total(goals)<line);
   case 'asian_total': return side==='over'?lineSettlement(total(goals),line):lineSettlement(-total(goals),-line);
   case 'handicap': return lineSettlement(side==='home'?home-away:away-home,-line);
   case 'btts': return decision(both(goals)===(side==='yes'));
   case 'result': return decision(side===result);
   case 'dnb': return result==='x'?'void':decision(side===result);
   default: return 'unverifiable';
  }
 }
 function triadOutcome(m,p){
  const outcome=triadSettlement(m,p?.source?.spec);
  return outcome==='won'?true:outcome==='lost'?false:null;
 }
 const TRIAD_RESULT={
  won:['✓ VINTA','Proposta vinta'],lost:['✕ PERSA','Proposta persa'],
  void:['RIMBORSATA','Proposta rimborsata'],half_won:['MEZZA VINCITA','Metà vinta, metà rimborsata'],
  half_lost:['MEZZA PERDITA','Metà persa, metà rimborsata'],
  unverifiable:['Non verificabile','Esito non verificabile'],pending:['Esito in attesa','Esito in attesa'],
 };
 function triadOutcomeBadge(m,spec,pending=false){
  const outcome=triadSettlement(m,spec);
  if(outcome==='pending'&&!pending&&Date.parse(m?.fixture?.kickoff)>Date.now())return '';
  const [label,accessible]=TRIAD_RESULT[outcome];
  if(outcome==='pending'||outcome==='unverifiable')
   return '<small class="mx-outcome-pending" role="status" data-outcome="'+outcome+'">'+label+'</small>';
  return '<span class="mx-triad-outcome mx-triad-'+outcome+'" role="status" data-outcome="'+outcome+
   '" aria-label="'+accessible+'">'+label+'</span>';
 }
 function triadOutcomeSlot(match,spec,pending=false){
  if(!spec)return '';
  return '<span class="mx-triad-result" data-mx-triad-result="'+esc(JSON.stringify(spec))+'"'+
   (pending?' data-mx-triad-pending':'')+'>'+triadOutcomeBadge(match,spec,pending)+'</span>';
 }
 const triadDateFormat=new Intl.DateTimeFormat('it-IT',{timeZone:'Europe/Rome',
  day:'2-digit',month:'2-digit',year:'numeric',hour:'2-digit',minute:'2-digit'});
 function triadTime(value){
  const at=Date.parse(value);
  return Number.isFinite(at)?'<time datetime="'+esc(value)+'">'+triadDateFormat.format(at)+'</time>':'';
 }
 function triadMarketSpec(selection){
  if(typeof selection?.market_id!=='string')return null;
  try{return JSON.parse(selection?.market_id);}catch{return null;}
 }
 function proposalLabel(label,spec){
  return qualifications?.proposalLabel(label,spec)??label;
 }
 function triadHistoryPanel(match,role,inline=false){
  const versions=match?._gold_triad_history?.[role];
  if(!Array.isArray(versions)||!versions.length)return '';
  const items=versions.slice().reverse().map(version=>{
   const spec=triadMarketSpec(version);
   const time=triadTime(version.captured_at);
   if(!spec||!time||!version.label)return '';
   const price=Number.isFinite(version.odd)&&version.odd>1?'Quota '+num(version.odd,2):
    Number.isFinite(version.model_fair_odd)&&version.model_fair_odd>1?
     'Quota equa V7 '+num(version.model_fair_odd,2):'Quota non disponibile';
   return '<li class="mx-triad-version">'+time+'<strong>'+esc(proposalLabel(version.label,spec))+'</strong>'+
    '<small>'+(version.study_only?'Studio · ':'')+price+'</small>'+triadOutcomeSlot(match,spec,true)+'</li>';
  }).join('');
  if(inline)return items?'<section class="mx-triad-history"><strong>Precedenti</strong><ol class="mx-triad-versions">'+items+'</ol></section>':'';
  return items?'<details class="mx-triad-history" data-mx-triad-history="'+role+'"><summary>'+
   (versions.length===1?'Vedi precedente':'Vedi precedenti')+'</summary>'+
   '<ol class="mx-triad-versions">'+items+'</ol></details>':'';
 }
 function withdrawnSelection(pick,view,match){
  const record=view.v7?.markets?.[pick?.market_id];
  if(!record||!pick||pick.tier==='NO_BET'||record.odd!==pick.odd||
     record.source_market_id!==pick.source_market_id||rowsOf(match||{}).some(r=>r.id===pick.source_market_id))return null;
  return {...pick,label:record.label,captured_at:view.v7.captured_at,rates:view.v7.rates,
   statistics:view.v7.statistics,selected_margin_pct:record.features?.margin_pct,
   selected_market_fair_pct:Number.isFinite(record.fair)?100*record.fair:null};
 }
 function frozenRow(slot){
  const spec=triadMarketSpec(slot);
  if(!spec||!slot?.label||!Number.isFinite(slot.odd)||slot.odd<=1)return null;
  const horizon=slot.horizon||({ft:'FT',ht:'PT',sh:'ST'})[spec.period];
  const horizonLabel=slot.horizon_label||({FT:"[FINALE 90']",PT:'[1° TEMPO]',ST:'[2° TEMPO]','PT+ST':'[COMBO 1°T+2°T]'})[horizon];
  return {frozen:true,signal:{...slot,horizon_label:horizonLabel||'—',badge:slot.badge||BADGES[slot.tier?.toLowerCase()]},
   source:{spec,selected_market_fair_pct:slot.selected_market_fair_pct},
   record:{...slot,calibrated:Number.isFinite(slot.probability_pct)?slot.probability_pct/100:slot.probability,
    features:{margin_pct:slot.selected_margin_pct}}};
 }

 const simulatorStates=new Map(),triadExplorations=new Map();
 const SIM_ROLE_BANDS={most_probable:[1.45,2.10],recommended_alternative:[1.85,3.50],high_odds_shot:[3.00,Infinity]};
 const SIM_COMBO_LABELS={
  halves_total:'Over 0,5 PT + Over 0,5 ST',
  pt_ft_total:'Over 1,5 PT + Over 2,5 FT',
  pt_btts_ft_total:'GG PT + Over 2,5 FT',
  both_halves:'GG PT + GG ST'
 };
 const SIM_ALLOWED_KINDS=new Set(['result','total','btts','halves_total','pt_ft_total','pt_btts_ft_total','both_halves']);
 const simId=match=>String(match?.fixture?.fixture_id??'');
 function simulatorState(match){
  const id=simId(match);
  if(!simulatorStates.has(id))simulatorStates.set(id,{open:false,view:'curve',horizon:'ft',index:0,marketId:null,focusRole:null});
  return simulatorStates.get(id);
 }
 function explorationFor(match){
  const id=simId(match);
  if(!triadExplorations.has(id))triadExplorations.set(id,{});
  return triadExplorations.get(id);
 }
 function equalMarketSpec(a,b){
  return !!a&&!!b&&['kind','period','side','line','extra'].every(key=>(a[key]??null)===(b[key]??null));
 }
 function parsedMarketSpec(key,record,source){
  if(source?.spec)return source.spec;
  if(record?.spec)return record.spec;
  if(typeof key==='string'&&key.startsWith('{'))try{return JSON.parse(key)}catch(_){}
  return null;
 }
 function marketLabel(spec,record,source){
  if(SIM_COMBO_LABELS[spec?.kind])return SIM_COMBO_LABELS[spec.kind];
  if(typeof record?.label==='string'&&record.label)return record.label;
  if(typeof source?.label==='string'&&source.label)return source.label;
  const period={ft:'FT',ht:'PT',sh:'ST'}[spec?.period]||'';
  if(spec?.kind==='total'||spec?.kind==='asian_total')return 'Over '+num(spec.line,1)+' '+period;
  if(spec?.kind==='btts'&&spec.side==='yes')return 'GG '+period;
  if(spec?.kind==='result')return (spec.side==='x'?'X':String(spec.side||'').toUpperCase())+' FT';
  return spec?.kind||'Mercato V7';
 }
 function simulatorMarkets(match,view=publishedView(match)){
  const v7=view?.v7;
  if(!v7||!v7.markets||typeof v7.markets!=='object')return [];
  const sources=rowsOf(match),byId=new Map(sources.map(row=>[String(row.id),row]));
  const entries=Object.entries(v7.markets).map(([id,record])=>{
   const sourceId=String(record?.source_market_id??id);
   let source=byId.get(sourceId)||byId.get(String(id));
   let spec=parsedMarketSpec(id,record,source);
   if(!source&&spec)source=sources.find(row=>equalMarketSpec(row.spec,spec))||null;
   if(!spec)spec=source?.spec||null;
   if(!spec||!record||typeof record!=='object')return null;
   const calibrated=Number.isFinite(record.calibrated)?record.calibrated:
    Number.isFinite(record.probability)?record.probability:null;
   const fairPct=Number.isFinite(source?.selected_market_fair_pct)?source.selected_market_fair_pct:
    Number.isFinite(record.selected_market_fair_pct)?record.selected_market_fair_pct:
    Number.isFinite(record.fair)&&record.fair>=0&&record.fair<=1?record.fair*100:null;
   const recordOdd=Number.isFinite(record.odd)&&record.odd>1?record.odd:null;
   const sourceOdd=Number.isFinite(source?.odd)&&source.odd>1&&(priced(source)||source.quote_executable===true)?source.odd:null;
   const odd=recordOdd??sourceOdd;
   const modelFairOdd=Number.isFinite(record.model_fair_odd)&&record.model_fair_odd>1?record.model_fair_odd:
    Number.isFinite(source?.model_fair_odd)&&source.model_fair_odd>1?source.model_fair_odd:
    Number.isFinite(source?.fair_odd)&&source.fair_odd>1?source.fair_odd:null;
   const marginPct=Number.isFinite(source?.selected_margin_pct)?source.selected_margin_pct:
    Number.isFinite(record.selected_margin_pct)?record.selected_margin_pct:
    Number.isFinite(record.features?.margin_pct)?record.features.margin_pct:null;
   return {id:String(id),sourceId,spec,record,source,label:marketLabel(spec,record,source),probability:calibrated,
    fairPct,odd,modelFairOdd,marginPct,quoteStatus:source?.quote_status||record.quote_state||null};
  }).filter(Boolean);
  for(const pick of Object.values(view.triad||{})){
   if(!pick)continue;
   const signal=pick.signal,record=pick.record,source=pick.source;
   if(findSimulatorMarket(entries,signal?.market_id,signal?.source_market_id))continue;
   const spec=source?.spec||record?.spec||null;
   if(!spec||!record)continue;
   entries.push({id:String(signal?.market_id||signal?.source_market_id||''),sourceId:String(signal?.source_market_id||source?.id||''),
    spec,record,source,label:marketLabel(spec,record,source),probability:record.calibrated,
    fairPct:source?.selected_market_fair_pct??record.selected_market_fair_pct??(Number.isFinite(record.fair)?record.fair*100:null),
    odd:record.odd??source?.odd??null,modelFairOdd:record.model_fair_odd??source?.model_fair_odd??source?.fair_odd??null,
    marginPct:source?.selected_margin_pct??record.selected_margin_pct??record.features?.margin_pct??null,quoteStatus:source?.quote_status||record.quote_state||null});
  }
  return entries;
 }
 function findSimulatorMarket(markets,marketId,sourceId){
  if(!marketId&&!sourceId)return null;
  return markets.find(item=>item.id===String(marketId)||item.sourceId===String(sourceId)||
   (item.id===String(sourceId)))||null;
 }
 function simHorizon(period){
  return period==='ht'?'pt':period==='sh'?'st':'ft';
 }
 function simulatorViewFor(entry){
  if(!entry)return 'curve';
  if(SIM_COMBO_LABELS[entry.spec.kind])return 'combo';
  return entry.spec.kind==='result'||entry.spec.kind==='btts'?'result':'curve';
 }
 function simulatorItems(match,view,markets,horizon='ft'){
  const title=(name,period,line)=>markets.find(item=>{
   const spec=item.spec;
   return (spec.kind==='total'||spec.kind==='asian_total')&&spec.period===period&&spec.side==='over'&&spec.line===line;
  })||null;
  if(view==='curve'){
   const period=horizon==='pt'?'ht':horizon==='st'?'sh':'ft';
   const lines=period==='ft'?[.5,1.5,2.5,3.5,4.5]:[.5,1.5,2.5];
   return lines.map(line=>{
    const spec={kind:'total',period,side:'over',line},found=title('',period,line),label='Over '+num(line,1)+' '+({ft:'FT',ht:'PT',sh:'ST'}[period]);
    return found?{...found,label}:{id:null,sourceId:null,spec,label,probability:null,fairPct:null,odd:null,modelFairOdd:null,marginPct:null,record:{},source:null};
   });
  }
  if(view==='result'){
   const specs=[
    {kind:'result',period:'ft',side:'1',label:'1 FT'},
    {kind:'result',period:'ft',side:'x',label:'X FT'},
    {kind:'result',period:'ft',side:'2',label:'2 FT'},
    {kind:'btts',period:'ft',side:'yes',label:'GG FT'},
    {kind:'btts',period:'ht',side:'yes',label:'GG PT'},
    {kind:'btts',period:'sh',side:'yes',label:'GG ST'}
   ];
   return specs.map(spec=>{
    const found=markets.find(item=>equalMarketSpec(item.spec,spec));
    return found?{...found,label:spec.label}:{id:null,sourceId:null,spec,label:spec.label,probability:null,fairPct:null,odd:null,modelFairOdd:null,marginPct:null,record:{},source:null};
   });
  }
  return Object.entries(SIM_COMBO_LABELS).map(([kind,label])=>{
   const found=markets.find(item=>item.spec.kind===kind);
   return found?{...found,label}:{id:null,sourceId:null,spec:{kind,period:'ft'},label,probability:null,fairPct:null,odd:null,modelFairOdd:null,marginPct:null,record:{},source:null};
  });
 }
 function entryRole(match,view,entry){
  if(!entry)return null;
  for(const [role,pick] of Object.entries(view?.triad||{})){
   if(pick&&(pick.signal?.market_id===entry.id||pick.signal?.source_market_id===entry.sourceId))return role;
  }
  const explored=explorationFor(match);
  for(const [role,id] of Object.entries(explored))if(id&&(id===entry.id||id===entry.sourceId))return role;
  return simulatorState(match).focusRole||null;
 }
 function selectedCardMarket(match,view,markets){
  const state=simulatorState(match);
  const selected=findSimulatorMarket(markets,state.marketId,null);
  if(selected)return selected;
  for(const [role,id] of Object.entries(explorationFor(match))){
   const manual=findSimulatorMarket(markets,id,null);
   if(manual)return manual;
  }
  const official=view?.triad?.most_probable;
  return official?findSimulatorMarket(markets,official.signal?.market_id,official.signal?.source_market_id):null;
 }
 function leadingProbability(view,match,selected=null){
  const entry=selected||(match?selectedCardMarket(match,view,simulatorMarkets(match,view)):null);
  const probability=Number.isFinite(entry?.probability)?entry.probability:view?.triad?.most_probable?.record?.calibrated;
  if(!Number.isFinite(probability)||probability<0||probability>1)return '';
  return '<div class="ck-prob" data-mx-probability aria-label="Probabilità V7 del mercato selezionato"><span>PROBABILITÀ</span>'+
   '<meter min="0" max="1" value="'+probability+'">'+pct(100*probability)+'</meter><strong>P '+pct(100*probability)+'</strong></div>';
 }
 function updateLeadingProbability(card,match,view,entry){
  const markup=leadingProbability(view,match,entry),current=card?.querySelector('.ck-prob');
  if(current&&markup)current.outerHTML=markup;
  else if(current&&!markup)current.remove();
  else if(!current&&markup)card?.querySelector('header')?.insertAdjacentHTML('beforeend',markup);
 }
 function rolePrice(entry){
  return Number.isFinite(entry?.odd)&&entry.odd>1?entry.odd:
   Number.isFinite(entry?.modelFairOdd)&&entry.modelFairOdd>1?entry.modelFairOdd:null;
 }
 function alternativesForRole(match,view,role,limit=4){
  if(!match)return [];
  const band=SIM_ROLE_BANDS[role];
  if(!band)return [];
  const markets=simulatorMarkets(match,view),seen=new Set();
  const priorities=view?.v7?.decision_paths?.priority_markets;
  const policy=Array.isArray(priorities);
  const contract=entry=>entry.record?.price_upgrade_control_market||entry.id;
  for(const pick of Object.values(view?.triad||{})){
   if(pick?.signal?.market_id)seen.add(String(pick.signal.market_id));
   if(pick?.signal?.source_market_id)seen.add(String(pick.signal.source_market_id));
  }
  for(const pick of Object.values(view?.v7?.triad||{})){
   if(pick?.market_id)seen.add(String(pick.market_id));
   if(pick?.source_market_id)seen.add(String(pick.source_market_id));
  }
  for(const pick of Object.values(view?.v7?.triad_commitments||{})){
   if(pick?.market_id)seen.add(String(pick.market_id));
   if(pick?.source_market_id)seen.add(String(pick.source_market_id));
  }
  return markets.filter(entry=>{
   if(!entry.source||!SIM_ALLOWED_KINDS.has(entry.spec.kind)||!Number.isFinite(entry.probability)||entry.probability<=0||entry.probability>1)return false;
   if(seen.has(entry.id)||seen.has(entry.sourceId))return false;
   const price=policy?entry.odd:rolePrice(entry);
   if(policy&&(!priorities.includes(contract(entry))||entry.source.quote_executable!==true||
       (entry.spec.kind==='result'&&(price<3||price>5))))return false;
   if(policy&&role==='high_odds_shot'&&entry.spec.period==='ht'&&
       (entry.spec.kind==='btts'&&price>6.5||entry.spec.kind==='total'&&entry.spec.line===2.5&&price>7.5))return false;
   const max=policy&&role==='most_probable'?2.15:band[1];
   return Number.isFinite(price)&&price>=band[0]&&price<=max;
  }).sort((a,b)=>(policy?priorities.indexOf(contract(a))-priorities.indexOf(contract(b)):0)||
   (rolePrice(a)-rolePrice(b))||a.label.localeCompare(b.label)).slice(0,limit);
 }
 function ownMarketTier(entry){
  const tier=entry?.record?.selected_qualification?.tier||entry?.record?.tier;
  return ['PLATINUM','GOLD','BLU'].includes(tier)?tier:'BLU';
 }
 function manualPick(entry){
  if(!entry||!entry.source||!Number.isFinite(entry.probability))return null;
  const period=entry.spec.period, horizon=period==='ht'?'PT':period==='sh'?'ST':entry.spec.kind.startsWith('pt_')||entry.spec.kind==='halves_total'||entry.spec.kind==='both_halves'?'PT+ST':'FT';
  const horizonLabel=({FT:"[FINALE 90']",PT:'[1° TEMPO]',ST:'[2° TEMPO]','PT+ST':'[COMBO 1°T+2°T]'})[horizon]||'[FINALE 90\']';
  const tier=ownMarketTier(entry);
  const record={...entry.record,label:entry.label,calibrated:entry.probability,odd:entry.odd,model_fair_odd:entry.modelFairOdd,
   features:{...(entry.record.features||{}),margin_pct:entry.marginPct}};
  const source={...entry.source,spec:entry.spec,selected_market_fair_pct:entry.fairPct};
  const signal={market_id:entry.id,source_market_id:entry.sourceId,odd:entry.odd,probability:entry.probability,
   tier,badge:BADGES[tier.toLowerCase()],horizon,horizon_label:horizonLabel,quote_state:entry.odd?'stable':'model_estimate',
   study_only:true};
  return {record,source,signal,reasons:[],manual:true};
 }
 function alternativeChips(match,view,role,official){
  const fid=simId(match),selectedId=explorationFor(match)[role]||null;
  const officialMarketId=official?.signal?.market_id||official?.record?.market_id||null;
  const officialSourceId=official?.signal?.source_market_id||official?.source?.id||null;
  const officialLabel=official?marketLabel(official.source?.spec||official.record?.spec||{},official.record,official.source):
   view?.v7?.triad?.[role]?.tier==='NO_BET'?'NO BET ufficiale':'Proposta V7 assente';
  const prices=official?'<button type="button" class="mx-alt-chip mx-alt-official'+(!selectedId?' is-selected':'')+'" data-mx-triad-official="'+role+
   '" data-market-id="'+esc(officialMarketId||'')+'" data-source-id="'+esc(officialSourceId||'')+'" aria-pressed="'+(!selectedId)+'">★ V7 · '+esc(officialLabel)+
   ' · '+num(official.record?.odd??official.signal?.odd,2)+'</button>':'';
  const alternatives=alternativesForRole(match,view,role).map(entry=>{
   const ownTier=entry.record?.selected_qualification?.tier||entry.record?.tier;
   const badge=['GOLD','PLATINUM'].includes(ownTier)?' · '+ownTier:'';
   return '<button type="button" class="mx-alt-chip'+(selectedId===entry.id?' is-selected':'')+'" data-mx-triad-alternative="'+role+
    '" data-market-id="'+esc(entry.id)+'" aria-pressed="'+(selectedId===entry.id)+'">'+esc(entry.label)+
    ' · '+num(entry.odd??entry.modelFairOdd,2)+esc(badge)+'</button>';
  }).join('');
  if(!prices&&!alternatives)return '';
  return '<div class="mx-alternative-row" data-mx-alternatives="'+role+'" data-fixture="'+esc(fid)+'"><small>Esplora alternative in fascia</small><div class="mx-alternative-chips">'+
   prices+alternatives+(selectedId?'<button type="button" class="mx-alt-reset" data-mx-triad-official="'+role+'" data-market-id="'+esc(officialMarketId||'')+
    '" data-source-id="'+esc(officialSourceId||'')+'" aria-label="Ripristina la selezione ufficiale V7">↺ Ripristina V7</button>':'')+
   '</div></div>';
 }
 function simulatorHorizonLambda(v7,horizon){
  const period={ft:'ft',pt:'pt',st:'st'}[horizon]||'ft';
  return v7?.goal_structure?.periods?.[period]?.lambda_total??v7?.goal_structure?.['lambda_'+period]??null;
 }
 function simulatorLambdaText(v7,entry,view){
  const pt=simulatorHorizonLambda(v7,'pt'),st=simulatorHorizonLambda(v7,'st'),ft=simulatorHorizonLambda(v7,'ft');
  if(view==='combo')return 'λ PT '+num(pt,2)+' · λ ST '+num(st,2);
  if(view==='curve'){
   const horizon=simHorizon(entry?.spec?.period||'ft'),value=simulatorHorizonLambda(v7,horizon);
   return 'λ '+({ft:'FT',pt:'PT',st:'ST'}[horizon]||'FT')+' '+num(value,2);
  }
  const horizon=entry?.spec?.kind==='btts'?simHorizon(entry.spec.period):'ft';
  return 'λ '+({ft:'FT',pt:'PT',st:'ST'}[horizon]||'FT')+' '+num(simulatorHorizonLambda(v7,horizon),2)+' · PT '+num(pt,2)+' · ST '+num(st,2);
 }
 function simulatorKpis(v7,entry,view,role){
  const probability=entry?.probability,fair=entry?.fairPct,odd=entry?.odd,equitable=entry?.modelFairOdd;
  const spec=entry?.spec??null;
  const pricedOdd=entry?.record?.quote_state==='model_estimate'||entry?.source?.quote_executable===false?null:odd;
  const gap=qualifications.marketGap(role||'most_probable',probability,fair,pricedOdd,spec);
  const quote=(Number.isFinite(odd)?num(odd,2):'—')+' / '+(Number.isFinite(equitable)?num(equitable,2):'—');
  return '<div class="mx-sim-kpis" data-mx-sim-kpis>'+
   '<div><small>Linea attiva</small><strong data-kpi="line">'+esc(entry?.label||'—')+'</strong></div>'+
   '<div><small>P V7</small><strong data-kpi="probability">'+pct(Number.isFinite(probability)?100*probability:null)+'</strong></div>'+
   '<div><small>P fair</small><strong data-kpi="fair">'+pct(fair)+'</strong></div>'+
   '<div><small>Quota osservata / quota equa V7</small><strong data-kpi="odds">'+esc(quote)+'</strong></div>'+
   '<div><small>λ frazione</small><strong data-kpi="lambda">'+esc(simulatorLambdaText(v7,entry,view))+'</strong></div>'+
   '<div><small>Prezzo bookmaker</small>'+qualifications.priceMetrics(probability,pricedOdd,pricedOdd==null?null:entry?.marginPct,spec)+'</div>'+
   '<div><small>Confronto</small><strong data-kpi="gap">'+gap+'</strong></div></div>';
 }
 function pointY(value,top,height){return Number.isFinite(value)?top+height*(1-Math.max(0,Math.min(100,value))/100):top+height;}
 function simSvg(items,view,index){
  const W=Math.max(320,Math.min(760,(typeof root.innerWidth==='number'?root.innerWidth:760)-64));
  const H=278,left=48,right=12,top=18,bottom=222,plotW=W-left-right,plotH=bottom-top;
  const xAt=i=>items.length===1?left+plotW/2:left+i*plotW/(items.length-1);
  const yAt=p=>pointY(Number.isFinite(p)?p*100:null,top,plotH);
  const selectedX=view==='curve'?xAt(Math.min(index,items.length-1)):left+(Math.min(index,items.length-1)+.5)*plotW/items.length;
  const grid=[0,20,40,60,80,100].map(v=>'<g class="mx-sim-grid"><line x1="'+left+'" x2="'+(W-right)+'" y1="'+yAt(v/100)+'" y2="'+yAt(v/100)+'"></line><text x="'+(left-8)+'" y="'+(yAt(v/100)+4)+'" text-anchor="end">'+v+'%</text></g>').join('');
  const xlabels=items.map((item,i)=>{
   let parts=item.spec?.line!=null?[num(item.spec.line,1)]:[item.label];
   if(view==='combo')parts=item.label.split(' + ').map(part=>part.replace(/^Over /,'O'));
   return '<text class="mx-sim-xlabel" x="'+xAt(i)+'" y="'+(bottom+24)+'" text-anchor="middle">'+
    parts.map((part,j)=>'<tspan x="'+xAt(i)+'" dy="'+(j?'13':'0')+'">'+esc((view==='combo'&&j?'+ ':'')+part)+'</tspan>').join('')+'</text>';
  }).join('');
  const cursor='<line class="mx-sim-cursor" x1="'+selectedX+'" x2="'+selectedX+'" y1="'+top+'" y2="'+bottom+'"></line>';
  if(view==='curve'){
   const seriesPath=valueOf=>{
    let path='',started=false;
    items.forEach((item,i)=>{
     const value=valueOf(item);
     if(!Number.isFinite(value)){started=false;return;}
     path+=(started?' L ':' M ')+xAt(i)+' '+yAt(value);started=true;
    });
    return path.trim();
   };
   const areaPath=valueOf=>{
    let paths=[],segment=[];
    const close=()=>{if(segment.length>1)paths.push('M '+xAt(segment[0].i)+' '+yAt(segment[0].v)+' '+segment.slice(1).map(point=>'L '+xAt(point.i)+' '+yAt(point.v)).join(' ')+' L '+xAt(segment[segment.length-1].i)+' '+bottom+' L '+xAt(segment[0].i)+' '+bottom+' Z');segment=[];};
    items.forEach((item,i)=>{const v=valueOf(item);if(Number.isFinite(v))segment.push({i,v});else close();});close();return paths.join(' ');
   };
   const ppath=seriesPath(item=>Number.isFinite(item.probability)?item.probability:null);
   const fpath=seriesPath(item=>Number.isFinite(item.fairPct)?item.fairPct/100:null);
   const area=areaPath(item=>Number.isFinite(item.probability)?item.probability:null);
   const points=items.map((item,i)=>{
    const x=xAt(i),active=i===index,hasV=Number.isFinite(item.probability),hasF=Number.isFinite(item.fairPct);
    return '<g class="mx-sim-node'+(active?' is-active':'')+'" data-index="'+i+'"'+(item.id?' data-market-id="'+esc(item.id)+'" data-mx-sim-market role="button" tabindex="0"':'')+
     ' aria-label="'+esc(item.label)+' · P V7 '+pct(hasV?100*item.probability:null)+' · P fair '+pct(item.fairPct)+'">'+
     (hasV?'<circle class="mx-sim-v7-point" cx="'+(x-4)+'" cy="'+yAt(item.probability)+'" r="'+(active?6:4)+'"><title>'+esc(item.label)+' · P V7 '+pct(100*item.probability)+'</title></circle>':'')+
     (hasF?'<circle class="mx-sim-fair-point" cx="'+(x+4)+'" cy="'+yAt(item.fairPct/100)+'" r="'+(active?5:3.5)+'"><title>'+esc(item.label)+' · P fair '+pct(item.fairPct)+'</title></circle>':'')+
     (!hasF?'<text class="mx-sim-missing" x="'+x+'" y="'+(bottom-3)+'" text-anchor="middle">—</text>':'')+'</g>';
   }).join('');
   return '<svg class="mx-sim-svg" viewBox="0 0 '+W+' '+H+'" role="img" aria-label="Curve probabilità V7 e P fair di Mercato">'+
    '<defs><linearGradient id="mx-sim-area" x1="0" x2="0" y1="0" y2="1"><stop offset="0%" stop-color="#38BDF8" stop-opacity=".28"></stop><stop offset="100%" stop-color="#38BDF8" stop-opacity=".015"></stop></linearGradient></defs>'+
    grid+cursor+(area?'<path class="mx-sim-area" d="'+area+'"></path>':'')+
    (ppath?'<path class="mx-sim-v7-line" d="'+ppath+'"></path>':'')+(fpath?'<path class="mx-sim-fair-line" d="'+fpath+'"></path>':'')+
    points+xlabels+'<text class="mx-sim-axis-title" x="14" y="'+(top+plotH/2)+'" transform="rotate(-90 14 '+(top+plotH/2)+')">Probabilità</text></svg>';
  }
  const groupW=plotW/items.length,barW=Math.min(24,groupW*.22);
  const bars=items.map((item,i)=>{
   const center=left+groupW*(i+.5),active=i===index,prob=item.probability,fair=Number.isFinite(item.fairPct)?item.fairPct/100:null;
   const yv=yAt(prob),yf=yAt(fair),base=bottom;
   return '<g class="mx-sim-node'+(active?' is-active':'')+'" data-index="'+i+'"'+(item.id?' data-market-id="'+esc(item.id)+'" data-mx-sim-market role="button" tabindex="0"':'')+
    ' aria-label="'+esc(item.label)+' · P V7 '+pct(Number.isFinite(prob)?prob*100:null)+' · P fair '+pct(item.fairPct)+'">'+
    (Number.isFinite(prob)?'<rect class="mx-sim-v7-bar" x="'+(center-barW-2)+'" y="'+yv+'" width="'+barW+'" height="'+(base-yv)+'" rx="3"><title>'+esc(item.label)+' · P V7 '+pct(prob*100)+'</title></rect>':'')+
    (Number.isFinite(fair)?'<rect class="mx-sim-fair-bar" x="'+(center+2)+'" y="'+yf+'" width="'+barW+'" height="'+(base-yf)+'" rx="3"><title>'+esc(item.label)+' · P fair '+pct(item.fairPct)+'</title></rect>':'<text class="mx-sim-missing" x="'+center+'" y="'+(bottom-3)+'" text-anchor="middle">—</text>')+
    '<text class="mx-sim-xlabel" x="'+center+'" y="'+(bottom+24)+'" text-anchor="middle">'+esc(item.label)+'</text></g>';
  }).join('');
  return '<svg class="mx-sim-svg" viewBox="0 0 '+W+' '+H+'" role="img" aria-label="Confronto probabilità V7 e P fair di Mercato">'+grid+cursor+bars+
   '<text class="mx-sim-axis-title" x="14" y="'+(top+plotH/2)+'" transform="rotate(-90 14 '+(top+plotH/2)+')">Probabilità</text></svg>';
 }
 function simulatorPanel(match,view){
  const v7=view?.v7,state=simulatorState(match),markets=simulatorMarkets(match,view);
  if(!state.marketId&&!state.focusRole){
   const official=view?.triad?.most_probable,entry=official?findSimulatorMarket(markets,official.signal?.market_id,official.signal?.source_market_id):null;
   if(entry){state.view=simulatorViewFor(entry);if(state.view==='curve')state.horizon=simHorizon(entry.spec.period);state.marketId=entry.id;state.focusRole='most_probable';}
  }
  const items=simulatorItems(match,state.view,markets,state.horizon);
  let index=items.findIndex(item=>item.id&&item.id===state.marketId);
  if(index<0)index=Math.max(0,Math.min(items.length-1,Number.isInteger(state.index)?state.index:0));
  state.index=index;
  const selected=items[index]||null;
  if(selected?.id)state.marketId=selected.id;
  const role=entryRole(match,view,selected);
  const tabs=[['curve','Curve Gol'],['result','1X2 & GG'],['combo','Combo PT+ST']];
  const horizons=[['ft',"FINALE 90'"],['pt','1° TEMPO'],['st','2° TEMPO']];
  return '<div class="mx-sim-panel">'+
   '<div class="mx-sim-tabs" role="tablist" aria-label="Viste del simulatore">'+tabs.map(([key,label])=>
    '<button type="button" role="tab" data-mx-sim-view="'+key+'" aria-selected="'+(state.view===key)+'">'+label+'</button>').join('')+'</div>'+
   (state.view==='curve'?'<div class="mx-sim-horizons" aria-label="Orizzonte curva">'+horizons.map(([key,label])=>
    '<button type="button" data-mx-sim-horizon="'+key+'" aria-pressed="'+(state.horizon===key)+'">'+label+'</button>').join('')+'</div>':'')+
   '<div class="mx-sim-legend"><span><i class="mx-legend-v7"></i>Probabilità V7</span><span><i class="mx-legend-fair"></i>P fair</span></div>'+
   '<div class="mx-sim-chart" data-mx-sim-chart>'+simSvg(items,state.view,index)+'</div>'+
   '<label class="mx-sim-slider-wrap"><span>Scorri mercati</span><input type="range" min="0" max="'+Math.max(0,items.length-1)+'" step="1" value="'+index+'" data-mx-sim-slider aria-label="Seleziona linea o mercato nel simulatore"></label>'+
   simulatorKpis(v7,selected,state.view,role)+'</div>';
 }
 function simulatorShell(match,view){
  if(!view?.v7)return '';
  const state=simulatorState(match);
  return '<section class="mx-sim-shell" data-mx-simulator data-fixture="'+esc(simId(match))+'">'+
   '<button type="button" class="mx-sim-toggle" data-mx-sim-toggle aria-expanded="'+state.open+'"><span>📊 Simulatore Curve &amp; Mercati</span><b>'+ (state.open?'Chiudi':'Apri')+'</b></button>'+
   '<div class="mx-sim-body" data-mx-sim-body '+(state.open?'':'hidden')+'>'+(state.open?simulatorPanel(match,view):'')+'</div></section>';
 }
 function updateSimulatorFocus(card,match,view,index,entry){
  const state=simulatorState(match),items=simulatorItems(match,state.view,simulatorMarkets(match,view),state.horizon);
  const chosen=entry||items[index]||null;
  if(Number.isInteger(index))state.index=Math.max(0,Math.min(items.length-1,index));
  state.marketId=chosen?.id||null;
  const activeIndex=items.findIndex(item=>item.id&&item.id===state.marketId);
  const useIndex=activeIndex>=0?activeIndex:state.index;
  const line=card.querySelector('.mx-sim-cursor');
  if(line){const W=Math.max(320,Math.min(760,(typeof root.innerWidth==='number'?root.innerWidth:760)-64)),left=48,right=12,plotW=W-left-right;
   const x=state.view==='curve'?(items.length===1?left+plotW/2:left+useIndex*plotW/(items.length-1)):left+(useIndex+.5)*plotW/items.length;
   line.setAttribute('x1',x);line.setAttribute('x2',x);}
  card.querySelectorAll('.mx-sim-node').forEach(node=>node.classList.toggle('is-active',Number(node.dataset.index)===useIndex));
  const current=items[useIndex]||chosen,role=entryRole(match,view,current);
  const kpis=card.querySelector('[data-mx-sim-kpis]');
  if(kpis)kpis.outerHTML=simulatorKpis(view?.v7,current,state.view,role);
  const slider=card.querySelector('[data-mx-sim-slider]');
  if(slider)slider.value=String(useIndex);
  updateLeadingProbability(card,match,view,current);
 }
 function focusSimulatorEntry(card,match,view,entry){
  if(!entry)return;
  const state=simulatorState(match),category=simulatorViewFor(entry);
  state.view=category;
  if(category==='curve')state.horizon=simHorizon(entry.spec.period);
  const items=simulatorItems(match,state.view,simulatorMarkets(match,view),state.horizon);
  const index=items.findIndex(item=>item.id===entry.id||item.sourceId===entry.sourceId);
  state.index=Math.max(0,index);
  state.marketId=entry.id;
  if(state.open){
   const body=card.querySelector('[data-mx-sim-body]');
   if(body){body.hidden=false;body.innerHTML=simulatorPanel(match,view);}
   const toggle=card.querySelector('[data-mx-sim-toggle]');
   if(toggle){toggle.setAttribute('aria-expanded','true');toggle.querySelector('b').textContent='Chiudi';}
  }
  updateLeadingProbability(card,match,view,entry);
 }
 function refreshCompactTriad(card,match,view){
  const target=card?.querySelector('.mx-compact-triad');
  if(target)target.innerHTML=triadPanel(view,true,match);
 }
 function syncTriadFromMarket(card,match,view,entry){
  if(!entry)return;
  for(const role of Object.keys(TRIAD)){
   const official=view?.triad?.[role];
   if(official&&(official.signal?.market_id===entry.id||official.signal?.source_market_id===entry.sourceId)){
    delete explorationFor(match)[role];
    simulatorState(match).focusRole=role;
    refreshCompactTriad(card,match,view);
    return role;
   }
   if(alternativesForRole(match,view,role).some(item=>item.id===entry.id)){
    explorationFor(match)[role]=entry.id;
    simulatorState(match).focusRole=role;
    refreshCompactTriad(card,match,view);
    return role;
   }
  }
  return null;
 }

 function studioReserve(match,view,role,commitment){
  const report=match?._gold_studio_reserves,reserve=report?.slots?.[role];
  if(!reserve||commitment||reserve.forecast_sha256!==view.v7?.sha256)return '';
  const now=Date.now(),kickoff=Date.parse(match.fixture?.kickoff),asOf=Date.parse(report.asOf),at=Date.parse(reserve.updated_at);
  if(!(kickoff===Date.parse(reserve.kickoff)&&at<=asOf&&asOf<=now&&now<kickoff&&
       now-at<=(kickoff-now<=10800000?3600000:21600000)))return '';
  const spec=triadMarketSpec({market_id:reserve.market});
  const gap=qualifications.marketGap(role,reserve.model_probability,100*reserve.market_probability,reserve.odd,spec);
  const row=view.v7?.markets?.[reserve.market];
  const margin=row?.odd===reserve.odd?row.features?.margin_pct:null;
  const evidence=reserve.support==='same_contract'?
   (Number.isFinite(reserve.fair_move_pp)?'P fair dalla prima osservazione completa '+signed(reserve.fair_move_pp)+' pp':
    'Movimento della P fair sulla stessa linea'):'Scenario di mercato verificato';
  const price=reserve.price_supported?'Scenario prudente sopra il pareggio':
   reserve.model_probability<=reserve.break_even?'Stima V7 sotto o al pareggio':'Margine prudente o Campo insufficiente';
  return '<aside class="mx-studio-reserve" data-studio-reserve="'+esc(role)+'"><small>Riserva Studio · sperimentale</small>'+
   '<div class="mx-triad-market"><b>'+esc(reserve.label)+'</b><strong>'+num(reserve.odd,2)+'</strong></div>'+
   '<small>'+esc(reserve.bookmaker)+' · quota rilevata '+triadTime(reserve.updated_at)+'</small>'+
   '<div class="mx-triad-meta"><span>P V7 '+v7Estimate(reserve.model_probability)+'</span>'+gap+'</div>'+
   qualifications.priceMetrics(reserve.model_probability,reserve.odd,margin,spec)+
   '<small>'+evidence+' · '+price+' · storico '+num(reserve.historical_n,0)+'</small></aside>';
 }

 function triadPriceAudit(p,signal,manual,recordedOdd){
  const source=p?.source||{},record=p?.record||{};
  const current=!manual&&!p?.frozen&&!p?.expired&&source.quote_executable===true&&Number.isFinite(source.odd)&&source.odd>1?source.odd:null;
  const displayed=current??(Number.isFinite(recordedOdd)&&recordedOdd>1?recordedOdd:record.odd);
  const ev=current!==null?(Number.isFinite(source.ev)?source.ev:Number.isFinite(signal?.ev)&&current===signal.odd?signal.ev:
   Number.isFinite(record.ev)&&current===record.odd?record.ev:null):null;
  const fair=Number.isFinite(displayed)&&displayed>1?1/displayed:null;
  const profile=['GOLD','PLATINUM'].includes(signal?.tier)?'Profilo storico accreditato: '+signal.tier:'Profilo storico: '+(signal?.tier||'non accreditato');
  const priceState=current!==null?'Quota corrente verificata':'Quota dello snapshot · aggiornamento corrente non verificabile';
  const evState=ev===null?'unknown':ev<0?'negative':'positive';
  const evLabel=ev===null?'EV al prezzo mostrato non verificabile':'EV al prezzo mostrato '+(ev>=0?'+':'')+pct(100*ev);
  return '<div class="mx-profile-price" data-ev-state="'+evState+'"><small>'+esc(profile)+' · controllo economico separato</small>'+
   '<small>'+priceState+' '+num(displayed,2)+' · '+evLabel+' · Pareggio 1/Quota '+pct(100*fair)+'</small></div>';
 }
 function triadRoleAllows(role,spec){
  if(!spec)return false;
  if(spec.kind==='total'){
   if(role==='most_probable')return spec.side==='over'&&((spec.period==='ft'&&spec.line===2.5)||(spec.period==='sh'&&spec.line===1.5));
   if(role==='recommended_alternative')return spec.side==='over'&&((spec.period==='ht'&&spec.line===1.5)||(spec.period==='ft'&&spec.line===3.5));
   if(role==='high_odds_shot')return spec.side==='over'&&((spec.period==='ht'&&spec.line===2.5)||(spec.period==='sh'&&spec.line===2.5));
  }
  if(spec.kind==='btts'){
   if(role==='most_probable')return spec.period==='ft'&&spec.side==='yes';
   if(role==='recommended_alternative')return spec.period==='sh'&&spec.side==='yes';
   if(role==='high_odds_shot')return spec.period==='ht'&&spec.side==='yes';
  }
  if(spec.kind==='result'){
   if(role==='most_probable')return spec.period==='ft'&&['1','x','2'].includes(spec.side);
   if(role==='high_odds_shot')return spec.period==='ft'&&spec.side==='2';
  }
  if(spec.kind==='halves_total')return role==='most_probable';
  if(spec.kind==='pt_ft_total')return role==='recommended_alternative';
  if(['both_halves','pt_btts_ft_total'].includes(spec.kind))return role==='high_odds_shot';
  return false;
 }
 function triadCandidateAudit(view,role,selectedId=null,summaryOnly=false){
  const markets=view?.v7?.markets||{},otherIds=Object.entries(view?.v7?.triad||{})
   .filter(([other,pick])=>other!==role&&pick?.market_id).map(([,pick])=>pick.market_id);
  const labels={prezzo_assente:'prezzo assente',paletto:'paletto',veto_scenario:'veto scenario',
   incompatibilita_slot:'incompatibilità tra slot',ranking_finale:'ranking finale'};
  const candidates=Object.entries(markets).filter(([id,row])=>{
   let spec=row?.spec;
   if(!spec){try{spec=JSON.parse(id);}catch{return false;}}
   return triadRoleAllows(role,spec);
  }).map(([id,row])=>{
   const selected=id===selectedId;let reason=null;
   if(!selected){
    const quote=row?.quote||{};
    if(!(Number.isFinite(row?.odd)&&row.odd>1)||row.quote_executable===false||quote.quote_executable===false)reason='prezzo_assente';
    else if(row.opposite_conflict_flag===true||row.choice_explanation?.mathematics_market?.ev_state==='opposite_conflict')reason='veto_scenario';
    else if([row.edge_exclusions,row.policy_exclusions,row.platinum_exclusions].some(v=>Array.isArray(v)?v.length>0:!!v))reason='paletto';
    else if(otherIds.includes(id))reason='incompatibilita_slot';
    else reason='ranking_finale';
   }
   return {id,row,selected,reason};
  });
  const comparable=candidates.filter(x=>Number.isFinite(x.row?.calibrated)&&Number.isFinite(x.row?.odd)&&x.row.odd>1&&
   x.row.quote_executable!==false&&x.row.quote?.quote_executable!==false).length;
  const counts={};for(const item of candidates)if(item.reason)counts[item.reason]=(counts[item.reason]||0)+1;
  const summary=Object.entries(counts).map(([code,n])=>n+' '+labels[code]).join(' · ');
  const header='<small>'+candidates.length+' candidate slot · '+comparable+' comparabili valutate · '+(summary||'nessun candidato scartato')+'</small>';
  const list=candidates.filter(x=>!x.selected).map(x=>'<li><b>'+esc(x.row.label||x.id)+'</b> · '+esc(labels[x.reason]||'selezionata')+'</li>').join('');
  return '<div class="mx-candidate-audit" data-v7-candidate-count="'+candidates.length+'" data-v7-comparable-count="'+comparable+'">'+
   header+(!summaryOnly&&list?'<details><summary>Motivi di scarto delle candidate</summary><ul>'+list+'</ul></details>':'')+'</div>';
 }
 const rankedPeriods={ht:'nel primo tempo',sh:'nella ripresa',ft:'in partita'};
 function rankedScenario(spec,side=spec.side){
  const period=rankedPeriods[spec.period];
  if(spec.kind==='total'&&period&&['over','under'].includes(side)&&Number.isFinite(spec.line)&&spec.line%1===.5){
   const count=side==='over'?Math.ceil(spec.line):Math.floor(spec.line);
   if(count===0)return 'nessun gol '+period;
   const goals=['','un','due','tre','quattro'][count]||String(count);
   return (side==='over'?'almeno ':'al massimo ')+goals+' gol '+period;
  }
  if(spec.kind==='btts'&&period&&['yes','no'].includes(side))
   return (side==='yes'?'entrambe le squadre a segno ':'almeno una squadra senza gol ')+period;
  if(spec.kind==='result'&&spec.period==='ft')
   return ({'1':'la vittoria della squadra di casa','2':'la vittoria degli ospiti',x:'il pareggio'})[side]||'questo esito';
  return ({halves_total:'almeno un gol in ciascun tempo',both_halves:'entrambe le squadre a segno in ciascun tempo',
   pt_ft_total:'almeno due gol nel primo tempo e almeno tre in partita',
   pt_btts_ft_total:'entrambe le squadre a segno nel primo tempo e almeno tre gol in partita'})[spec.kind]||'questo esito';
 }
 const validChance=p=>Number.isFinite(p)&&p>=0&&p<=1;
 function rankedReason(spec,origin,explanation,priced){
  const tracks=explanation?.independent_tracks||{}, field=tracks.field||{}, market=tracks.market||{};
  const target=rankedScenario(spec);
  const fieldSupports=field.state==='price'||field.state==='fair';
  const fieldLine='Le statistiche suggeriscono '+target+'.';
  if(!priced)return (fieldSupports?fieldLine+' ':'')+'La quota per questa scelta attende conferma.';
  if(origin==='CONVERGENZA_AB'){
   if(market.state==='confirmed'&&(spec.kind==='result'||(validChance(market.probability)&&market.probability<.5)))
    return 'Il mercato si orienta verso '+target+' e le statistiche sostengono questa lettura.';
   return 'Mercato e statistiche indicano '+target+'.';
  }

  // Only complementary outcomes on the same line and period can use this comparison.
  const opposite=spec.kind==='total'&&spec.line%1===.5?{over:'under',under:'over'}[spec.side]:
   spec.kind==='btts'?{yes:'no',no:'yes'}[spec.side]:null;
  if(opposite&&rankedPeriods[spec.period]&&market.state&&field.state&&field.state!=='unavailable'&&
     validChance(market.probability)&&validChance(field.probability)&&(market.probability-.5)*(field.probability-.5)<0){
   const reading=side=>spec.kind==='total'&&spec.period==='ft'&&spec.line===2.5?
    (side==='under'?'una partita da pochi gol':'una partita più aperta'):rankedScenario(spec,side);
   const marketSide=market.probability>.5?spec.side:opposite, fieldSide=field.probability>.5?spec.side:opposite;
   return 'Le quote suggeriscono '+reading(marketSide)+'. Le statistiche indicano '+reading(fieldSide)+'.';
  }
  const marketNotes={stable:'Il mercato è stabile su questa giocata.',volatile:'Le quote hanno cambiato direzione.',
   reference:'Le quote disponibili non mostrano una tendenza chiara.'};
  const marketNote=marketNotes[market.state];
  const fieldNote=field.state==='unavailable'?'I dati delle squadre sono limitati.':
   field.state==='below_fair'?(spec.kind==='result'&&explanation.field_verdict==='APERTA_EQUILIBRATA'?
    'Le statistiche vedono una gara equilibrata.':'Le statistiche danno meno peso a questo esito.'):
   fieldSupports?'Anche i dati delle squadre sostengono questa lettura.':'';
  if(market.state==='confirmed'||origin==='PREVALENZA_MERCATO'){
   const marketLine=market.state==='confirmed'?'Il mercato si orienta verso '+target+'.':'La scelta si basa sulle quote di mercato.';
   return [marketLine,fieldNote].filter(Boolean).join(' ');
  }
  if(fieldSupports||origin==='PREVALENZA_CAMPO')return [fieldLine,marketNote].filter(Boolean).join(' ');
  return [marketNote,fieldNote].filter(Boolean).join(' ')||'I segnali alla base di questa scelta non sono disponibili.';
 }
 function rankedProbability(probability,label){
  if(!validChance(probability))return '<p class="mx-choice-probability">Probabilità stimata non disponibile</p>';
  const percent=v7Estimate(probability);
  return '<div class="mx-choice-probability"><span>Probabilità stimata</span>'+
   '<meter min="0" max="1" value="'+probability+'" aria-label="Probabilità stimata per '+esc(label)+'" aria-valuetext="'+percent+'">'+percent+'</meter>'+
   '<b>'+percent+'</b></div>';
 }
  function rankedValidation(signal,record,gap){
   const arb=signal?.two_engines||record?.two_engines||{};
   const labels={market:'Validato mercato',statistics:'Validato statistiche',both:'Validato mercato + statistiche',none:'Senza validazione forte'};
   const id=arb.label_id;
   const p=signal.probability??record.calibrated;
   const note=Number.isFinite(p)&&p<.5?' · Probabilità sotto il 50%':'';
   if(gap&&id==='both')return '<div class="mx-validation"><span class="mx-validation-badge" data-validation="none">Segnali sulla quota · Stima gol da verificare'+note+'</span></div>';
   if(!Object.hasOwn(labels,id))return '';
   return '<div class="mx-validation"><span class="mx-validation-badge" data-validation="'+id+'">'+esc(labels[id]+note)+'</span>'+
    (arb.steam_confirmed?'<span class="mx-validation-badge" data-validation="steam">Steam · favorita vulnerabile</span>':'')+'</div>';
  }
  const rankedPositions=new Map();
 function rankedChoices(v){
  const roles=Object.keys(TRIAD), groups=roles.map(r=>{
   const lead=v.triad?.[r];
   return lead?.market_id?[lead]:[];
  });
  const probability=x=>x.probability??v.markets?.[x.market_id]?.calibrated;
  function conflict(x,y){
   const a=triadMarketSpec(x),b=triadMarketSpec(y);
   if(x.market_id===y.market_id)return true;
   if(!a||!b||a.period!==b.period||a.kind!==b.kind||a.side===b.side)return false;
   if(a.kind==='total')return a.side==='over'?a.line>=b.line:b.line>=a.line;
   return ['btts','result'].includes(a.kind);
  }
  roles.forEach((role,i)=>{
   for(const x of v.triad?.[role]?.alternatives||[]){
    if(!x?.market_id||groups[i].length>=3)continue;
    if(groups.every((g,j)=>g.every(y=>!conflict(x,y)&&
      (!validChance(probability(x))||!validChance(probability(y))||
       (i<j?probability(x)>=probability(y):probability(x)<=probability(y))))))groups[i].push(x);
   }
  });
  return Object.fromEntries(roles.map((r,i)=>[r,groups[i]]));
 }

 function meanValues(means={}){
  // Impossible/small-sample audit: a trimmed mean needs a real sample
  // (>=3 retained matches); a zero mean from a sample under 5, or with
  // no sample proof at all (old payload), shows as dash, never 0,00.
  const value=(x,sample)=>{if(!Number.isFinite(x)||x<0)return null;
   if(Number.isFinite(sample)&&sample<3)return null;
   if(x===0&&(!Number.isFinite(sample)||sample<5))return null;
   return x;};
  const cross=(period,side,other)=>{
   const scored=value(means?.[side]?.[period]?.trimmed_scored,
    means?.[side]?.[period]?.trimmed_sample);
   const conceded=value(means?.[other]?.[period]?.trimmed_conceded,
    means?.[other]?.[period]?.trimmed_sample);
   return scored!==null&&conceded!==null?(scored+conceded)/2:null;
  };
  return {homePt:cross('ht','home','away'),awayPt:cross('ht','away','home'),
   homeSt:cross('st','home','away'),awaySt:cross('st','away','home'),
   homeFt:cross('ft','home','away'),awayFt:cross('ft','away','home')};
 }
 function meansCoherent(means={}){
  return ['home','away'].every(side=>['trimmed_scored','trimmed_conceded'].every(k=>{
   const ht=means?.[side]?.ht?.[k],st=means?.[side]?.st?.[k],ft=means?.[side]?.ft?.[k];
   return ![ht,st,ft].every(Number.isFinite)||Math.abs(ht+st-ft)<.011;
  }));
 }
 function meansSummary(means={}){
  const v=meanValues(means);
  const row=(label,home,away)=>'<span><b>Media '+label+'</b> Casa '+num(home,2)+' · Trasferta '+num(away,2)+' · Totale '+(home!==null&&away!==null?num(home+away,2):'—')+'</span>';
  return '<p class="mx-choice-goals mx-means-summary" aria-label="Medie gol senza partita con più gol e senza partita con meno gol, primo tempo secondo tempo e finale">'+row('PT',v.homePt,v.awayPt)+row('ST',v.homeSt,v.awaySt)+row('FT',v.homeFt,v.awayFt)+'</p>';
 }
 // Reading tags use the same trimmed observed means shown on the card,
 // plus drought/peak evidence used by PT Volatilità. Lambda stays detail.
 function matchTags(means={},signal={}){
  const v=meanValues(means),total=(h,a)=>h!==null&&a!==null?h+a:null;
  const pt=total(v.homePt,v.awayPt),ft=total(v.homeFt,v.awayFt),tags=[];
  if(ft!==null)tags.push(ft>=3?'Aperta':ft<=2.2?'Chiusa':'Equilibrata');
  // 30/12: never 'PT chiuso'. Low means read 'Medie PT basse', and
  // 'Primo tempo contrastante' when the market prices PT less closed
  // (session reading, or Over 1,5 PT fair >=35% among choices).
  const marketOpen=signal.reading?.contrastante||
   [...(signal.selections||[]),...(signal.alternatives||[])].some(x=>
    /Over 1,5 PT/.test(x.label||'')&&(x.probability??x.fair)>=.35);
  if(pt!==null&&pt>=1.35)tags.push('Ritmo PT alto');
  else if(pt!==null&&pt<=.95)tags.push(marketOpen?'Primo tempo contrastante':'Medie PT basse');
  else if(signal.reading?.label)tags.push(signal.reading.label);
  for(const note of signal.reading?.coherence_notes||[])
   if(!tags.includes(note))tags.push(note);
  if(ft>0&&v.homeFt/ft>=.62)tags.push('Casa forte');
  if(ft>0&&v.awayFt/ft>=.55)tags.push('Trasferta pericolosa');
  const drought=[means?.home?.ht?.drought,means?.away?.ht?.drought];
  const peakSides=[['Casa',means?.home?.ht?.peak],['Ospite',means?.away?.ht?.peak]]
   .filter(([,v])=>v).map(([k])=>k);
  // 31/12/2026: drought detail stays (one or both teams, how many
  // matches, peak); the explanation around it is gone.
  const dry=[['Casa',drought[0]],['Ospite',drought[1]]]
   .filter(([,x])=>Number.isFinite(x)&&x>=1)
   .map(([k,x])=>k+' digiuno PT '+x+(x===1?' gara':' gare'));
  const peakText=peakSides.length>=2?
   'Entrambe hanno già fatto partite con tanti gol':
   peakSides.length?peakSides[0]+' ha già fatto partite con tanti gol':
   'Nessuna storia con tanti gol';
  if(dry.length)tags.push(dry.join(' · ')+' · '+peakText);
  else if(peakSides.length)tags.push(peakText);
  const move=signal.movement_pp??signal.shadow?.movement_pp;
  if(Number.isFinite(move)&&move>=.5)tags.push('Mercato in movimento');
  else if(Number.isFinite(move)&&move<=-.5)tags.push('Quota in salita');
  const campo=signal.probability??signal.campo,fair=signal.fair;
  if((signal.tags||[]).includes('PT Volatilità')||signal.pt_volatility?.active)tags.push('PT Volatilità');
  if(Number.isFinite(campo)&&Number.isFinite(fair)&&100*(campo-fair)>10)tags.push('Da verificare');
  if(!tags.length)return '';
  return '<p class="mx-match-tags" aria-label="Lettura partita">'+tags.map(t=>'<span>'+esc(t)+'</span>').join('')+'</p>';
 }
 // One expected-goals source on the card: statistical (Campo) rates, the
 // same lambda behind Campo probability and the PT Volatilità floor.
 // Market-calibrated V7 lambda stays in detail/simulator, labelled as such.
 function expectedLambda(v7={}){
  // Zero lambda is a missing/small sample, not a real expectation:
  // null (no lambda line) instead of 0,00. FT must exceed PT.
  const stats=v7?.statistics||{},sum=(a,b)=>Number.isFinite(a)&&Number.isFinite(b)&&a>0&&b>0?a+b:null;
  const pt=sum(stats.home_ht,stats.away_ht),ft=sum(stats.home_ft,stats.away_ft);
  return pt!==null&&ft!==null&&ft>pt?{pt,ft}:null;
 }
 function expectedLambdaLine(lambda){
  return lambda?'<p class="mx-expected-lambda">Attesi λ Campo PT <b>'+num(lambda.pt,2)+'</b> · FT <b>'+num(lambda.ft,2)+'</b></p>':'';
 }
 // Trimmed means and reading tags belong to the match, not to each
 // selection. Probability remains on every selection/alternative.
 function matchMeansBlock(means={},signal={},lambda=null){
  return '<section class="mx-match-means" aria-label="Medie e lettura partita">'+meansSummary(means)+expectedLambdaLine(lambda)+matchTags(means,signal)+'</section>';
 }
 // Sessione giornaliera, lettura immediata: fascia oraria, livello,
 // come giocare, poi selezioni con probabilita e quota grandi.
 // Poche scritte: motivo brevissimo, alternative sotto, medie una volta.
 const sessionTime=iso=>{const t=Date.parse(iso);return Number.isFinite(t)?
  new Date(t).toLocaleTimeString('it-IT',{hour:'2-digit',minute:'2-digit',timeZone:'Europe/Rome'}):'';};
 const sessionPlayHint=session=>{
  const best=(session.selections||[]).find(x=>x.level==='PLATINUM')||
   (session.selections||[]).find(x=>x.level==='GOLD');
  if(!best)return (session.selections||[]).length?'Da valutare (Blu)':'Non giocare';
  const p=best.probability??best.fair;
  if(best.level==='PLATINUM'||p>=.45)return 'Singola';
  if(p>=.35)return 'Singola o doppia';
  return 'Doppia / multipla';};
 // 31/12/2026 (Bruno): retained sessions from older scans still
 // carry long reasons and the old Studio/Osservazione split. The
 // card always shows the short simple text: detailed drought,
 // plain goal history, Studio da valutare only with an incomplete
 // positive signal, Osservazione non consigliata only without.
 const simplePeakText=text=>String(text||'')
  .replace(/picco storia prolifica Casa\+Ospite/g,
   'Entrambe hanno già fatto partite con tanti gol')
  .replace(/picco storia prolifica (Casa|Ospite)/g,
   '$1 ha già fatto partite con tanti gol')
  .replace(/picco (Casa|Ospite)\+(Casa|Ospite)/g,
   'Entrambe hanno già fatto partite con tanti gol')
  .replace(/picco (Casa|Ospite)/g,'$1 ha già fatto partite con tanti gol')
  .replace(/nessun picco/g,'Nessuna storia con tanti gol');
 const droughtDetailOf=c=>{
  if(c.drought?.text)return simplePeakText(c.drought.text);
  const reason=String(c.reason||''),dry=[];
  for(const m of reason.matchAll(/(Casa|Ospite) digiuno PT (\d+) gar[ae]/g)){
   const part=m[1]+' digiuno PT '+m[2]+(m[2]==='1'?' gara':' gare');
   if(!dry.includes(part))dry.push(part);}
  if(!dry.length)return null;
  const peak=/picco storia prolifica Casa\+Ospite|picco Casa\+Ospite/.test(reason)?
   'Entrambe hanno già fatto partite con tanti gol':
   /picco storia prolifica Casa\b|picco Casa\b/.test(reason)?
   'Casa ha già fatto partite con tanti gol':
   /picco storia prolifica Ospite\b|picco Ospite\b/.test(reason)?
   'Ospite ha già fatto partite con tanti gol':
   /nessun picco/.test(reason)?'Nessuna storia con tanti gol':null;
  return dry.join(' · ')+(peak?' · '+peak:'');};
 const normalizeSessionChoice=(c,alternative)=>{
  const reason=String(c.reason||''),drought=droughtDetailOf(c);
  if(c.pt_coherence?.incoherent)return {...c,level:'STUDIO',
   reason:'Da valutare · '+(c.pt_coherence.notes||[]).join(' · ')+
    (drought?' · '+drought:'')};
  const contrary=/segno contrario/.test(reason);
  const vetoed=/movimento contrario forte|quota in salita/i.test(reason);
  const suffix=drought?' · '+drought:'';
  if((c.relations||[]).length){
   const labels={favorita_vulnerabile:'Favorita in calo, difesa debole',
    pt_volatilita:drought||'Digiuno entrambe, storia gol presente',
    prezzo_movimento:'Quota in calo'};
   const text=c.relations.map(r=>labels[r]||'').filter(Boolean).join(' · ');
   return {...c,reason:text+(drought&&!text.includes(drought)?suffix:'')};}
  if(!alternative&&c.level==='STUDIO'&&reason.startsWith('Da valutare'))
   return {...c,reason:reason+(drought&&!reason.includes(drought)?suffix:'')};
  if(!alternative)
   return {...c,reason:(vetoed?'Quota in salita':
    'Solo probabilità, nessuna conferma')+suffix};
  if(reason.startsWith('Da valutare')||reason.startsWith('Alternativa debole')){
   const openNote=/partita aperta, [^·]+/.exec(reason)?.[0];
   return {...c,level:'STUDIO',
    reason:'Da valutare'+(openNote?' · '+openNote:'')+
     (contrary?' · segno contrario':'')+
     (contrary&&vetoed?' · quota in salita':'')+suffix};}
  if(reason.startsWith('Non consigliata'))
   return {...c,level:'OSSERVAZIONE',
    reason:'Non consigliata'+(contrary?' · segno contrario':'')+
     (contrary&&vetoed?' · quota in salita':'')+suffix};
  const fair=c.probability??c.fair;
  const signal=!!((c.support||[]).length||/COMBO/.test(c.label||'')||
   (c.pt_st&&!c.pt_st.main_allowed&&fair>=.35)||
   (c.drought&&(c.drought.peak_teams||0)>=1)||
   /supporto prezzo|COMBO riservata|alternativa più probabile|scelta PT visibile/.test(reason)||
   (/regola PT\/ST/.test(reason)&&fair>=.35));
  const notes=[];
  if(contrary)notes.push('segno contrario');
  if(contrary&&vetoed)notes.push('quota in salita');
  if(drought)notes.push(drought);
  else if(c.pt_st&&!c.pt_st.main_allowed&&fair>=.35)
   notes.push('secondo tempo più probabile');
  return {...c,level:signal?'STUDIO':'OSSERVAZIONE',
   reason:(signal?'Da valutare':'Non consigliata')+
    (notes.length?' · '+notes.join(' · '):'')};};
 function sessionBoard(view,match){
  const v=view.v7||{}, session=v.decision_paths?.session;
  if(!session||!Array.isArray(session.selections))return null;
  const inactive=INACTIVE.includes(match?.fixture?.status_short);
  const means=v.means&&meansCoherent(v.means)?v.means:observedMeans(match?.multimarket||{});
  const lambda=expectedLambda(v);
  const pct=p=>Number.isFinite(p)?num(p*100,0)+'%':'—';
  const levelLabel=l=>l==='PLATINUM'?'★ PLATINUM':l==='GOLD'?'● GOLD':
   l==='STUDIO'?'◇ STUDIO':l==='OSSERVAZIONE'?'○ OSSERVAZIONE':'◆ BLU · da valutare';
  const selections=session.selections.map(c=>normalizeSessionChoice(c,false));
  const alternatives=(session.alternatives||[]).map(c=>normalizeSessionChoice(c,true));
  const outcomeOf=s=>{const spec=triadMarketSpec(s);
   return match&&spec?triadSettlement(match,spec):'pending';};
  const wonN=selections.filter(s=>outcomeOf(s)==='won').length;
  const lostN=selections.filter(s=>outcomeOf(s)==='lost').length;
  const summary='<span class="mx-session-summary" data-session-summary'+((wonN||lostN)?
   ' role="status" aria-label="Esito selezioni: '+wonN+' vinte, '+lostN+' perse">':' hidden>')+
   (wonN?'<b class="mx-summary-won">✓ '+wonN+' VINT'+(wonN===1?'A':'E')+'</b>':'')+
   (lostN?'<b class="mx-summary-lost">✕ '+lostN+' PERS'+(lostN===1?'A':'E')+'</b>':'')+'</span>';
  const ko=match?.fixture?.time||sessionTime(match?.fixture?.kickoff||v.kickoff);
  const head='<div class="mx-session-head" data-session-head>'+
   (ko?'<span class="mx-session-band">Fascia '+esc(ko)+'</span>':'')+
   '<span class="mx-session-badge" data-level="'+esc(session.level||'NO_BET')+'">'+
   esc(session.level==='NO_BET'?'NO BET':levelLabel(session.level))+'</span>'+
   '<span class="mx-session-play">'+(session.level==='BLU'?'Valuta: ':'Gioca: ')+
   '<b>'+esc(sessionPlayHint({selections}))+'</b></span>'+summary+'</div>';
  const card=s=>{
   const spec=triadMarketSpec(s);
   return '<li data-session-selection data-level="'+esc(s.level||'BLU')+'" data-outcome="'+outcomeOf(s)+'">'+
    '<div class="mx-session-prob"><b>'+pct(s.probability??s.fair)+'</b><small>probabilità</small></div>'+
    '<div class="mx-session-main"><b class="mx-session-label">'+esc(s.label||'')+'</b>'+
    '<small class="mx-session-level">'+esc(levelLabel(s.level))+'</small>'+
    '<p class="mx-choice-reason">'+esc(s.reason||'')+'</p></div>'+
    '<div class="mx-session-odd"><b>'+num(s.odd,2)+'</b><small>quota</small></div>'+
    (match&&spec?triadOutcomeSlot(match,spec,false):'')+'</li>';};
  const noBet=session.level==='NO_BET'&&!inactive?
   '<p class="mx-ranked-nobet"><b>NO BET</b> · '+esc(String(session.no_bet_reason||'Nessuna quota sensata').replace(/^NO BET:\\s*/,''))+'</p>':'';
  const altLevel=a=>a.level==='PLATINUM'?'Platinum':a.level==='GOLD'?'Gold':
   a.level==='STUDIO'?'Studio':a.level==='OSSERVAZIONE'?'Osservazione':'Blu';
  const alts=alternatives.length?
   '<div class="mx-session-alts"><small>Alternative</small><ul class="mx-session-alt-list" aria-label="Alternative">'+
   alternatives.map(a=>{const spec=triadMarketSpec(a);
    return '<li data-session-alternative data-level="'+esc(a.level||'BLU')+'" data-outcome="'+outcomeOf(a)+'">'+
     '<span class="mx-alt-level">'+altLevel(a)+'</span><b>'+esc(a.label||'')+'</b>'+
     '<span class="mx-alt-odd">'+num(a.odd,2)+' · '+pct(a.probability??a.fair)+'</span>'+
     (a.reason?'<small class="mx-alt-reason">'+esc(a.reason)+'</small>':'')+
     (match&&spec?triadOutcomeSlot(match,spec,false):'')+'</li>';}).join('')+'</ul></div>':'';
  const signal=selections.find(s=>['GOLD','PLATINUM'].includes(s.level))||selections[0]||{};
  return matchMeansBlock(means,{movement_pp:signal.movement_pp,probability:signal.probability,
   fair:signal.fair,reading:session.reading||null,
   selections,alternatives,
   tags:(signal.relations||[]).includes('pt_volatilita')?['PT Volatilità']:[]},lambda)+
   head+noBet+'<ul class="mx-ranked-board mx-session-board" data-scan="'+esc(v.captured_at||'')+
   '" data-means="'+esc(JSON.stringify(means))+'" data-lambda="'+esc(JSON.stringify(lambda))+
   '" data-ko="'+esc(v.kickoff||'')+'" data-session-level="'+esc(session.level||'NO_BET')+
   '" aria-label="Selezioni sessione">'+selections.map(card).join('')+'</ul>'+alts;
 }
 // Striscia sessione (C, 22/12/2026): piu probabile per fascia oraria
 // con etichetta vera Platinum/Gold/Blu (anche Blu, mai chiamata Gold),
 // poi Singola/Doppia/Multipla automatica separata e solo Gold/Platinum
 // di partite diverse. Probabilita e quota combinate = prodotto.
 function sessionStrip(matches,now=Date.now()){
  const rank=l=>l==='PLATINUM'?2:l==='GOLD'?1:0;
  const levelName=l=>l==='PLATINUM'?'Platinum':l==='GOLD'?'Gold':'Blu';
  const mostLegs=[],autoLegs=[];
  for(const m of matches||[]){
   if(phase(m,now)!=='upcoming')continue;
   const session=m.multimarket?.matrix?.v7?.decision_paths?.session;
   const sels=(session?.selections||[]).filter(x=>['PLATINUM','GOLD','BLU'].includes(x.level)&&Number.isFinite(x.probability??x.fair));
   if(!sels.length)continue;
   const ko=Date.parse(m.fixture?.kickoff);
   const base={ko,time:m.fixture?.time||sessionTime(m.fixture?.kickoff),
    band:sessionTime(m.fixture?.kickoff).slice(0,2)+':00',
    match:m.fixture?.match||((m.fixture?.home||'')+' – '+(m.fixture?.away||''))};
   const prob=x=>x.probability??x.fair;
   const most=[...sels].sort((a,b)=>prob(b)-prob(a)||rank(b.level)-rank(a.level))[0];
   mostLegs.push({...base,label:most.label,odd:most.odd,
    probability:prob(most),level:most.level});
   const best=sels.filter(x=>rank(x.level)>0)
    .sort((a,b)=>rank(b.level)-rank(a.level)||prob(b)-prob(a))[0];
   if(best)autoLegs.push({...base,label:best.label,odd:best.odd,
    probability:prob(best),level:best.level});}
  if(!mostLegs.length)return '';
  const byBand=(legs,better)=>{const map=new Map();
   for(const leg of [...legs].sort((a,b)=>a.ko-b.ko)){const cur=map.get(leg.band);
    if(!cur||better(leg,cur))map.set(leg.band,leg);}
   return [...map.values()].sort((a,b)=>a.ko-b.ko);};
  const mostBands=byBand(mostLegs,(leg,cur)=>leg.probability>cur.probability||
   (leg.probability===cur.probability&&rank(leg.level)>rank(cur.level)));
  const autoBands=byBand(autoLegs,(leg,cur)=>rank(leg.level)>rank(cur.level)||
   (rank(leg.level)===rank(cur.level)&&leg.probability>cur.probability));
  const pct=p=>num(p*100,0)+'%';
  const legLine=l=>'<li data-session-leg data-level="'+esc(l.level)+'"><span>'+
   esc(l.time)+'</span><b>'+esc(l.label)+'</b><small>'+esc(l.match)+
   '</small><strong>'+num(l.odd,2)+' · '+pct(l.probability)+'</strong></li>';
  const mostLine=l=>'<li data-most-probable data-level="'+esc(l.level)+'">'+
   '<span class="mx-most-band">'+esc(l.band)+'</span>'+
   '<span class="mx-most-level" data-level="'+esc(l.level)+'">'+
   esc(levelName(l.level))+'</span><b>'+esc(l.label)+'</b>'+
   '<small>'+esc(l.time)+' · '+esc(l.match)+'</small>'+
   '<strong>'+pct(l.probability)+' · '+num(l.odd,2)+'</strong></li>';
  const combo=(title,items)=>{
   if(!items.length)return '';
   const odd=items.reduce((n,l)=>n*l.odd,1),prob=items.reduce((n,l)=>n*l.probability,1);
   return '<div class="mx-session-combo" data-combo="'+esc(title.toLowerCase())+'"><h4>'+title+
    '</h4><ul>'+items.map(legLine).join('')+'</ul><p>Quota <b>'+num(odd,2)+
    '</b> · Probabilità <b>'+pct(prob)+'</b></p></div>';};
  const next=mostBands[0];
  const auto=autoBands.length?
   '<div class="mx-session-combos">'+combo('Singola',autoBands.slice(0,1))+
   combo('Doppia',autoBands.slice(0,2))+combo('Multipla',autoBands.slice(0,3))+'</div>':
   '<p class="mx-session-auto-none">Nessuna scelta Gold/Platinum: '+
   'automatica non costruita.</p>';
  return '<section class="mx-session-strip" data-session-strip aria-label="Sessione giornaliera">'+
   '<div class="mx-session-strip-head"><span>SESSIONE</span><b>Prossima fascia '+esc(next.band)+
   '</b><small>'+esc(next.time)+' · '+esc(next.match)+' · '+esc(next.label)+' '+
   num(next.odd,2)+' · '+pct(next.probability)+' · '+esc(levelName(next.level))+'</small></div>'+
   '<div class="mx-session-most"><h4>Più probabile per fascia</h4><ul>'+
   mostBands.map(mostLine).join('')+'</ul></div>'+
   '<div class="mx-session-auto"><h4>Automatica Gold/Platinum</h4>'+auto+
   '</div></section>';
 }
 function rankedBoard(view,match){
  const session=sessionBoard(view,match);if(session)return session;
  const v=view.v7||{}, fid=String(match?.fixture?.fixture_id||v.fixture_id||'');
  const inactive=INACTIVE.includes(match?.fixture?.status_short), stats=v.statistics||{}, means=v.means&&meansCoherent(v.means)?v.means:observedMeans(match?.multimarket||{});
  const group=v.home_price_group;
  const live=group?.opening_in_range&&group.group==='down'&&!inactive?
   '<p class="mx-ranked-live" data-triad-live="'+esc(fid)+'">Over 0,5 PT · sotto osservazione dal 30′</p>':'';
  const choices=rankedChoices(v);
  const favorite=v.decision_paths?.market?.favorite||{};
  const home=stats.home_ft,away=stats.away_ft;
  const gap=v.decision_paths?.favorite_gap??(['1','2'].includes(favorite.side)&&
   favorite.odd>1&&favorite.odd<=1.30&&Number.isFinite(home)&&Number.isFinite(away)&&home+away>0&&
   (favorite.side==='1'?home:away)<=.55*(home+away));
  const caution=gap?'<p class="mx-ranked-live" data-favorite-gap>Il mercato indica una netta favorita. Le medie non mostrano lo stesso vantaggio. Il totale gol resta incerto.</p>':'';
  const ic=v.decision_paths?.interceptor, ip=ic?.pick, compactNoBet=Boolean(ic&&!ip);
  const altLabel=a=>(a.display_level==='forte'?'Forte':a.display_level==='intercettata'?'Intercettata':'Osservata · non validata')+' '+a.label+' '+num(a.odd,2);
  const altCard=a=>'<span class="mx-interceptor-alt"><small>'+esc((a.display_level==='forte'?'FORTE':a.display_level==='intercettata'?'INTERCETTATA':'OSSERVATA · NON VALIDATA')+((a.tags||[]).includes('PT Volatilità')?' · PT Volatilità':''))+'</small><span><b>'+esc(a.label)+'</b><strong>'+num(a.odd,2)+'</strong></span><small>Probabilità reale '+v7Estimate(a.probability??a.campo)+'</small>'+'</span>';
  const bestAlt=ic?.alternatives?.[0], missing=[String(bestAlt?.missing_proof||'').split(':')[0],ic?.missing_primary_markets?.length?'quota primaria mancante: '+ic.missing_primary_markets.join(', '):''].filter(Boolean).join(' · ');
  const noBetCopy=bestAlt?'Migliore osservata <b>'+esc(bestAlt.label)+' @'+num(bestAlt.odd,2)+'</b>'+(missing?' · '+esc(missing):''):esc(String(ic?.no_bet_reason||'Prove insufficienti').replace(/^NO BET:\s*/,''));
  const interceptor=ip?'<section class="mx-interceptor" data-level="'+esc(ic.level)+'"><b>'+esc(ic.level==='forte'?'FORTE':ic.level==='intercettata'?'INTERCETTATA':'OSSERVATA · non validata')+'</b> '+esc(ip.label)+' <strong>'+num(ip.odd,2)+'</strong> <span>Punteggio '+num(ip.score,1)+'</span><p>'+esc((ip.proofs||[]).join(' · ')||ip.reason||'')+'</p>'+(ic.alternatives?.length?'<small>Alternative: '+esc(ic.alternatives.map(altLabel).join(' · '))+'</small>':'')+'</section>':ic?'<section class="mx-interceptor is-compact-nobet" data-level="no_bet" aria-label="Nessuna primaria validata"><span class="mx-nobet-badge">NO BET</span><span class="mx-nobet-copy"><b>Nessuna primaria validata</b><small>'+noBetCopy+'</small></span>'+(ic.alternatives?.length?'<span class="mx-interceptor-alts">'+ic.alternatives.slice(0,2).map(altCard).join('')+'</span>':'')+'</section>':'';
  const lambda=expectedLambda(v);return live+caution+matchMeansBlock(means,ip||bestAlt||{},lambda)+interceptor+'<ul class="mx-ranked-board'+(compactNoBet?' is-compact-nobet':'')+'" data-scan="'+esc(v.captured_at||'')+'" data-means="'+esc(JSON.stringify(means))+'" data-lambda="'+esc(JSON.stringify(lambda))+'" data-ko="'+esc(v.kickoff||'')+'" aria-label="Triade prematch">'+Object.entries(TRIAD).map(([role,title])=>{
    const official=v.triad?.[role], noBet=official?.tier==='NO_BET';
    const saved=choices[role];
   const id=fid+'|'+role+'|'+(v.captured_at||''), index=Math.min(rankedPositions.get(id)||0,Math.max(0,saved.length-1));
    const header='<div class="mx-triad-heading"><b>'+esc(title)+'</b></div>'+
     (noBet&&!inactive&&saved.length&&!compactNoBet?'<p class="mx-ranked-nobet"><b>NO BET</b> · '+esc(official.no_bet_reason||official.motivation||'Nessuna scelta verificabile')+'</p>':'');
   if(compactNoBet&&!inactive&&(noBet||!saved.length)){
    const study=saved[0];
    return '<li class="mx-triad-compact-nobet" data-v7-slot="'+role+'" data-level="NO_BET"><b>'+esc(title)+'</b><span>'+(study?esc(title==='Colpaccio'?'Colpaccio studio ':'Studio ')+esc(study.label||study.market_id)+' @'+num(study.odd,2):'—')+'</span></li>';
   }
   if(inactive||!saved.length)return '<li data-v7-slot="'+role+'" data-level="NO_BET">'+header+'<p><b>'+
    (inactive?'Gara '+esc(match.fixture.status_long||match.fixture.status_short):'NO BET')+'</b> · '+
    esc(inactive?'Proposte sospese':official?.no_bet_reason||official?.motivation||'Nessuna scelta verificabile')+'</p></li>';
   const panes=saved.map((s,i)=>{
    const rec=v.markets?.[s.market_id]||{},q=s.quote||rec.quote||{};
    const spec=triadMarketSpec(s)||{}, period={ht:'PT',sh:'ST',ft:'FT'}[spec.period]||s.horizon||'';
    const when=Object.hasOwn(q,'quote_verified_at')?q.quote_verified_at:q.quote_observed_at, age=Date.now()-Date.parse(when);
    const archived=Date.parse(v.kickoff)<=Date.now();
    const failed=['fixtures_api_unavailable','empty_refresh_guard','fixture_refresh_failed','odds_api_unavailable'].includes(match?.fixture?.preserved_reason);
    const confirmed=!inactive&&(archived||!failed)&&(!v.ranked_policy||q.confirmation==='confirmed')&&
     (archived||(Number.isFinite(age)&&age>=0&&age<=PREMATCH_WINDOW_MS));
    const priced=confirmed&&Number.isFinite(s.odd)&&s.odd>1, ev=priced&&Number.isFinite(s.ev)?s.ev:null;
    const value=ev===null?'EV non disponibile':ev===0?'EV neutro':s.tier==='BLU'?
     (ev>0?'BLU · Valore':'BLU · Osservazione'):(ev>0?'EV positivo':'EV negativo');
    const suffix=spec.period==='sh'?'st':spec.period, home=stats['home_'+suffix], away=stats['away_'+suffix];
    const total=Number.isFinite(home)&&Number.isFinite(away)?home+away:rec.lambda_profile?.basis==='period_total'?rec.lambda_profile.value:null;
    const atPeriod=rankedPeriods[spec.period]||period;
    const goals=spec.kind==='btts'&&Number.isFinite(home)&&Number.isFinite(away)?
     'Gol attesi '+atPeriod+' · casa '+num(home,2)+' · ospiti '+num(away,2):
     Number.isFinite(total)?'Gol attesi '+atPeriod+' '+num(total,2):'';
    const explanation=s.choice_explanation||rec.choice_explanation||{};
    const basis=s.decision_origin||explanation.decision_origin;
    const origin={PREVALENZA_MERCATO:'Mercato',PREVALENZA_CAMPO:'Campo',CONVERGENZA_AB:'Convergenza',STUDIO:'Studio'}[basis]||'Studio';
    const shortView=typeof document!=='undefined'&&document.body?.classList?.contains('gold-snella');
    const why=[rankedReason(spec,basis,explanation,priced),explanation.independent_tracks?.scenario_note].filter(Boolean).join(' '), technical=explanation.selection_reason||s.motivation;
    const fair=s.fair??rec.fair, label=s.label||rec.label||'Scelta prematch';
    return '<div class="mx-ranked-pane" data-choice-pane="'+i+'"'+(i!==index?' hidden inert':'')+'>'+
     '<div class="mx-triad-market"><b>'+esc(label)+'</b><strong>'+(priced?num(s.odd,2):'Quota non confermata')+'</strong></div>'+
     (noBet||s.playable===false?'<small class="mx-ranked-study">Alternativa di studio</small>':'')+
     rankedProbability(s.probability??rec.calibrated,label)+rankedValidation(s,rec,gap)+
     (shortView?'':'<p class="mx-choice-reason"><b>'+esc(origin)+'</b> · '+esc(why)+'</p>')+
     '<details><summary data-value-state="'+(ev===null?'unknown':ev>0?'positive':ev<0?'negative':'neutral')+'">'+
     esc(value)+(shortView?' · Perché':'')+'</summary>'+(shortView?'<p class="mx-choice-reason"><b>'+esc(origin)+'</b> · '+esc(why)+'</p>':'')+'<small>'+esc(s.tier||'')+' · P fair '+v7Estimate(fair)+' · 1/Q '+v7Estimate(priced?1/s.odd:null)+
      ' · Campo '+v7Estimate(rec.statistics??explanation.independent_tracks?.field?.probability)+
     ' · Aggio '+(Number.isFinite(rec.features?.margin_pct)?num(rec.features.margin_pct,2)+'%':'n/d')+
     ' · OCI '+(Number.isFinite(rec.features?.oci)?num(rec.features.oci,1):'n/d')+
     ' · EV '+(ev===null?'n/d':signed(ev*100)+'%')+(when?' · verifica '+triadTime(when):'')+'</small>'+
     (technical?'<p>'+esc(technical)+'</p>':'')+'</details>'+
     (match&&s.market_id?triadOutcomeSlot(match,spec,false):'')+'</div>';
   }).join('');
   const control=saved.length>1?'<nav class="mx-ranked-nav" aria-label="Scelte '+esc(title)+'">'+
    '<button type="button" data-choice-step="-1" aria-label="Scelta precedente">‹</button><span aria-live="polite">'+(index+1)+'ª di '+saved.length+'</span>'+
    '<button type="button" title="Scelta successiva" data-choice-step="1">'+((index+1)%saved.length+1)+'ª scelta ›</button></nav>':'';
   return '<li data-v7-slot="'+role+'" data-choice-id="'+esc(id)+'" data-choice-index="'+index+'" data-choice-count="'+saved.length+'">'+
    header+'<div class="mx-ranked-window">'+panes+'</div>'+control+'</li>';
  }).join('')+'</ul>';
 }
 function showRanked(slot,index){
  const count=Number(slot.dataset.choiceCount);if(!count)return;
  index=(index+count)%count;slot.dataset.choiceIndex=String(index);rankedPositions.set(slot.dataset.choiceId,index);
  slot.querySelectorAll('[data-choice-pane]').forEach((el,i)=>{el.hidden=i!==index;el.inert=i!==index;});
  const nav=slot.querySelector('.mx-ranked-nav');if(!nav)return;
  nav.querySelector('span').textContent=(index+1)+'ª di '+count;
  const next=nav.querySelector('[data-choice-step="1"]');next.textContent=((index+1)%count+1)+'ª scelta ›';
  next.title='Mostra '+next.textContent;next.setAttribute('aria-label',next.title);
  nav.querySelector('[data-choice-step="-1"]').title='Mostra '+((index+count-1)%count+1)+'ª scelta';
 }
 function rankedStep(target,step){
  const slot=target.closest?.('[data-choice-id]');if(slot)showRanked(slot,Number(slot.dataset.choiceIndex)+step);
 }
 let swipe=null;
 if(typeof document!=='undefined'&&typeof document.addEventListener==='function'){
  document.addEventListener('click',e=>{const b=e.target.closest?.('[data-choice-step]');if(b)rankedStep(b,Number(b.dataset.choiceStep));});
  document.addEventListener('keydown',e=>{if(e.target.closest?.('.mx-ranked-nav')&&['ArrowLeft','ArrowRight'].includes(e.key)){
   e.preventDefault();rankedStep(e.target,e.key==='ArrowRight'?1:-1);}});
  document.addEventListener('touchstart',e=>{const slot=e.target.closest?.('[data-choice-id]');
   const t=e.changedTouches[0];swipe=slot&&{slot,x:t.clientX,y:t.clientY};},{passive:true});
  document.addEventListener('touchend',e=>{const start=swipe;swipe=null;if(!start)return;
   const t=e.changedTouches[0], dx=t.clientX-start.x;
   if(Math.abs(dx)>40&&Math.abs(dx)>1.5*Math.abs(t.clientY-start.y))rankedStep(start.slot,dx<0?1:-1);},{passive:true});
 }
 function triadPanel(view,compact=false,match=null){
  if(view.v7?.ranked_policy||match?.gold_triad_layout==='ranked'||payload?.gold_triad_layout==='ranked')return rankedBoard(view,match);
  const saved=view.v7?.triad;
  const commitments=view.v7?.triad_commitments||view.commitments||{};
  const frozenSlots=Object.fromEntries(Object.keys(TRIAD).map(role=>[role,
   commitments[role]||(!view.triad?.[role]&&withdrawnSelection(saved?.[role],view,match))]));
  const timing=view.v7?.triad_timing;
  const timingMessage=timing?.id==='TRIAD_LATEST_PREMATCH_V1'?
   'Selezioni dall’ultima analisi prematch disponibile.':timing?.id==='TRIAD_RECENT_SELECTION_V1'?
   'Fotografia prematch precedente · analisi '+triadTime(view.v7?.captured_at)+'.':'';
  const timingNote=timingMessage?'<p class="mx-v7-empty" data-v7-selection-timing="'+esc(timing.status)+'">'+timingMessage+'</p>':'';
  if(!Object.values(view.triad).some(Boolean)&&!Object.values(frozenSlots).some(Boolean)&&!Object.values(saved||{}).some(p=>p?.tier==='NO_BET')){
   const message=Object.values(saved||{}).some(Boolean)?'Quota da aggiornare':'Nessuna proposta prematch disponibile.';
   return timingNote+'<p class="mx-v7-empty">'+message+'</p>';
  }
  const lambdaSignal=Object.values(view.triad||{}).find(Boolean)?.signal||{}, means=view.v7?.means&&meansCoherent(view.v7.means)?view.v7.means:observedMeans(match?.multimarket||{});
  return timingNote+matchMeansBlock(means,lambdaSignal,expectedLambda(view.v7))+'<ul class="mx-triad'+(compact?' mx-triad-compact':'')+'" aria-label="Triade prematch V7">'+
   Object.entries(TRIAD).map(([role,title])=>{
    const savedPick=saved?.[role];
    const commitment=frozenSlots[role];
    const current=view.triad[role];
    const official=current||(savedPick?.tier==='NO_BET'?null:frozenRow(commitment));
    const exploredId=compact&&match?explorationFor(match)[role]:null;
    const explored=exploredId?manualPick(findSimulatorMarket(simulatorMarkets(match,view),exploredId,null)):null;
    const p=explored||official,s=p?.signal,manual=!!explored;
    const context=p?.frozen?commitment:view.v7;
    const detailed=!!match&&(compact||p?.frozen);
    const tier=manual?s?.tier:savedPick?.tier==='NO_BET'?'NO_BET':s?.tier;
    const filterTier=manual?(savedPick?.tier||official?.signal?.tier||tier):tier;
    if(compact&&!tierMatches(state.category,filterTier))return '';
    if(tier==='NO_BET'&&(!p||savedPick?.quote_state==='no_offer')){
     return '<li data-v7-slot="'+role+'" data-level="NO_BET"><div class="mx-triad-heading"><span>'+title+'</span>'+levelBadge('no_bet',BADGES.no_bet)+'</div><small>'+esc(savedPick?.no_bet_reason||'Prezzo sfavorevole')+'</small>'+
      triadCandidateAudit(view,role,savedPick?.market_id||null,true)+
      (compact&&savedPick?.quote_state==='no_offer'?studioReserve(match,view,role,commitment):'')+
      (compact&&match?alternativeChips(match,view,role,official):'')+'</li>';
    }
    const recordedOdd=p?.expired?saved?.[role]?.odd:null;
    const hasRecordedOdd=Number.isFinite(recordedOdd)&&recordedOdd>1;
    const estimate=s?.quote_state==='model_estimate'&&!hasRecordedOdd;
    if(!manual&&!p?.frozen&&!s?.choice_explanation&&role==='high_odds_shot'&&Date.parse(view.v7?.kickoff)>Date.now()&&
       (!p||estimate||!(p.source.spec?.kind==='handicap'&&p.record.price_upgrade_source||
         ['result','total','btts'].includes(p.source.spec?.kind)))){
     return '<li data-v7-slot="'+role+'"><div class="mx-triad-heading"><span>'+title+
      '</span></div><small>In attesa di una singola con quota bookmaker.</small>'+
      (compact&&match?alternativeChips(match,view,role,official):'')+'</li>';
    }
    const badge=s&&levelBadge(String(tier).toLowerCase(),tier==='NO_BET'?BADGES.no_bet:s.badge);
    const previous=!manual&&(p||commitment)?triadHistoryPanel(match,role,detailed&&(p?.frozen||!!s?.choice_explanation)):'';
    const legacyHistory=previous&&!p?.frozen&&!s?.choice_explanation;
    const selected=commitment?.selection_timing;
    const selectionLabel=selected?.id==='TRIAD_LATEST_PREMATCH_V1'?'Ultima scelta prematch del ':
     selected?.id==='TRIAD_RECENT_SELECTION_V1'?'Scelta registrata il ':'Mercato fissato il ';
    const fixed=manual?'':commitment?'<small>'+selectionLabel+triadTime(commitment.captured_at)+
     ' · quota alla scelta '+num(commitment.odd,2)+'</small>':p&&view.v7?.captured_at?
      '<small>Analisi '+triadTime(view.v7.captured_at)+'</small>':'';
    const study=s?.study_only??commitment?.study_only;
    const observation=s?.observation_only??commitment?.observation_only;
    const auditEv=Number.isFinite(p?.record.ev)?p.record.ev:s?.ev;
    const heading=title;
    return '<li data-v7-slot="'+role+'" data-level="'+esc(manual?(s?.tier||'PREVIEW'):s?.tier||'')+'" data-preview="'+manual+'"><div class="mx-triad-heading"><span>'+heading+'</span>'+(badge||'')+
     (!manual?triadOutcomeSlot(match,p?.source.spec||triadMarketSpec(commitment)):'')+'</div>'+
     (manual?'<small class="mx-alternative-preview">Anteprima alternativa'+(savedPick?.tier==='NO_BET'?' · segnale ufficiale NO BET':'')+'</small>':'')+
     (p?'<div class="mx-triad-market"><b>'+esc(proposalLabel(p.record.label,p.source.spec))+'</b>'+(estimate?'':'<strong>'+num(hasRecordedOdd?recordedOdd:p.record.odd,2)+'</strong>')+'</div>'+
      freshnessMarkup({...p.source,quote:p.record.quote,contract_id:p.source.bet_id||p.source.id||s?.market_id})+
      triadPriceAudit(p,s,manual,recordedOdd)+
      (p.frozen?'<small class="mx-frozen-state">Quota da aggiornare · Quota congelata '+triadTime(commitment.captured_at)+'</small>':'')+
      (hasRecordedOdd?'<small>Quota alla selezione · '+triadTime(view.v7.captured_at)+'</small>':'')+
      (estimate?'<small>'+(s.choice_explanation?'[Quota Equa V7] '+num(p.record.model_fair_odd,2):'Quota in attesa · equa '+num(p.record.model_fair_odd,2))+'</small>':'')+
      '<div class="mx-triad-meta">'+decisionOriginBadge(s)+'<span>'+esc(s.horizon_label)+'</span></div>'+
      (detailed?compactMetrics(p,role,estimate?null:recordedOdd??p.record.odd):'')+
      (detailed?(qualifications?.chips(p.record,{tier:s.tier,spec:p.source.spec,rates:context?.rates,statistics:context?.statistics,showMargin:false})||'')+'<details class="ck-slot-detail"><summary>ⓘ Dettagli / Precedenti</summary><small>EV storico archiviato '+(Number.isFinite(auditEv)?signed(100*auditEv)+'%':'—')+'</small>'+triadPriceAudit(p,s,manual,recordedOdd)+triadCandidateAudit(view,role,s?.market_id||null)+(qualifications?.lambdaDetails(p.record,{spec:p.source.spec,rates:context?.rates,statistics:context?.statistics})||''):'')+
      (qualifications?.render(p.record,{presentation:detailed?'detail':'gold',tier:s.tier,expired:p.expired,statistics:context?.statistics,spec:p.source.spec,
       evidence:context?.measurement?.markets?.[s.market_id],evidence_protocol:context?.measurement?.protocol})||
       '<small>P V7 '+v7Estimate(p.record.calibrated)+(!compact&&Number.isFinite(s.ev)?' · EV '+signed(100*s.ev)+'%':'')+'</small>')+
      (detailed?fixed+(legacyHistory?'':previous)+'</details>':'')+
      (compact||p.frozen?'':originBadge(marketOrigin(p.source,{rates:context?.rates,record:p.record,signal:s,expired:p.expired,
       conversion:view.v7?.signals?.observations?.conversion===true}))+(p.record.price_upgrade_source?'<small>Quota disponibile sul mercato equivalente '+esc(p.record.label)+'</small>':'')):
      (commitment?'<div class="mx-triad-market"><b>'+esc(proposalLabel(commitment.label,triadMarketSpec(commitment)))+'</b></div>':'')+
      '<small>'+(saved?.[role]||commitment?'Quota da aggiornare':view.v7?.qualification_policy==='v7-empirical-patterns-1'?'Proposta prematch non registrata':'Nessun mercato idoneo')+'</small>')+
      (detailed&&p?(legacyHistory?previous:''):fixed+previous)+
      (compact&&match?alternativeChips(match,view,role,official):'')+'</li>';
   }).join('')+'</ul>'+(compact&&match?explorerPreview(match,view):explorerMatchLink(match,view.v7));
 }
 function explorerPreview(match,view){
  const link=explorerMatchLink(match,view.v7);
  if(!link)return '';
  const f=match.fixture||{};
  const labels=Object.values(view.triad||{}).filter(Boolean).map(p=>proposalLabel(p.record.label,p.source.spec)).filter(Boolean);
  return '<section class="ck-explorer"><h4>Explorer <small>· Anteprima</small></h4><div><strong>'+
   esc(f.match||[f.home,f.away].filter(Boolean).join(' – '))+'</strong><span>'+
   labels.map(esc).join(' · ')+'</span>'+link+'</div></section>';
 }
 function explorerMatchLink(match,v7){
  const id=String(match?.fixture?.fixture_id??v7?.fixture_id??'');
  return /^\d+$/.test(id)?'<a class="mx-explorer-match" data-explorer-fixture="'+esc(id)+
   '" href="/gold-explorer.html?fixture='+encodeURIComponent(id)+'">Confronta questa partita in Explorer ↗</a>':'';
 }
 function modelReferences(v7){
  const references=Object.values(v7?.markets||{}).filter(r=>r.odd==null&&Array.isArray(r.reference_legs)&&
   r.reference_legs.length===2&&Number.isFinite(r.model_fair_odd));
  if(!references.length)return '';
  return '<section class="mx-model-references"><h3>Quote eque delle combo</h3>'+references.map(r=>
   '<p><b>'+esc(r.label)+'</b> · quota equa del modello '+num(r.model_fair_odd,2)+
   ' <small>Quote rilevate '+r.reference_legs.map(leg=>esc(leg.label)+' '+num(leg.odd,2)).join(' · ')+'</small></p>').join('')+'</section>';
 }
 function publishedPanel(m,view,services,detailsOpen){
  const {v7,primary,recommended,longshot}=view;
  const item=(pick,title,reason,role)=>pick?'<li data-v7-role="'+role+'"><span>'+title+'</span><b>'+esc(proposalLabel(pick.record.label,pick.source.spec))+'</b>'+
   '<strong>'+num(pick.record.odd,2)+' <small>quota</small></strong><small>'+v7Estimate(pick.record.calibrated)+' · '+reason+'</small></li>':'';
  const rows=item(primary,V7_HEADLINE,primary?.reasons.includes('platinum_flusso')?'Platinum su criterio di flusso':
   view.tier==='gold'?'Supera i criteri Gold':view.tier==='platinum'?'Supera i criteri Platinum':'Stima V7 · '+V7_TIERS[view.tier], 'primary')+
   item(recommended,'Consigliata','Alternativa in studio a quota superiore','consigliata')+
   item(longshot,'Colpaccio','Quota alta · esito meno probabile','colpaccio');
  const record=primary?.record,source=primary?.source;
  const metrics=record&&Number.isFinite(record.odd)?'<div class="mx-v7-odds"><span>Prima → ultima quota <b>'+num(record.quote?.first_odd,2)+' → '+num(record.odd,2)+'</b></span>'+
   '<span>Quota dalla prima osservata <b>'+pct(record.features?.opening_delta_pct)+'</b></span><span>Quota ultimo tratto <b>'+pct(record.features?.delta_pct)+'</b></span><span>OCI <b>'+ociLabel(record.features)+'</b></span><span>Aggio <b>'+pct(record.features?.margin_pct)+'</b></span>'+
   '<span>Poisson originale <b>'+v7Estimate(record.raw)+'</b></span><span>Calibrata V7 <b>'+v7Estimate(record.calibrated)+'</b></span>'+
   '<span>P fair <b>'+v7Estimate(record.fair)+'</b></span><span>Quota '+(source.quote_status==='cached_stable'?'da cache':'rilevata')+
   '<b>'+esc(record.quote?.bookmaker||'—')+'</b></span></div>':'';
  const calibration=v7?.calibration==='bounded_update_applied'?'Correzione verificata nel ciclo V7':'Peso di riferimento V7';
  const technical=v7?'<details data-v7-details'+(detailsOpen?' open':'')+'><summary>Quote, probabilità e gol attesi</summary>'+metrics+
   '<p>'+calibration+' · '+(v7.data_status==='team_history'?'Storico squadre disponibile':'Dati limitati')+'</p>'+
   goalPanels({fixture:m.fixture,multimarket:{rates:v7.rates,observed_goal_means:{version:'observed-goal-means-v3',teams:v7.means}}})+
   modelReferences(v7)+'</details>':'';
  return '<section class="mx-v7-panel mx-v7-published" aria-label="Selezioni prematch V7"><header><small>MOTORE V7 · PREMATCH</small><small>'+
   esc(services.timestamp?.(v7?.captured_at)||'')+'</small></header>'+
   (view.triad?triadPanel(view,false,m):
    (!primary?'<p class="mx-v7-empty">Nessuna proposta principale con quota verificata e criteri soddisfatti.</p>':'')+
    (rows?'<ul>'+rows+'</ul>':''))+technical+'</section>';
 }
 function v7Panel(m,services={},compact=false){
  const v7=m.multimarket?.matrix?.v7;
  const start=Date.parse(m.fixture?.kickoff), observed=Date.parse(v7?.captured_at);
  if(v7?.version!==V7||v7.status!=='shadow'||start>Date.now()||!Number.isFinite(observed)||!(observed<start)||
     Date.parse(v7.kickoff)!==start||String(m.fixture?.fixture_id)!==v7.fixture_id)return '';
  const sources=new Map(rowsOf(m).map(r=>[r.id,r]));
  const estimate=v=>pct(Number.isFinite(v)?100*v:null);
  const model=(key,signal)=>{
   if(!signal?.market_id)return null;
   if(['gold','platinum','radar_blu'].includes(key)){
    const r=sources.get(signal.market_id);
    return r?{label:r.label,odd:r.odd,calibrated:Number.isFinite(r.statistical_pct)?r.statistical_pct/100:null}:null;
   }
   return v7.markets?.[signal.market_id];
  };
  const signal=(key)=>v7.signals?.[key];
  const line=model('lineare',signal('lineare'));
  if(compact)return line?'<small class="mx-v7-compact"><b>Archivio V7 · Lineare</b> '+esc(line.label)+' · '+estimate(line.calibrated)+'</small>':'';
  const rows=Object.entries(V7_ROLES).map(([key,name])=>{
   const choice=signal(key),row=model(key,choice);
   if(!row)return '';
   const reasons=(choice.reasons||[]).map(reason=>V7_REASONS[reason]).filter(Boolean);
   return '<li><span>'+name+'</span><b>'+esc(row.label)+'</b><strong>'+estimate(row.calibrated)+'</strong>'+
    (Number.isFinite(row.odd)?'<small>Quota osservata '+num(row.odd,2)+'</small>':'')+
    (reasons.length?'<small>'+esc(reasons.join(' · '))+'</small>':'')+'</li>';
  }).join('');
  const main=line||model('studio',signal('studio'));
  const quote=main?.quote;
  const movement=main?.features;
  const calibration=v7.calibration==='bounded_update_applied'?'Correzione verificata nel ciclo V7':'Peso di riferimento V7';
  const details=main?'<div class="mx-v7-odds"><span>Prima → ultima quota <b>'+num(quote?.first_odd,2)+' → '+num(main.odd,2)+'</b></span><span>Quota ultimo tratto <b>'+pct(movement?.delta_pct)+'</b></span><span>OCI <b>'+ociLabel(movement)+'</b></span><span>Aggio <b>'+pct(movement?.margin_pct)+'</b></span></div>'+
   '<div class="mx-v7-odds"><span>Poisson originale <b>'+estimate(main.raw)+'</b></span><span>Calibrata V7 <b>'+estimate(main.calibrated)+'</b></span><span>P fair <b>'+estimate(main.fair)+'</b></span><span>Quota <b>'+(!quote?'Da acquisire':quote.quote_status==='cached_stable'?'Da cache':'Rilevata prematch')+'</b></span></div>':'';
  return '<section class="mx-v7-panel" aria-label="Archivio V7"><header><div><small>ARABSNIPER V7 · ARCHIVIO</small><h3>Proposte prematch</h3></div><small>'+esc(services.timestamp?.(v7.captured_at)||'Rilevazione prematch')+'</small></header>'+
   (rows?'<ul>'+rows+'</ul>':'<p>Dati insufficienti per una proposta V7.</p>')+
   '<details><summary>Probabilità, quote e gol attesi V7</summary>'+details+
   '<p>'+calibration+' · '+(v7.market_projection?'Linee con P fair disponibili':'Stima da statistiche squadra')+'</p>'+
   goalPanels({...m,multimarket:{rates:v7.rates,observed_goal_means:{teams:v7.means}}})+'</details></section>';
 }
 function matrixDetail(m,rows,services,origin){
  const tierOptions={archived:(services.phase||phase)(m)!=='upcoming',kickoff:m.fixture?.kickoff,monitoring:m.multimarket?.matrix?.quote_monitoring};
  const signals=new Set(marketSignals(rowsOf(m),tierOptions).map(r=>r.id));
  const platinum=new Set(platinumSignals(rowsOf(m),tierOptions).map(r=>r.id));
  const active=publishedView(m),study=!active&&!platinum.size&&!bestOpportunity(rowsOf(m),tierOptions)?{kickoff:m.fixture?.kickoff}:null;
  const teams=active?.v7?{...m,multimarket:{...m.multimarket,rates:active.v7.rates}}:m;
  return '<div class="mx-detail"><p class="mx-explanation">'+rows.length+' esiti in questa vista. Quote, OCI e aggio della stessa linea e periodo.</p>'+
   '<div class="mx-table" role="table" aria-label="Matrice delle opportunità"><div class="mx-table-head" role="row">'+['Mercato','Statistica','Prima → attuale','OCI','Aggio','P fair'].map(t=>'<div role="columnheader">'+t+'</div>').join('')+'</div>'+rows.map(r=>marketRow({...r,...origin(r)},services,{study,v7:active?.v7,marketSignal:signals.has(r.id),platinum:platinum.has(r.id)})).join('')+'</div>'+
   '<details class="mx-method"><summary>Statistiche delle squadre</summary>'+teamProfiles(teams)+'</details>'+
   '<details class="mx-method"><summary>Come leggere i valori</summary><p>Aggio: competitività dei prezzi, non misura di liquidità. OCI: movimento delle quote, non volume di denaro. La sensibilità prudente non è un intervallo di confidenza. Il valore asiatico include rimborsi e mezzi esiti.</p></details></div>';
 }
 function updateModal(resetScroll=false){
  if(!dialog)return;
  if(originTrigger&&dialog.contains(originTrigger))closeOrigin();
  const m=(payload?.matches||[]).find(x=>String(x.fixture?.fixture_id)===modalFixtureId);
  if(!m){closeModal();return;}
  const focused=dialog.contains(document.activeElement)?document.activeElement?.dataset?.mxSection:null;
  const closeFocused=document.activeElement?.hasAttribute('data-mx-close');
  const instrumentFocused=document.activeElement?.hasAttribute('data-mx-instrument');
  const active=publishedView(m);
  const advancedOpen=!!dialog.querySelector('[data-v7-advanced]')?.open;
  const detailsOpen=!!dialog.querySelector('[data-v7-details]')?.open;
  const historyOpen=new Set([...dialog.querySelectorAll('[data-mx-triad-history][open]')].map(el=>el.dataset.mxTriadHistory));
  const scroll=resetScroll?0:dialog.querySelector('.mx-modal-scroll')?.scrollTop||0;
  const tier=cockpitTier(m,helpers);dialog.className='mx-modal mx-tone-'+tier.tone;
  const tabs='<nav class="mx-modal-tabs" aria-label="Mercati della matrice">'+Object.entries(MATRIX_SECTIONS).map(([k,l])=>'<button type="button" data-mx-section="'+k+'" aria-pressed="'+(modalSection===k)+'">'+esc(l)+'</button>').join('')+'</nav>';
  const live=m._gold_history?'<div data-live-slot="panel">'+(helpers.livePanel?.(m)||'')+'</div>':'';
  const reference=!active||m._gold_history?historyProposal(m,helpers,{archived:phase(m)!=='upcoming',monitoringClosed:(helpers.phase||phase)(m)!=='upcoming',kickoff:m.fixture?.kickoff,monitoring:m.multimarket?.matrix?.quote_monitoring,lastProposal:m.multimarket?.matrix?.last_proposal}):'';
  const all=rowsOf(m),detailRows=sectionRows(all,modalSection);
  const origin=originsForMatch(m,active?.v7);
  const detail=quoteBoard(all,helpers,!active&&tier.tone==='studio'?{profiles:m.multimarket?.profiles,home:m.fixture?.home,away:m.fixture?.away,kickoff:m.fixture?.kickoff}:null)+
   matrixDetail(m,detailRows,helpers,origin);
  dialog.innerHTML='<header class="mx-modal-header"><div>'+matchBadge(tier)+'<h2 id="mx-modal-title">'+esc(m.fixture?.match)+'</h2><small>'+esc(m.fixture?.country)+' · '+esc(m.fixture?.league)+'</small></div><button type="button" data-mx-close aria-label="Chiudi matrice" autofocus>×</button></header>'+
   (active?'':tabs)+'<div class="mx-modal-scroll">'+(active?publishedPanel(m,active,helpers,detailsOpen)+live+
    '<details class="mx-v7-advanced" data-v7-advanced'+(advancedOpen?' open':'')+'><summary>Analisi completa dei mercati</summary>'+
    tabs+cockpit(m,helpers,false,origin)+reference+detail+'</details>':
    v7Panel(m,helpers)+cockpit(m,helpers,false,origin)+live+reference+detail)+
   '<p class="mx-caption">Analisi '+esc(helpers.timestamp?.(active?.v7?.captured_at||m.multimarket?.captured_at)||m.multimarket?.captured_at||'non disponibile')+' · Modello '+esc(active?V7:m.multimarket?.model_id||'non disponibile')+'</p></div>';
  dialog.querySelector('.mx-modal-scroll').scrollTop=scroll;
  dialog.querySelectorAll('[data-mx-triad-history]').forEach(el=>{el.open=historyOpen.has(el.dataset.mxTriadHistory);});
  if(focused)dialog.querySelector('[data-mx-section="'+focused+'"]').focus();
  else if(closeFocused)dialog.querySelector('[data-mx-close]').focus();
  else if(instrumentFocused)dialog.querySelector('[data-mx-instrument]')?.focus();
 }
 function openModal(id){
  instrumentId=null;
  if(dialog){
   dialog.querySelectorAll('details[open]').forEach(el=>{el.open=false;});
   modalFixtureId=id;modalSection='targets';updateModal(true);return;
  }
  modalFixtureId=id;modalSection='targets';
  dialog=document.createElement('dialog');dialog.className='mx-modal';dialog.setAttribute('aria-labelledby','mx-modal-title');dialog.setAttribute('aria-modal','true');
  document.body.append(dialog);bodyOverflow=document.body.style.overflow;document.body.style.overflow='hidden';
  const instance=dialog;
  dialog.addEventListener('close',()=>releaseModal(instance),{once:true});
  dialog.addEventListener('cancel',e=>{e.preventDefault();closeModal();});
  dialog.addEventListener('click',e=>{
   if(e.target.closest?.('[data-mx-close]')){closeModal();return;}
   const tab=e.target.closest?.('[data-mx-section]');
   if(tab){modalSection=tab.dataset.mxSection;updateModal(!dialog.querySelector('[data-v7-advanced]'));return;}
   if(e.target===dialog){const r=dialog.getBoundingClientRect();if(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom)closeModal();}
  });
  dialog.addEventListener('change',e=>{if(e.target.hasAttribute('data-mx-instrument')){instrumentId=e.target.value||null;updateModal();dialog.querySelector('[data-mx-instrument]')?.focus();}});
  dialog.addEventListener('keydown',e=>{
   if(e.key!=='Tab')return;
   const items=[...dialog.querySelectorAll('button:not([disabled]),summary,a[href],input:not([disabled]),select:not([disabled]),[tabindex="0"]')].filter(n=>n.getClientRects().length);
   const first=items[0],last=items.at(-1),active=document.activeElement;
   if(e.shiftKey&&(active===first||!dialog.contains(active))){e.preventDefault();last?.focus();}
   else if(!e.shiftKey&&(active===last||!dialog.contains(active))){e.preventDefault();first?.focus();}
  });
  updateModal();if(dialog){dialog.showModal();dialog.querySelector('[data-mx-close]').focus();}
 }
 function proposalData(m,helpers={}){
  const active=publishedView(m);
  if(active){
   const pick=active.primary;
   if(!pick)return null;
   return {title:active.triad?TRIAD.most_probable:V7_HEADLINE,label:proposalLabel(pick.record.label,pick.source.spec),odd:pick.record.odd,first:pick.record.quote?.first_odd,
    note:quoteStateLabel(pick.signal,pick.source),
    probability:100*pick.record.calibrated,v7:true};
  }
  const tier=cockpitTier(m,helpers),star=!m._gold_history?starredStudyRow(m):null;
  const radar=!m._gold_history?marketSignals(rowsOf(m),{archived:(helpers.phase||phase)(m)!=='upcoming',kickoff:m.fixture?.kickoff})[0]:null;
  const row=tier.row||star||radar||(!m._gold_history?studyDefaultRow(m):null);
  if(!row)return null;
  const starred=tier.tone==='studio'&&(row===star||row===radar);
  const title=tier.row?'Proposta '+tier.name:starred?'Miglior spunto Blu · solo studio':'Miglior proposta Studio · statistica';
  const saved=tier.tone==='studio'?studyObservation(row,{kickoff:m.fixture?.kickoff}):null;
  const odd=saved?.odd??(priced(row)?row.odd:null);
  const note=saved?'Ultima osservata · da confermare':row.quote_source==='synthetic_combo'?'Quota sintetica PT × ST':row.quote_status==='cached_stable'?'Quota da cache':priced(row)?'Quota osservata':'Quota non disponibile';
  return {title,label:row.label,odd,note,probability:row.statistical_pct};
 }
 function compactProposal(m,helpers={},view=publishedView(m)){
  if(view?.triad)return '<section class="mx-compact-triad" data-fixture="'+esc(simId(m))+'">'+triadPanel(view,true,m)+'</section>';
  const proposal=proposalData(m,helpers);
  if(!proposal)return '<div class="mx-compact-proposal"><small>Nessuna proposta principale disponibile</small></div>';
  const {title,label,odd,first,note,probability,v7}=proposal;
  return '<section class="mx-compact-proposal" aria-label="Migliore proposta"><div><small>'+esc(title)+'</small><strong>'+esc(label)+'</strong>'+
   (v7?'<small>'+pct(probability)+' · probabilità V7</small>':'')+'</div><div class="mx-compact-proposal-price"><b>'+num(odd,2)+'</b><small>'+esc(note)+'</small>'+
   (v7&&Number.isFinite(first)?'<small>Prima osservata '+num(first,2)+'</small>':'')+'</div></section>';
 }
 function compactQuotes(rows,{kickoff,closed=false}={}){
  const validQuote=value=>Number.isFinite(value)&&value>1?value:null;
  const quotes=[['1','Casa'],['x','Pareggio'],['2','Ospite']].map(([side,label])=>{
   const row=rows.find(r=>r.spec?.kind==='result'&&r.spec.period==='ft'&&r.spec.side===side&&r.spec.line==null&&r.spec.extra==null)||{};
   const saved=studyObservation(row,{kickoff}),source=saved||row,recent=priced(row);
   const first=validQuote(source.first_odd),last=validQuote(saved||recent?source.odd:row.last_odd);
   const firstSeen=Date.parse(source.first_observed_at);
   const single=first===last&&Number.isFinite(firstSeen)&&firstSeen===Date.parse(source.quote_observed_at);
   const delta=(saved||recent)&&first!=null&&last!=null&&!single?Math.round((last/first-1)*1000)/10:null;
   const status=last==null?'':saved?'Ultima':row.quote_status==='cached_stable'?'Cache':recent?'':'Da confermare';
   return {side:side.toUpperCase(),label,first,last,single,delta,status};
  });
  if(quotes.every(({first,last})=>first==null&&last==null))return '';
  return '<div class="mx-compact-quotes" role="group" aria-label="Quote 1X2">'+
   '<div class="mx-compact-quotes-label"><b>1X2</b><span title="Prima quota reale osservata dello stesso bookmaker; non apertura ufficiale">Prima osservata → '+(closed?'Ultima prematch':'Attuale')+'</span></div>'+
   quotes.map(({side,label,first,last,single,delta,status})=>{
    const movement=delta==null?'unknown':delta<0?'down':delta>0?'up':'flat';
    const [arrow,description]={
     unknown:['—',single?'Prima rilevazione':'Variazione non disponibile'],
     down:['↓','Calo'],up:['↑','Rialzo'],flat:['→','Invariata']
    }[movement];
    const change=delta==null?arrow:arrow+' '+signed(delta||0)+'%';
    return '<section aria-label="'+side+' · '+label+'"><div class="mx-compact-quote-line"><b class="mx-compact-side">'+side+'</b><span>'+
     num(first,2)+' → <strong class="mx-compact-price">'+num(last,2)+'</strong></span></div>'+
     '<div class="mx-compact-quote-move"><b data-movement="'+movement+'" title="'+description+'">'+change+'</b>'+
     (status?'<small>'+status+'</small>':'')+'</div></section>';
   }).join('')+'</div>';
 }
 function instrumentDials(m){
  const f=root.ArabLive?.fixture?.(m)||m.fixture||{},status=f.live?.status||f.result?.status||f.status_short;
  const ft=regulationScore(f),ht=halftimeScore(m,f),live=[f.live?.goals?.home,f.live?.goals?.away];
  const time=f.time||'—';
  const entries=ft?[[ft.join('–'),'FT'],[ht?ht.join('–'):'—','PT'],[status||'FT','Stato']]:
   status==='NS'||status==='TBD'?[[time,'Inizio'],['—','PT'],['PRE','Fase']]:
   [[validPair(live)?live.join('–'):'—','Score'],[ht?ht.join('–'):'—','PT'],[status||'—','Stato']];
  return entries.map(([value,label])=>'<div class="ck-dial"><div><strong>'+esc(value)+'</strong><small>'+esc(label)+'</small></div></div>').join('');
 }
 function compactMetrics(p,role,odd){
  const probability=p.record.calibrated;
  const tracks=p.signal.choice_explanation?.independent_tracks;
  const spec=p.source.spec??null, price=p.source.quote_executable===false?null:odd;
  const margin=price==null?null:p.source.selected_margin_pct??p.record.features?.margin_pct;
  return '<span class="ck-stats"><span>P V7 '+(Number.isFinite(probability)?pct(100*probability):'—')+'</span>'+
   qualifications.marketGap(role,probability,p.source.selected_market_fair_pct,price,spec)+
   qualifications.priceMetrics(probability,price,margin,spec)+
   (tracks?'<small>P fair '+v7Estimate(tracks.market?.probability)+' · P Campo '+v7Estimate(tracks.field?.probability)+'</small>':'')+'</span>';
 }
 function card(m,helpers){
  const f=m.fixture||{},a=m.multimarket||{},all=rowsOf(m),fid=String(f.fixture_id);
  const noSnapshot=a.status==='no_prematch_snapshot';
  const tier=cockpitTier(m,helpers);
  const elite=tier.tone==='platinum',view=publishedView(m);
  const stats=view?.v7?.statistics||view?.v7?.rates||{},sum=k=>Number.isFinite(stats['home_'+k])&&Number.isFinite(stats['away_'+k])?stats['home_'+k]+stats['away_'+k]:null;
  const price=side=>{const r=all.find(x=>x.spec?.kind==='result'&&x.spec.period==='ft'&&x.spec.side===side);return r?(studyObservation(r,{kickoff:f.kickoff})?.odd??(priced(r)?r.odd:r.last_odd)):null;};
  const profile=qualifications?.profile(sum('ft'),sum('ht'),price('1'),price('2'))||'';
  const quotes=compactQuotes(all,{kickoff:f.kickoff,closed:m._gold_history||(helpers.phase||phase)(m)!=='upcoming'});
  return '<article class="mx-card mx-compact mx-tone-'+tier.tone+(elite?' mx-card-platinum':'')+'" data-live-fixture="'+esc(fid)+'"><header><div>'+matchBadge(tier)+'<time>'+esc(f.time||'')+'</time><small>'+esc(f.country)+' · '+esc(f.league)+'</small>'+'<h3>'+esc(f.match)+'</h3>'+quotes+leadingProbability(view,m)+profile+'</div><div class="mx-live"><button type="button" class="mx-save" data-mx-save="'+esc(fid)+'" aria-label="Osserva '+esc(f.match)+'" aria-pressed="'+observedFixtures.has(fid)+'">'+(observedFixtures.has(fid)?'★':'☆')+'</button><span data-live-slot="badge">'+(helpers.liveBadge?.(m)||'')+'</span><span data-live-slot="state">'+esc(helpers.stateLabel?.(m)||'')+'</span><span data-live-slot="halftime">'+halfTimeText(helpers.firstHalf?.(m))+'</span></div><div class="ck-dials">'+instrumentDials(m)+'</div>'+'</header>' +
   (m._gold_history?'<div data-live-slot="panel">'+(helpers.livePanel?.(m)||'')+'</div>':'')+
   (noSnapshot&&!view?.commitments?'<p class="mx-explanation">Nessuna analisi prematch salvata per questa partita.</p>':compactProposal(m,helpers,view))+simulatorShell(m,view)+
   (all.length?'<button class="mx-open" type="button" data-mx-open="'+esc(fid)+'" aria-haspopup="dialog">Apri analisi <span>↗</span></button>':'')+'</article>';
 }
 let payload,host,helpers;
 function refreshTriadOutcomes(){
  if(!host)return;
  const matches=new Map((payload?.matches||[]).map(match=>[String(match.fixture?.fixture_id),match]));
  const update=(container,match)=>{
   if(!match)return;
   const dials=container.querySelector('.ck-dials');
   if(dials){const markup=instrumentDials(match);if(dials.innerHTML!==markup)dials.innerHTML=markup;}
   container.querySelectorAll('[data-mx-triad-result]').forEach(slot=>{
    const spec=JSON.parse(slot.dataset.mxTriadResult);
    const badge=triadOutcomeBadge(match,spec,slot.hasAttribute('data-mx-triad-pending'));
    if(slot.innerHTML!==badge)slot.innerHTML=badge;
    const item=slot.closest?.('[data-session-selection],[data-session-alternative]');
    if(item)item.dataset.outcome=triadSettlement(match,spec);
   });
   const summaryEl=container.querySelector('[data-session-summary]');
   if(summaryEl){
    const items=[...container.querySelectorAll('[data-session-selection]')];
    const won=items.filter(i=>i.dataset.outcome==='won').length;
    const lost=items.filter(i=>i.dataset.outcome==='lost').length;
    summaryEl.hidden=!(won||lost);
    if(won||lost){
     summaryEl.setAttribute('role','status');
     summaryEl.setAttribute('aria-label','Esito selezioni: '+won+' vinte, '+lost+' perse');
     summaryEl.innerHTML=(won?'<b class="mx-summary-won">✓ '+won+' VINT'+(won===1?'A':'E')+'</b>':'')+
      (lost?'<b class="mx-summary-lost">✕ '+lost+' PERS'+(lost===1?'A':'E')+'</b>':'');
    }
   }
  };
  host.querySelectorAll('.mx-card[data-live-fixture]').forEach(card=>update(card,matches.get(card.dataset.liveFixture)));
  if(dialog)update(dialog,matches.get(modalFixtureId));
 }
 root.addEventListener?.('arabsniper-live-update',refreshTriadOutcomes);
 function halfTimeText(half){
  if(!half||half.status==='pending')return '';
  if(!half.score)return 'PT · dato non disponibile';
  return '<b>PT '+esc(half.score)+'</b> · '+(half.status==='complete'?'concluso':half.stale?'ultimo rilevato':'in corso');
 }
 function render(p,h,services={}){
  bindOriginTooltips();
  if(originTrigger&&h.contains(originTrigger))closeOrigin();
  p=scopePayload(p);payload=p;host=h;helpers=services;
  const all=p.matches||[],rows=all.flatMap(rowsOf),matches=selectMatches(p,state,Date.now(),services.phase||phase);
  const activeMatches=[],inactiveMatches=[];
  for(const m of matches)((p.gold_triad_layout==='ranked'?INACTIVE.includes(m.fixture?.status_short):inactiveWithoutAnalysis(m))?inactiveMatches:activeMatches).push(m);
  const active=all.some(m=>m.multimarket?.matrix?.publication_model===V7);
  const count=key=>key==='all'?all.length:all.filter(m=>matchingRows(m,{...state,category:key,family:'all',period:'all'},Date.now(),services.phase||phase).length).length;
  const options=(items,chosen)=>Object.entries(items).map(([v,l])=>'<option value="'+v+'" '+(v===chosen?'selected':'')+'>'+esc(l)+'</option>').join('');
  const compactFilters=active&&typeof matchMedia==='function'&&matchMedia('(max-width:768px)').matches;
  const quickCategory=key=>['all','playable','premium','blu'].includes(key);
  const filtersOpen=h.querySelector?.('.ck-filter-box')?.open??(typeof matchMedia==='function'&&matchMedia('(min-width:769px)').matches);
  h.innerHTML=(p._gold_loading?'<p class="mx-loading-notice" role="status">Elenco parziale · caricamento in corso. Conteggi e confronti riguardano solo le partite già ricevute.</p>':'')+'<section class="mx-dashboard"><header class="mx-heading"><div><span>ARABSNIPER · GOLD</span><h2>Analisi <em>prematch</em></h2><p>Una scelta principale, un’alternativa e un colpaccio quando i dati lo consentono.</p></div><b>'+(active?'GOLD V7':'GOLD v6.1')+'</b></header>'+
   '<div class="ck-mobile-counts">'+[[matches.length,'Partite'],[matches.reduce((n,m)=>n+rowsOf(m).length,0),'Mercati'],[matches.reduce((n,m)=>n+rowsOf(m).filter(r=>Number.isFinite(r.delta_pct)&&r.delta_pct!==0).length,0),'Mov.'],[new Set(matches.map(m=>m.fixture?.league).filter(Boolean)).size,'Leghe']].map(([n,l])=>'<span><b>'+n+'</b>'+l+'</span>').join('')+'</div><div class="mx-counters"><span><b>'+all.length+'</b> partite in whitelist</span><span><b>'+rows.length+'</b> mercati calcolati</span><span><b>'+rows.filter(r=>priced(r)).length+'</b> quote utilizzabili · '+rows.filter(r=>r.quote_status==='cached_stable').length+' da cache</span><span><b>'+all.filter(m=>['gold','platinum'].includes(cockpitTier(m,services).tone)).length+'</b>Gold + Platinum<small>'+(active?'Selezioni del motore V7':'Proposte su 5 mercati gol · Combo PT+ST')+'</small></span></div>'+(!p.gold_scope.ready?'<p class="mx-caption">Dati in aggiornamento alla whitelist: i campionati della versione precedente restano nascosti.</p>':'')+
   '<nav class="mx-categories" aria-label="Lettura del mercato">'+Object.entries(CATEGORIES).filter(([k])=>!compactFilters||quickCategory(k)).map(([k,l])=>'<button type="button" data-mx-category="'+k+'" aria-pressed="'+(state.category===k)+'">'+esc(l)+' <b>'+count(k)+'</b></button>').join('')+'</nav>'+
   '<details class="ck-filter-box" '+(filtersOpen?'open':'')+'><summary>Filtri &amp; Legenda ⚙</summary><nav class="ck-secondary-categories">'+Object.entries(CATEGORIES).filter(([key])=>compactFilters&&!quickCategory(key)).map(([key,label])=>'<button type="button" data-mx-category="'+key+'" aria-pressed="'+(key===state.category)+'">'+esc(label)+'</button>').join('')+'</nav><div class="mx-controls"><label>Mercati<select data-mx-filter="family">'+options(FAMILIES,state.family)+'</select></label><label>Periodo<select data-mx-filter="period">'+options({all:'Tutti i periodi',ft:'Finale',ht:'Primo tempo',sh:'Secondo tempo'},state.period)+'</select></label>'+
   '<label>Stato<select data-mx-filter="phase">'+options({all:'Tutte le partite',upcoming:'Da iniziare',live:'In corso',finished:'Terminate',other:'Rinviate / altri stati'},state.phase)+'</select></label><label>Ordine<select data-mx-filter="sort">'+options({time:'Orario partita',oci:'OCI più alto',odd:'Quota più alta',value:'Criteri interni di valore'},state.sort)+'</select></label>'+
   '<label class="mx-search">Cerca<input type="search" data-mx-filter="search" value="'+esc(state.search)+'" placeholder="Squadra o campionato"></label></div>'+
   (qualifications?.help()||'')+'</details>'+
   '<div class="mx-results" aria-live="polite"><p class="mx-results-count">'+matches.length+' di '+all.length+' partite · '+esc(CATEGORIES[state.category])+'</p>'+
   sessionStrip(matches)+
   (matches.length?activeMatches.map(m=>card(m,services)).join(''):'<div class="mx-empty">Nessuna partita con questi filtri. <button type="button" data-mx-reset>Mostra tutto il palinsesto</button></div>')+
   (inactiveMatches.length?'<details class="mx-reading-help mx-inactive"><summary>Rinviate, annullate o sospese · '+inactiveMatches.length+'</summary>'+inactiveMatches.map(m=>card(m,services)).join('')+'</details>':'')+'</div>'+
   '<p class="mx-caption">'+(p.history_view?'Archivio di ieri: analisi, quote e categorie prematch conservate. Si aggiornano solo i risultati disponibili; le partite senza risultato restano in attesa.':'Ogni Fast ricalcola le analisi prepartita. Gli aggiornamenti del fornitore possono essere meno frequenti; la data delle quote è sempre indicata. Le partite iniziate conservano la previsione prepartita, con punteggio live separato.')+'</p></section>';
  h.onclick=e=>{
   const cardEl=e.target.closest?.('.mx-card[data-live-fixture]');
   const match=cardEl?(payload.matches||[]).find(x=>String(x.fixture?.fixture_id)===cardEl.dataset.liveFixture):null;
   const view=match?publishedView(match):null;
   const toggle=e.target.closest?.('[data-mx-sim-toggle]');
   if(toggle&&cardEl&&match&&view){
    const sim=simulatorState(match),body=cardEl.querySelector('[data-mx-sim-body]');
    sim.open=!sim.open;toggle.setAttribute('aria-expanded',String(sim.open));toggle.querySelector('b').textContent=sim.open?'Chiudi':'Apri';
    if(body){body.hidden=!sim.open;body.innerHTML=sim.open?simulatorPanel(match,view):'';}
    return;
   }
   const tab=e.target.closest?.('[data-mx-sim-view]');
   if(tab&&cardEl&&match&&view){
    const sim=simulatorState(match);sim.view=tab.dataset.mxSimView;sim.index=0;
    const body=cardEl.querySelector('[data-mx-sim-body]');if(body)body.innerHTML=simulatorPanel(match,view);
    const items=simulatorItems(match,sim.view,simulatorMarkets(match,view),sim.horizon);
    updateLeadingProbability(cardEl,match,view,items[0]||null);
    return;
   }
   const horizon=e.target.closest?.('[data-mx-sim-horizon]');
   if(horizon&&cardEl&&match&&view){
    const sim=simulatorState(match);sim.horizon=horizon.dataset.mxSimHorizon;sim.index=0;sim.marketId=null;
    const body=cardEl.querySelector('[data-mx-sim-body]');if(body)body.innerHTML=simulatorPanel(match,view);
    const items=simulatorItems(match,'curve',simulatorMarkets(match,view),sim.horizon);
    updateLeadingProbability(cardEl,match,view,items[0]||null);
    return;
   }
   const node=e.target.closest?.('.mx-sim-node[data-market-id]');
   if(node&&cardEl&&match&&view){
    const sim=simulatorState(match),items=simulatorItems(match,sim.view,simulatorMarkets(match,view),sim.horizon);
    const index=Number(node.dataset.index),entry=items[index];
    if(entry){sim.index=index;sim.marketId=entry.id;sim.focusRole=entryRole(match,view,entry)||sim.focusRole;
     syncTriadFromMarket(cardEl,match,view,entry);updateSimulatorFocus(cardEl,match,view,index,entry);}
    return;
   }
   const alternative=e.target.closest?.('[data-mx-triad-alternative]');
   if(alternative&&cardEl&&match&&view){
    const role=alternative.dataset.mxTriadAlternative,marketId=alternative.dataset.marketId;
    explorationFor(match)[role]=marketId;simulatorState(match).focusRole=role;
    const entry=findSimulatorMarket(simulatorMarkets(match,view),marketId,null);
    if(entry)focusSimulatorEntry(cardEl,match,view,entry);
    refreshCompactTriad(cardEl,match,view);
    return;
   }
   const official=e.target.closest?.('[data-mx-triad-official]');
   if(official&&cardEl&&match&&view){
    const role=official.dataset.mxTriadOfficial;delete explorationFor(match)[role];
    const sim=simulatorState(match);sim.focusRole=role;sim.marketId=null;
    const pick=view.triad?.[role];
    const entry=pick?findSimulatorMarket(simulatorMarkets(match,view),pick.signal?.market_id,pick.signal?.source_market_id):null;
    if(entry)focusSimulatorEntry(cardEl,match,view,entry);
    else updateLeadingProbability(cardEl,match,view,null);
    refreshCompactTriad(cardEl,match,view);
    return;
   }
   const expand=e.target.closest?.('[data-mx-open]'),category=e.target.closest?.('[data-mx-category]'),save=e.target.closest?.('[data-mx-save]');
   if(expand){openModal(expand.dataset.mxOpen);}
   else if(save){const id=save.dataset.mxSave;observedFixtures.has(id)?observedFixtures.delete(id):observedFixtures.add(id);render(payload,host,helpers);}
   else if(category){state.category=category.dataset.mxCategory;if(['combo','platinum'].includes(state.category)){state.family='all';state.period='all';}render(payload,host,helpers);}
   else if(e.target.closest?.('[data-mx-reset]')){Object.assign(state,{category:'all',family:'all',period:'all',phase:'all',sort:'time',search:''});render(payload,host,helpers);}
  };
  h.oninput=e=>{
   const slider=e.target.closest?.('[data-mx-sim-slider]');
   if(!slider)return;
   const cardEl=slider.closest('.mx-card[data-live-fixture]'),id=cardEl?.dataset.liveFixture;
   const match=(payload.matches||[]).find(x=>String(x.fixture?.fixture_id)===id),view=match?publishedView(match):null;
   if(!cardEl||!match||!view)return;
   const sim=simulatorState(match),index=Number(slider.value),items=simulatorItems(match,sim.view,simulatorMarkets(match,view),sim.horizon);
   sim.index=index;const entry=items[index];sim.marketId=entry?.id||null;if(entry?.id)sim.focusRole=entryRole(match,view,entry)||sim.focusRole;
   updateSimulatorFocus(cardEl,match,view,index,entry||null);
  };
  h.onkeydown=e=>{
   if(!['Enter',' '].includes(e.key))return;
   const node=e.target.closest?.('.mx-sim-node[data-market-id]');
   if(node){e.preventDefault();node.click();}
  };
  h.onchange=e=>{const fid=e.target.dataset?.mxInlineInstrument;if(fid!==undefined){inlineInstruments.set(fid,e.target.value||null);const m=(payload.matches||[]).find(x=>String(x.fixture?.fixture_id)===fid);if(m){e.target.closest('.mx-cockpit').outerHTML=cockpit(m,helpers,true);[...h.querySelectorAll('[data-mx-inline-instrument]')].find(x=>x.dataset.mxInlineInstrument===fid)?.focus();}return;}const key=e.target.dataset?.mxFilter;if(key&&key in state){state[key]=e.target.value;render(payload,host,helpers);}};
  updateModal();
 }
 const api={regulationScore,triadOutcome,triadSettlement,publishedView,triadPanel,v7Panel,displayOci,proposalData,compactProposal,compactQuotes,card,operatorFair,observedMeans,goalPanels,studyDefaultRow,historyProposal,cockpitTier,cockpit,instrument,poissonEstimate,studyObservation,monitoringRows,PLATINUM,PLATINUM_POLICY,platinumSignals,flowSignalValid,halfTimeText,MARKET_SIGNAL,marketSignals,comboText,comboTone,comboReasons,extraGoalText,missingQuote,v61Valid,minOdd,MODEL,POLICY,SCOPE,state,render,rowsOf,matchingRows,selectMatches,phase,marketOrigin,marketRow,bestOpportunity,movementSignal,quoteCell,quoteBoard,opportunityPanel,timingContext,scopePayload,goalMarket,maxOdd,minProbability,firstHalfEvidence,coreMarket,sectionRows,simulatorMarkets,simulatorItems,alternativesForRole,quoteAudit,freshnessMarkup,triadCandidateAudit,triadPriceAudit,meanValues,meansCoherent,meansSummary,matchTags,matchMeansBlock,expectedLambda,expectedLambdaLine,sessionBoard,sessionStrip,sessionPlayHint,esc};
 if(typeof module!=='undefined'&&module.exports)module.exports=api;
 root.ArabMatrix=api;
})(typeof window!=='undefined'?window:globalThis);
