const minute=60000;
const roles=['most_probable','recommended_alternative','high_odds_shot'];
function inBand(q){
 const {kind,side,period,line}=q.spec;
 let [lo,hi]=[[1.7,2.15],[1.85,3.5],[3,Infinity]][roles.indexOf(q.role)]||[Infinity,0];
 if(kind==='result'&&side!=='x')hi=Math.min(hi,5);
 if(period==='sh'||['under','no','x'].includes(side))return false;
 if(q.role===roles[2]&&period==='ht'){
  if(kind==='btts'&&side==='yes')hi=6.5;
  if(kind==='total'&&side==='over'&&line===2.5)hi=7.5;
 }
 return q.odd>=lo&&q.odd<=hi;
}

const INTERCEPTOR={over15_ht:['Over 1,5 PT',2,2.99,false,0],over35_ft:['Over 3,5 FT',3,3.99,false,1],gg_ht:['GG PT',4,5.99,true,2],away_ft:['2 FT',3,4.99,false,3],over25_ht:['Over 2,5 PT',3,5.5,true,4],over25_ft:['Over 2,5 FT',2,99,true,5]};
export function interceptorKey(spec){const{kind,period,side,line}=spec;
 if(kind==='total'&&side==='over'&&period==='ht'&&line===1.5)return'over15_ht';
 if(kind==='total'&&side==='over'&&period==='ht'&&line===2.5)return'over25_ht';
 if(kind==='total'&&side==='over'&&period==='ft'&&line===3.5)return'over35_ft';
 if(kind==='total'&&side==='over'&&period==='ft'&&line===2.5)return'over25_ft';
 if(kind==='btts'&&period==='ht'&&side==='yes')return'gg_ht';
 if(kind==='result'&&period==='ft'&&side==='2')return'away_ft';return null;}
const PT_MARKETS=new Set(['over15_ht','gg_ht','over25_ht']);
function ptVolatility(key,q){
 if(!PT_MARKETS.has(key)||!q.pt_volatility)return null;
 const c=q.pt_volatility,floor=key==='over25_ht'?1.2:.9;
 const edge=Number.isFinite(q.fair)&&Number.isFinite(q.odd)?q.fair*q.odd:null;
 const active=!!(c.both_drought&&(c.peak_teams||0)>=1&&edge!==null&&edge>=.95&&Number.isFinite(c.lambda_pt)&&c.lambda_pt>=floor);
 return{active,strong:active&&c.peak_teams===2,both_drought:!!c.both_drought,peak_teams:c.peak_teams??null,
  lambda_pt:Number.isFinite(c.lambda_pt)?c.lambda_pt:null,lambda_source:c.lambda_source||null,lambda_floor:floor,price_edge:edge,home:c.home||null,away:c.away||null};}
function missingProof(key,score,q,priceSupport,ptVol=null,ggGate=false,forteGate=false,over15Gate=false){
 if(['gg_ht','over25_ht'].includes(key)&&!ggGate&&!forteGate){
  const diff=Number.isFinite(q.field)&&Number.isFinite(q.fair)?100*(q.field-q.fair):null;
  if(diff===null)return'manca statistica verificabile per la doppia prova GG/Over 2,5 PT';
  if(diff<-10)return'statistica troppo contraria (oltre 10 punti sotto il fair) per GG/Over 2,5 PT';
  return'mancano due prove buone indipendenti per GG/Over 2,5 PT (PT Volatilità contesto, movimento, steam, prezzo buono mercato)';}
 if(key==='away_ft')return'manca doppia validazione 2 FT';
 if(key==='over25_ft'&&score<4)return'Over 2,5 FT secondario: Forte solo eccezionale con punteggio 4 e cancelli';
 if(PT_MARKETS.has(key)&&!over15Gate&&!ptVol?.active){
  if(!ptVol)return'manca PT Volatilità: digiuno PT e storia prolifica non verificabili';
  if(!ptVol.both_drought)return'manca PT Volatilità: entrambe digiuno PT';
  if(!ptVol.peak_teams)return'manca PT Volatilità: storia prolifica/picco';
  if(ptVol.price_edge===null||ptVol.price_edge<.95)return'manca PT Volatilità: prezzo fair×quota sotto 0,95';
  return'manca PT Volatilità: lambda PT sotto soglia minima';}
 if(Number.isFinite(q.field)&&Number.isFinite(q.fair)){const diff=100*(q.field-q.fair);
  if(diff>=2&&diff<5&&['away_ft','over25_ft'].includes(key))return'statistica in zona trappola +2..+5 sopra il fair';
  if(diff<0)return'statistica sotto il fair';}
 if(!priceSupport){
  if(q.margin>.05)return'prezzo non abbastanza vicino al fair: aggio sopra 5%';
  if(Number.isFinite(q.delta)&&q.delta*100<-.2)return'quota salita: movimento contrario';
  return'manca la prova prezzo vicino al fair con aggio basso';}
 if(!Number.isFinite(q.delta)||q.delta*100<.5)return'manca movimento vero a favore o convergenza';
 return'manca una seconda prova vera';
}
export function scoreInterceptor(q){
 const key=interceptorKey(q.spec);if(!key)return null;
 const[label,lo,hi,strongOnly,priority]=INTERCEPTOR[key];
 const base={market:key,label,odd:q.odd,priority,proofs:[],probability:Number.isFinite(q.field)&&q.field>=0&&q.field<=1?q.field:Number.isFinite(q.probability)?q.probability:null,campo:Number.isFinite(q.field)?q.field:null,fair:q.fair,movement_pp:Number.isFinite(q.delta)?q.delta*100:null,tags:[]};
 if(!(q.odd>=lo&&q.odd<=hi))return{...base,score:0,level:'no_bet',eligible:false,reason:'Quota fuori fascia '+label};
 if(q.margin>.08)return{...base,score:0,level:'no_bet',eligible:false,reason:'Aggio sopra 8%'};
 const move=Number.isFinite(q.delta)?q.delta*100:null;
 if(move!==null&&move<=-.5)return{...base,score:0,level:'no_bet',eligible:false,reason:'Movimento contrario forte'};
 let score=0;const proofs=[];const families=new Set();
 const campoDiff=Number.isFinite(q.field)&&Number.isFinite(q.fair)?100*(q.field-q.fair):null;
 const steamSupport=!!(q.steam&&key!=='away_ft'&&(campoDiff===null||campoDiff>=-10));
 if(steamSupport){score+=1;proofs.push('Steam favorita vulnerabile (supporto)');families.add('steam');}
 const priceSupport=Number.isFinite(q.fair)&&Number.isFinite(q.margin)&&q.margin<=.05&&q.fair*q.odd>=.95&&(move===null||move>=-.2);
 if(priceSupport){score+=1;proofs.push('Prezzo vicino al fair, aggio basso');families.add('market_price');}
 // V8 parity with src/interceptor.py: GG/Over 2,5 PT Intercettata with
 // two good independent proofs; market-specific good price is support
 // only, V8 points never promote to Forte.
 let v8Points=0;const v8Families=new Set();
 const priceGoodMarket=['gg_ht','over25_ht'].includes(key)&&!priceSupport&&Number.isFinite(q.fair)&&q.fair*q.odd>=.94&&Number.isFinite(q.margin)&&q.margin<=.065&&(move===null||move>=-.2);
 if(priceGoodMarket){score+=1;v8Points+=1;v8Families.add('market_price');proofs.push('Prezzo buono per il mercato (fair×quota ≥0,94, aggio ≤6,5%)');families.add('market_price');}
 const ptVol=ptVolatility(key,q);
 if(ptVol?.active){score+=ptVol.strong?2:1.5;
  proofs.push(ptVol.strong?'PT Volatilità forte: entrambe digiuno PT e storia prolifica':'PT Volatilità: entrambe digiuno PT, storia prolifica');
  families.add('pt_volatility');}
 else if(['gg_ht','over25_ht'].includes(key)&&ptVol?.both_drought&&(ptVol.peak_teams||0)>=1){
  score+=1.5;v8Points+=1.5;v8Families.add('pt_volatility');
  proofs.push('PT Volatilità contesto: entrambe digiuno PT, storia prolifica');families.add('pt_volatility');}
 if(campoDiff!==null&&!PT_MARKETS.has(key)){const diff=campoDiff;
  if(diff>=5&&diff<=10){score+=1.5;proofs.push('Campo forte +5..+10');families.add('campo');}
  else if(diff>10){score+=.5;proofs.push('Campo estremo oltre +10 da verificare');}
  else if(diff>=0){score+=.5;proofs.push('Campo sopra fair');}
  if(diff>=2&&diff<5&&['away_ft','over25_ft'].includes(key)){score-=2;proofs.push('Trappola Campo +2..+5');}}
 const movementSupport=move!==null&&move>=.5;
 if(movementSupport){score+=.5;proofs.push('Movimento vero a favore');families.add('market_movement');}
 const convergence=!PT_MARKETS.has(key)&&movementSupport&&campoDiff!==null&&campoDiff>=0;
 if(convergence)proofs.push('Convergenza mercato/statistiche (registrata)');
 const marketReal=priceSupport||movementSupport,extremeCampo=!PT_MARKETS.has(key)&&campoDiff!==null&&campoDiff>10;
 const forteScore=score-v8Points;
 const forteGate=forteScore>=(key==='over25_ft'?4:2.5)&&[...families].filter(f=>!v8Families.has(f)).length>=2&&marketReal&&!(extremeCampo&&!movementSupport);
 const awayGate=key==='away_ft'&&score>=2&&families.size>=2&&marketReal&&campoDiff!==null&&campoDiff>=0&&campoDiff<=10;
 const ggGate=['gg_ht','over25_ht'].includes(key)&&score>=2&&families.size>=2&&
  ['pt_volatility','steam','market_movement'].some(f=>families.has(f))&&(marketReal||priceGoodMarket)&&campoDiff!==null&&campoDiff>=-10;
 const over15Gate=key==='over15_ht'&&priceSupport&&movementSupport;
 const level=forteGate?'forte':key==='away_ft'?(awayGate?'intercettata':score>=1?'osservata':'no_bet'):ggGate||over15Gate?'intercettata':score>=1.5&&!strongOnly?'intercettata':score>=1?'osservata':'no_bet';
 const missing=missingProof(key,score,q,priceSupport,ptVol,ggGate,forteGate,over15Gate);
 return{...base,score,level,proofs,eligible:true,price_support:priceSupport,missing_proof:missing,tags:ptVol?.active?['PT Volatilità']:[],pt_volatility:ptVol,
  shadow:{policy:'INTERCEPTOR_PT_INTERCETTATE_20261219_V8',families:[...families].sort(),campo_diff_pp:campoDiff,steam:!!q.steam,steam_support:steamSupport,movement_support:movementSupport,convergence,extreme_campo:extremeCampo,market_real:marketReal,independent_families:families.size,forte_gate:forteGate,away_gate:awayGate,pt_volatility:ptVol,gg_gate:ggGate,over15_price_movement_gate:over15Gate,price_good_market:priceGoodMarket,forte_score:forteScore},
  reason:level==='osservata'?'Osservata, non validata: '+missing:level==='no_bet'?'Prove insufficienti: '+missing:null};
}
function interceptorRank(c){
 const secondary=c.market==='over25_ft';
 const demotedAway=c.market==='away_ft'&&c.level==='osservata';
 const tier=c.level==='forte'?0:!secondary&&c.level==='intercettata'?1:!secondary&&!demotedAway&&c.level==='osservata'&&c.score>=1?2:demotedAway?2.5:secondary&&['intercettata','osservata'].includes(c.level)?3:!secondary?4:5;
 return[tier,c.pt_volatility?.strong?0:c.pt_volatility?.active?1:2,-c.score,-c.proofs.length,c.priority];
}
export function interceptChoices(choices){
 const ranked=choices.map(scoreInterceptor).filter(Boolean).sort((a,b)=>{
  const x=interceptorRank(a),y=interceptorRank(b);
  return x[0]-y[0]||x[1]-y[1]||x[2]-y[2]||x[3]-y[3]||x[4]-y[4];});
 const eligible=ranked.filter(c=>c.eligible);
 const pick=eligible.find(c=>['forte','intercettata'].includes(c.level))||null; // V8: weak Osservata is a labelled alternative, never the pick
 const alternatives=eligible.filter(c=>c!==pick).slice(0,2).map(c=>({...c,
  display_level:['forte','intercettata'].includes(c.level)?c.level:'osservata',
  validated:['forte','intercettata'].includes(c.level),
  reason:['forte','intercettata'].includes(c.level)?c.reason:'Osservata, non validata: '+(c.missing_proof||'prove insufficienti')}));
 if(!pick){
  const best=eligible[0];
  const reason=best?`NO BET: miglior primario ${best.label} @${best.odd.toFixed(2)} punteggio ${best.score.toFixed(1)}; ${best.missing_proof||'prove insufficienti'}`
   :ranked.length?`NO BET: nessun primario in fascia; più vicino ${[...ranked].sort((a,b)=>a.priority-b.priority)[0].label} @${[...ranked].sort((a,b)=>a.priority-b.priority)[0].odd.toFixed(2)}, ${[...ranked].sort((a,b)=>a.priority-b.priority)[0].reason.toLowerCase()}`
   :'NO BET: nessun mercato primario in fascia';
  return{policy:'INTERCEPTOR_PT_INTERCETTATE_20261219_V8',level:'no_bet',pick:null,alternatives,candidates:eligible,no_bet_reason:reason};
 }
 return{policy:'INTERCEPTOR_PT_INTERCETTATE_20261219_V8',level:pick.level,pick,alternatives,candidates:eligible,no_bet_reason:null};
}
export function decide(g,choices,old,at,slot){
 const prev=old?.current||g.initial, pool=[];
 for(const q of choices){
  const oci=q.trend.oci.findLast(Number.isFinite);
  const gap=q.field-q.fair;
  if(!Number.isFinite(q.field)||!(q.field>0&&q.field<1)||!inBand(q)||q.conflict||
     !Number.isFinite(q.ev)||q.ev<0||gap<0||oci<0||q.margin>.08||q.trend.reversal||
     at-q.provider>slot*minute||q.delta<-.001)continue;
  const aligned=q.field*q.odd>=1&&q.delta>=.001&&oci>0;
  if(q.role===roles[2]&&!aligned)continue;
  const good=aligned&&q.booksCount>=2&&gap>=.005&&gap<=.15&&oci<50;
  const linked=choices.some(x=>x.market!==q.market&&x.spec.kind!==q.spec.kind&&
    x.spec.period===q.spec.period&&[q,x].every(y=>['over','yes'].includes(y.spec.side))&&
    !x.conflict&&x.margin<=.08&&at-x.provider<=slot*minute&&x.delta>=.001&&x.field*x.odd>=1&&x.trend.oci.findLast(Number.isFinite)>0&&!x.trend.reversal);
  const strong=good&&q.margin<=.065&&q.ev>0&&q.persistent&&linked&&!(gap>=.02&&gap<.05);
  const tier=strong?'PLATINUM':good?'GOLD':'BLU';
  const reason=strong?'Convergenza persistente e mercato correlato':good?'Campo e movimento concordi':
    !oci?'Movimento da confermare':!aligned?'Convergenza insufficiente':'Controllo anomalia o OCI';
  pool.push({...q,tier,reason,oci,score:(strong?2:good?1:0)});
 }
 const open=pool.some(q=>q.spec.kind==='total'&&q.spec.period==='ft'&&q.spec.side==='over'&&
  [2.5,3.5].includes(q.spec.line)&&q.field*q.odd>=1&&q.delta>=.001&&q.oci>0);
 const signal=pool.some(x=>x.spec.period==='ft'&&
  ((x.spec.kind==='total'&&x.spec.side==='over'&&[2.5,3.5].includes(x.spec.line))||
   (x.spec.kind==='btts'&&x.spec.side==='yes'))&&(x.field*x.odd>=1||x.delta>=.001&&x.oci>0));
 const current={},changes=[];
 const narrow=(a,b)=>a.kind==='total'&&a.period==='ft'&&a.side==='under'&&a.line===2.5&&
  b.kind==='total'&&b.period==='sh'&&b.side==='over'&&b.line===1.5;
 const under=x=>x.spec.kind==='total'&&x.spec.side==='under';
 const fits=(x,y)=>!(x.role!==y.role&&under(x)&&under(y)&&(g.favorite_gap||x.spec.period===y.spec.period))&&!narrow(x.spec,y.spec)&&!narrow(y.spec,x.spec)&&x.market!==y.market&&!x.excluded.includes(y.index)&&!y.excluded.includes(x.index);
 for(const x of pool){
  if(!['ht','sh'].includes(x.spec.period))continue;
  if(open&&['under','no'].includes(x.spec.side)&&!(x.field*x.odd>=1&&x.delta>=.001&&x.oci>0))x.blocked=true;
  if(['over','yes'].includes(x.spec.side)&&(signal||x.score>0)){
   x.periodSupport=x.spec.period;
   x.reason+=' · Sostegno specifico '+(x.spec.period==='ht'?'PT':'ST');
  }
 }
 const rank=(a,b)=>b.score-a.score||b.probability-a.probability||b.ev-a.ev||(b.history_support||0)-(a.history_support||0);
 // Compare complete boards before assigning the first slot.
 const groups=roles.map(role=>[...pool.filter(x=>x.role===role&&!x.blocked).sort(rank),null]);
 let best=null;
 function visit(i,used){
  if(i<roles.length){
   for(const x of groups[i]){
    if(x&&under(x)&&used.filter(under).length>=2)continue;
    if(x&&!used.every(y=>fits(x,y)&&y.probability>=x.probability))continue;
    visit(i+1,x?[...used,x]:used);
   }
   return;
  }
  const overs=used.filter(x=>x.spec.kind==='total'&&x.spec.side==='over'&&['ht','sh'].includes(x.spec.period));
  const repeats=overs.length-new Set(overs.map(x=>x.spec.period)).size;
  const focus=used.some(x=>x.periodSupport==='ht'&&(signal||x.score>0)&&
    (x.spec.kind==='btts'||x.spec.line===1.5));
  const key=[used.length,used.reduce((n,x)=>n+x.score,0),-repeats,
   Number(signal&&focus),new Set(used.map(x=>x.periodSupport).filter(Boolean)).size];
  const diff=best?key.findIndex((v,j)=>v!==best.key[j]):-1;
  if(!best||(diff>=0&&key[diff]>best.key[diff]))best={key,used};
 }
 visit(0,[]);
 for(const next of best.used)current[next.role]=next;
 for(const role of roles){
  const prior=prev[role], next=current[role];
  const state=!next?'Revocata':!prior||prior.market!==next.market?'Proposta aggiornata':
   prior.tier!==next.tier?'Livello aggiornato':next.score?'Confermata dal mercato':'Mercato in evoluzione';
  if(prior||next)changes.push({role,state,previous:prior&&{market:prior.market,label:prior.label,odd:prior.odd,tier:prior.tier},
   previousAt:old?.at||Date.parse(g.captured)||null,
   reason:next?.reason||'Quota assente, scaduta o criteri non soddisfatti',at});
 }
 // Each replacement must fit between the other official picks.
 const alternatives={};
 for(const [i,role] of roles.entries()){
  const lead=current[role];
  if(!lead)continue;
  const accepted=alternatives[role]=[];
  for(const x of pool.filter(x=>x.role===role&&!x.blocked).sort(rank)){
   if(x.probability>lead.probability)continue;
   if(under(x)&&roles.filter(other=>other!==role&&[current[other],...(alternatives[other]||[])].some(y=>y&&under(y))).length>=2)continue;
   if(roles.every((other,j)=>[current[other],...(alternatives[other]||[])].every(y=>
    !y||fits(x,y)&&(i===j||(i<j?x.probability>=y.probability:x.probability<=y.probability))))){
    accepted.push(x);
    if(accepted.length===2)break;
   }
  }
 }
 return {current,alternatives,changes,captured:g.captured,slot,at,interceptor:interceptChoices(choices)};
}
export function due(watch,scores,now,limitedAt=0){
 return Object.entries(watch||{}).flatMap(([id,g])=>{
  // A rescheduled kickoff reported by the live feed replaces the frozen
  // watch kickoff; otherwise every proximity slot fires at the old time
  // and the odds rows are discarded for a date mismatch.
  const reported=Date.parse(scores?.[id]?.provider_kickoff||'');
  const ko=Number.isFinite(reported)&&['NS','TBD'].includes(scores[id].status||'NS')?reported:Date.parse(g.kickoff), left=(ko-now)/minute;
  if(!/^\d+$/.test(id)||!g.prices?.length||!(left>0)||scores[id]&&!['NS','TBD'].includes(scores[id].status))return [];
  const slot=[5,15,30,60,120].find(t=>{
   const start=ko-t*minute;
   const delayed=limitedAt>0&&limitedAt>=start&&limitedAt<start+5*minute&&now>=limitedAt;
   return left<=t&&left>Math.max(t===15?5:0,t-(delayed?15:5))&&(t!==5||g.priority);
  });
  return slot?[{id,g,ko,slot}]:[];
 }).sort((a,b)=>a.slot-b.slot||Number(b.g.priority)-Number(a.g.priority)||a.ko-b.ko);
}
export function price(raw,p){
 const {kind,period,side,line}=p.spec;
 const bids=kind==='asian_total'?(period==='ht'?[72]:[50,336]):[({result:{ft:1},total:{ft:5,ht:6,sh:26},btts:{ft:8,ht:34,sh:35}})[kind]?.[period]];
 const bid=p.bet&&bids.includes(Number(p.bet))?Number(p.bet):bids[0];
 if(!bid)return;
 const book=raw.bookmakers?.find(b=>String(b.id)===String(p.book));
 const bet=book?.bets?.find(b=>Number(b.id)===bid);
 const labels=kind==='result'?['Home','Draw','Away']:kind==='total'||kind==='asian_total'?['Over '+line,'Under '+line]:['Yes','No'];
 const sides=kind==='result'?['1','x','2']:kind==='total'||kind==='asian_total'?['over','under']:['yes','no'];
 const odds=labels.map(l=>{
  const v=bet?.values?.filter(x=>x.value===l);
  return v?.length===1&&!v[0].suspended?Number(v[0].odd):NaN;
 });
 if(!odds.every(o=>Number.isFinite(o)&&o>1)||!sides.includes(side))return;
 const sum=odds.reduce((s,o)=>s+1/o,0), odd=odds[sides.indexOf(side)];
 if(sum<1||sum>1.3)return;
 return {odd,fair:1/odd/sum,margin:sum-1,ev:Number.isFinite(p.probability)?p.probability*odd-1:null};
}
export function movement(history,now){
 const last=history.at(-1), change=a=>100*(a.odd-last.odd)/a.odd;
 const window=t=>history.find(x=>x.at>=now-t*minute&&x.at<last.at);
 const a=window(60), b=window(15), prev=history.at(-2), before=history.at(-3);
 const out={general:change(history[0]),recent:a?change(a):null,final:b?change(b):null};
 if(before&&before.at<prev.at&&prev.at<last.at){
  const v1=(before.odd-prev.odd)/(prev.at-before.at),v2=(prev.odd-last.odd)/(last.at-prev.at);
  out.reversal=v1*v2<0;out.acceleration=(Math.abs(v2)-Math.abs(v1))*minute;
 }
 return out;
}
export async function collectNear(env,store,s,api,now,cap,clock=Date.now){
 if(!env.OFFICIAL_RESULTS?.head||s.retry_at>now||s.calls>=cap-100)return;
 const day=new Date(now).toISOString().slice(0,10);
 if(s.nearDay!==day){s.nearDay=day;s.nearCalls=0;s.nearVerified=0;s.nearBoards=0;}
 const bucket=env.OFFICIAL_RESULTS;
 const watch={};
 for(const date of new Set([now,now+120*minute].map(t=>new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Rome'}).format(t)))){
  const o=await bucket.get('prematch/watch/'+date+'.json');
  if(o)Object.assign(watch,await o.json());
 }
 for(const [id,g] of Object.entries(watch)){
  if(!g.priority&&s.promoted?.[id]===Date.parse(g.kickoff))g.priority=true;
 }
 const queue=due(watch,s.scores,now,s.nearLimitAt||0);
 s.nearWatched=Object.values(watch).filter(g=>g.version===2&&Date.parse(g.kickoff)>now&&g.prices?.length).length;
 s.nearDue=queue.length;
 let count=0;
 for(const {id,g,ko,slot} of queue){
  if(count>=8)break;
  if(s.nearCalls>=200||s.calls>=cap-100||s.retry_at>now||clock()>=ko)break;
  if(!s.quota||now-s.quota.checked_at>3600000){
   const q=(await api('status')).response;
   if(q?.subscription?.active!==true||!Number.isInteger(q.requests?.current)||!Number.isInteger(q.requests?.limit_day)||s.retry_at>now)return;
   s.quota={current:q.requests.current,limit:q.requests.limit_day,checked_at:now};
  }
  if(s.quota.limit-s.quota.current<=Math.max(1000,Number(env.RESERVE_REQUESTS)||0,s.quota.limit*.1)+100)break;
  const key='prematch/'+id+'/'+ko+'/'+slot+'.json';
  if(s.nearClaims?.[key]||await bucket.head(key)||clock()>=ko)continue;
  s.nearClaims=Object.fromEntries(Object.entries(s.nearClaims||{}).filter(([,t])=>t>now));
  s.nearClaims[key]=ko;s.nearCalls++;count++;
  let data;
  try{data=await api('odds?fixture='+id);}
  catch(error){
   if(error.message==='provider_rate_limit')delete s.nearClaims[key];
   throw error;
  }
  const at=clock();
  if(at>=ko||!Array.isArray(data?.response)||Object.keys(data.errors||{}).length)continue;
  const reported=[...new Set((data.response||[]).filter(r=>String(r.fixture?.id)===id)
   .map(r=>Date.parse(r.fixture.date)).filter(Number.isFinite))];
  if(reported.length===1&&reported[0]!==ko&&reported[0]>at){
   // Kickoff moved: release this slot claim and let due() re-fire at the
   // new time instead of consuming the slot on a date mismatch.
   delete s.nearClaims[key];
   s.scores={...s.scores,[id]:{...(s.scores?.[id]||{}),status:'NS',
    provider_kickoff:new Date(reported[0]).toISOString()}};
   s.nearRescheduled=(s.nearRescheduled||0)+1;
   continue;
  }
  const rows=(data.response||[]).filter(r=>String(r.fixture?.id)===id&&Date.parse(r.fixture.date)===ko&&
    at>=Date.parse(r.update)&&at-Date.parse(r.update)<=3600000);
  const rec={id,ko,slot,at,response:rows};
  await bucket.put(key,JSON.stringify(rec),{onlyIf:{etagDoesNotMatch:'*'}});
  const name='near:'+id, old=await store.get(name);
  // Keep the multi-book ledger outside the small record served to Gold.
  const ledger='prematch/series/'+id+'/'+ko+'.json';
  const saved=g.version===2&&old?.ko===ko&&old.ledger===ledger?await bucket.get(ledger):null;
  const series=saved?await saved.json():old?.ko===ko&&old.series||{}, choices=[];
  for(const watched of g.prices){
   // Primary-watch entries may not know a bookmaker yet (book='*'):
   // discover the first complete same-book pair deterministically.
   let p=watched;
   if(p.book==='*'){
    const candidates=[...new Set(rows.flatMap(r=>(r.bookmakers||[]).map(b=>String(b.id))))]
     .filter(b=>/^\d+$/.test(b)).sort((a,b)=>Number(a)-Number(b));
    const found=candidates.find(b=>rows.some(r=>price(r,{...p,book:b})));
    if(!found)continue;
    p={...p,book:found};
   }
   const points=rows.map(r=>({...price(r,p),provider:Date.parse(r.update)})).filter(x=>x.odd);
   if(points.length!==1)continue;
   const books={};
   for(const r of rows)for(const b of r.bookmakers||[]){
    const q=price(r,{...p,book:String(b.id)});
    if(q&&/^\d+$/.test(String(b.id)))books[b.id]={odd:q.odd,fair:q.fair,provider:Date.parse(r.update)};
   }
   const point=points[0], k=JSON.stringify([p.market,p.book,p.bet]);
   const history=series[k]||=[];
   if(history.length&&history.at(-1).provider>point.provider)continue;
   if(history.at(-1)?.provider===point.provider&&history.at(-1).odd!==point.odd)continue;
   if(!history.length||history.at(-1).provider!==point.provider)history.push({...point,at,books});
   const trend=movement(history,at);
   trend.oci=[Infinity,60,15].map(t=>proximityOCI(history.filter(x=>at-x.at<=t*minute),t));
   const comparison=Number.isFinite(p.field)?p.field-point.fair:0;
   const agreement=!trend.oci[1]||comparison===0?'neutral':
     comparison>0&&trend.oci[1]>0?'aligned':comparison*trend.oci[1]<0?'opposed':'negative';
   const prior=history.at(-2), before=history.at(-3);
   choices.push({...p,agreement,...point,trend,booksCount:Object.keys(books).length,
     delta:prior?point.fair-prior.fair:0,
     persistent:!!before&&prior.fair-before.fair>=.001&&point.fair-prior.fair>=.001});
  }
  choices.sort((a,b)=>(b.ev??-1)-(a.ev??-1));
  let decision;
  if(g.version===2&&clock()<ko){
   const prior=old?.ko===ko&&old?.decision?.captured===g.captured?old.decision:null;
   decision=decide(g,choices,prior,at,Math.max(1,Math.ceil((ko-at)/minute)));
   s.promoted=Object.fromEntries(Object.entries(s.promoted||{}).filter(([,t])=>t>at));
   if(Object.values(decision.current).some(x=>x.score))s.promoted[id]=ko;
   await bucket.put('prematch/decisions/'+id+'/'+ko+'/'+slot+'.json',JSON.stringify({id,ko,decision}),{onlyIf:{etagDoesNotMatch:'*'}});
  }
  if(g.version===2)await bucket.put(ledger,JSON.stringify(series));
  await store.put(name,{ko,at,slot:Math.max(1,Math.ceil((ko-at)/minute)),...(g.version===2?{ledger}:{series}),choices:choices.slice(0,12),decision});
  if(choices.length)s.nearVerified=(s.nearVerified||0)+1;
  if(decision&&Object.keys(decision.current).length)s.nearBoards=(s.nearBoards||0)+1;
  s.nearIds={...s.nearIds,[id]:ko};
  s.nearIds=Object.fromEntries(Object.entries(s.nearIds).filter(([,t])=>t>now));
 }
}
// Same paired operators at both ends. Never infer consensus from one price.
export function proximityOCI(series,windowMinutes){
 const last=series.at(-1);
 if(!last)return null;
 const h=series.filter(x=>last.at-x.at<=windowMinutes*minute);
 if(h.length<2)return null;
 const rows=[];
 for(const id of Object.keys(last.books)){
  const seq=h.map(x=>x.books[id]);
  if(seq.some(x=>!x)||seq[0].provider>=seq.at(-1).provider)continue;
  let turn=0,sign=0;
  const steps=[];
  for(let i=1;i<seq.length;i++){
   const d=Math.sign(seq[i].odd-seq[i-1].odd);
   if(d&&sign&&d!==sign)turn=i-1;
   if(d)sign=d;
   const gap=seq[i].fair-seq[i-1].fair;
   if(i>=seq.length-3&&Math.abs(gap)>=.001)steps.push(Math.sign(gap));
  }
  const pos=steps.filter(x=>x>0).length;
  rows.push({sign,delta:100*(seq.at(-1).fair-seq[turn].fair),
   hours:Math.max(.25,(last.at-h[turn].at)/3600000),
   persistence:steps.length&&seq.length>=3?Math.max(pos,steps.length-pos)/steps.length:0});
 }
 const agree=[1,-1].map(d=>rows.filter(r=>r.sign===d)).find(a=>a.length>=2&&a.length>rows.length/2);
 if(!agree)return null;
 const median=k=>{const a=agree.map(r=>r[k]).sort((a,b)=>a-b);return (a[Math.floor(a.length/2)]+a[Math.floor((a.length-1)/2)])/2;};
 const d=median('delta'),p=median('persistence');
 return Math.abs(d)<.1?0:Math.sign(d)*(40*Math.min(Math.abs(d)/4,1)+25*agree.length/rows.length+
  10*Math.min(Math.abs(d)/median('hours')/1.5,1)+(p>0&&p<1?15:0)+10*Math.min(rows.length/8,1));
}
