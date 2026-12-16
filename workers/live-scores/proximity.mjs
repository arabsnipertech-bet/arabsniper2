const minute=60000;
export function due(watch,scores,now){
 return Object.entries(watch||{}).flatMap(([id,g])=>{
  const ko=Date.parse(g.kickoff), left=(ko-now)/minute;
  if(!/^\d+$/.test(id)||!g.prices?.length||!(left>0)||scores[id]&&!['NS','TBD'].includes(scores[id].status))return [];
  const slot=[5,15,30,60,120].find(t=>left<=t&&left>t-5&&(t!==5||g.priority));
  return slot?[{id,g,ko,slot}]:[];
 }).sort((a,b)=>a.slot-b.slot||Number(b.g.priority)-Number(a.g.priority)||a.ko-b.ko);
}
export function price(raw,p){
 const {kind,period,side,line}=p.spec;
 const bid=({result:{ft:1},total:{ft:5,ht:6,sh:26},btts:{ft:8,ht:34,sh:35}})[kind]?.[period];
 if(!bid||p.bet&&Number(p.bet)!==bid)return;
 const book=raw.bookmakers?.find(b=>String(b.id)===String(p.book));
 const bet=book?.bets?.find(b=>Number(b.id)===bid);
 const labels=kind==='result'?['Home','Draw','Away']:kind==='total'?['Over '+line,'Under '+line]:['Yes','No'];
 const sides=kind==='result'?['1','x','2']:kind==='total'?['over','under']:['yes','no'];
 const odds=labels.map(l=>{
  const v=bet?.values?.filter(x=>x.value===l);
  return v?.length===1&&!v[0].suspended?Number(v[0].odd):NaN;
 });
 if(!odds.every(o=>Number.isFinite(o)&&o>1)||!sides.includes(side))return;
 const sum=odds.reduce((s,o)=>s+1/o,0), odd=odds[sides.indexOf(side)];
 if(sum<1||sum>1.3)return;
 return {odd,fair:1/odd/sum,margin:sum-1,ev:p.probability*odd-1};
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
 if(s.nearDay!==day){s.nearDay=day;s.nearCalls=0;}
 const bucket=env.OFFICIAL_RESULTS;
 const watch={};
 for(const date of new Set([now,now+120*minute].map(t=>new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Rome'}).format(t)))){
  const o=await bucket.get('prematch/watch/'+date+'.json');
  if(o)Object.assign(watch,await o.json());
 }
 let count=0;
 for(const {id,g,ko,slot} of due(watch,s.scores,now)){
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
  const data=await api('odds?fixture='+id), at=clock();
  if(at>=ko)continue;
  const rows=(data.response||[]).filter(r=>String(r.fixture?.id)===id&&Date.parse(r.fixture.date)===ko&&
    at>=Date.parse(r.update)&&at-Date.parse(r.update)<=3600000);
  const rec={id,ko,slot,at,response:rows};
  await bucket.put(key,JSON.stringify(rec),{onlyIf:{etagDoesNotMatch:'*'}});
  const name='near:'+id, old=await store.get(name);
  const series=old?.ko===ko?old.series:{}, choices=[];
  for(const p of g.prices){
   const points=rows.map(r=>({...price(r,p),provider:Date.parse(r.update)})).filter(x=>x.odd);
   if(points.length!==1)continue;
   const point=points[0], k=JSON.stringify([p.market,p.book,p.bet]);
   const history=series[k]||=[];
   if(history.length&&history.at(-1).provider>point.provider)continue;
   if(history.at(-1)?.provider===point.provider&&history.at(-1).odd!==point.odd)continue;
   if(!history.length||history.at(-1).provider!==point.provider)history.push({...point,at});
   const trend=movement(history,at);
   const comparison=p.probability-point.fair;
   const agreement=trend.recent==null||trend.recent===0||comparison===0?'neutral':
     comparison>0&&trend.recent>0?'aligned':comparison*trend.recent<0?'opposed':'negative';
   choices.push({label:p.label,book:p.book,role:p.role,agreement,...point,trend});
  }
  choices.sort((a,b)=>b.ev-a.ev);
  await store.put(name,{ko,at,slot,series,choices});
  s.nearIds={...s.nearIds,[id]:ko};
  s.nearIds=Object.fromEntries(Object.entries(s.nearIds).filter(([,t])=>t>now));
 }
}
