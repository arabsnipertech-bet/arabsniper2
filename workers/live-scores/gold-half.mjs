// Private first-half watch. Only a price observed while the contract is open can create an entry.
const minute = 60_000;
const day = 24 * 60 * minute;
const iso = t => new Date(t).toISOString();
const pair = g => Number.isInteger(g?.home) && Number.isInteger(g?.away) && g.home >= 0 && g.away >= 0;
const finalHalf = new Set(['HT','2H','ET','BT','P','FT','AET','PEN']);
const voidStatus = new Set(['CANC','ABD','AWD','WO']);
const dateRome = t => new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Rome'}).format(t);
const nameOf = name => String(name || '').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
const halfNames = new Set(['over under line 1st half','goal line 1st half','goals over under first half',
  'goals over under 1st half','total goals 1st half','1st half goal line','first half goal line',
  'first half goals','1st half goals','first half goals over under','1st half goals over under',
  'goals over under 1h','total goals first half','first half total goals','1st half total goals',
  'over under 1st half','over under first half','over under line first half']);
export const halfMarkets = rows => (rows||[]).filter(r=>halfNames.has(nameOf(r.name))).map(r=>Number(r.id)).filter(Number.isInteger);

export function observeHalf(raw, score, ids, now){
  const out={state:'price_missing',at:iso(now)};
  if(!raw?.fixture||String(raw.fixture.id)!==String(score?.fixture_id))return out;
  const priceTime=Date.parse(raw.update);
  const localTime=Date.parse(score.observed_at);
  const clock=raw.fixture.status||{};
  const phase=clock.short||({'first half':'1H','1st half':'1H','halftime':'HT','half time':'HT','second half':'2H','2nd half':'2H'}[nameOf(clock.long)]);
  const liveGoals={home:raw.teams?.home?.goals,away:raw.teams?.away?.goals};
  const hasScore=pair(liveGoals);
  const contemporaneous=Number.isFinite(localTime)&&localTime<=now&&now-localTime<=minute&&!score.refresh_failed;
  if(!Number.isFinite(priceTime)||priceTime>now||now-priceTime>minute||(!hasScore&&!contemporaneous))
    return {...out,state:'stale_or_missing'};
  if(raw.status?.stopped!==false||raw.status?.blocked!==false||raw.status?.finished!==false)
    return {...out,state:'suspended'};
  if(score.status!=='1H'||phase&&phase!=='1H'||!phase&&!contemporaneous||score.refresh_failed||
      !Number.isInteger(clock.elapsed)&&!contemporaneous)return {...out,state:'clock_unverified'};
  const elapsed=Number.isInteger(clock.elapsed)?clock.elapsed:score.elapsed;
  const goals=hasScore?liveGoals:score.goals;
  if(!pair(goals)||!Number.isInteger(elapsed)||elapsed<0)return {...out,state:'score_missing'};
  if(hasScore&&pair(score.goals)&&(score.goals.home!==goals.home||score.goals.away!==goals.away))
    return {...out,state:'score_disagreement'};
  if(elapsed<30)return {...out,state:'before_window',elapsed};
  if(goals.home+goals.away)return {...out,state:'goal_before_entry',elapsed};
  const offers=[];
  for(const market of raw.odds||[]){
    if(!ids.includes(Number(market.id))||!halfNames.has(nameOf(market.name)))continue;
    for(const v of market.values||[]){
      const value=String(v.value||'').trim();
      const over=nameOf(value)==='over'&&Number(v.handicap)===.5||/^over\s+0[.,]5$/i.test(value)&&
        (v.handicap==null||Number(v.handicap)===.5);
      const odd=Number(v.odd);
      if(over&&v.suspended===false&&Number.isFinite(odd)&&odd>1)
        offers.push({odd,bet_id:market.id,provider_at:raw.update,source:'API-Football',bookmaker:raw.bookmaker?.name||null});
    }
  }
  if(!offers.length)return {...out,elapsed,state:'market_missing',goals};
  if(new Set(offers.map(v=>v.odd)).size!==1)return {...out,state:'ambiguous_price',elapsed,goals};
  return {...out,...offers[0],elapsed,goals,state:offers[0].odd>=2?'eligible':'below_threshold'};
}

export function updateHalf(previous, group, score, observation, now){
  const state=previous||{fixture_id:group.fixture_id,group,observations:[],entry:null};
  if(observation){
    const same=state.observations.at(-1)?.at===observation.at;
    if(!same)state.observations.push(observation);
    if(observation.state==='eligible'&&!state.entry&&group.group==='down'&&group.opening_in_range)
      state.entry={...observation,published_at:iso(now)};
    if(observation.state==='eligible'&&!state.control_entry)state.control_entry={...observation,observed_at:iso(now)};
    state.current=observation;
  }
  if(voidStatus.has(score?.status))state.settlement={status:'void',net_units:state.entry?0:null};
  else if(finalHalf.has(score?.status)&&pair(score.halftime)){
    const goals=score.halftime.home+score.halftime.away;
    state.halftime=score.halftime;
    state.settlement={status:state.entry?(goals?'won':'lost'):'no_bet',
      net_units:state.entry?(goals?state.entry.odd-1:-1):null,
      control_units:state.control_entry?(goals?state.control_entry.odd-1:-1):null};
  }
  state.score_status=score?.status||null;
  return state;
}

export async function collectHalf(env, store, state, api, now, clock=()=>now){
  if(!env.OFFICIAL_RESULTS||!state.quota)return;
  const bucket=env.OFFICIAL_RESULTS;
  const dates=[dateRome(now),dateRome(now-day)];
  if(!state.gold_watch_at||now-state.gold_watch_at>=5*minute){
    const groups={};
    for(const d of dates){
      const o=await bucket.get('gold-live/watch/'+d+'.json');
      if(o)Object.assign(groups,await o.json());
    }
    state.gold_watch=groups;state.gold_watch_at=now;
  }
  for(const [id,g] of Object.entries(state.gold_watch||{})){
    const start=Date.parse(g.kickoff), score=state.scores[id];
    if(!/^\d+$/.test(id)||!Number.isFinite(start)||!score||now<start||now-start>day)continue;
    const storageKey='gold-half:'+id;
    const old=await store.get(storageKey);
    let observation=null;
    if(score.status==='1H'&&Number.isInteger(score.elapsed)&&!(state.retry_at>now)){
      if(pair(score.goals)&&score.goals.home+score.goals.away>0&&!score.refresh_failed){
        observation={state:'goal_before_entry',at:iso(now),elapsed:score.elapsed,goals:score.goals};
      }else if(score.elapsed>=28){
        if(!state.gold_catalog_at||now-state.gold_catalog_at>=day){
          const catalog=await api('odds/live/bets');
          state.gold_ids=halfMarkets(catalog.response);state.gold_catalog_at=now;
        }
        if(state.gold_ids?.length){
          const data=await api('odds/live?fixture='+encodeURIComponent(id));
          observation=observeHalf(data.response?.find(r=>String(r.fixture?.id)===id),score,state.gold_ids,clock());
        }else observation={state:'catalog_missing',at:iso(now)};
      }
    }
    if(!old&&!observation&&!finalHalf.has(score.status)&&!voidStatus.has(score.status))continue;
    const priorSummary=JSON.stringify([old?.score_status,old?.settlement,old?.halftime]);
    const record=updateHalf(old,g,score,observation,clock());
    if(!observation&&!old?.archive_pending&&priorSummary===JSON.stringify([record.score_status,record.settlement,record.halftime]))continue;
    // The durable record is the authenticated publication. A failed archive copy is retried.
    await store.put(storageKey,{...record,archive_pending:true});
    const archiveKey='gold-live/audit/'+dateRome(start)+'/'+id+'.json';
    delete record.archive_pending;
    await bucket.put(archiveKey,JSON.stringify(record),{httpMetadata:{contentType:'application/json'}});
    await store.put(storageKey,record);
  }
}
