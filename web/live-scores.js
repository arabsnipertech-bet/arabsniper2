/* Independent display overlay: never mutates the prematch payload. */
(function(root){
  const ACTIVE=new Set(['1H','HT','2H','ET','BT','P','LIVE']);
  const FINAL=new Set(['FT','AET','PEN']);
  const HALF_COMPLETE=new Set(['HT','2H','ET','BT','P','FT','AET','PEN']);
  const ADMIN={PST:'Rinviata',CANC:'Annullata',ABD:'Abbandonata',AWD:'Assegnata a tavolino',WO:'Walkover',SUSP:'Sospesa',INT:'Interrotta'};
  const validScore=s=>s&&Number.isInteger(s.home)&&Number.isInteger(s.away)&&s.home>=0&&s.away>=0;
  const finalScore=l=>FINAL.has(l?.status)&&(validScore(l.fulltime)||l.status==='FT'&&validScore(l.goals));
  const savedScore=r=>({home:r?.home_ft,away:r?.away_ft});
  const observationTime=l=>Date.parse(l?.observed_at)||0;
  let scores={},enabled=false,polling=false,lastPollAt=0,staleAfter=300000;
  function reconcile(previous,row) {
    if(!previous)return row;
    if(observationTime(row)<observationTime(previous)||finalScore(previous)&&!FINAL.has(row.status))return previous;
    const next={...row};
    if(HALF_COMPLETE.has(next.status)&&!validScore(next.halftime)&&HALF_COMPLETE.has(previous.status)&&validScore(previous.halftime)){
      next.halftime=previous.halftime;
      next.halftime_observed_at=previous.halftime_observed_at||previous.observed_at;
    }
    if(finalScore(previous)&&!finalScore(next)){
      next.status=previous.status;
      next.fulltime=validScore(previous.fulltime)?previous.fulltime:previous.goals;
      next.goals=previous.goals;
      next.fulltime_observed_at=previous.fulltime_observed_at||previous.observed_at;
    }
    return next;
  }
  function fixture(match) {
    const f=match.fixture||{},candidate=scores[String(f.fixture_id)];
    const r=f.result, saved=FINAL.has(r?.status)&&validScore(savedScore(r));
    let old=f.live;
    if(saved&&(!finalScore(old)||Date.parse(r.settled_at)>observationTime(old))){
      old={status:r.status,fulltime:savedScore(r),halftime:{home:r.home_ht,away:r.away_ht},observed_at:r.settled_at};
    }
    const live=candidate?reconcile(old,candidate):old;
    if(!live||live===f.live)return f;
    return {...f,live,status_short:live.status,elapsed:live.elapsed};
  }
  function view(match,now=Date.now()) {
    const f=fixture(match),l=f.live||{},status=l.status||f.status_short||f.result?.status;
    const observed=Date.parse(l.observed_at),fresh=Number.isFinite(observed)&&now-observed<=staleAfter&&now>=observed-30000&&!l.refresh_failed;
    const active=ACTIVE.has(status),finished=FINAL.has(status);
    const pair=status==='FT'&&validScore(l.fulltime)?l.fulltime:
      (active||finished||status==='SUSP'||status==='INT')&&validScore(l.goals)?l.goals:
      finished&&validScore(l.fulltime)?l.fulltime:null;
    const score=pair?`${pair.home}–${pair.away}`:null;
    const minute=Number.isFinite(l.elapsed)?`${l.elapsed}${Number.isFinite(l.extra)&&l.extra>0?'+'+l.extra:''}′`:'';
    const label=finished?'Terminata':ADMIN[status]|| (active?(fresh?(status==='HT'?'Intervallo':status==='BT'?'Pausa supplementari':status==='P'?'Rigori':'LIVE'):'Da aggiornare'):'Orario di inizio trascorso');
    return {active:active&&fresh,stale:active&&!fresh,finished,score,minute,label,observed_at:l.observed_at,
      visible:active||finished||Object.hasOwn(ADMIN,status)||Date.parse(f.kickoff)<=now};
  }
  function accept(data) {
    if(data?.schema_version!==1||!data.fixtures||typeof data.fixtures!=='object'||Array.isArray(data.fixtures)) throw new Error('Invalid live data');
    staleAfter=data.stale_after_seconds===360?360000:300000;
    enabled=data.enabled===true;
    if(!enabled){scores={};return;}
    // A provider batch may omit a fixture temporarily. Keep its last observation
    // until a newer observation arrives; view() still marks stale scores.
    const cutoff=Date.now()-48*3600000;
    const next=Object.fromEntries(Object.entries(scores).filter(([,row])=>observationTime(row)>=cutoff));
    for(const [id,row] of Object.entries(data.fixtures)) {
      if(!/^\d+$/.test(id)||String(row.fixture_id)!==id||typeof row.status!=='string'||!Number.isFinite(Date.parse(row.observed_at)))continue;
      next[id]=reconcile(scores[id],row);
    }
    scores=next;
  }
  function firstHalf(match,now=Date.now()) {
    const f=fixture(match),l=f.live||{},status=l.status||f.status_short||f.result?.status;
    if(status==='1H')return {status:'in_progress',score:validScore(l.goals)?`${l.goals.home}–${l.goals.away}`:null,stale:view(match,now).stale};
    if(!HALF_COMPLETE.has(status))return {status:'pending',score:null};
    const saved=match.fixture||{},r=f.result||{};
    const candidates=[l.halftime];
    if(FINAL.has(r.status||f.status_short))candidates.push({home:r.home_ht,away:r.away_ht});
    if(HALF_COMPLETE.has(saved.live?.status))candidates.push(saved.live.halftime);
    const half=candidates.find(validScore);
    return {status:'complete',score:half?`${half.home}–${half.away}`:null};
  }
  let halfOffers={}, near={};
  root.addEventListener?.('gold-access-expired',()=>{near={};halfOffers={};showNear();});
  function showDecision(card,row,id,now){
    const board=card.querySelector('.mx-ranked-board[data-scan]');
    if(!board)return;
    const d=row?.decision, current=card.querySelector('ul[data-dynamic]'), currentInterceptor=card.querySelector('[data-dynamic-interceptor]');
    const valid=d&&row.ko===Date.parse(board.dataset.ko)&&d.captured===board.dataset.scan&&
      now>=row.at&&now<row.ko&&now-row.at<=3600000&&(!scores[id]||['NS','TBD'].includes(scores[id].status));
    if(valid&&current?.dataset.dynamic===String(row.at))return;
    if(!valid){for(const el of card.querySelectorAll('[data-fast-original]')){el.hidden=false;delete el.dataset.fastOriginal;}}
    if(current){
      const archive=card.querySelector('[data-fast-archive]');
      if(archive){archive.before(board);archive.remove();}
      current.remove();currentInterceptor?.remove();
      const badge=card.querySelector('[data-fast-level]');
      if(badge){badge.textContent=badge.dataset.fastLevel;delete badge.dataset.fastLevel;}
    }
    if(!valid)return;
    if(d.session){
      const element=(tag,text)=>{const el=root.document.createElement(tag);el.textContent=text;return el;};
      const fmt=n=>Number.isFinite(n)?n.toFixed(2).replace('.',','):'—';
      const pct=p=>Number.isFinite(p)?Math.round(p*100)+'%':'—';
      const badge=card.querySelector('header .mx-level,header .mx-category');
      if(badge){badge.dataset.fastLevel=badge.textContent;
        badge.textContent=d.session.level==='NO_BET'?'NO BET':d.session.level==='BLU'?'◆ BLU':d.session.level;}
      const list=element('ul','');list.className='mx-ranked-board mx-session-board';
      list.dataset.dynamic=row.at;list.setAttribute('aria-label','Selezioni sessione aggiornate');
      for(const s of d.session.selections||[]){
        const li=element('li','');li.dataset.level=s.level||'BLU';li.dataset.sessionSelection='';
        const prob=element('div','');prob.className='mx-session-prob';
        prob.append(element('b',pct(s.probability??s.fair)),element('small','probabilità'));
        const main=element('div','');main.className='mx-session-main';
        const label=element('b',s.label);label.className='mx-session-label';
        const level=element('small',s.level==='PLATINUM'?'★ PLATINUM':s.level==='GOLD'?'● GOLD':'◆ BLU · da valutare');
        level.className='mx-session-level';
        const reason=element('p',s.reason||'');reason.className='mx-choice-reason';
        main.append(label,level,reason);
        const odd=element('div','');odd.className='mx-session-odd';
        odd.append(element('b',fmt(s.odd)),element('small','quota'));
        li.append(prob,main,odd);
        list.append(li);
      }
      const wrap=element('section','');wrap.dataset.dynamicInterceptor=row.at;
      if(d.session.level==='NO_BET')
        wrap.append(element('p',String(d.session.no_bet_reason||'NO BET')));
      if(d.session.alternatives?.length)
        wrap.append(element('small','Alternative: '+d.session.alternatives.map(a=>
          (a.level==='PLATINUM'?'Platinum ':a.level==='GOLD'?'Gold ':
           a.level==='STUDIO'?'Studio ':a.level==='OSSERVAZIONE'?'Osservazione ':'Blu ')+
          a.label+' '+fmt(a.odd)+' · '+pct(a.probability??a.fair)).join(' · ')));
      const archive=element('details','');archive.dataset.fastArchive=id;
      archive.append(element('summary','Selezioni del Fast · storico'));
      board.before(wrap,list,archive);archive.append(board);
      return;
    }
    const badge=card.querySelector('header .mx-level,header .mx-category');
    if(badge){
      badge.dataset.fastLevel=badge.textContent;
      const tiers=Object.values(d.current).map(x=>x.tier);
      badge.textContent=['PLATINUM','GOLD','BLU'].find(t=>tiers.includes(t))||'NO BET';
    }
    const element=(tag,text)=>{const el=root.document.createElement(tag);el.textContent=text;return el;};
    const fmt=n=>Number.isFinite(n)?n.toFixed(2).replace('.',','):'—';
    const time=n=>new Date(n).toLocaleTimeString('it-IT',{timeZone:'Europe/Rome',hour:'2-digit',minute:'2-digit'});
    const compactNoBet=Boolean(d.interceptor&&!d.interceptor.pick);
    if(d.interceptor){const ip=d.interceptor.pick,sec=element('section','');sec.className='mx-interceptor'+(compactNoBet?' is-compact-nobet':'');sec.dataset.level=d.interceptor.level;sec.dataset.dynamicInterceptor=row.at;
      if(ip){
        sec.append(element('b',(d.interceptor.level==='forte'?'FORTE':d.interceptor.level==='intercettata'?'INTERCETTATA':'OSSERVATA · non validata')+' · '+ip.label+' · '+fmt(ip.odd)+' · Punteggio '+fmt(ip.score)));
        sec.append(element('p',((ip.tags||[]).includes('PT Volatilità')?'PT Volatilità · ':'')+((ip.proofs||[]).join(' · ')||ip.reason||'')));
        if(d.interceptor.alternatives?.length)sec.append(element('small','Alternative: '+d.interceptor.alternatives.map(a=>(a.display_level==='forte'?'Forte':a.display_level==='intercettata'?'Intercettata':'Osservata · non validata')+' '+a.label+' '+fmt(a.odd)).join(' · ')));
      }else{
        sec.setAttribute('aria-label','Nessuna primaria validata');
        const badge=element('span','NO BET');badge.className='mx-nobet-badge';
        const copy=element('span','');copy.className='mx-nobet-copy';
        const best=d.interceptor.alternatives?.[0], missing=[String(best?.missing_proof||'').split(':')[0],d.interceptor.missing_primary_markets?.length?'quota primaria mancante: '+d.interceptor.missing_primary_markets.join(', '):''].filter(Boolean).join(' · ');
        copy.append(element('b','Nessuna primaria validata'),element('small',best?'Migliore osservata '+best.label+' @'+fmt(best.odd)+(missing?' · '+missing:''):String(d.interceptor.no_bet_reason||'Prove insufficienti').replace(/^NO BET:\s*/,'')));
        sec.append(badge,copy);
        if(d.interceptor.alternatives?.length){
          const alts=element('span','');alts.className='mx-interceptor-alts';
          for(const a of d.interceptor.alternatives.slice(0,2)){
            const cardAlt=element('span','');cardAlt.className='mx-interceptor-alt';
            const rowAlt=element('span','');
            rowAlt.append(element('b',a.label),element('strong',fmt(a.odd)));
            cardAlt.append(element('small',(a.display_level==='forte'?'FORTE':a.display_level==='intercettata'?'INTERCETTATA':'OSSERVATA · NON VALIDATA')+((a.tags||[]).includes('PT Volatilità')?' · PT Volatilità':'')),rowAlt);
            alts.append(cardAlt);
          }
          sec.append(alts);
        }
      }
      board.before(sec);}
    let meansBlock=null;
    const list=element('ul','');list.className='mx-ranked-board'+(compactNoBet?' is-compact-nobet':'');list.dataset.dynamic=row.at;
    list.setAttribute('aria-label','Triade aggiornata');
    for(const [role,title] of Object.entries({most_probable:'Più probabile',recommended_alternative:'Consigliata',high_odds_shot:'Colpaccio'})){
      const q=d.current[role], c=d.changes.find(x=>x.role===role), prev=c?.previous;
      const li=element('li','');li.dataset.level=q?.tier||'NO_BET';
      const add=(tag,text)=>{const el=element(tag,text);el.style.gridColumn='1 / -1';li.append(el);return el;};
      const options=q?[q,...(d.alternatives?.[role]||[])].slice(0,3):[];
      if(compactNoBet&&(!q||q.tier==='NO_BET')){
        li.className='mx-triad-compact-nobet';
        li.append(element('b',title),element('span',q?(title==='Colpaccio'?'Colpaccio studio ':'Studio ')+q.label+' @'+fmt(q.odd):'—'));
        list.append(li);continue;
      }
      const titleEl=add('b',title), state=add('small','');
      let index=0, counter;
      if(options.length>1){
        const nav=add('nav','');nav.className='mx-ranked-nav';
        nav.setAttribute('aria-label','Scelte aggiornate '+title);
        const button=(label,step)=>{
          const b=element('button',step<0?'‹':'›');b.type='button';b.setAttribute('aria-label',label);
          b.addEventListener('click',()=>{index=(index+step+options.length)%options.length;render();});
          return b;
        };
        counter=element('span','');counter.setAttribute('aria-live','polite');
        nav.append(button('Scelta precedente',-1),counter,button('Scelta successiva',1));
      }
      const pane=add('div','');
      const render=()=>{
        const x=options[index];
        pane.replaceChildren();
        li.dataset.level=x?.tier||'NO_BET';
        titleEl.textContent=title+' · '+(x?.tier||'NO BET');
        state.textContent='−'+row.slot+' min · '+time(row.at)+' · '+(index?'Alternativa':c?.state||'Nessuna scelta');
        if(counter)counter.textContent=(index+1)+'ª di '+options.length;
        if(!x){pane.append(element('p',c?.reason||'Nessuna alternativa idonea'));return;}
        const heading=element('div','');heading.className='mx-triad-market';
        const price=element('strong',fmt(x.odd));price.style.color='#d5a539';
        heading.append(element('b',x.label),price);
        const why=element('details','');
        why.append(element('summary',x.reason+' · Perché'));
        const delta=Number.isFinite(x.delta)?(x.delta>0?'+':'')+fmt(x.delta*100)+' pp':'n/d';
        why.append(element('p','Campo '+fmt(x.field*100)+'% · Mercato fair '+fmt(x.fair*100)+'% · Soglia quota '+fmt(100/x.odd)+'%'));
        why.append(element('p','Aggio '+fmt(x.margin*100)+'% · OCI '+fmt(x.oci)+' · '+(Number.isFinite(x.oci)?'Variazione fair '+delta:'Movimento non verificato')+' · Quota delle '+time(x.provider)));
        if(!index&&prev)why.append(element('p','Precedente · '+(c.previousAt?time(c.previousAt)+' · ':'')+(prev.label||prev.market)+' · '+fmt(prev.odd)+' · '+prev.tier));
        pane.append(heading,element('p','Probabilità '+fmt(x.probability*100)+'% · EV '+fmt(x.ev*100)+'%'),why);
      };
      render();
      list.append(li);
    }
    {
      let means={};try{means=JSON.parse(board.dataset.means||'{}');}catch{means={};}
      const cross=(period,side,other)=>{
        const scored=means?.[side]?.[period]?.trimmed_scored,conceded=means?.[other]?.[period]?.trimmed_conceded;
        return Number.isFinite(scored)&&scored>=0&&Number.isFinite(conceded)&&conceded>=0?(scored+conceded)/2:null;
      };
      const homePt=cross('ht','home','away'),awayPt=cross('ht','away','home');
      const homeSt=cross('st','home','away'),awaySt=cross('st','away','home');
      const homeFt=cross('ft','home','away'),awayFt=cross('ft','away','home');
      const meanRow=(label,h,a)=>'Media '+label+' Casa '+(h===null?'—':fmt(h))+' · Trasferta '+(a===null?'—':fmt(a))+' · Totale '+(h!==null&&a!==null?fmt(h+a):'—');
      const block=element('section','');block.className='mx-match-means';block.setAttribute('aria-label','Medie e lettura partita');
      const summary=element('p','');summary.className='mx-choice-goals mx-means-summary';
      for(const row of [meanRow('PT',homePt,awayPt),meanRow('ST',homeSt,awaySt),meanRow('FT',homeFt,awayFt)]){
        const span=element('span',row);summary.append(span);
      }
      block.append(summary);
      let lambda=null;try{lambda=JSON.parse(board.dataset.lambda||'null');}catch{lambda=null;}
      if(Number.isFinite(lambda?.pt)&&Number.isFinite(lambda?.ft)&&lambda.pt>=0&&lambda.ft>=lambda.pt){
        const expected=element('p','');expected.className='mx-expected-lambda';
        expected.textContent='Attesi λ Campo PT '+fmt(lambda.pt)+' · FT '+fmt(lambda.ft);
        block.append(expected);
      }
      const ftTotal=homeFt!==null&&awayFt!==null?homeFt+awayFt:null,ptTotal=homePt!==null&&awayPt!==null?homePt+awayPt:null;
      const x=Object.values(d.current||{}).find(Boolean)||{};
      const tags=[];if(ftTotal!==null)tags.push(ftTotal>=3?'Aperta':ftTotal<=2.2?'Chiusa':'Equilibrata');
      const marketOpen=d.session?.reading?.contrastante||
       [...(d.session?.selections||[]),...(d.session?.alternatives||[])].some(x=>
        /Over 1,5 PT/.test(x.label||'')&&(x.probability??x.fair)>=.35);
      if(ptTotal!==null&&ptTotal>=1.35)tags.push('Ritmo PT alto');
      else if(ptTotal!==null&&ptTotal<=.95)tags.push(marketOpen?'Primo tempo contrastante':'Medie PT basse');
      else if(d.session?.reading?.label)tags.push(d.session.reading.label);
      for(const note of d.session?.reading?.coherence_notes||[])
       if(!tags.includes(note))tags.push(note);
      if(ftTotal>0&&homeFt/ftTotal>=.62)tags.push('Casa forte');if(ftTotal>0&&awayFt/ftTotal>=.55)tags.push('Trasferta pericolosa');
      const drought=[means?.home?.ht?.drought,means?.away?.ht?.drought];
      const peakSides=[['Casa',means?.home?.ht?.peak],['Ospite',means?.away?.ht?.peak]]
       .filter(([,v])=>v).map(([k])=>k);
      const dry=[['Casa',drought[0]],['Ospite',drought[1]]]
       .filter(([,v])=>Number.isFinite(v)&&v>=1)
       .map(([k,v])=>k+' digiuno PT '+v+(v===1?' gara':' gare'));
      const peakText=peakSides.length>=2?
       'Entrambe hanno già fatto partite con tanti gol':
       peakSides.length?peakSides[0]+' ha già fatto partite con tanti gol':
       'Nessuna storia con tanti gol';
      if(dry.length)tags.push(dry.join(' · ')+' · '+peakText);
      else if(peakSides.length)tags.push(peakText);
      const ip=d.interceptor?.pick,best=d.interceptor?.alternatives?.[0];
      if((ip?.tags||[]).includes('PT Volatilità')||ip?.pt_volatility?.active||(best?.tags||[]).includes('PT Volatilità')||best?.pt_volatility?.active)tags.push('PT Volatilità');
      if(Number.isFinite(x.delta)&&x.delta*100>=.5)tags.push('Mercato in movimento');
      if(Number.isFinite(x.field)&&Number.isFinite(x.fair)&&100*(x.field-x.fair)>10)tags.push('Da verificare');
      if(tags.length){const tagBox=element('p','');tagBox.className='mx-match-tags';tagBox.setAttribute('aria-label','Lettura partita');for(const tag of tags)tagBox.append(element('span',tag));block.append(tagBox);}
      meansBlock=block;
    }
    for(const el of card.querySelectorAll('.mx-match-means,.mx-interceptor:not([data-dynamic-interceptor])')){
      if(el!==meansBlock){el.dataset.fastOriginal='1';el.hidden=true;}
    }
    const archive=element('details','');archive.dataset.fastArchive=id;
    archive.append(element('summary','Triade del Fast e alternative · storico'));
    board.before(meansBlock,list,archive);archive.append(board);
  }
  function showNear(){
    for(const card of root.document?.querySelectorAll?.('.mx-card[data-live-fixture]')||[]){
      const id=card.dataset.liveFixture, row=near[id], now=Date.now();
      const previous=card.querySelector('[data-near]'), open=previous?.open;
      previous?.remove();
      showDecision(card,row,id,now);
      if(!row||now>=row.ko||now<row.at||now-row.at>3600000)continue;
      const panel=root.document.createElement('details');
      panel.dataset.near=id;panel.open=!!open;
      const summary=root.document.createElement('summary');
      summary.textContent='Quote per EV stimato · −'+row.slot+' min · '+new Date(row.at).toLocaleTimeString('it-IT',{hour:'2-digit',minute:'2-digit',timeZone:'Europe/Rome'});
      panel.append(summary);
      const pct=v=>Number.isFinite(v)?v.toFixed(1).replace('.',',')+'%':'—';
      for(const q of row.choices){
        if(now-q.provider>3600000)continue;
        const line=root.document.createElement('p'), t=q.trend;
        line.textContent=q.label+' · Book '+q.book+' · '+q.odd.toFixed(2).replace('.',',')+' · EV '+pct(100*q.ev)+' · P fair '+pct(100*q.fair)+' · Aggio '+pct(100*q.margin)+({aligned:' · Stima e calo concordi',opposed:' · Stima e movimento discordi',negative:' · Stima inferiore e quota in salita'}[q.agreement]||'')+' · OCI prossimità / 60′ / 15′ '+(t.oci||[]).map(x=>Number.isFinite(x)?Math.round(x):'—').join(' / ')+' · Calo dalla prima lettura / 60′ / 15′ '+[t.general,t.recent,t.final].map(pct).join(' / ')+(t.reversal?' · Inversione':'')+(Number.isFinite(t.acceleration)?t.acceleration>0?' · Accelera':t.acceleration<0?' · Rallenta':'':'');
        panel.append(line);
      }
      if(panel.childElementCount>1)card.querySelector('header')?.after(panel);
    }
  }
  function showHalfOffers(){
    for(const el of root.document?.querySelectorAll?.('[data-triad-live]')||[]){
      const row=halfOffers[el.dataset.triadLive], entry=row?.entry, latest=row?.current;
      const age=Date.now()-Date.parse(latest?.provider_at);
      const fresh=latest?.state==='eligible'&&row.status==='1H'&&age>=0&&age<=60000;
      let text='Over 0,5 PT · sotto osservazione dal 30′';
      if(entry){
        text='Live · '+entry.elapsed+'′ · 0–0 · Over 0,5 PT · quota '+entry.odd.toLocaleString('it-IT',{minimumFractionDigits:2})+
          ' · '+entry.source+(entry.bookmaker?' · '+entry.bookmaker:'')+' · letta '+new Date(entry.provider_at||entry.at).toLocaleTimeString('it-IT',{hour:'2-digit',minute:'2-digit',timeZone:'Europe/Rome'});
        if(row.settlement)text+=' · '+({won:'Vinta',lost:'Persa',void:'Rimborsata'}[row.settlement.status]||'Chiusa');
        else if(fresh)text+=' · attuale '+latest.odd.toLocaleString('it-IT',{minimumFractionDigits:2});
        else text+=' · ingresso registrato';
      }else if(row?.settlement||latest?.state==='goal_before_entry')text='Over 0,5 PT · nessun ingresso';
      el.textContent=text;
    }
  }
  async function poll() {
    if(polling||root.document?.hidden||Date.now()-lastPollAt<15000)return;
    polling=true;lastPollAt=Date.now();
    const controller=new AbortController(), timeout=setTimeout(()=>controller.abort(),10000);
    try {
      const response=await root.fetch('/api/live-scores',{cache:'no-store',signal:controller.signal});
      if(!response.ok)throw new Error('Live unavailable');
      accept(await response.json());
      if(root.document?.querySelector?.('[data-triad-live], .mx-card[data-live-fixture]')){
        const offers=await root.fetch('/api/live-scores/gold',{credentials:'same-origin',cache:'no-store',signal:controller.signal});
        if(offers.ok){const data=await offers.json();halfOffers=data.fixtures||{};near=data.proximity||{};}
        else near={};
      }
    } catch(_) { /* Retain last observation; view() marks it stale after 5 min. */ }
    finally {clearTimeout(timeout);polling=false;showHalfOffers();showNear();root.dispatchEvent(new Event('arabsniper-live-update'));}
  }
  root.ArabLive={fixture,view,firstHalf,accept,poll};
  if(root.document){
    root.setInterval(()=>{if(root.document.querySelector?.('[data-triad-live], .mx-card[data-live-fixture]'))poll();},30000);
    root.setInterval(poll,120000);
    root.document.addEventListener('visibilitychange',()=>{if(!root.document.hidden)poll();});
    root.addEventListener('pageshow',poll);
    root.addEventListener('focus',poll);
  }
})(typeof window==='undefined'?globalThis:window);
