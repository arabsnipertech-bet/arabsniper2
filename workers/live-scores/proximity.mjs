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

// Sessione giornaliera judge: exact parity with src/session_policy.py.
export const SESSION_POLICY='SESSIONE_GIORNALIERA_20270101_V11';
// B 22/12/2026: prezzo+movimento is support only, never Gold/Platinum
// alone or as second relation; labels honest, old rule in shadow_old.
// 30/12/2026 (Bruno, Brisbane): probability first, order score =
// fair +2pp true relation only; support no bonus, no PT-rhythm
// bonus, no contrary penalty (veto blocks promotion only). Over
// PT/ST first slot, other slots most probable GG/1X2/combo
// representatives: weak GG drops, not obligatory second. 1X2
// prudent: price/movement neither push nor hide the contrary
// sign, reserved visible alternative. Drought in full (who, how
// many, peak); without peak 'digiuno senza conferma', no signal.
// Low PT means 'medie PT basse', 'primo tempo contrastante' when
// the market prices PT less closed. Shadow V4 recording only:
// pure probability order, strong drought+peak, contrary sign,
// low means/open market arms.
// Veto blocks promotion, never exiles 35-46% behind a 23% long shot.
// Shadow evidence rev. 27/12/2026: A fair-first order, TRUE relation
// only tie-break within 2pp (price+movement support earns no bonus, new
// series version); B combo 0,5+0,5 fair>=48% odd<=1.95, combo never a
// main selection while another sensible quote exists (reserved
// alternative, sole-quote main Blu); versioned recording-only arms;
// tags prospective. No shadow arm ever promotes or shows in Gold.
// 1/1/2027 (Bruno, Western Sydney-Macarthur): open reading (field
// verdict APERTA_EQUILIBRATA/RITMO_PT_ALTO, trimmed FT means>=3 as
// shown 'Aperta', or lambda FT>=2.65) with a sensible goal choice
// (fair>=35%, main-allowed): at most one Under/No Goal main; a goal
// choice blocked only by that Under/No Goal within 12pp swaps in,
// demoted Under/No Goal stays Studio alternative, reason written.
// Probabilities unchanged, no invented penalty; closed/balanced
// keep pure probability order. Every alternative more probable
// than the weakest main carries a written reason.
// 1/1/2027 (Bruno, Wellington-Newcastle): open match reading
// 'Ritmo PT alto', Under 1,5 PT main while Over 1,5 PT fair>=40%
// within 12pp is only alternative: bounded composition swap,
// Over main STUDIO (never Gold), Under visible alternative with
// reason written. Probabilities/odds untouched.
export const SESSION_SHADOW_VERSION='SHADOW_EVIDENZA_20261231_V7';
const JOINT=new Set(['halves_total','pt_ft_total','pt_btts_ft_total','both_halves']);
const REL_LABELS={favorita_vulnerabile:'Favorita in calo, difesa debole',
 pt_volatilita:'Digiuno entrambe, storia gol presente',prezzo_movimento:'Quota in calo'};
const GROUP_LABELS={1:'Over PT/ST',2:'GG PT/ST',3:'1X2',4:'Combo',5:'Altre'};
export function sessionGroup(spec){const{kind,period,side}=spec;
 if(kind==='total'&&side==='over'&&['ht','sh'].includes(period))return 1;
 if(kind==='btts'&&side==='yes'&&['ht','sh'].includes(period))return 2;
 if(kind==='result'&&period==='ft')return 3;
 if(JOINT.has(kind))return 4;return 5;}
export function sessionBinary(spec){const{kind,side,line}=spec;
 if(JOINT.has(kind))return true;
 if(kind==='result')return['1','x','2'].includes(side);
 if(kind==='btts')return['yes','no'].includes(side);
 if(kind==='total')return['over','under'].includes(side)&&Number.isFinite(line)&&line%1===.5;
 return false;}
function sessionWins(spec,hh,ah,hs,as){const{kind,period,side,line,extra}=spec;
 const scores={ht:[hh,ah],sh:[hs,as],ft:[hh+hs,ah+as]},[h,a]=scores[period]||scores.ft;
 if(kind==='result')return(h>a?'1':a>h?'2':'x')===side;
 if(kind==='total')return side==='over'?h+a>line:h+a<line;
 if(kind==='btts')return(h>0&&a>0)===(side==='yes');
 if(kind==='halves_total')return hh+ah>line&&hs+as>extra;
 if(kind==='pt_ft_total')return hh+ah>line&&h+a>extra;
 if(kind==='pt_btts_ft_total')return hh>0&&ah>0&&h+a>line;
 if(kind==='both_halves'){const hb=hh>0&&hs>0,ab=ah>0&&as>0;
  return side==='home'?hb:side==='away'?ab:hb&&ab;}
 return false;}
export function sessionCoherent(specs){specs=specs.filter(Boolean);
 if(specs.length<2)return true;
 for(let hh=0;hh<5;hh++)for(let ah=0;ah<5;ah++)for(let hs=0;hs<5;hs++)for(let as=0;as<5;as++)
  if(specs.every(s=>sessionWins(s,hh,ah,hs,as)))return true;
 return false;}
function goalMarket(spec){return(spec.kind==='total'&&spec.side==='over')||
 (spec.kind==='btts'&&spec.side==='yes')||JOINT.has(spec.kind);}
function lowGoal(spec){return(spec.kind==='total'&&spec.side==='under')||
 (spec.kind==='btts'&&spec.side==='no');}
export function ftMeansTotal(means={}){
 const value=(entry,key)=>{const e=entry||{},sample=e.trimmed_sample,n=e[key];
  if(!Number.isFinite(n)||n<0)return null;
  if(Number.isFinite(sample)&&sample<3)return null;
  if(n===0&&(!Number.isFinite(sample)||sample<5))return null;return n;};
 const sides=[];
 for(const[side,other]of[['home','away'],['away','home']]){
  const scored=value(means?.[side]?.ft,'trimmed_scored');
  const conceded=value(means?.[other]?.ft,'trimmed_conceded');
  if(scored===null||conceded===null)return null;
  sides.push((scored+conceded)/2);}
 return sides.reduce((a,b)=>a+b,0);}
export function openMatchContext(context={}){
 let lambdaFt=Number.isFinite(context.lambda_ft)?context.lambda_ft:null;
 if(lambdaFt===null){const pt=Number.isFinite(context.lambda_pt)?context.lambda_pt:
   Number.isFinite(context.pt_means_total)?context.pt_means_total:null;
  const st=Number.isFinite(context.lambda_st)?context.lambda_st:null;
  lambdaFt=pt!==null&&st!==null?pt+st:null;}
 let ftMeans=Number.isFinite(context.ft_means_total)?context.ft_means_total:
  ftMeansTotal(context.means||{});
 const verdict=typeof context.field_verdict==='string'?context.field_verdict:null;
 return{open:verdict==='APERTA_EQUILIBRATA'||verdict==='RITMO_PT_ALTO'||
   (ftMeans!==null&&ftMeans>=3)||(lambdaFt!==null&&lambdaFt>=2.65),
  field_verdict:verdict,ft_means_total:ftMeans,lambda_ft:lambdaFt};}
function sessionRelations(c,ctx){const spec=c.spec,found=[];
 if(goalMarket(spec)&&ctx.fav_vulnerable&&Number.isFinite(ctx.favorite_movement_pp)&&
    ctx.favorite_movement_pp>=1)found.push('favorita_vulnerabile');
 const pt=ctx.pt_volatility||{},drought=droughtDetail(ctx);
 const over15ht=spec.kind==='total'&&spec.period==='ht'&&spec.side==='over'&&spec.line===1.5;
 if(over15ht){if(drought.both_drought&&drought.both_peak&&Number.isFinite(c.odd)&&
    c.odd>=2.30&&c.odd<=2.99&&Number.isFinite(c.margin_pct)&&c.margin_pct<=7)
   found.push('pt_volatilita');}
 else if(spec.period==='ht'&&goalMarket(spec)&&pt.both_drought&&(pt.peak_teams||0)>=1&&
    Number.isFinite(c.margin_pct)&&c.margin_pct<=7)found.push('pt_volatilita');
 const ptVeto=over15ht&&drought.one_strong&&!drought.both_peak;
 const support=[];
 if(Number.isFinite(c.movement_pp)&&c.movement_pp>=.5&&!c.reversal&&
    Number.isFinite(c.margin_pct)&&c.margin_pct<=6.5&&
    Number.isFinite(c.fair)&&Number.isFinite(c.odd)&&c.fair*c.odd>=.94)
  support.push('prezzo_movimento');
 const tags=[...found,...support].filter(r=>['prezzo_movimento','pt_volatilita'].includes(r));
 if(over15ht&&drought.both_drought&&drought.peak_teams>=1&&!tags.includes('pt_volatilita'))
  tags.push('pt_volatilita');
 if(Number.isFinite(c.movement_pp)&&c.movement_pp<=-1)return[[],true,tags,[],[]];
 if(ptVeto)return[[],false,tags,support,[...found,...support]];
 return[found,false,tags,support,[...found,...support]];}
export function droughtDetail(context={}){
 const pt=context.pt_volatility||{},sides={};
 for(const[side,label]of[['home','Casa'],['away','Ospite']]){
  const e=pt[side]||{};
  sides[side]={label,drought:Number.isFinite(e.drought)?Math.trunc(e.drought):null,
   peak:!!e.peak};}
 const both=!!pt.both_drought;
 const peakTeams=Number.isFinite(pt.peak_teams)?Math.trunc(pt.peak_teams):
  Object.values(sides).filter(v=>v.peak).length;
 const whoText=v=>v.label+' digiuno PT '+v.drought+' '+(v.drought===1?'gara':'gare');
 let who=null;
 if(both&&Object.values(sides).every(v=>v.drought!==null))
  who=Object.values(sides).map(whoText).join(' · ');
 else if(both)who='entrambe digiuno PT (gare non disponibili)';
 else{const dry=Object.values(sides).filter(v=>v.drought!==null&&v.drought>=1);
  who=dry.length?dry.map(whoText).join(' · '):null;}
 const peakWho=Object.values(sides).filter(v=>v.peak).map(v=>v.label);
 // 31/12/2026 (Bruno): plain words for the goal history.
 const peakText=peakWho.length>=2||(!peakWho.length&&peakTeams>=2)?
  'Entrambe hanno già fatto partite con tanti gol':
  peakWho.length?peakWho[0]+' ha già fatto partite con tanti gol':
  peakTeams?'Una squadra ha già fatto partite con tanti gol':
  'Nessuna storia con tanti gol';
 return{both_drought:both,home_drought:sides.home.drought,
  away_drought:sides.away.drought,home_peak:sides.home.peak,
  away_peak:sides.away.peak,peak_teams:peakTeams,
  confirmed:both&&peakTeams>=1,strong:both&&peakTeams>=2,both_peak:peakTeams>=2,
  one_strong:Object.values(sides).filter(v=>v.drought!==null&&v.drought>=2).length===1,
  weak_any:Object.values(sides).some(v=>v.drought===1)&&
   !Object.values(sides).some(v=>v.drought!==null&&v.drought>=2),
  text:who?who+' · '+peakText:null};}
export function shadowContext(context={}){
 // 31/12/2026 recording only, no penalty/demote: PT/ST timing and
 // cup-final context. Final needs type cup + round exactly Final.
 let lambdaPt=Number.isFinite(context.lambda_pt)?context.lambda_pt:
  Number.isFinite(context.pt_means_total)?context.pt_means_total:null;
 const lambdaSt=Number.isFinite(context.lambda_st)?context.lambda_st:null;
 const total=lambdaPt!==null&&lambdaSt!==null?lambdaPt+lambdaSt:null;
 const share=total&&total>0?lambdaPt/total:null;
 const sideShare=name=>{const side=context[name]||{};
  return Number.isFinite(side.pt)&&Number.isFinite(side.st)&&side.pt+side.st>0?
   side.pt/(side.pt+side.st):null;};
 const homeShare=sideShare('lambda_home'),awayShare=sideShare('lambda_away');
 const mismatch=homeShare!==null&&awayShare!==null?
  Math.abs(homeShare-awayShare):null;
 const round4=v=>v===null?null:Math.round(v*10000)/10000;
 return{recording_only:true,lambda_pt:lambdaPt,lambda_st:lambdaSt,
  pt_share:round4(share),home_pt_share:round4(homeShare),
  away_pt_share:round4(awayShare),pt_st_mismatch:round4(mismatch),
  st_heavy:share!==null&&share<.38,st_heavy_extreme:share!==null&&share<.35,
  pt_heavy:share!==null&&share>.46,pt_heavy_extreme:share!==null&&share>.52,
  mismatch_strong:mismatch!==null&&mismatch>=.20,
  competition_type:typeof context.competition_type==='string'?
   context.competition_type:null,
  round:typeof context.round==='string'?context.round:null,
  cup_final:typeof context.competition_type==='string'&&
   context.competition_type.trim().toLowerCase()==='cup'&&
   typeof context.round==='string'&&
   context.round.trim().toLowerCase()==='final'};}
export function coherenceContext(context={}){
 const sctx=shadowContext(context),notes=[];
 if(sctx.mismatch_strong)notes.push('Squadre con tempi gol diversi');
 if(sctx.st_heavy)notes.push('Gol attesi più nel secondo tempo');
 if(sctx.cup_final)notes.push('Finale di coppa, prudenza');
 return{incoherent:notes.length>0,notes,context:sctx};}
export function ptReading(candidates,context={}){
 const pt=context.pt_volatility||{};
 let means=Number.isFinite(context.pt_means_total)?context.pt_means_total:
  Number.isFinite(pt.lambda_pt)?pt.lambda_pt:null;
 let over15=null,over05=null;
 for(const c of candidates||[]){const spec=c?.spec||{};
  if(!Number.isFinite(c?.fair))continue;
  if(spec.kind==='total'&&spec.period==='ht'&&spec.side==='over'){
   if(spec.line===1.5)over15=over15===null?c.fair:Math.max(over15,c.fair);
   else if(spec.line===.5)over05=over05===null?c.fair:Math.max(over05,c.fair);}}
 const marketOpen=(over15!==null&&over15>=.35)||(over05!==null&&over05>=.68);
 const low=means!==null&&means<=.95;
 let label=null,text=null;
 if(low&&marketOpen){label='Primo tempo contrastante';text=label;}
 else if(low){label='Medie PT basse';text='Medie PT basse';}
 else if(means!==null&&means>=1.35){label='Ritmo PT alto';text='Ritmo PT alto';}
 const coherence=coherenceContext(context);
 if(coherence.notes.length){text=[text,...coherence.notes].filter(Boolean).join(' · ');
  label=label||coherence.notes[0];}
 const openCtx=openMatchContext(context);
 return{label,text,open:openCtx.open,field_verdict:openCtx.field_verdict,
  ft_means_total:openCtx.ft_means_total,lambda_ft:openCtx.lambda_ft,
  coherence_notes:coherence.notes,pt_means_total:means,market_open:marketOpen,
  over15_pt_fair:over15,over05_pt_fair:over05,contrastante:low&&marketOpen};}
export function judgeSession(candidates,context={}){
 const drought=droughtDetail(context),reading=ptReading(candidates,context),coherence=coherenceContext(context);
 let stRef=null;
 for(const raw of candidates||[]){const spec=raw?.spec||{};
  if(spec.kind==='total'&&spec.period==='sh'&&spec.side==='over'&&spec.line===1.5&&
   Number.isFinite(raw.odd)&&raw.odd>=1.7&&raw.odd<=5&&Number.isFinite(raw.fair)&&
   raw.fair>0&&raw.fair<1&&!(Number.isFinite(raw.margin_pct)&&raw.margin_pct>8)&&
   (!stRef||raw.fair>stRef.fair))stRef={odd:raw.odd,fair:raw.fair};}
 const eligible=[],discarded=[];
 for(const raw of candidates||[]){if(!raw||!raw.spec)continue;
  const c={...raw,group:sessionGroup(raw.spec)};c.group_label=GROUP_LABELS[c.group];c.drought=null;c.pt_st=null;c.pt_coherence=null;
  let reason=null;
  const cap=c.spec.kind==='halves_total'&&c.spec.side==='over'&&c.spec.line===.5&&c.spec.extra===.5?10.5:8;
  if(!sessionBinary(c.spec))reason='mercato non binario: fair non è probabilità di vincita';
  else if(!Number.isFinite(c.odd)||c.odd<1.7||c.odd>5)reason='quota fuori fascia 1,70–5,00';
  else if(!Number.isFinite(c.fair)||!(c.fair>0&&c.fair<1))reason='probabilità fair same-book mancante';
  else if(Number.isFinite(c.margin_pct)&&c.margin_pct>cap)reason='aggio sopra '+String(cap).replace('.',',')+'%';
  if(reason){discarded.push({...c,discard_reason:reason});continue;}
  let[rels,vetoed,tags,support,oldRels]=sessionRelations(c,context);c.tags=tags;
  if(c.spec.kind==='total'&&c.spec.period==='ht'&&c.spec.side==='over'&&c.spec.line===1.5&&coherence.incoherent){
   c.pt_coherence={incoherent:true,notes:[...coherence.notes]};rels=[];}
  c.relations=rels;c.support=support;c.old_relations=oldRels;
  c.preference=rels.length>0;c.vetoed=vetoed;
  c.order_score_pp=100*c.fair+(rels.length?2:0);
  c.level=new Set(rels).size>=2?'PLATINUM':rels.length?'GOLD':'BLU';
  c.probability=c.fair;
  if(c.spec.kind==='total'&&c.spec.period==='ht'&&c.spec.side==='over'&&c.spec.line===1.5){
   const diffPp=stRef?100*(stRef.fair-c.fair):null;
   const ratio=stRef?c.odd/stRef.odd:null;
   const mainAllowed=c.fair>=.40&&c.odd>=2.10&&c.odd<=2.45&&
    (diffPp===null||diffPp<=12)&&(ratio===null||ratio>=1.30);
   c.pt_st={st_odd:stRef?stRef.odd:null,st_fair:stRef?stRef.fair:null,
    diff_pp:diffPp===null?null:Math.round(diffPp*10000)/10000,
    odd_ratio:ratio===null?null:Math.round(ratio*10000)/10000,
    main_allowed:mainAllowed,gold_relation:rels.includes('pt_volatilita'),
    one_strong_drought_veto:drought.one_strong&&!drought.both_peak};
   if(stRef&&!rels.includes('pt_volatilita'))
    c.order_score_pp=Math.min(c.order_score_pp,100*stRef.fair-.01);}
  const ptGoal=c.spec.period==='ht'&&goalMarket(c.spec);
  if(ptGoal&&drought.text)c.drought=drought;
  // 31/12/2026 (Bruno): one short reason, drought detail in full.
  const droughtSuffix=ptGoal&&drought.text?' · '+drought.text:'';
  const relText=rels.map(r=>r==='pt_volatilita'&&drought.text?
   drought.text:REL_LABELS[r]);
  c.reason=vetoed?'Quota in salita'+droughtSuffix:
   rels.length?relText.join(' · ')+
    (droughtSuffix&&!relText.join(' · ').includes(drought.text)?droughtSuffix:''):
   'Solo probabilità, nessuna conferma'+droughtSuffix;
  if(c.pt_coherence){c.level='STUDIO';
   c.reason='Da valutare · '+coherence.notes.join(' · ')+droughtSuffix;}
  eligible.push(c);}
 const isCombo05=c=>c.spec.kind==='halves_total'&&c.spec.side==='over'&&
  c.spec.line===.5&&c.spec.extra===.5;
 const rank=(a,b)=>b.order_score_pp-a.order_score_pp||
  (a.preference?0:1)-(b.preference?0:1)||
  b.fair-a.fair||a.odd-b.odd||String(a.market_id).localeCompare(String(b.market_id));
 const family=c=>c.spec.kind==='result'?`result|${c.spec.period}`:
  JOINT.has(c.spec.kind)?`${c.spec.kind}|${c.spec.line}|${c.spec.extra}`:
  `${c.spec.kind}|${c.spec.period}|${c.spec.side}`;
 const ordered=[...eligible].sort(rank);
 const pick=(list,sink=null,applyPtRule=true,lowCap=null)=>{const picked=[],families=new Set();
  const comboSole=eligible.length===1;
  for(const c of list){if(picked.length>=3)break;
   if(isCombo05(c)&&!comboSole)continue;
   if(applyPtRule&&c.pt_st&&!c.pt_st.main_allowed&&eligible.length>1)continue;
   if(applyPtRule&&c.pt_coherence&&eligible.length>1)continue;
   if(families.has(family(c)))continue;
   if(lowCap!==null&&lowGoal(c.spec)&&
    picked.filter(x=>lowGoal(x.spec)).length>=lowCap)continue;
   if(sessionCoherent([...picked.map(x=>x.spec),c.spec])){
    picked.push(c);families.add(family(c));}
   else if(sink)sink.push({...c,discard_reason:'incoerente con le selezioni'});}
  return picked;};
 let selections=pick(ordered,discarded);
 // 1/1/2027 open match: Under/No Goal never dominates the mains
 // when a sensible goal choice exists (parity with session_policy).
 const openCtx=openMatchContext(context);
 let openApplied=false;const normalSelections=[...selections];
 const mainAllowed=c=>!((isCombo05(c)&&eligible.length>1)||
  (c.pt_st&&!c.pt_st.main_allowed&&eligible.length>1)||
  (c.pt_coherence&&eligible.length>1));
 const goalChoice=c=>goalMarket(c.spec)&&!isCombo05(c)&&
  c.fair>=.35&&mainAllowed(c);
 if(openCtx.open&&eligible.length>1&&
  selections.filter(c=>lowGoal(c.spec)).length>1&&
  eligible.some(goalChoice)){
  let rebuilt=pick(ordered,null,true,1);
  if(!rebuilt.some(goalChoice)){
   for(const c of ordered){
    if(!goalChoice(c)||rebuilt.includes(c))continue;
    const blockers=rebuilt.filter(x=>
     !sessionCoherent([x.spec,c.spec])||family(x)===family(c));
    if(blockers.length&&blockers.every(x=>lowGoal(x.spec))&&
     blockers.every(x=>100*(x.fair-c.fair)<=12)){
     const kept=rebuilt.filter(x=>!blockers.includes(x));
     c.open_swap=true;
     rebuilt=pick([c,...ordered.filter(x=>x!==c)],null,true,1);
     if(!rebuilt.includes(c))rebuilt=kept;
     break;}}}
  if(rebuilt.some(goalChoice)){
   selections=[...rebuilt].sort(rank);openApplied=true;
   for(const c of selections)if(c.open_swap)c.reason='Partita aperta';}}
 // 1/1/2027 Ritmo PT alto swap (parity with session_policy.py).
 let ritmoPtApplied=false;
 if(openCtx.open&&reading.label==='Ritmo PT alto'&&eligible.length>1){
  const underPt=selections.find(c=>c.spec.kind==='total'&&
   c.spec.period==='ht'&&c.spec.side==='under'&&c.spec.line===1.5);
  const overPt=ordered.find(c=>c.spec.kind==='total'&&
   c.spec.period==='ht'&&c.spec.side==='over'&&c.spec.line===1.5&&
   !selections.includes(c));
  if(underPt&&overPt&&overPt.fair>=.40&&
   100*(underPt.fair-overPt.fair)<=12){
   const kept=selections.filter(c=>c!==underPt);
   if(!kept.some(c=>family(c)===family(overPt))&&
    sessionCoherent([...kept.map(c=>c.spec),overPt.spec])){
    overPt.ritmo_pt_swap=true;overPt.relations=[];
    overPt.preference=false;overPt.level='STUDIO';
    overPt.reason='Da valutare · Ritmo PT alto'+
     (overPt.drought&&drought.text?' · '+drought.text:'');
    underPt.ritmo_pt_demoted=true;
    underPt.reserved_reason='partita aperta, ritmo PT alto';
    selections=[...kept,overPt].sort(rank);
    ritmoPtApplied=true;}}}
 reading.open_applied=openApplied;
 reading.ritmo_pt_applied=ritmoPtApplied;
 for(const c of selections)if(isCombo05(c)){c.combo_sole_blu=true;c.level='BLU';
  c.reason='Unica quota sensata';}
 const chosen=new Set(selections),alts=[],altFamilies=new Set(selections.map(family));
 for(const c of ordered){if(alts.length>=3)break;
  if(chosen.has(c)||altFamilies.has(family(c)))continue;
  if(isCombo05(c)&&eligible.length>1)continue;
  if(sessionCoherent([...selections.map(x=>x.spec),c.spec])){
   alts.push(c);altFamilies.add(family(c));}}
 const weakest=selections.length?Math.min(...selections.map(c=>c.fair)):null;
 if(weakest!==null)for(const c of ordered){
  if(chosen.has(c)||alts.includes(c))continue;
  if(c.fair<=weakest+1e-9)continue;
  if(isCombo05(c)&&eligible.length>1)continue;
  c.reserved_reason='alternativa riservata';
  alts.push(c);}
 if(reading.label==='Ritmo PT alto'&&
  ![...selections,...alts].some(c=>c.spec.period==='ht'))
  for(const c of ordered){if(c.spec.period!=='ht'||chosen.has(c))continue;
   c.reserved_reason='scelta PT visibile';
   alts.push(c);break;}
 for(const c of ordered){if(!c.pt_st||chosen.has(c)||c.pt_st.main_allowed)continue;
  if(c.fair<.35&&!c.relations.length)continue;
  c.reserved_reason='secondo tempo più probabile';
  if(!alts.includes(c))alts.push(c);break;}
 for(const c of ordered){if(!c.pt_coherence||chosen.has(c))continue;
  c.reserved_reason='coerenza PT/ST';
  if(!alts.includes(c))alts.push(c);break;}
 for(const c of ordered){if(!isCombo05(c)||chosen.has(c))continue;
  c.reserved_reason='alternativa combo';
  if(!alts.includes(c))alts.push(c);break;}
 const selectedSign=selections.find(c=>c.group===3)?.spec.side;
 const opposite={'1':'2','2':'1'}[selectedSign];
 let contrarySign=null;
 for(const c of ordered){if(c.group!==3||chosen.has(c))continue;
  if(opposite&&c.spec.side!==opposite)continue;
  if(!opposite&&!c.vetoed)continue;contrarySign=c;break;}
 if(contrarySign){contrarySign.contrary_sign=true;
  if(!alts.includes(contrarySign))alts.push(contrarySign);}
 if(openApplied)for(const c of normalSelections){
  if(chosen.has(c))continue;
  c.reserved_reason='partita aperta';c.open_demoted=true;
  if(!alts.includes(c))alts.push(c);}
 if(ritmoPtApplied)for(const c of ordered){
  if(!c.ritmo_pt_demoted||chosen.has(c))continue;
  if(!alts.includes(c))alts.push(c);}
 const weakestFair=selections.length?Math.min(...selections.map(c=>c.fair)):null;
 if(weakestFair!==null)for(const c of alts)
  if(c.fair>weakestFair+1e-9&&!c.reserved_reason)
   c.reserved_reason='più probabile della principale più debole';
 // 31/12/2026 (Bruno): incomplete positive signal = STUDIO da
 // valutare; OSSERVAZIONE non consigliata only with no signal.
 for(const c of alts){if(c.relations.length)continue;
  const incompletePositive=!!((c.support||[]).length||c.reserved_reason||
   (c.drought&&drought.peak_teams>=1)||
   (c.pt_st&&!c.pt_st.main_allowed&&c.fair>=.35));
  if(incompletePositive){c.level='STUDIO';c.reason='Da valutare';}
  else{c.level='OSSERVAZIONE';c.reason='Non consigliata';}}
 for(const c of alts){
  const moreProbable=weakestFair!==null&&c.fair>weakestFair+1e-9;
  if(c.ritmo_pt_demoted){
   const fragment='partita aperta, ritmo PT alto';
   if(!c.reason.includes(fragment))c.reason+=' · '+fragment;}
  else if(c.open_demoted){
   const fragment='partita aperta, '+
    (c.spec.kind==='btts'?'No Goal':'Under')+' in alternativa';
   if(!c.reason.includes(fragment))c.reason+=' · '+fragment;}
  else if(moreProbable&&!c.pt_coherence&&
   !(c.pt_st&&!c.pt_st.main_allowed)){
   let fragment=null;
   if(!sessionCoherent([...selections.map(x=>x.spec),c.spec]))
    fragment='incoerente con le principali';
   else if(selections.some(x=>family(x)===family(c)))
    fragment='stesso mercato di una principale';
   else if(!c.contrary_sign)fragment='scelta riservata';
   if(fragment&&!c.reason.includes(fragment))c.reason+=' · '+fragment;}
  if(c.contrary_sign){c.reason+=' · segno contrario';
   if(c.vetoed)c.reason+=' · quota in salita';}
  if(c.drought&&drought.text){
   if(!c.reason.includes(drought.text))c.reason+=' · '+drought.text;}
  else if(c.pt_st&&!c.pt_st.main_allowed)
   c.reason+=' · secondo tempo più probabile';
  if(c.pt_coherence){c.level='STUDIO';
   for(const note of c.pt_coherence.notes)
    if(!c.reason.includes(note))c.reason+=' · '+note;}}
 for(const c of ordered){
  if(chosen.has(c)||alts.includes(c))continue;
  if(!discarded.some(d=>d.market_id===c.market_id&&d.discard_reason))
   discarded.push({...c,discard_reason:'alternativa più debole o duplicato di famiglia'});}
 const visibleIds=new Set([...selections,...alts].map(c=>c.market_id));
 const seenDiscarded=new Set();
 for(let i=discarded.length-1;i>=0;i--){const d=discarded[i];
  const key=d.market_id+'|'+d.discard_reason;
  if(visibleIds.has(d.market_id)||seenDiscarded.has(key))discarded.splice(i,1);
  else seenDiscarded.add(key);}
 discarded.sort((a,b)=>(Number.isFinite(b.fair)?b.fair:0)-(Number.isFinite(a.fair)?a.fair:0));
 const counts={};for(const d of discarded)counts[d.discard_reason]=(counts[d.discard_reason]||0)+1;
 const pub=c=>({market_id:c.market_id,label:c.label,group:c.group,group_label:c.group_label,
  odd:c.odd,fair:c.fair,probability:c.probability,campo:c.campo??null,
  margin_pct:c.margin_pct,movement_pp:c.movement_pp,level:c.level,
  relations:c.relations,support:c.support||[],tags:c.tags||[],reason:c.reason,
  drought:c.drought??null,pt_st:c.pt_st??null,pt_coherence:c.pt_coherence??null});
 const levels=selections.map(c=>c.level);
 const level=levels.includes('PLATINUM')?'PLATINUM':levels.includes('GOLD')?'GOLD':
  selections.length?'BLU':'NO_BET';
 let noBet=null;
 if(level==='NO_BET')noBet='Nessuna quota sensata';
 const shadowRank=(a,b)=>b.fair-a.fair||a.odd-b.odd||
  String(a.market_id).localeCompare(String(b.market_id));
 const shadowOrdered=[...eligible].sort(shadowRank);
 const savedScores=new Map(eligible.map(c=>[c,c.order_score_pp]));
 for(const c of eligible)c.order_score_pp=100*c.fair;
 let shadowA;try{shadowA=pick(shadowOrdered,null,false);}
 finally{for(const c of eligible)c.order_score_pp=savedScores.get(c);}
 const shadowB=eligible.filter(c=>isCombo05(c)&&c.fair>=.48&&c.odd<=1.95)
  .sort((a,b)=>b.fair-a.fair||a.odd-b.odd||
   String(a.market_id).localeCompare(String(b.market_id)))[0]||null;
 const shadowPub=c=>({...pub(c),probability:c.fair,
  level:c.combo_sole_blu?'BLU':new Set(c.relations||[]).size>=2?'PLATINUM':
   (c.relations||[]).length?'GOLD':'BLU'});
 // Shadow arms 27/12/2026: recording only, versioned, never Gold.
 // Pool: every binary candidate with verifiable fair/odd, even outside
 // the visible odds band/margin cap (parity with session_policy.py).
 const armPool=[...new Set([...eligible,...discarded])].filter(c=>{
  c.relations=c.relations||[];c.support=c.support||[];c.tags=c.tags||[];
  return sessionBinary(c.spec)&&Number.isFinite(c.fair)&&c.fair>0&&c.fair<1&&
   Number.isFinite(c.odd)&&c.odd>1;});
 const specIs=(c,kind,period,side=null,line=null)=>c.spec.kind===kind&&
  c.spec.period===period&&(side===null||c.spec.side===side)&&
  (line===null||c.spec.line===line);
 const campoDiff=c=>Number.isFinite(c.campo)?c.campo-c.fair:null;
 const armPick=pred=>armPool.filter(pred).sort((a,b)=>b.fair-a.fair||
  a.odd-b.odd||String(a.market_id).localeCompare(String(b.market_id)))[0]||null;
 const band=(c,fairLo,fairHi,diffLo,diffHi,inclusive=true)=>{
  const diff=campoDiff(c);
  return diff!==null&&c.fair>=fairLo&&c.fair<=fairHi&&diff>=diffLo&&
   (inclusive?diff<=diffHi:diff<diffHi);};
 const ggLast8={};
 for(const side of['home','away']){
  const entry=context.pt_volatility?.[side]?.gg_pt_last8||{};
  ggLast8[side]={sample:Number.isFinite(entry.sample)?entry.sample:null,
   frequency:Number.isFinite(entry.frequency)?entry.frequency:null};}
 const ggFrequencyOk=['home','away'].every(side=>
  ggLast8[side].sample!==null&&ggLast8[side].sample>=4&&
  ggLast8[side].frequency!==null&&ggLast8[side].frequency>=.5);
 const sctx=shadowContext(context);
 const armDefs=[
  ['over35_ft_campo_forte','Over 3,5 FT fair 22-38% e Campo-fair +5..+10pp',
   c=>specIs(c,'total','ft','over',3.5)&&band(c,.22,.38,.05,.10),null],
  ['segno1_campo','Segno 1 FT fair 25-50% e Campo-fair +5..+10pp (mai segno 2)',
   c=>specIs(c,'result','ft','1')&&band(c,.25,.50,.05,.10),null],
  ['combo_05_stretta','COMBO Over 0,5 PT + Over 0,5 ST fair 48-55% quota 1,70-1,90',
   c=>isCombo05(c)&&c.fair>=.48&&c.fair<=.55&&c.odd>=1.70&&c.odd<=1.90,null],
  ['over25_ft_campo_0_2','Over 2,5 FT fair 42-58% e Campo-fair 0..+2pp',
   c=>specIs(c,'total','ft','over',2.5)&&band(c,.42,.58,0,.02,false),null],
  ['over25_ft_campo_2_5','Over 2,5 FT fair 42-58% e Campo-fair +2..+5pp (confronto)',
   c=>specIs(c,'total','ft','over',2.5)&&band(c,.42,.58,.02,.05,false),null],
  ['over25_ft_campo_5_10','Over 2,5 FT fair 42-58% e Campo-fair +5..+10pp',
   c=>specIs(c,'total','ft','over',2.5)&&band(c,.42,.58,.05,.10),null],
  ['over15_pt_campo_10plus','Tag Over 1,5 PT con Campo-fair >= +10pp',
   c=>specIs(c,'total','ht','over',1.5)&&campoDiff(c)!==null&&campoDiff(c)>=.10,null],
  ['gg_pt_frequenza_ultime8',
   'GG PT: entrambe segnano nel PT in >=50% delle ultime 8 (entrambe le squadre, campione >=4) e Campo presente',
   c=>specIs(c,'btts','ht','yes')&&Number.isFinite(c.campo)&&ggFrequencyOk,
   {gg_pt_last8:ggLast8}],
  ['ordine_probabilita_pura',
   'Scelta più probabile in assoluto, probabilità pura senza bonus',
   c=>eligible.includes(c),null],
  ['digiuno_forte_picco',
   'Over 1,5 PT: entrambe digiuno PT ed entrambe hanno già fatto partite con tanti gol',
   c=>specIs(c,'total','ht','over',1.5)&&drought.strong,{drought}],
  ['digiuno_debole_quota_260_299',
   'Over 1,5 PT: digiuno debole (una gara) senza digiuno forte, quota 2,60-2,99, solo shadow',
   c=>specIs(c,'total','ht','over',1.5)&&drought.weak_any&&c.odd>=2.60&&c.odd<=2.99,{drought}],
  ['segno_contrario',
   'Segno 1X2 contrario alla selezione (o movimento contrario forte), sempre visibile in alternativa',
   c=>c===contrarySign,null],
  ['medie_basse_mercato_aperto',
   'Over 1,5 PT: medie PT basse ma mercato meno chiuso (primo tempo contrastante)',
   c=>specIs(c,'total','ht','over',1.5)&&reading.contrastante,{reading}],
  ['over15_pt_st_heavy_extremo',
   'Over 1,5 PT: quota gol PT attesi sotto 35% del totale, solo shadow senza penalità',
   c=>specIs(c,'total','ht','over',1.5)&&sctx.st_heavy_extreme,{context:sctx}],
  ['over15_pt_pt_heavy_extremo',
   'Over 1,5 PT: quota gol PT attesi sopra 52% del totale, solo shadow senza promozione',
   c=>specIs(c,'total','ht','over',1.5)&&sctx.pt_heavy_extreme,{context:sctx}],
  ['over15_pt_mismatch_pt_st',
   'Over 1,5 PT: squadre con tempi gol molto diversi, solo shadow senza penalità',
   c=>specIs(c,'total','ht','over',1.5)&&sctx.mismatch_strong,{context:sctx}],
  ['over15_pt_finale_coppa',
   'Over 1,5 PT in finale di coppa (turno Final esatto), solo shadow senza penalità',
   c=>specIs(c,'total','ht','over',1.5)&&sctx.cup_final,{context:sctx}]];
 const shadowArms=armDefs.map(([arm,rule,pred,extra])=>{
  const chosen=armPick(pred),diff=chosen?campoDiff(chosen):null;
  return{arm,rule,version:SESSION_SHADOW_VERSION,recording_only:true,
   selection:chosen?shadowPub(chosen):null,
   campo_minus_fair_pp:diff===null?null:Math.round(100*diff*10000)/10000,
   ...(extra||{})};});
 const oldLevel=c=>new Set(c.old_relations).size>=2?'PLATINUM':
  c.old_relations.length?'GOLD':'BLU';
 const oldPub=(c,level)=>({...pub(c),level,relations:[...c.old_relations]});
 let oldWeak=0;const oldAlts=alts.map(c=>c.old_relations.length?
  oldPub(c,oldLevel(c)):oldPub(c,++oldWeak===1?'STUDIO':'OSSERVAZIONE'));
 const oldLevels=selections.map(oldLevel);
 const oldMatchLevel=oldLevels.includes('PLATINUM')?'PLATINUM':
  oldLevels.includes('GOLD')?'GOLD':selections.length?'BLU':'NO_BET';
 const oldSelections=selections.map(c=>oldPub(c,oldLevel(c)));
 // Bug fix 27/12/2026: was hardcoded false. Compare old
 // levels/relations (selections + alternatives + match level) with
 // the visible ones.
 const signature=(entries,matchLevel)=>JSON.stringify([matchLevel,
  entries.map(e=>[e.market_id,e.level,e.relations||[]])]);
 const shadowOld={rule:'vecchia regola: prezzo+movimento promuove Gold/Platinum',
  level:oldMatchLevel,selections:oldSelections,alternatives:oldAlts,
  differs_from_visible:signature(oldSelections.concat(oldAlts),oldMatchLevel)!==
   signature(selections.map(pub).concat(alts.map(pub)),level)};
 const shadow={version:SESSION_SHADOW_VERSION,recording_only:true,
  shadow_a:{rule:'ordine probabilità pura, nessun bonus (visibile: relazione vera +2pp, supporto nessun bonus)',
   selections:shadowA.map(shadowPub),
   differs_from_visible:JSON.stringify(shadowA.map(c=>c.market_id))!==
    JSON.stringify(selections.map(c=>c.market_id))},
  shadow_b:{rule:'combo Over 0,5 PT + Over 0,5 ST fair>=48% quota<=1,95',
   selection:shadowB?shadowPub(shadowB):null,
   visible_slot:selections.includes(shadowB)?'selection':
    alts.includes(shadowB)?'alternative':null},
  tags:[...new Set(eligible.flatMap(c=>c.tags||[]))].sort(),context:sctx,
  shadow_old:shadowOld,arms:shadowArms};
 return{policy:SESSION_POLICY,reading,drought,shadow,level,promoted:level==='GOLD'||level==='PLATINUM',
  selections:selections.map(pub),
  alternatives:alts.map(pub),no_bet_reason:noBet,discarded_counts:counts,
  discarded:discarded.slice(0,5).map(c=>({...pub(c),discard_reason:c.discard_reason})),
  candidates_read:(candidates||[]).length,eligible:eligible.length};}
export function sessionFromChoices(g,choices){
 const fav=choices.find(q=>q.spec?.kind==='result'&&q.spec?.period==='ft'&&q.spec?.side==='1');
 return judgeSession(choices.map(q=>({market_id:q.market,spec:q.spec,label:q.label,
   odd:q.odd,fair:q.fair,margin_pct:Number.isFinite(q.margin)?q.margin*100:null,
   movement_pp:Number.isFinite(q.delta)?q.delta*100:null,
   reversal:!!q.trend?.reversal,campo:Number.isFinite(q.field)?q.field:null})),
  {fav_vulnerable:!!(g.fav_vulnerable||choices.some(q=>q.steam)),
   favorite_movement_pp:fav&&Number.isFinite(fav.delta)?fav.delta*100:null,
   pt_volatility:g.pt_volatility||choices.find(q=>q.pt_volatility)?.pt_volatility||null,
   pt_means_total:Number.isFinite(g.pt_means_total)?g.pt_means_total:null,
   lambda_pt:Number.isFinite(g.lambda_pt)?g.lambda_pt:null,
   lambda_st:Number.isFinite(g.lambda_st)?g.lambda_st:null,
   lambda_ft:Number.isFinite(g.lambda_ft)?g.lambda_ft:null,
   ft_means_total:Number.isFinite(g.ft_means_total)?g.ft_means_total:null,
   lambda_home:g.lambda_home||null,lambda_away:g.lambda_away||null,
   competition_type:g.competition_type||null,round:g.round||null,
   field_verdict:g.field_verdict||null});}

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
 return {current,alternatives,changes,captured:g.captured,slot,at,session:sessionFromChoices(g,choices)};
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
  await store.put(name,{ko,at,slot:Math.max(1,Math.ceil((ko-at)/minute)),...(g.version===2?{ledger}:{series}),choices:choices.slice(0,48),decision});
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
