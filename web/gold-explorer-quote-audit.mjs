export function quoteAudit(row={},asOf=Date.now(),contractHint=''){
 const numeric=value=>typeof value==='number'&&Number.isFinite(value);
 const q=row.quote&&typeof row.quote==='object'?row.quote:row;
 const bookmakerId=q.bookmaker_id??row.bookmaker_id;
 const firstBook=q.first_bookmaker_id??bookmakerId,lastBook=q.last_bookmaker_id??bookmakerId;
 const contract=q.contract_id??q.market_id??q.bet_id??row.contract_id??row.source_market_id??row.market_id??row.market??row.id??contractHint;
 const firstContract=q.first_contract_id??row.first_contract_id??contract;
 const lastContract=q.last_contract_id??row.last_contract_id??contract;
 const first=q.first_odd??row.first_odd,last=row.odd??q.odd;
 const firstAt=q.first_observed_at??row.first_observed_at;
 const lastAt=Object.hasOwn(q,'quote_verified_at')?q.quote_verified_at:(q.quote_observed_at??row.quote_observed_at??q.provider_updated_at??row.provider_updated_at);
 const start=Date.parse(firstAt),end=Date.parse(lastAt),now=Number.isFinite(asOf)?asOf:Date.now();
 const confirmed=numeric(first)&&first>1&&numeric(last)&&last>1&&Number.isFinite(start)&&Number.isFinite(end)&&start<end&&
  firstBook!=null&&lastBook!=null&&String(firstBook)===String(lastBook)&&firstContract!=null&&lastContract!=null&&
  String(firstContract)===String(lastContract);
 const ageMinutes=Number.isFinite(end)&&now>=end?Math.floor((now-end)/60000):null;
 const age=ageMinutes==null?'Età non verificabile':ageMinutes<60?ageMinutes+' min':Math.floor(ageMinutes/60)+'h '+ageMinutes%60+'m';
 return {confirmed,bookmaker:q.bookmaker||row.bookmaker||'Bookmaker non specificato',
  bookmakerId,lastAt,ageMinutes,age,stale:ageMinutes!=null&&ageMinutes>=240,
  label:q.confirmation==='unconfirmed'?'Quota non confermata':q.confirmation==='confirmed'&&first===last?'Quota riletta · prezzo invariato':confirmed?'Movimento confermato':'Conferma non verificabile'};
}
