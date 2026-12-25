"""Self-contained, offline watchlist with a single canonical payload."""

from .history import encode


def render(report):
    return PAGE.replace(
        "__RESEARCH__",
        encode(report).replace("<", r"\u003c").replace(">", r"\u003e").replace("&", r"\u0026"),
    )


PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'">
<title>Research watchlist · Accounting for Valuation</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f6f6f1;color:#15362f;font:15px/1.48 system-ui,sans-serif;font-variant-numeric:tabular-nums}
main,nav{max-width:1400px;margin:auto;padding:0 4%}nav{display:flex;justify-content:space-between;align-items:center;padding-block:19px;border-bottom:1px solid #ccd6ce}
small,nav,th,.label{font-size:11px;font-weight:700;letter-spacing:.075em;text-transform:uppercase}
.logo{background:#174c40;padding:6px 9px;border-radius:5px;color:white;margin-right:10px}h1,h2,h3,p{margin:0 0 .55em}
h1{font:normal clamp(32px,4vw,58px)/1.08 Georgia,serif;letter-spacing:-.025em;margin:0 0 10px}
header{margin:30px 0 20px}h2{font-size:22px}h3{font-size:16px;margin-top:1.1em}
p,footer,.sub{color:#475f58}.sub{display:block;font-size:12px;margin-top:4px}b{font-weight:650}
.cards{display:grid;grid-template-columns:1fr 1fr 1fr;gap:14px;margin-bottom:22px}
article,.paper,details,.note{background:white;border:1px solid #d6ded7;border-radius:13px}
article{padding:18px 21px}article:first-child{background:#123f36;color:#fff;border-color:#123f36}
article:first-child p{color:#d0e6de}article strong{display:block;font-size:26px;letter-spacing:-.5px;margin:5px 0}
article p{margin:0;font-size:14px}article small{color:#34685c}article:first-child small{color:#a2ddcc}
.tools{display:flex;gap:12px;align-items:end;flex-wrap:wrap;padding:15px}label{display:grid;gap:4px;font-size:12px;font-weight:600}
input,select,button{border:1px solid #c6d4cb;background:white;border-radius:7px;color:#15362f;padding:9px 11px;font:inherit;font-size:14px;min-height:40px;max-width:100%}
button,select,summary{cursor:pointer}button:hover{background:#e4f0e8}button:focus-visible,input:focus-visible,select:focus-visible,summary:focus-visible{outline:3px solid #d58933;outline-offset:2px}
#count{margin-left:auto;color:#456259;padding:9px;font-size:13px}
table{width:100%;border-collapse:collapse;font-size:14px}th,td{text-align:right;vertical-align:top;padding:14px 12px;border-top:1px solid #dfe5df}
th{background:#edf1eb;color:#416157;white-space:nowrap}td:first-child,th:first-child,td:last-child,th:last-child{text-align:left}
td:last-child{width:25%;min-width:190px}td:not(:last-child){white-space:nowrap}
tbody tr:hover{background:#f5f9f6}.ticker{font-weight:750;padding:0;border:none;color:#046550;font-size:16px;min-height:24px}
.chip{display:inline-block;background:#eaf0ef;color:#405e57;padding:3px 7px;border-radius:5px;font-weight:600;font-size:12px}
.Priced{background:#d2f0e6;color:#005842}.Anchor{background:#f8eace;color:#80500f}.Error,.Withheld{background:#fce6de;color:#872e20}
.arrow{color:#14725b;margin-left:6px}footer{padding:20px 2px 50px;font-size:13px}
dialog{margin:0 0 0 auto;width:min(790px,100%);height:100%;max-height:100%;max-width:100%;border:none;padding:0;color:inherit;overflow:auto}
dialog::backdrop{background:#071c18a3}dialog header{position:sticky;z-index:1;top:0;background:#123f36;color:white;padding:17px 22px;display:flex;align-items:center;justify-content:space-between;margin:0}
dialog h2{margin:0}#body{padding:22px;overflow-wrap:anywhere}dialog table{font-size:13px;margin-bottom:13px}dialog td:last-child{width:auto;min-width:0;text-align:right}
dialog td:first-child{white-space:normal}dialog td,dialog th{padding:9px 7px}details{margin-top:13px;padding:13px}summary{font-weight:650;color:#125f50}
.scroll{overflow:auto}.note{border-left:4px solid #b37824;padding:12px 15px;background:#fffaf0;margin:12px 0}.note p:last-child{margin:0}
pre{white-space:pre-wrap;word-break:break-word;font:12px/1.6 monospace;max-height:420px;overflow:auto}
@media(max-width:1000px){.cards{grid-template-columns:1fr}.paper{background:transparent;border:none}.tools{padding:0 0 14px;display:grid;grid-template-columns:1fr 1fr}
label,select,input{width:100%;min-width:0}#count{margin:0;padding:0}#grid thead{display:none}#grid,#grid tbody{display:block}#grid tr{display:grid;grid-template-columns:repeat(3,1fr);gap:11px;border:1px solid #d6ded7;background:white;border-radius:12px;margin-bottom:12px;padding:15px}
#grid td{padding:0;text-align:left;border:0;min-width:0;white-space:normal}#grid td:first-child,#grid td:last-child{grid-column:1/-1;width:100%}
#grid td:first-child{display:flex;justify-content:space-between;align-items:center}#grid td[data-label]:before{content:attr(data-label);display:block;color:#53766c;font-size:11px;margin-bottom:2px}#grid td:last-child{padding-top:8px;border-top:1px solid #e3e9e5}
#grid .ticker{min-height:40px}#body{padding:14px}nav{letter-spacing:.02em}article{padding:14px}.wide,.cards article:not(:first-child){display:none}}
</style></head>
<body><nav><span><span class="logo">AFV</span> Equity research</span><span>Private · Offline</span></nav>
<main><header><h1>Research watchlist</h1><p id="intro"></p></header>
<div id="cards" class="cards"></div><section class="paper">
<div class="tools">
<label>Find company<input id="find" type="search" placeholder="Ticker or question"></label>
<label>Evidence<select id="filter"><option value="">All companies</option><option>Priced</option><option>Conditional</option><option>Scenario</option><option>Anchor</option><option>Partial</option><option>Withheld</option><option>Error</option></select></label>
<label>Sort by<select id="sort"><option value="study">Research focus</option><option value="symbol">Ticker</option><option value="income">Annual income</option><option value="delta">Income change</option><option value="book">Parent equity</option><option value="anchor">Anchor</option><option value="gap">Premium</option><option value="growth">Implied growth</option></select></label>
<button id="reverse">Reverse order</button><span id="count" role="status"></span></div>
<table id="grid"><thead><tr><th>Company</th><th id="profit">FY income</th><th>Parent book</th><th>Anchor</th><th>Close</th><th>Gap</th><th>RE growth</th><th>Next question</th></tr></thead><tbody id="rows"></tbody></table></section>
<footer>Open a ticker for both dates, source facts and judgments. TTM means trailing twelve months or the comparable fiscal weeks. FY and TTM profit are parent amounts before class allocation. Book is the latest supported parent balance. Changes are later less earlier. Fiscal periods differ. Anchor and close use USD per common share. RE means residual earnings. An em dash means unavailable. Indicative research only.</footer>
<details><summary>Coverage and definitions</summary><pre id="meta"></pre></details></main>
<dialog id="panel" aria-labelledby="title"><header><h2 id="title"></h2><button id="close">Close ×</button></header><div id="body"></div></dialog>
<script type="application/json" id="data">__RESEARCH__</script><script>
const $=id=>document.getElementById(id),data=JSON.parse($('data').textContent),esc=v=>String(v).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
const num=(v,d=2)=>v.toLocaleString('en-US',{minimumFractionDigits:d,maximumFractionDigits:d})
function fmt(v,k='',sign=false){
 if(v==null)return '—'
 let pct=k==='growth',big=['book','income','trailing','owner','consolidated','distribution'].includes(k)
 if(big&&Math.abs(v)>0&&Math.abs(v)<1e7)return (v<0?'−':sign?'+':'')+'$'+num(Math.abs(v)/1e6)+'M'
 return (v<0?'−':sign?'+':'')+(pct?'':'$')+num(Math.abs(v)*(pct?100:big?1e-9:1))+(pct?(sign?' pp':'%'):big?'B':'')
}
function status(r){return r.status==='error'?'Error':r.market?'Priced':r.alternatives?.some(x=>x.comparison)?'Conditional':r.manual_scenario?'Scenario':r.anchors?'Anchor':r.status==='reconciled'?'Partial':'Withheld'}
const info=(label,text,detail)=>'<article><small>'+esc(label)+'</small><strong>'+esc(text)+'</strong><p>'+esc(detail)+'</p></article>'
const primary=data.support?'trailing':'income'
if(data.support){
 $('profit').textContent='TTM profit'
 $('sort').querySelector('[value="income"]').textContent='Trailing income'
 $('sort').querySelector('[value="delta"]').textContent='Trailing change'
}
const latest=data.counts[data.dates[1]], priced=data.rows.find(x=>x.values[1].growth!=null),unpriced=data.rows.find(x=>status(x.dates[1])==='Anchor')
$('intro').textContent=data.dates.join('   →   ')+'    ·    Later values and changes    ·    10% equity hurdle'
$('cards').innerHTML=info('Latest coverage',latest.anchors+' of '+latest.attempts+' anchors',latest.priced+' with matched closes · '+latest.refusals+' without a supported valuation · '+latest.errors+' errors')+
 (priced?info(priced.symbol+' · Growth priced in',fmt(priced.values[1].growth,'growth'),priced.question):'')+
 (unpriced?info(unpriced.symbol+' · Level anchor',fmt(unpriced.values[1].anchor),unpriced.question):'')
if(latest.tiers){
 const grades=latest.tiers
 $('intro').textContent+=' · '+grades.A+' corroborated · '+grades.B+' single source · '+grades.C+' manual · '+grades.D+' withheld'
}
$('meta').textContent=JSON.stringify({dates:data.counts,attempts:data.total,distinct:data.issuers,signedOutsideReview:data.support,definitions:data.rows.flatMap(x=>x.dates).find(r=>r.view)?.view.definitions},null,2)
let direction=1
function draw(){
 const sort=$('sort').value,filter=$('filter').value,q=$('find').value.toLowerCase().trim()
 const list=data.rows.filter(x=>(!filter||filter===status(x.dates[1]))&&[x.symbol,x.question,x.category].join(' ').toLowerCase().includes(q))
 const get=x=>sort==='study'?['Growth test','Distribution','Price evidence','Turning point','Productivity','Capital return','Earnings','Ownership','Repair'].indexOf(x.category):sort==='symbol'?x.symbol:sort==='delta'?x.change.amounts[primary]:x.values[1][sort==='income'?primary:sort]
 list.sort((a,b)=>{let u=get(a),v=get(b);if(u==null||v==null)return Number(u==null)-Number(v==null)
 return direction*(typeof u==='string'?u.localeCompare(v):sort==='study'?u-v:v-u)||a.symbol.localeCompare(b.symbol)})
 $('count').textContent=list.length+' of '+data.rows.length+' companies'
 $('rows').innerHTML=list.map(x=>{
 const r=x.dates[1],state=status(r),v=x.values[1]
 function cell(k,label){const diff=x.change.amounts[k];return '<td data-label="'+label+'"><b>'+fmt(v[k],k)+'</b><span class="sub">'+(diff==null?'':fmt(diff,k,true))+'</span>'+(k===primary||k==='book'?'<span class="sub">'+esc(Object.values(r.view?.measures||{}).find(z=>z.metric===k)?.period||'')+'</span>':'')+'</td>'}
 return '<tr data-symbol="'+esc(x.symbol)+'"><td><button class="ticker" data-index="'+data.rows.indexOf(x)+'">'+esc(x.symbol)+' <span class="arrow">↗</span></button><span class="sub"><span class="chip '+state+'">'+state+(r.pricing?' · '+esc(r.pricing.tier):'')+'</span></span></td>'+
 cell(primary,data.support?'TTM profit':'FY income')+cell('book','Parent book')+cell('anchor','Anchor')+cell('price','Close')+cell('gap','Gap')+cell('growth','RE growth')+
 '<td><b>'+esc(x.category)+'</b><span class="sub">'+esc(x.question)+'</span></td></tr>'}).join('')
}
$('find').oninput=draw;$('filter').onchange=draw;$('sort').onchange=()=>{direction=1;draw()}
$('reverse').onclick=()=>{direction*=-1;draw()}
draw()
function table(cols,rows){return '<div class="scroll" tabindex="0"><table><thead><tr>'+cols.map(s=>'<th>'+esc(s)+'</th>').join('')+'</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map(v=>'<td>'+esc(v)+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>'}
const more=(title,body)=>'<details><summary>'+esc(title)+'</summary>'+body+'</details>'
const dump=x=>'<pre>'+esc(JSON.stringify(x,null,2))+'</pre>'
function challenge(r){
 const m=r.market?.rows[1],c=r.challenge
 let out=''
 if(m?.funding){
  out+='<h3>Can earnings fund the growth?</h3><p>At the 10% hurdle, the first year retains '+fmt(m.funding[0].available,'income')+' under the existing payout assumption. A funding gap means less payout or additional capital.</p>'
  out+=table(['Return on new equity','Investment','Funding gap','Net distribution'],m.funding.map(f=>[fmt(f.incremental,'growth'),f.reason||fmt(f.investment,'income'),fmt(f.payout_shortfall,'income'),fmt(f.distribution,'income')]))
 }
 if(m?.duration){
  out+='<h3>How long must growth last?</h3><p>First year count that reaches the close if residual earnings then level off. Compare one fewer year with the crossing value.</p>'
  out+=table(['RE growth','Years','Before','At crossing','Ceiling'],m.duration.map(f=>[fmt(f.growth,'growth'),f.years??(f.status==='search limit'?'Beyond '+f.limit:f.status),fmt(f.before),fmt(f.after),fmt(f.ceiling)]))
 }
 if(c&&r.reading){
  out+='<h3>Can the business sustain it?</h3>'
  out+=table(['History','Recast RE growth','Incremental return','Cash-covered years'],c.rates[1].windows.map(w=>[w.years+' years',w.missing?'Missing '+w.missing+' observations':fmt(w.common_basis.growth,'growth'),fmt(w.common_basis?.incremental,'growth'),w.funding_years??'—']))
  out+='<p>'+esc(c.basis)+'</p>'
  for(const [key,val] of Object.entries(r.reading))out+='<p><b>'+esc(key)+'</b> · '+esc(val)+'</p>'
  out+=more('Annual evidence, filings and hurdle tests',dump(c))
 }else if(r.anchors)out+='<p class="note">Historical persistence unverified. A level anchor alone cannot establish future returns on reinvestment.</p>'
 return out
}
function findings(r){
 let out=''
 if(r.pricing){
  const descriptions={A:'Independently corroborated',B:'One reviewed source · indicative only',C:'Manual scenario only',D:'Market comparison withheld'}
  out+='<p><b>Tier '+esc(r.pricing.tier)+'</b> · '+esc(descriptions[r.pricing.tier])+'</p>'
 }
 if(r.manual_scenario){
  const t=r.manual_scenario
  out+='<p>Scenario input '+fmt(Number(t.quote.close))+' · excluded from market coverage.</p>'
  for(const x of t.cases)out+=table(['Hurdle','Scenario gap','Implied RE growth'],x.rows.map(z=>[fmt(z.rate,'growth'),fmt(z.gap,'gap',true),z.reason||fmt(z.growth,'growth')]))
  out+=more('Scenario source and repricing',dump(t))
 }
 if(r.award_reserve){
  const a=r.award_reserve
  out+='<h3>Can cash cover replacement?</h3><p>Price basis from the '+esc(a.cost_period)+' purchase program. Reserve estimates use historical cost and can change with delivery and settlement.</p>'
  out+=table(['Productive investment','Scaled reserve','After payout and reserve'],[[a.capex,a.scaled_reserve,a.headroom].map(v=>fmt(v,'income'))])
  out+=more('Award reserve inputs and decision',dump(a))
 }
 if(r.price_gap)out+='<p><b>Price withheld</b> · '+esc(r.price_gap)+'</p>'
 if(r.raw_quote&&!r.market)out+='<p>Raw close '+fmt(Number(r.raw_quote.close))+' · No full match. Check entitlement and valuation assumptions.</p>'+more('Close evidence',dump(r.raw_quote))
 for(const alt of r.alternatives||[]){
  out+='<h3>Conditional · interest lower by '+fmt(alt.reduction,'income')+'</h3><p>'+esc(alt.assumption)+'</p>'
  out+=table(['Hurdle','Anchor','Gap','Share of price','Implied RE growth'],alt.rows.map((a,i)=>{
   const z=alt.comparison?.[i]
   return [fmt(a.rate,'growth'),fmt(a.dated),fmt(z?.gap,'gap',true),fmt(z?.gap_fraction,'growth'),z?.reason||fmt(z?.growth,'growth')]
  }))
  if(!alt.comparison)out+='<p>Comparison withheld · '+esc(r.price_gap||r.warnings.at(-1))+'</p>'
  else {
   out+=challenge({market:{rows:alt.comparison},anchors:alt.rows})
   out+=more('Conditional repricing and funding',dump(alt.comparison))
  }
 }
 if(r.participating){
  const t=r.participating.trailing
  out+='<h3>Who owns the earnings?</h3><p>'+esc(r.participating.basis)+'</p>'
  out+=table(['TTM common','Allocation','Dividend equivalents','Cash less debit'],[[t.common_income,t.allocation,t.equivalents,t.cash_less_debit].map(v=>fmt(v,'income'))])
  out+=more('Award and book rights evidence',dump(r.participating))
 }
 if(r.activity){
  const s=r.activity.sensitivity
  out+='<h3>What if we remove '+esc(s.line.replaceAll('_',' '))+'?</h3><p>'+esc(s.basis)+'</p>'
  out+=table(['Reported line','Earnings change','Total level effect at 10%'],[[fmt(s.reported,'income'),fmt(s.earnings_change,'income',true),fmt(s.level_change_total_usd[1].delta,'income',true)]])
  out+='<p>Aggregate sensitivity only. Common ownership or sustainable economics remain unresolved.</p>'+more('Activity calculations and source contexts',dump(r.activity))
 }
 if(r.share_review){
  const s=r.share_review,a=s.periods.annual
  out+='<h3>Share movements · '+esc(s.method.replaceAll('-',' '))+'</h3>'
  if(a.replacement!=null)out+='<p>Annual replacement estimate '+fmt(a.replacement,'income')+'. Confirm recurring delivery costs and the payout policy.</p>'
  out+=more('Share evidence and reported precision',dump(s))
 }
 return out
}
function evidence(r){
 let html='<h3>'+esc(r.cutoff)+' · '+status(r)+'</h3>'
 if(r.warnings.length)html+='<div class="note">'+r.warnings.map(msg=>'<p>'+esc(msg)+'</p>').join('')+'</div>'
 if(!r.view)return html
 let k=r.knowledge,d=k.company,v=r.view
 html+='<p>'+esc(d.security)+' · '+esc(d.review)+' · '+esc(d.calendar)+' · v'+d.version+'</p><p>Period ended '+esc(k.filing.end)+' · available '+esc(k.filing.available)+' · '+esc(k.filing.acc)+'</p><p>'+esc(d.scope.rationale)+'</p>'
 html+=findings(r)
 if(k.distribution){
  let z=k.distribution
  html+=table(['Current declaration','Paid','Adjustment','Recurring'],[[z.original,z.paid,z.effect,z.recurring].map(u=>fmt(u,'distribution'))])
  if(d.rule)html+='<p>'+esc(d.rule.name)+' · '+esc(d.rule.rationale)+' Applied: '+z.applied+'</p>'
 }
 if(r.annual){
  let a=r.annual
  html+='<p>'+esc(a.book_rule)+' · '+esc(a.income_rule||'Income unverified')+'</p>'
  if(a.common?.allocation)html+='<p>Participating allocation of $'+num(Number(a.common.allocation)/1e6,1)+'M reduces the common numerator to '+fmt(Number(a.common.common),'income')+'.</p>'
  html+=more('Remaining annual checks',dump({missing:a.missing,issues:a.issues,latest:k.latest,originalCommonAllocation:a.common}))
 }
 if(r.recovery){
  let f=r.recovery
  html+='<h3>Latest financial evidence · '+esc(f.balance_date)+'</h3>'
  html+=table(['Period','End','Available','Parent income','Parent book','Cash dividend'],Object.values(f.periods).map(q=>[q.span,q.source.end,q.source.available,...['income','parent','paid'].map(k=>fmt(q.values[k],'income'))]))
  html+=more('Share and equity movements, distributions and open items',dump({bridge:f.movements,missing:f.missing,conflicts:f.conflicts,gaps:f.gaps}))
  html+=more('Filed roles by fiscal period',dump(f.periods))
  html+=more('Applied decisions and rejected matches',dump({actions:d.actions,rules:Object.fromEntries(Object.entries(f.periods).map(([k,p])=>[k,p.outside_check]))}))
  if(f.trailing.allocated!=null)html+='<p>Trailing common allocation · '+fmt(f.trailing.allocated,'income')+' after participating rights. Check the common book separately.</p>'
  html+=more('Trailing flows and source vintage',dump({flows:f.trailing,facts:f.receipt,inventory:f.quarter_inventory}))
 }
 if(r.entitlement&&r.anchors)html+=more('Detached payment and decision',dump({payment:r.entitlement,decision:d.actions,perShare:r.anchors.rows.map(u=>[u.rate,u.detached])}))
 if(r.claim_review){
  const t=r.claim_review
  if(t.sensitivity)html+='<h3>Interest sensitivity · conditional</h3>'+table(['Lower interest','Net carry','Owner earnings','10% anchor'],t.sensitivity.map(s=>[fmt(s.reduction,'income'),fmt(s.carry,'income'),fmt(s.earnings,'owner'),fmt(s.dated[1])]))
  html+=more('Share basis and entitlement',dump(t))
 }
 if(r.forecast){
  html+='<p>'+esc(r.forecast.method)+'</p><p>Forward owner earnings · '+fmt(r.forecast.earnings,'owner')+'</p>'
  if(!r.anchors)html+='<p class="note">Anchor withheld. Check the dated persistence and payout evidence before comparing a price.</p>'
 }
 if(r.anchors){
  html+='<p>'+esc(r.anchors.basis)+'</p>'
  html+=table(['Hurdle','First RE / share','Anchor','Implied g','Repriced'],r.anchors.rows.map((a,i)=>{
   let z=r.market?.rows[i]
   return [num(a.rate*100,0)+'%',fmt(a.per_share.residual),fmt(a.dated),z?.reason||fmt(z?.growth,'growth'),fmt(z?.repriced)]}))
  let m=r.market?.rows[1],req=m?.funding?.find(f=>f.required_return!=null)
  if(m)html+='<p>Signed gap '+fmt(m.gap,'gap',true)+' · '+fmt(m.gap_fraction,'growth')+' of price. The inverse discounts the raw close to the book date, then restores the same carry in the payout check.</p>'
  if(req)html+='<p>Return required on retained earnings '+fmt(req.required_return,'growth')+'. Reinvestment earns its first full return in year two. Growth applies to dollar residual earnings, distinct from sales and EPS.</p>'
  const flow=r.trailing||r.interim?.trailing
  if(flow)html+='<p>Trailing operating cash '+fmt(flow.cash_flow,'income')+' · cash capex '+fmt(flow.cash_capex,'income')+'. Test whether earnings on the larger asset base can keep up with the capital charge.</p>'
  html+=challenge(r)
  if(m)html+=more('Price evidence and conditional requirements',dump({quote:r.market.quote,case:m}))
 }
 const ids=Object.keys(v.measures).filter(id=>v.measures[id].scenario==null||v.measures[id].scenario===data.scenario)
 html+='<h3>Trace a measure</h3><p>Open a measure for filing facts and source dimensions. For a correction, retain the original, review a successor profile and refresh offline. Restore the prior version to reverse.</p>'
 html+=ids.map(id=>{
  const m=v.measures[id],links=v.links[id],title=m.metric+' · '+fmt(m.value,m.metric)+' · '+m.period
  const facts=links.map(key=>v.facts[key])
  return more(title,'<p>'+esc(v.definitions[m.metric][1])+' · '+esc(m.state)+'</p><p>Profile '+esc(m.decision.slice(0,12))+' · snapshot '+esc(m.snapshot.slice(0,12))+'</p>'+
   (m.quote?dump(v.quotes[m.quote]):'')+(facts.length?table(['Observation','End','Amount','Unit','Filing'],facts.map(f=>[f.concept.split('}').pop(),f.end,f.value,f.unit,f.accession])):'')+
    more('Context, units and source references',dump(facts))+
    (v.checks?.[id]?more('Supporting checks outside the calculation',dump(v.checks[id].map(key=>v.facts[key]))):''))
 }).join('')
 return html+more('Profile and lineage',dump(k))
}
function inspect(x){
 const dates=data.dates,changes=x.change
 $('title').textContent=x.symbol+' · '+x.category
 let html='<h2>'+esc(x.question)+'</h2><p>'+esc(changes.profile)+'</p>'
 html+=table(['Measure',...dates,'Change'],Object.entries({income:'FY parent income',book:'Parent book',consolidated:'Consolidated only',trailing:'TTM income',owner:'Forward owner earnings',anchor:'10% anchor',price:'Close',gap:'Price less anchor',growth:'Implied RE growth'}).map(([k,n])=>[n,...x.values.map(z=>fmt(z[k],k)),fmt(changes.amounts[k],k,true)]))
 if(changes.limit)html+='<p>'+esc(changes.limit)+'</p>'
 if(changes.rule_change)html+='<p>Judgment · '+esc(changes.rule_change.join(' → '))+'</p>'
 if(changes.bridge){
  let z=changes.bridge.rows[1]
  html+='<h3>What moved the anchor?</h3><p>'+esc(changes.assumptions)+'</p>'
  html+=table(['USD per share','Contribution'],Object.entries({...z.parts,'Anchor change':z.anchor,'Unexplained':z.remainder,'Price change':z.price,'Gap change':z.gap,'Gap remainder':z.gap_remainder}).map(([k,v])=>[k,v==null?'—':num(v,4)]))
  html+=more('Dated assumption inputs',dump(changes.bridge.inputs))
 }else html+='<p>Valuation attribution unavailable. Financial changes are reported differences. Operating, policy and timing effects remain unallocated.</p>'
 $('body').innerHTML=html+x.dates.slice().reverse().map(evidence).join('')
 $('panel').showModal();$('panel').scrollTop=0
}
$('rows').onclick=e=>{let b=e.target.closest('button');if(b)inspect(data.rows[Number(b.dataset.index)])}
$('close').onclick=()=>$('panel').close()
</script></body></html>"""
