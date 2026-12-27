"""The paired report embeds the exact JSON and uses only local assets."""


def page_template(reader):
    return reader.split("</style>", 1)[0] + PAIR


PAIR = """
.hero{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,20rem),1fr));gap:.9rem}
.hero article{margin:0}strong{font-size:1.65rem;color:#11594e}h3{margin:1rem 0 .4rem}
th{white-space:normal;min-width:6rem}td{font-size:.91rem}
.kicker{color:#245c57;font-size:.87rem;font-weight:650}
.note{max-width:90ch}details{margin-top:.7rem}
</style><header><div><small>PRIVATE RESEARCH &nbsp; / &nbsp; TWO DATED REVIEWS</small>
<h1>What growth does the price require?</h1><div id="claim"></div></div></header>
<main>
<p>One-year common earnings scenarios with level residual earnings thereafter. Retrospective, assisted and indicative. No purchase signal.</p>
<nav aria-label="Equity hurdle" id="rates">Required equity return</nav>
<div id="view" aria-live="polite"></div>
<details><summary>Source records, judgments and full precision</summary><pre id="proof"></pre></details>
</main><script id="data" type="application/json">{{REPORT}}</script><script>
const $=s=>document.getElementById(s),d=JSON.parse($('data').textContent),[a,b]=d.rows
function el(root,tag,t,c){let n=document.createElement(tag);if(t!=null)n.textContent=t;if(c)n.className=c;root.append(n);return n}
const n=(v,k=2)=>v==null?'—':Number(v).toLocaleString('en-US',{minimumFractionDigits:k,maximumFractionDigits:k})
const pct=x=>x==null?'—':n(x*100)+'%', bn=x=>x==null?'—':n(x/1e9), signed=x=>x==null?'—':(x>0?'+':'')+n(x,4)
function grid(root,headers,rows){
 const wrap=el(root,'div',null,'scroll');wrap.tabIndex=0;
 const t=el(wrap,'table'),head=el(el(t,'thead'),'tr'),body=el(t,'tbody')
 headers.forEach(h=>el(head,'th',h))
 for(const row of rows){const tr=el(body,'tr');row.forEach(x=>el(tr,'td',x??'—'))}
}
const section=(root,title)=>{const s=el(root,'section');el(s,'h2',title);return s}
const note=(s,t)=>el(s,'p',t,'note')
$('claim').textContent=a.symbol+' · '+a.support.quarter.title+' · '+a.cutoff+' to '+b.cutoff+' · nominal USD'
$('proof').textContent=JSON.stringify(d,null,2)
function show(i){
 const root=$('view');root.replaceChildren()
 Array.from($('rates').children).forEach((x,k)=>x.setAttribute('aria-pressed',i===k))
 const hero=el(root,'div',null,'hero')
 for(const r of d.rows){
 const m=r.market?.rows[i],x=r.anchors.rows[i],s=el(hero,'article')
 el(s,'p',r.cutoff+' · '+(r.market?'Tier '+r.tier+' raw close $'+n(r.market.quote.close):'Price withheld'),'kicker')
 el(s,'strong',m?.growth!=null?pct(m.growth)+' required growth':'$'+n(x.dated)+' anchor')
 if(m)el(s,'p','Anchor $'+n(x.dated)+' · premium $'+signed(m.gap)+' ('+pct(m.gap_fraction)+' of price)')
 note(s,m?.reason||(!m?'Check price permission, class, session and split evidence.':('Repriced $'+n(m.repriced)+' · hurdle less growth '+pct(m.spread))))
 }
 const change=d.changes.rows[i],s=section(root,'What changed?')
 if(change.growth_change!=null)el(s,'p','Required annual residual growth moved by '+signed(change.growth_change*100)+' percentage points. The premium moved by $'+signed(change.gap)+' per share.')
 else el(s,'p','A change in market expectations needs two supported comparisons.')
 note(s,'The growth rate applies to total excess earnings from year two. It is neither EPS nor sales growth. A small spread to the hurdle makes the inferred price sensitive to persistence.')
 const realiz=d.realized
 grid(s,['USD billion','Earlier forecast','Later reported','Difference'],Object.entries(realiz).map(([key,x])=>[key,bn(x.forecast),bn(x.actual),bn(x.variance)]))
 note(s,'Only sales and operating profit use the identical forecast period and reported basis. Net income includes actual financing and awards. Owner earnings include economic replacement.')
 grid(s,['USD/share','Signed change'],[...Object.entries(change.parts).map(([k,x])=>[k,signed(x)]),['Anchor',signed(change.anchor)],['Unexplained',change.remainder.toExponential(3)],['Price',signed(change.price)],['Premium',signed(change.gap)],['Premium remainder',change.gap_remainder?.toExponential(3)]])
 note(s,'First update reported trailing earnings and normalizations at the old share count and days. Apply sales volume before replacement rate, then shares and elapsed days. The persistence rule and hurdle stay fixed. Price less anchor determines premium. Interactions belong to the later substitution.')
 const q=d.revision
 note(s,'Comparative dividend note revision '+signed(q.note_revision/1e6)+' million USD. Equity declarations determine the payout and are unchanged for that quarter. No duplicate deduction.')
 const h=section(root,'What the forecasts assume')
 grid(h,['USD billion unless stated',a.cutoff,b.cutoff],[
 ['TTM reported income',...d.rows.map(r=>bn(r.interim.trailing.income))],
 ['Net carry reset',...d.rows.map(r=>bn(r.forecast.carry_change))],
 ['Tax reset',...d.rows.map(r=>bn(r.forecast.tax_change))],
 ['Effective tax assumption',...d.rows.map(r=>pct(r.forecast.tax))],
 ['Net award replacement',...d.rows.map(r=>bn(r.forecast.replacement))],
 ['Outstanding shares (billion)',...d.rows.map(r=>n(r.forecast.shares/1e9,3))],
 ...['book','earnings','charge','residual','closing'].map((k,j)=>[['Opening common book','Forward common earnings','Equity charge','Residual earnings','Closing common book'][j],...d.rows.map(r=>bn(r.anchors.rows[i].total[k]))]),
 ['Dividend',...d.rows.map(r=>bn(r.forecast.payout))],['Retained',...d.rows.map(r=>bn(r.forecast.retained))],
 ['Statement anchor ($/share)',...d.rows.map(r=>n(r.anchors.rows[i].per_share.anchor))],
 ['Carry ($/share)',...d.rows.map(r=>signed(r.anchors.rows[i].timing))],
 ['Review anchor ($/share)',...d.rows.map(r=>n(r.anchors.rows[i].dated))]])
 note(h,'Reported income is annual plus current interim less prior interim. The business case holds trailing operations flat for one year, normalizes carry and tax, and assumes replacement keeps shares fixed. Book is charged once. A constant dollar residual then allows retained funds to earn the hurdle.')
 for(const r of d.rows){
 const x=r.market?.rows[i],c=r.challenge,y=c.years,f=r.forecast
 const u=section(root,r.cutoff+' · Can the business sustain it?')
 const w=c.rates[i].windows
 const test=x?.funding?.find(v=>v.incremental===.20)
 if(test?.required_return!=null){
 const base=w[0].common_basis,met=base?.growth!=null&&base?.incremental!=null&&base.growth>=x.growth&&base.incremental>=test.required_return
 el(u,'p','Investing all forecast retention requires '+pct(test.required_return)+' incremental common return. '+(met?'The three-year recast clears both initial tests.':'The three-year recast does not establish both initial tests.')+' Historical performance cannot establish perpetual growth.','alert')
 }
 grid(u,['Fiscal years','Recast RE growth','Incremental earnings / book','Years cash covered','Net cash $bn'],w.map(j=>j.missing?[j.years,'Unavailable',j.missing+' missing endpoints',null,null]:[j.years,pct(j.common_basis.growth),pct(j.common_basis.incremental),j.funding_years+'/'+j.years,bn(j.net_cash)]))
 note(u,'Recast at the assumptions available for this review. Incremental earnings use the change in opening equity. Cash coverage deducts investment and net payouts. Acquisitions and financing can distort returns.')
 for(const k of ['Business evidence','Demand and cost','Comparability','What would change the assessment'])if(r.reading[k])el(u,'p',r.reading[k])
 if(x?.funding){
 el(u,'h3','Can retention fund the next increase?')
 grid(u,['New return','Investment $bn','Retention','Net payout $bn','Payout gap $bn','External $bn'],x.funding.map(j=>[pct(j.incremental),j.reason||bn(j.investment),pct(j.retention),bn(j.distribution),bn(j.payout_shortfall),bn(j.external)]))
 note(u,'Investment equals growth times residual divided by the excess return on new capital. A payout gap requires a cut or financing. External capital remains necessary after suspending payout when investment exceeds earnings.')
 }
 if(x?.duration){
 el(u,'h3','How many annual increases before leveling off?')
 grid(u,['Residual growth','First crossing','Prior value','Crossing value','Ceiling or last'],x.duration.map(j=>[pct(j.growth),j.years??j.status,n(j.before),n(j.after),n(j.ceiling??j.last)]))
 note(u,'Year one stays fixed. A search limit means no crossing within 100 increases. Impossible means even the limiting value fails. These paths do not establish funding.')
 }
 el(u,'h3','Dated evidence and limits')
 const support=r.support,t=support.subsequent
 el(u,'p','Annual '+r.profile.accession+' · interim '+r.profile.quarter+' available '+r.history.interim.available+'. Both covers match. The archived intake remains '+support.intake+'. This separate assisted research path uses the filed common proxy.')
 note(u,'Book at '+r.anchors.at+' already excludes the $'+n(r.interim.dividend.dps)+' declared payment settled '+r.interim.dividend.paid+'. Carry for '+r.anchors.days+' actual days over 365. The later cover count is evidence only. No new share basis or distribution assumed.')
 note(u,'Using the later cover count alone changes this anchor by $'+n(r.share_tests.cover[i],6)+' per share. This isolates denominator risk. It is not a new economic forecast.');
 if(t.unresolved){
 const j=t.unresolved
 el(u,'p',j.scope,'alert')
 note(u,'Unverified '+j.record.accessionNumber+' available '+j.available+'. Proxy '+j.proxy+' supports a separate '+n(j.deferred,0)+' deferred-share sensitivity. If all were additional, the anchor would move by $'+n(r.share_tests.deferred[i],6)+'/share. Do not add the '+n(j.period_credit,0)+' period credit again or stack the cover stress. Neither case bounds unknown new terms. '+j.invalidate)
 }
 if(r.financing_stress)el(u,'p','Subsequent debt $'+bn(t.reviewed.financing.face)+'bn, cash settlement. Estimated earnings effect through review at the pricing reset proxy is $'+signed(r.financing_stress.reserve.earnings_effect_per_share)+'/share with short-rate reserve income or $'+signed(r.financing_stress.idle.earnings_effect_per_share)+' idle. The first full year after review would affect earnings by $'+signed(r.financing_stress.reserve.following_effect)+' or $'+signed(r.financing_stress.idle.following_effect)+' per share, respectively. These sensitivities are outside the frozen forecast. Deployment and floating costs remain uncertain.','alert')
 for(const msg of r.warnings)note(u,msg)
 note(u,'Financial ID '+r.financial+' · Forecast '+r.freeze)
 }
}
a.anchors.rows.forEach((x,i)=>{const button=el($('rates'),'button',pct(x.rate));button.onclick=()=>show(i)})
show(1)
</script></html>"""
