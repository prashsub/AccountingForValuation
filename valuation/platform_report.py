"""Self-contained offline statement browser. Render only the authorized projection."""

from .financial_store import publish, require
from .history import digest, encode


def export(folder, report):
    if report["schema"] == "paired-research-1":
        from .pair_report import page_template

        template = page_template(PAGE)
    else:
        require(report["schema"] == "financial-review-1", "report version")
        template = PAGE
    key = digest(report)
    path = folder / key
    body = encode(report)
    page = template.replace("{{REPORT}}", body.replace("<", "\\u003c"))
    for name, value in (("review.json", body), ("review.html", page)):
        target = path / name
        if target.exists():
            require(target.read_bytes() == value.encode(), "changed report")
        else:
            publish(target, value.encode())
    return key


PAGE = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'">
<title>Financial evidence · Private research</title>
<style>
*{box-sizing:border-box}body{background:#f4f5f0;color:#183934;margin:0;font:16px/1.5 system-ui}
main,header>div{max-width:87rem;margin:auto;padding:1.4rem 3%}header{background:#103932;color:white}
header small{color:#b7e8ce;letter-spacing:.12em}h1,h2{font:normal clamp(1.8rem,4vw,2.8rem)/1.14 Georgia,serif;margin:.5rem 0}
h2{font-size:1.6rem}p{margin:.45rem 0} .summary{display:flex;gap:.5rem 2rem;flex-wrap:wrap;font-weight:600}
input,select,button{font:inherit;color:inherit;background:white;border:1px solid #94ada4;border-radius:.38rem;padding:.48rem;max-width:100%}
button{cursor:pointer}button:hover,button[aria-pressed=true]{background:#205746;color:white}
:focus-visible{outline:3px solid #c87009;outline-offset:2px}nav{display:flex;gap:.65rem;flex-wrap:wrap;align-items:center;margin:.6rem 0}
article,section{border:1px solid #d6deda;background:white;border-radius:.5rem;margin:1rem 0;padding:clamp(.55rem,2vw,1.2rem);overflow-wrap:anywhere}
section{background:#fafbf8}summary{cursor:pointer;font-weight:600;padding:.6rem .15rem}
details{border-top:1px solid #dde5df}pre{white-space:pre-wrap;font-size:.79rem;overflow-wrap:anywhere}
.scroll{overflow:auto}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{text-align:right;white-space:nowrap;padding:.45rem;border-bottom:1px solid #e1e7e1}
th{background:#eaf1ed;color:#30564b;font-size:.85rem}td:first-child,th:first-child{text-align:left}
.note{color:#51635d;font-size:.88rem}.alert{border-left:3px solid #b36d19;padding:.4rem .8rem;background:#fff7e5}
.badge{display:inline-block;background:#dff1e8;color:#154b39;font-weight:650;font-size:.82rem;margin:.15rem .4rem .3rem 0;padding:.23rem .48rem;border-radius:.35rem}
#detail{scroll-margin-top:1rem}label{max-width:100%}
</style>
<header><div><small>PRIVATE RESEARCH &nbsp; / &nbsp; FINANCIAL LEDGER</small><h1>Financial evidence</h1>
<div class="summary" id="counts"></div></div></header>
<main>
<p>L1 reported facts · L2 standardized measures · L3 indicative estimates · L4 analyst-reviewed valuations</p>
<p class="note">A level shows available evidence. Inspect individual periods and gaps before use. Assistance alone does not establish L4. No investment verdict.</p>
<nav><label>Security <input id="query" type="search" placeholder="Ticker or alias"></label>
<label>Cutoff <select id="date"><option value="">Both dates</option></select></label>
<label>First stop <select id="stop"><option value="">All stages</option></select></label></nav>
<div id="total" aria-live="polite"></div><div id="list"></div><div id="detail" tabindex="-1"></div>
<details><summary>Report lineage</summary><pre id="lineage"></pre></details>
</main><script id="data" type="application/json">{{REPORT}}</script>
<script>
const $=id=>document.getElementById(id), report=JSON.parse($('data').textContent), rows=report.rows;
const name=s=>String(s).replaceAll('_',' '), fmt=x=>x==null?'—':typeof x==='number'?x.toLocaleString('en-US',{maximumFractionDigits:10}):String(x);
function el(root,tag,text,cls){const n=document.createElement(tag); if(text!=null)n.textContent=text;if(cls)n.className=cls;root.append(n);return n}
function fold(root,label,data){const d=el(root,'details');el(d,'summary',label);if(data!=null)el(d,'pre',JSON.stringify(data,null,2));return d}
function grid(root,header){const t=el(el(root,'div',null,'scroll'),'table'),h=el(el(t,'thead'),'tr');header.forEach(x=>el(h,'th',x));return el(t,'tbody')}
function line(t,values){const tr=el(t,'tr');for(const v of values)el(tr,'td',fmt(v));return tr}
function button(n,title,fn){const b=el(n,'button',title);b.onclick=fn;return b}
function levels(r){return Object.keys(r.levels).filter(k=>r.levels[k]).join(' · ')||'—'}
function status(r){return r.stop?name(r.stop):'Supported'}
for(const [k,n] of Object.entries(report.counts))el($('counts'),'span',fmt(n)+' '+name(k));
$('lineage').textContent=JSON.stringify({...report,rows:undefined},null,2);
for(const k of ['date','stop'])for(const s of new Set(rows.map(r=>k==='date'?r.request.cutoff:status(r))))el($(k),'option',s);
function show(r,focus){
 const root=$('detail');root.replaceChildren();const a=el(root,'article'),q=r.request;
 el(a,'h2',q.symbol+' · '+q.cutoff);el(a,'p',q.alias+' · '+(r.identity?.title||q.claim||'Unconfirmed claim')+' · '+(r.identity?.venue||'Listing unverified'));
 for(const [k,v] of Object.entries(r.levels))if(v)el(a,'span',k,'badge');
 if(r.stop)el(a,'p',status(r)+' · '+(r.detail||'Review required')+' — '+r.next,'alert');
 else el(a,'p',r.next);
 const s=r.statements;
 if(r.stages){
 const g=r.stages;
 el(a,'p','Profile '+(r.profile?'recorded':'unavailable')+' · Discovery '+(g.discovery?'complete':'incomplete')+' · Originals '+g.admitted+' / '+g.requested+' · '+(r.extraction?'Extracted':'Extraction unavailable')+' · '+(s?.status||'No statement snapshot'));
 el(a,'p','Financial record '+(r.financial||'unavailable')+' · Judgments reused '+(r.reused?.decisions?.length||0)+' · Later filing reuse '+r.refresh,'note');
 }
 if(r.penman!==undefined)el(a,'p','Penman '+(r.penman?'indicative':'withheld')+' · '+(r.price?'Close '+r.price.currency+' '+r.price.close+' · Tier '+r.price.tier:'No verified price')+' · Growth '+(r.growth?'supported':'unavailable'));
 if(r.audit){
 const d=r.audit;
 const box=el(a,'section');el(box,'h3','Why the two values differ');
 if(d.status!=='reconciled')el(box,'p',d.reason,'alert');
 else{
 const signed=n=>(Number(n)>0?'+':'')+Number(n).toFixed(4);
 el(box,'p','At '+fmt(d.rate*100)+'%, move from '+fmt(Number(d.reference))+' at statement date to '+fmt(Number(d.anchor))+' at review. Penman less reference = '+signed(d.difference)+' USD/share.','alert');
 const t=grid(box,['Substitution','USD/share','Evidence or assumption']);
 for(const x of d.effects)line(t,[x.label,signed(x.per_share),x.basis]);
 el(box,'p','Unexplained USD/share '+Number(d.remainder).toExponential(3)+'. Difference between rounded endpoints less individually cent-rounded effects '+d.display_difference+'.');
 el(box,'p','Order matters. The tax step includes '+signed(d.financing_tax_interaction)+' from interest. Timing last includes '+signed(d.timing_interaction)+' from carrying the revised value instead of the original. Both effects are already counted.');
 el(box,'h3','Same earnings, same shares, same date');
 const u=grid(box,['Basis','Book + residual / rate','Earnings / rate','Both after carry']);
 for(const x of d.matched)line(u,[x.label,fmt(+x.level),fmt(+x.capitalized),fmt(+x.dated)]);
 el(box,'p','Equality is algebraic. It cannot establish recurrence. The reference assumes full payout. The level residual case allows retained funds to earn the hurdle.');
 el(box,'p','Annual expense '+fmt(d.annual_recorded)+' USD versus plan credit '+fmt(d.annual_credit)+' USD. Net deliveries '+fmt(d.net_deliveries)+' shares. Inspect competing tax contexts in each period before relying on the pooled rate of '+fmt(Number(d.tax)*100)+'%.');
 el(box,'p','Retained earnings in the scenario '+fmt(d.retained)+' USD. Beginning capital charge '+fmt(d.capital_charge)+' USD. Retained funds earn the hurdle under level residual earnings.');
 el(box,'h3','What if recorded compensation stands?');
 el(box,'p','Removing both settlement adjustments gives '+fmt(+d.reversal.dated)+' USD/share. Restoring them gives '+fmt(+d.reversal.restored)+'. This is a sensitivity, with no new approval.');
 el(box,'p','Trailing cash after investment '+fmt(d.cash_before)+' USD. After hypothetical gross replacement '+fmt(d.cash_after)+' USD, before extra financing costs. A deficit challenges constant shares.');
 el(box,'p','Common roll in USD: '+fmt(d.prior_book)+' opening + '+fmt(d.trailing_income)+' income + '+fmt(d.oci)+' OCI + '+fmt(d.direct)+' direct plan credits = '+fmt(d.book)+'.');
 el(box,'p','Nonoperating income is a net proxy. Individual financing, leases and operating assets have not been independently reformulated. Interim net issues cannot establish gross settlement.');
 }
 el(box,'p','Standard assumptions withheld. '+d.screen.reason,'note');
 fold(box,'Full precision, evidence keys and policy screen',d)
 }
 for(const [key,m] of Object.entries(r.methods)){
 const box=el(a,'section');el(box,'h3',name(key)+' · '+m.status);
 if(m.reason)el(box,'p',m.reason,'alert');
 if(m.output?.anchors){
 el(box,'p','Existing standalone policy \u00b7 '+m.output.assumptions.decision.treatment+' \u00b7 '+m.output.anchors.at+' basis');
 for(const warning of m.output.warnings||[])el(box,'p',warning,'note');
 const t=grid(box,['Hurdle','Dated anchor (USD/share)','Residual growth','Repriced']);
 m.output.anchors.rows.forEach((x,i)=>{const y=m.comparison?.rows[i];line(t,[fmt(x.rate*100)+'%',x.dated,y?.growth==null?null:fmt(y.growth*100)+'%',y?.repriced])})
 }else if(m.output){const x=m.output;el(box,'p',fmt(x.per_share)+' USD/share at '+x.period+' · '+fmt(x.earnings)+' USD / '+fmt(x.shares)+' shares / '+fmt(x.rate*100)+'%');el(box,'p','Assume common earnings from '+x.start+' through '+x.period+' recur with full annual payout. Use period-end shares.');el(box,'p',x.limitation)}
 fold(box,'Method, assumptions and lineage',m)
 }
 if(s){
 el(a,'h3','Statements · base units');const nav=el(a,'nav'),body=el(a,'div');
 function period(slot){
 for(const b of nav.children)b.setAttribute('aria-pressed',b.textContent===slot);
 const p=s.periods[slot];body.replaceChildren();
 el(body,'p',p.start+' to '+p.end+' · Available '+p.available+' · '+p.version);
 for(const [key,items] of Object.entries(p.statements)){
 if(!items.length&&key==='equity')continue;
 const section=el(body,'section');
 el(section,'h3',({income:'Income statement',cash:'Cash flows',balance:'Balance sheet',equity:'Equity movements'})[key]);
 if(p.missing[key])el(section,'p',p.missing[key].length?'Missing core measures · '+p.missing[key].join(', '):'All core measures available','note');
 const t=grid(section,['Measure','Unit','Reported','Standardized','Evidence']);
 for(const x of items){const tr=line(t,[name(x.measure),x.unit,x.reported,x.standardized]);const cell=el(tr,'td');
 const evidence={...x,details:x.facts.map(id=>({...s.facts[id],source:s.sources[s.facts[id].receipt]}))};
 fold(cell,x.gap||(x.reconciled_conflict?'Reconciled conflict':x.facts.length+' locators'),evidence).style.whiteSpace='normal'}
 }
 }
 const slots=Object.keys(s.periods);for(const k of slots)button(nav,k,()=>period(k));
 if(slots.length)period(slots.includes('current')?'current':slots[0]);
 fold(a,'Accounting decisions and gaps',{decisions:s.decisions,confirmations:s.confirmations,issues:s.issues});
 }
 fold(a,'Request and verification trail',{...r,statements:undefined,methods:undefined});
 if(focus){root.focus();root.scrollIntoView()}
}
function filter(){
 const search=$('query').value.trim().toUpperCase(),subset=rows.filter(r=>[r.request.symbol,r.request.alias].some(x=>x.toUpperCase().includes(search))&&(!$('date').value||$('date').value===r.request.cutoff)&&(!$('stop').value||$('stop').value===status(r)));
 $('total').textContent=subset.length+' of '+rows.length+' security dates · select a security to inspect';
 $('list').replaceChildren();$('detail').replaceChildren();
 if(subset.length>1){
 const tab=grid($('list'),['Security','Cutoff','Levels','Discovery','Admitted','Common claim','First stop']);
 for(const r of subset){const g=r.stages,tr=line(tab,['',r.request.cutoff,levels(r),g?(g.discovery?'Yes':'Partial'):null,g?g.admitted+'/'+g.requested:null,r.reconciled?'Reconciled':r.attempted?'Open':'Excluded',status(r)]);
 button(tr.firstChild,r.request.symbol,()=>show(r,true))}
 }
 if(subset.length)show(subset[0],false);
}
for(const k of ['query','date','stop'])$(k).oninput=filter;filter()
</script></html>"""
