export function panel(d){
  if(d.version!=="afv-research-1" || !/^[a-f0-9]{64}$/.test(d.release) ||
     !d.periods.length || d.periods.some((p,i)=>!/^\d{4}-\d\d-\d\d$/.test(p) ||
       i && p<=d.periods[i-1]) || d.rows.length!==1500*d.periods.length)
    throw Error("Unexpected quarterly snapshot");
  const ids=new Set(), keys=new Set();
  for(const r of d.rows){
    if(!d.periods.includes(r.cutoff)||![8,10,12].includes(r.hurdle)||!/^\d{10}$/.test(r.cik))
      throw Error("Unrecognized period or security");
    ids.add(r.cik);
    keys.add([r.cik,r.cutoff,r.hurdle].join("/"));
  }
  if(ids.size!==500 || keys.size!==d.rows.length) throw Error("Incomplete panel");
  return d;
}

export function financial(d){
  const rows=d.rows.map(r=>{
    const {cik,symbol,company,sector,cutoff,hurdle,earnings_basis,earnings_end,input_eps,
      statement_book,baseline_hold,approach,annual,interim,financial_id,valuation_id,
      review_hold,ttm_hold,five_annual_eps,earnings_benchmark}=r;
    // A quoted unit change can affect displayed anchors. Omit such values on the Site.
    const unitOK=r.unit_factor===1;
    return {cik,symbol,company,sector,cutoff,hurdle,earnings_basis,earnings_end,input_eps,
      statement_book,baseline_hold,approach,annual,interim,financial_id,valuation_id,
      review_hold,ttm_hold,five_annual_eps,earnings_benchmark,
      anchor:unitOK?r.anchor:null,fade:unitOK?r.fade:null,
      scope_hold:unitOK?null:"Unit review required on workstation"};
  });
  return {version:d.version,release:d.release,periods:d.periods,rows,history:d.history,
          flags:d.flags,financialOnly:true};
}

const common={cutoff:{type:"string",description:"Existing date YYYY-MM-DD. Default latest"},
              hurdle:{type:"integer",enum:[8,10,12]}};
const symbol={type:"string",description:"Exact ticker"};
function tool(name,description,props={},required=[]){
  return {name,description,annotations:{readOnlyHint:true,destructiveHint:false},
          inputSchema:{type:"object",properties:{...common,...props},additionalProperties:false,required}};
}
export const tools=[
  tool("coverage","Count issuers, annual EPS histories and anchors for a reporting date."),
  tool("company","Look up a Penman anchor, held results and filing references. No prices.",{symbol},["symbol"]),
  tool("history","Retrieve reported annual earnings, book, cash flow and flags in USD.",{symbol},["symbol"]),
  tool("changes","Show one issuer's dated results at a fixed hurdle.",{symbol},["symbol"]),
  tool("screen","List up to 25 issuers alphabetically. Filter by sector or anchor availability.",
       {sector:{type:"string"},hasAnchor:{type:"boolean"},offset:{type:"integer",minimum:0}})
];
export function invoke(d,name,args){
  const cutoff=args.cutoff??d.periods.at(-1), rate=args.hurdle??10;
  if(!tools.some(t=>t.name===name)||![8,10,12].includes(rate)||!d.periods.includes(cutoff))
    throw Error("Unknown tool, hurdle or cutoff");
  const rs=d.rows.filter(r=>r.hurdle===rate && r.cutoff===cutoff);
  if(name==="coverage")return {cutoff,rate,periods:d.periods,issuers:rs.length,
    anchors:rs.filter(r=>r.anchor!=null).length,histories:rs.filter(r=>r.five_annual_eps).length};
  if(name==="screen"){
    const from=args.offset??0;
    if(!Number.isSafeInteger(from)||from<0)throw Error("Invalid offset");
    const subset=rs.filter(r=>(args.sector==null||r.sector===args.sector)&&
      (args.hasAnchor==null||args.hasAnchor===(r.anchor!=null))).sort((a,b)=>a.symbol.localeCompare(b.symbol));
    return {cutoff,rate,total:subset.length,rows:subset.slice(from,from+25).map(
      ({symbol,company,sector,anchor,baseline_hold,approach,scope_hold})=>
      ({symbol,company,sector,anchor,baseline_hold,approach,scope_hold}))};
  }
  const matches=rs.filter(r=>r.symbol===String(args.symbol).toUpperCase());
  if(matches.length!==1)throw Error("No unique company match");
  const r=matches[0];
  if(name==="history")return {symbol:r.symbol,cutoff,annual:d.history[r.financial_id]||{},
    checks:d.flags[r.financial_id]||[]};
  if(name==="changes")return d.rows.filter(x=>x.cik===r.cik&&x.hurdle===rate&&x.cutoff<=cutoff);
  return r;
}
