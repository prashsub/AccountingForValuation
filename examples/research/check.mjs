import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {panel, financial, tools, invoke} from "./research.mjs";
const data=panel(JSON.parse(readFileSync(process.argv[2])));
const safe=financial(data);
for (const row of safe.rows) {
  for (const key of ["growth","low_growth","comparable_close","session_date","category","price_hold","growth_hold"])
    assert(!(key in row));
}
const r=data.rows.at(-1);
assert.equal(invoke(safe,"company",{symbol:r.symbol,cutoff:r.cutoff,hurdle:r.hurdle}).symbol,r.symbol);
assert.equal(invoke(safe,"coverage",{}).issuers,500);
assert.throws(()=>invoke(safe,"company",{symbol:"!!!"}));
assert.throws(()=>panel({...data,rows:data.rows.slice(1)}));
assert.throws(()=>panel({...data,rows:[data.rows[1],...data.rows.slice(1)]}));
assert.throws(()=>invoke(safe,"unknown",{}));
assert.equal(tools.length,5);
console.log("Passed snapshot, exclusion, uniqueness, coverage, issuer lookup and refusal checks");
