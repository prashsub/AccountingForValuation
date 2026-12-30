// Independent one-period control for a workstation without the SEC ZIP.
// Run with Node 18+ using the two pinned public CSVs in docs/INDEX-SCREEN.md.
// This control never infers an ending share count from diluted weighted shares.
function parse(text) {
  const rows = [];
  let quoted = false, row = [], value = "";
  for (let i = 0; i < text.length; ++i) {
    const c = text[i];
    if (c === '"') {
      if (quoted && text[i+1] === '"') { value += c; ++i; }
      else quoted = !quoted;
    } else if (!quoted && c === ",") {
      row.push(value); value = "";
    } else if (!quoted && c === "\n") {
      rows.push([...row, value]); row = []; value = "";
    } else if (c !== "\r") value += c;
  }
  if (quoted) throw Error("unclosed field");
  if (row.length || value) rows.push([...row, value]);
  const keys = rows.shift();
  return rows.map(fields => {
    if (fields.length !== keys.length) throw Error("column count");
    return Object.fromEntries(fields.map((v,i) => [keys[i], v]));
  });
}

function screen(universe, data) {
  const roster = parse(universe), facts = parse(data);
  const bySymbol = new Map(facts.map(row => [row.Symbol, row]));
  const counts = new Map();
  const cik = row => row.CIK.padStart(10, "0");
  for (const r of roster) counts.set(cik(r), 1 + (counts.get(cik(r)) || 0));
  if (counts.size !== 500 || bySymbol.size !== facts.length ||
      new Set(roster.map(r => r.Symbol)).size !== roster.length) throw Error("roster");
  const date = s => /^\d{4}-\d\d-\d\d$/.test(s) ? Date.parse(s) / 86400000 : NaN;
  const cutoff = date("2026-12-30");
  return roster.map(r => {
    const f = bySymbol.get(r.Symbol);
    const result = {symbol:r.Symbol, cik:cik(r), sector:r["GICS Sector"]};
    const skip = reason => ({...result, reason});
    if (!f || cik(f) !== cik(r)) return skip("identity mismatch");
    result.end = f["Fiscal Year End"];
    result.filed = f["10-K Filed"];
    const end = date(result.end), filed = date(result.filed);
    if (cutoff - end > 500) return skip("stale");
    if (!(end <= filed && filed < cutoff && filed - end <= 200)) return skip("filing date");
    if (counts.get(cik(r)) > 1) return skip("multiple listings");
    if (result.sector === "Financials" || /REIT|Multi-Sector Holdings/i.test(r["GICS Sub-Industry"]))
      return skip("specialist");
    const eps = Number(f["EPS Diluted"]);
    if (!f["EPS Diluted"] || !Number.isFinite(eps)) return skip("missing diluted EPS");
    if (eps <= 0) return skip("nonpositive EPS");
    return {...result, eps, at8:eps / 0.08, at10:eps / 0.10, at12:eps / 0.12,
            reason:"limited diluted EPS only"};
  });
}

import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";

function pinned(path, expected) {
  const bytes = readFileSync(path);
  const hash = createHash("sha1").update("blob " + bytes.length + "\0").update(bytes).digest("hex");
  if (hash !== expected) throw Error("expected the pinned December input, check the file revision");
  return bytes.toString("utf8");
}

const [rosterPath, factsPath] = process.argv.slice(2);
const rows = screen(pinned(rosterPath, "f67e5ecc3a1c5a646c9f9b9c45ce32abd29ab711"),
                    pinned(factsPath, "4f505de8dae50eee943deb44a53633829edcf318"));
if (rows.length !== 503 || rows.filter(r => r.eps).length !== 352)
  throw Error("changed benchmark, investigate the discrepancy");
console.log(JSON.stringify(rows, null, 2));
