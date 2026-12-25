# Local ticker research

After [installation](../README.md), start in an empty private folder **outside** the checkout. Run `valuation demo` to exercise the bundled example with no account, network, key or paid service. Demo results never count as market evidence.

Save `DEMO` on one line of `tickers.txt`. Run the following command in the same folder.

```sh
valuation local --offline --tickers tickers.txt --as-of 2025-12-19 --out study
```

Open `study/identities.json`. Even the demo spelling needs real evidence to resolve here. Replace it with any list of tickers, one per line, or pass a JSON object with a `batches` array of nonempty arrays of strings. Repeat `--as-of` in increasing date order. Use UTF-8, no header, spaces or blank entries. Never supply account data. The reader preserves spelling and batch order. It checks duplicates without regard to case. Slash, dot and dash are distinct. It will reject aliases that would count the same security twice.

Add `--config setup.json` for a reviewed private directory. Each object in `listings` needs `aliases` (an array), stable `issuer`, `venue`, `instrument`, `claim` including class, inclusive `since` and `through` dates, `source` and Boolean `reviewed`. Verify the dated cover and corporate actions first. A directory entry is a lookup aid. It cannot establish a conversion ratio or authorize a price. Multiple active matches are ambiguous. Keep missing or uncertain evidence visible.

The command reads local files only. Keep all inputs, receipts, outputs and logs in private storage. No network access occurs during lookup.

## Check a closing observation

Use a public closing-price table that identifies the **actual session**, raw closing basis and underlying security. One free option is a dated historical price in a public EDGAR filing. The [SEC reuse policy](https://www.sec.gov/about/webmaster-frequently-asked-questions) covers public filings. Use a permitted local copy or filter a permitted bulk export offline. A document retrieval can disclose its address and your network address. Never submit the list. A named source in a filing may be a mirror of the same upstream observation. Confirm the underlying provider. Skip adjusted series, payoff levels, intraday values and unverified calendars. Filings are sporadic and delayed. For ongoing reviews repeat with each new session using any independently authorized non-broker export. There is no guaranteed daily feed.

Follow the [JSON or CSV contract](INVESTOR-REVIEW.md#local-closing-observations). Create a separate `rights.json` with a `grants` object keyed by origin. Record the actual terms URL, `local` and `derived` permissions, provenance and reason for trusting each source privately. Pin identical rights in the receipt. The default requires independent corroboration. For [tiers-1](ADR-012.md) add `policy` at top level and explicit `automation` and `reputable` flags to each grant. Never infer permission from a prior example.

```sh
python -m valuation.bulk_close closes.csv store --review rights.json --report checks.json
```

Review the private checks by security and date. A and B are candidate market evidence. C is manual only. D refuses. No tier alone establishes a comparable accounting basis. Retain the printed index, store root and reviewed settings under `bulk_close` in the private research setup. Rerun after removing a revoked origin from current grants. The immutable receipts remain available for authorized audit. The refreshed result must lose the comparison and retain independent accounting. Never use a historical report as proof of current permission.

## Connect reviewed research

In setup, use `profiles` to map issuer IDs to absolute local paths of existing [growth research settings](INVESTOR-REVIEW.md). Keep separate research stores and permissions for separate studies. A compatible reviewed company file, symbol, common claim, venue, calendar and dated scope must all match. Put any background review in a separate private `intake` file with a `rows` array keyed by `input`. A lead on a filing is never itself a filing. Do not treat administrative notes added later as period facts.

Read `study.json` for security-level results. Each date counts requests separately from distinct identified issuers. Only a complete hurdle grid with a permitted A/B observation counts as a full comparison. Growth needs an actual central inversion. Keep the denominator intact for unresolved, conditional and missing cases.

## Review company evidence

Use the existing versioned company files and signed intervention records. A trace carries the selected filing scope, vintage, decision IDs, evidence, reasons, exclusions, expiry and effects. Revert by selecting the predecessor in a separate output directory. Compare the snapshot and any rejected actions before reuse.

A review row can include `sources`, `blocker`, `exposures` (shared review identifiers), and `classification` with `route`, `basis` and known `ordinary_per_receipt`. Supported triage routes include `operating review`, `bank` and `holding / look-through`. Only the established common operating model can progress. Enter any known `reporting_currency`, `trading_currency` and `standard` on the dated listing. An incompatible instrument, conversion basis or currency withholds the workflow. A prior receipt ratio is a lead for research. It cannot certify dated rights or a price. No aggregation across exposures.
