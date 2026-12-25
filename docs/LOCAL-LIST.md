# Local ticker research

After [installation](../README.md), start in an empty private folder **outside** the checkout. Run `valuation demo` to exercise the bundled example with no account, network, key or paid service. Demo results never count as market evidence.

Save `DEMO` on one line of `tickers.txt`. Run the following command in the same folder.

```sh
valuation local --offline --tickers tickers.txt --as-of 2025-12-19 --out study
```

Open `study/identities.json`. Even the demo spelling needs real evidence to resolve here. Replace it with any list of tickers, one per line, or pass a JSON object with a `batches` array of nonempty arrays of strings. Repeat `--as-of` in increasing date order. Use UTF-8, no header, spaces or blank entries. Never supply account data. The reader preserves spelling and batch order. It checks duplicates without regard to case. Slash, dot and dash are distinct. It will reject aliases that would count the same security twice.

Add `--config setup.json` for a reviewed private directory. Each object in `listings` needs `aliases` (an array), stable `issuer`, `venue`, `instrument`, `claim` including class, inclusive `since` and `through` dates, `source` and Boolean `reviewed`. Verify the dated cover and corporate actions first. A directory entry is a lookup aid. It cannot establish a conversion ratio or authorize a price. Multiple active matches are ambiguous. Keep missing or uncertain evidence visible.

The command reads local files only. Keep all inputs, receipts, outputs and logs in private storage. No network access occurs during lookup.
