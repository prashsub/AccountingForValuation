# Reading International · offline extraction trial

Scope is the two filings in the [review plan](reviews/a2b4d59/provider-trial.md). This checks extraction, correction timing and abstention. It supplies no valuation, share-class selection or investment opinion.

## Private inputs

Use only permitted material. Follow [SEC fair access guidance](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) and the [contact configuration instructions](FILINGS.md). Do not commit raw files, identities, private receipts, installation paths, caches or reports. The harness makes no requests. The recorded trial used a process-only contact and sequential requests one second apart to the two SEC archive directories.

Use an input root outside the checkout. For each accession make a separate directory named with its dashed accession. Keep the exact eight files below in each directory, preserving bytes. Identically named taxonomy files can differ.

| Index and accession | Primary | Extracted instance |
|---|---|---|
| [0000716634-24-000025](https://www.sec.gov/Archives/edgar/data/716634/000071663424000025/0000716634-24-000025-index.htm) | `rdi-20240630x10q.htm` | `rdi-20240630x10q_htm.xml` |
| [0000716634-25-000004](https://www.sec.gov/Archives/edgar/data/716634/000071663425000004/0000716634-25-000004-index.htm) | `rdi-20240630x10qa.htm` | `rdi-20240630x10qa_htm.xml` |

Save the index as `<accession>-index.htm`, the schema as `rdi-20240630.xsd` and all four linkbases using the same stem plus `_cal.xml`, `_def.xml`, `_lab.xml` and `_pre.xml`. Use the raw primary document linked by the index. Record one line in a private UTF-8 `receipts.txt` upon each retrieval. Separate filename, lowercase SHA-256 hex and actual ISO 8601 observation timestamp with spaces. Do not reconstruct historical receipt times from filing dates. Protect the receipts independently. They detect post-capture changes but cannot establish origin by themselves.

## Verify locally

Run from an installed environment with `PAIR_ROOT` pointing to the private input root. Public tests need no files or environment variables.

```powershell
python -m pytest -q tests/test_filing_pair.py
python -I -c "import os,pathlib; from valuation.filing_pair import read_pair,audit_pair; print(audit_pair(read_pair(pathlib.Path(os.environ['PAIR_ROOT']))))"
```

The loader checks filenames against the accession index, filing form, date, entity, period, local digests, schema namespace and linkbase types. It interprets the index acceptance clock in America/New_York and applies the project's next-day rule. Observed time is the last receipt for each bundle. Stage the original before the amendment so a distinct local vintage is demonstrable.

Only June 30 instant Liabilities and ProfitLoss for the April and January starts qualify, using 2024 US GAAP and simple USD units. Sign and thousands scale come from the inline numbers. Require identical normalized values and context IDs in extracted XML. Conflicting duplicates fail. Ignore extensions, other periods, attribution and segment members. The only nonempty dimensions retained are the two specified restatement columns. A consolidated observation carries no common-class proof. The private reader is a narrow XML comparison for this pair, without generic taxonomy validation or automatic XBRL classification.

The public tests invent different amounts and contexts to check positive, damaged, conflicting and incomplete cases. The real report lists liabilities, Q2 and YTD in that order. It independently selects the original from the earlier accession. Compare the later previously reported column with that result before validating adjustments. Two cumulative windows overlap. Subtract the quarter from YTD to isolate the earlier quarter. Never add the two corrections.
