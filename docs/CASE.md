# M8 · Private operating-company experiment

Use an installed wheel, local files and a private output directory. This is a retrospective research control for a reviewed 52-week retailer with a single common class. It does not set scanner defaults or give an investment recommendation. The [public fixture](../tests/test_case.py) supplies a working example of each input shape without any market feed. Tests need no private files.

## Freeze the first filing

```powershell
python -m pytest -q tests/test_case.py
python -I -m valuation.case first <facts.json> <submissions.json> <annual-config.json> <private-output>
python -I -m valuation.case replay <private-output>/<first-id>.json
```

Replace angle-bracket arguments with paths. The first two inputs use SEC Company Facts and recent submissions schemas. The config holds one independently reviewed statement, mappings, operating checks, distribution evidence, assumptions, quote and times. Keep both configs and outputs outside Git. The command prints only the assessment ID. Pin the matching package for replay. Accessions select the evidence. The snapshot freezes selected facts and their provenance, reviewed references and local assembly time. A content digest detects changes against a retained ID. It does not prove origin.

- `statement` follows `research.check_statement`, with separate sales and fee checks available in the earlier study. Require a consolidated common claim, a single listed symbol, explicit review, no preferred amount outstanding, ending and weighted share evidence, EPS agreement within displayed rounding, balance sheet identity and signed OCI, equity and share rolls. Freeze only the matching accession. Company Facts omits dimensions. The face-statement review is essential. No segment or extension inference.
- `controls` are independently transcribed USD millions. Check cash, short investments, current and noncurrent long-term debt, operating profit and finance-lease interest against the named US GAAP tags in `valuation/case.py`. Keep leases operating. Reclassify finance-lease interest to operating cost. Classify all cash and short investments as financial assets and remaining obligations outside identified financing as operating. The assumption that all cash is distributable may overstate common value. Require a separate distribution review. Never treat an absent payable tag as evidence of zero.
- `cutoff` is the later of filing and UTC acceptance days plus one day. This narrow experiment requires a raw USD close on that session, with source URL. Reject later prices. `retrieved` is the statement review date. `assembled` records actual local assembly with offset. Prices and filings are reconstructed as publicly eligible, without claiming local possession on those dates.
- `rate` and `tax` are explicit scenarios. Financial assets less debt and distribution payable bridge enterprise to common. Require operating assets less operating liabilities to equal common equity plus net financial obligations. Use actual ending shares for the market comparison. The weighted diluted denominator is a separate sensitivity only.

## Financial control

Two explicit years hold operating profit after the lease reclassification constant, apply the specified operating tax rate and assume zero net investment. With opening net operating assets B, after-tax operating income N and rate r, residual income is N − rB. Set terminal return to N/B with zero growth. Independent FCFF discounts N each year. Adding continuing value gives enterprise N/r for both paths. Compare unrounded per-share results within a cent and independently verify the perpetuity. A positive spread into perpetuity is a strong assumption.

Carry enterprise to the close by F = (1 + r)^(days/365) before the first projected operating distribution. Hold financial balances fixed except matched settlements. With financial assets A, obligations D, price P and ending shares S, common value per share is (F N/r + A − D)/S. The market-implied constant N equals (PS + D − A)r/F. This identifies one conditional expectation. Rate and growth cannot both be inferred. Repeat at ±2 percentage points. Report premium as price less value.

The original fixture has operating capital 120, recurring N of 22.5 and net obligations 20. Enterprise at 10% is 225 and common is 205 before the 37-day carry. The engine and test use dollars in millions and shares in millions.

## Private validation record

The [Costco 10-K](https://www.sec.gov/Archives/edgar/data/909832/000090983226000093/cost-20260830.htm) for August 30, 2026 was filed October 7. The October 8 [closing column](https://finance.yahoo.com/quote/COST/history/) was checked against the [session close](https://www.money365.market/news/latest/costco-wholesale-shares-rise-0-60-to-947-92-amid-48d787bf), without dividend adjustment. The [ordinary distribution](https://investor.costco.com/news/news-details/2026/Costco-Wholesale-Corporation-Announces-Quarterly-Cash-Dividend-a3058b1eb/default.aspx) was payable before fiscal year-end. The private case explicitly reviewed the absence of a remaining distribution obligation. All ten face comparisons and both rolls passed. The 39-day carry and methods matched a separate Decimal calculation within $0.0000001 per share. No raw prices, private policy settings, decisions or economic outputs are distributed.
