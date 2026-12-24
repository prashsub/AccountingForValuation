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
- `controls` are independently transcribed USD millions. Check cash, short investments, current and noncurrent long-term debt, operating profit and finance-lease interest against the named US GAAP tags in `valuation/case.py`. Keep leases operating. Reclassify only interest previously outside operating income. Follow the [allocation rule](#lease-allocation-and-replay). Classify all cash and short investments as financial assets and remaining obligations outside identified financing as operating. The assumption that all cash is distributable may overstate common value. Require a separate distribution review. Never treat an absent payable tag as evidence of zero.
- `cutoff` is the later of filing and UTC acceptance days plus one day. This narrow experiment requires a raw USD close on that session, with source URL. Reject later prices. `retrieved` is the statement review date. `assembled` records actual local assembly with offset. Prices and filings are reconstructed as publicly eligible, without claiming local possession on those dates.
- `rate` and `tax` are explicit scenarios. Financial assets less debt and distribution payable bridge enterprise to common. Require operating assets less operating liabilities to equal common equity plus net financial obligations. Use actual ending shares for the market comparison. The weighted diluted denominator is a separate sensitivity only.

## Financial control

Two explicit years hold operating profit after the lease reclassification constant, apply the specified operating tax rate and assume zero net investment. With opening net operating assets B, after-tax operating income N and rate r, residual income is N − rB. Set terminal return to N/B with zero growth. Independent FCFF discounts N each year. Adding continuing value gives enterprise N/r for both paths. Compare unrounded per-share results within a cent and independently verify the perpetuity. A positive spread into perpetuity is a strong assumption.

Carry enterprise to the close by F = (1 + r)^(days/365) before the first projected operating distribution. Hold financial balances fixed except matched settlements. With financial assets A, obligations D, price P and ending shares S, common value per share is (F N/r + A − D)/S. The market-implied constant N equals (PS + D − A)r/F. This identifies one conditional expectation. Rate and growth cannot both be inferred. Repeat at ±2 percentage points. Report premium as price less value.

The original fixture explicitly assigns all interest outside operating income. It has operating capital 120, recurring N of 22.5 and net obligations 20. Enterprise at 10% is 225 and common is 205 before the 37-day carry. The engine and test use dollars in millions and shares in millions.

## Private validation record

The [Costco 10-K](https://www.sec.gov/Archives/edgar/data/909832/000090983226000093/cost-20260830.htm) for August 30, 2026 was filed October 7. The October 8 [closing column](https://finance.yahoo.com/quote/COST/history/) was checked against the [session close](https://www.money365.market/news/latest/costco-wholesale-shares-rise-0-60-to-947-92-amid-48d787bf), without dividend adjustment. The [ordinary distribution](https://investor.costco.com/news/news-details/2026/Costco-Wholesale-Corporation-Announces-Quarterly-Cash-Dividend-a3058b1eb/default.aspx) was payable before fiscal year-end. The private case explicitly reviewed the absence of a remaining distribution obligation. All ten face comparisons and both rolls passed. The 39-day carry and methods matched a separate Decimal calculation within $0.0000001 per share. No raw prices, private policy settings, decisions or economic outputs are distributed.

## Next filing, reconciliation and replay

Use the same installed version for both runs. Start from `first` on this build. Older IDs require their original code, so retain those outputs separately. All paths below are placeholders.

```powershell
python -I -m valuation.case next <facts.json> <submissions.json> <quarter-config.json> <private-output>/<first-id>.json <private-output>
python -I -m valuation.case replay <private-output>/<first-id>.json
python -I -m valuation.case replay <private-output>/<second-id>.json
```

The next command prints the comparison ID followed by the second assessment ID. Open the matching comparison HTML and JSON locally. Both contain the comparison ID, both assessment IDs and the same displayed values. JSON also includes the input snapshots, unrounded calculations and judgment trail. Treat output files as private. A failed check can leave an individual assessment without a complete comparison. Require both comparison files before use.

- Require consecutive periodic accessions in recent submissions, matching opening common book and shares, and a first quarter with the same length as the prior comparative quarter. The earlier assessment is independently selected from the annual accession. Later comparative facts cannot enter that selection. The new snapshot pins its original ID, lease cost and annual operating profit. Both statements are included in the comparison.
- In the second config replace the annual lease control with `prior` comparative operating profit and `payable` outstanding distribution. Check the latter against `DividendsPayableCurrent`. Supply the same `payable` at the top level and a `paid` date between the statement end and eligible close. The financing bridge contains a gross cash balance and the corresponding payment obligation. Upon settlement both fall by the same amount. Double deduction would understate common value.
- Operating income uses the frozen annual amount plus the quarter less the comparative quarter. The annual finance-lease interest amount is a run-rate proxy because the quarter lacks the same component detail. This classification keeps lease obligations in operations. The fixed scenario tax omits discrete tax benefits. Rate and tax are held constant across the two real cases. The synthetic example also tests a changed rate.
- Supply a positive pretax recovery in `exclusion`, the original disclosure location in `evidence` and the basis for testing its removal in `rationale`. This narrow path assumes a gross cost recovery. The signed adjustment changes recurring operating profit before applying scenario tax. A retrospective judgment chain records the after-tax effect per ending share. Exclusion, reversal and restoration share a target. The reversal removes the effect and the restored result must equal the adjusted value. The opening case rejects decision fields.
- Replace evidence, shares, reporting lag, forecast terms and judgment in that order. Time measures the change in days from each statement to its own close. It does not measure a holding-period return. Isolated effects each use the first case. Their interaction equals the actual change less their sum. The ordered path already allocates interactions. Show its remainder separately. Price movement is a separate raw-close difference without a dividend return.

### Reproduction evidence

The [next 10-Q](https://www.sec.gov/Archives/edgar/data/909832/000090983226000185/cost-20261122.htm) covers November 22, 2026 and was filed December 16. The [December 17 close](https://stockanalysis.com/stocks/cost/history/) follows the December 4 payment. The filing separates a merchandise-cost recovery from interest on refunds. Interest is outside operating income. Removing the gross merchandise amount can understate recurring profit because management reinvested part in member pricing. The filing also discloses special-dividend and compensation tax benefits. Actual future margins, distributable cash and a market discount rate remain unresolved.

The second case passed 11 face comparisons and both exact rolls. Matched method gaps and the unallocated ordered difference were zero in this run. A separate decimal perpetuity check used a 25-day carry. Implied operating earnings repriced the raw close. Reversing and restoring the adjustment recovered the same economic result. Both frozen assessments replayed after the second run. The [Reading International negative control](PROVIDER-TRIAL.md) still withholds common value. Neither issuer establishes broad provider coverage.

The isolated tests in `tests/test_case.py` include a synthetic two-date run, inconsistent opening shares, changed forecast rate, rejection of invalid dates and distributions, tampering, restoration and unchanged selection from a feed containing later observations. This experiment is local and deliberately narrow. No new production mappings, license changes or cloud execution.

## Independent accounting check at 1676988

**Finding at the original checkpoint · [Issue #2](https://github.com/prashsub/AccountingForValuation/issues/2).** The [2026 annual report](https://www.sec.gov/Archives/edgar/data/909832/000090983226000093/cost-20260830.htm) reports $64 million of interest on finance lease liabilities. Footnote (2) to the lease expense table identifies both interest expense and merchandise costs. Merchandise costs already reduce operating income. The reviewed case subtracts all $64 million again from reported operating income and carries the same adjustment into the next trailing period. That is the full-deduction endpoint. The two engines use the same profit and cannot detect double counting in it.

Independent checks in USD millions follow the experiment's cash and financing conventions.

| Check | August 30, 2026 | November 22, 2026 |
|---|---:|---:|
| Reported annual or trailing operating profit | 11,685 | 11,685 + 2,920 − 2,463 = 12,142 |
| Cash plus short investments | 21,301 | 23,198 |
| Current and noncurrent debt plus payable | 6,162 | 19,475 |
| Common book plus net financial obligations | 20,664 | 20,143 |
| Ending shares in millions | 443.266 | 443.801 |

The [quarterly report](https://www.sec.gov/Archives/edgar/data/909832/000090983226000185/cost-20261122.htm) identifies $289 million of operating recovery and $16 million of interest. Under full removal of the operating recovery, trailing profit before the lease adjustment is 11,853. Do not deduct the interest component from operating profit. The $13,314 million dividend payable enters the bridge once. Settlement reduces cash and the payable equally.

For M8-04, keep the verified lease total separately from the amount previously outside operating income. Require a supported allocation between zero and the total. If the split is unavailable, show both endpoints as conditional sensitivities and keep the exact normalized point unresolved. For these dates, gross annual operating income spans 11,621 to 11,685 after the lease adjustment. The trailing case after the recovery exclusion spans 11,789 to 11,853 using the annual lease proxy. These are bounds conditional on the proxy, not estimates of the actual split.

At an illustrative 10% hurdle and 25% tax, the spread under the existing flat model is about $1.09 per share at each date. Compute it as 64 × (1 − tax) × (1 + rate)^(lag/365) / (rate × ending shares in millions). These example rates are independent of the private inputs. Preserve old snapshots and label the method and assumptions on new results. Test a partial split, both endpoints, an unsupported split, replay and reversal at both dates. Maintain the same assumptions across methods.

## Lease allocation and replay

M8-03 checks positive opening and closing shares and nonnegative releases and retirements before accepting the net roll. The weighted diluted count must cover the weighted basic count. An issuance late in a period can put actual ending shares above both averages.

M8-04 treats the annual `controls.lease` as a total in USD millions. Check it against `FinanceLeaseInterestExpense`. Supplying this control alone leaves the split unresolved. Where independently supported, also supply `lease_allocation` on the annual config only. The following partial split uses the invented annual fixture.

```json
{"lease_allocation":{"accession":"0000000123-26-000001","outside":0.75,"inside":1.25,"evidence":"Synthetic note A, operating and financing allocation"}}
```

The two amounts must be nonnegative and sum exactly to the verified total. Include a specific statement or note reference for independent inspection. The software checks completeness, accession and arithmetic. A reviewer must establish that the cited source supports the split. Never infer it from the lease total or cash paid. The next filing inherits the frozen basis as a proxy and cannot override it.

For a reported operating profit O, a signed recovery adjustment J and interest outside operations X, use O + J − X. Both engines use this profit, including for the continuing value. Each assessment contains `sensitivities.none` with X = 0 and `sensitivities.full` with X equal to the verified total. The latter replicates the historical deduction. The `bounds` table exposes low and high pretax profits, central values and their spread. Without evidence, `lease.outside`, point value, normalized point profit and point change are null. Compare the same endpoint across dates. Differences between endpoints are conditional on the same proxy and rate assumptions.

### Evidence and disposition

The [annual lease note](https://www.sec.gov/Archives/edgar/data/909832/000090983226000093/cost-20260830.htm) identifies both expense lines but gives no numeric allocation. Finance lease interest expense of 64 and cash interest paid on finance leases of 62 measure different things. Total interest expense of 145 also includes other debt. None supplies the split. The [next filing](https://www.sec.gov/Archives/edgar/data/909832/000090983226000185/cost-20261122.htm) likewise gives no separate amount. The exact allocation remains unknown.

On the private rerun both endpoints matched the independent profit bounds above. The full endpoint exactly reproduced both old per-share values. Both dates passed independent Decimal calculations at all three rates, implied-price repricing, statement checks, equity and share rolls, and replay. The recovery exclusion reversed and restored at both endpoints. The ordered changes reconciled within $0.0000000001 per share. HTML agreed with the stored numbers. This demonstrates arithmetic under the assumptions. It cannot resolve classification uncertainty.

Use the commands above with an empty output directory. See [ADR 005](ADR-005.md) for compatibility. The private inputs, individual quotes, original and corrected reports remain outside Git.
