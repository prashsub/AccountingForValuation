# Accounting for Value · implementation audit

**Scope.** [Published baseline](https://github.com/prashsub/AccountingForValuation/commit/2b7501afe200392b28499cdaaa0debe8da46ca04) · Windows, installed 0.1.1.dev1, Python 3.12.16, DuckDB 2.0.1, tzdata 2026.6. Audit changes are documentation only. Source checked directly in the signed-in Windows CUP Reader, Stephen H. Penman, *Accounting for Value*, Columbia University Press, 2011, electronic ISBN 978-0-231-52185-7. Locators use chapter and topic because text reflows. All analysis below is our own. A disposition applies to the particular check, never an endorsement of an assumption.

Three evidence levels matter.

- **Panel** · Installed offline annual watch, [two cutoffs and coverage](BENCHMARK.md#coverage-by-stage), retrospective evidence, no invented inputs. Two independently corroborated closes, no priced rows out of twenty. The separate [Reading trial](PROVIDER-TRIAL.md#m9b-numeric-inventory) tests amended evidence and rejection of an unresolved multi-class claim, outside that denominator.
- **Case** · [Costco filings and reproduction instructions](CASE.md), reviewed single class, fiscal 2026 and next interim, raw USD closes Oct 8 and Dec 17. Same private tax and hurdle across dates, unresolved allocation, no point estimate. Reran first, next and both replays on this wheel. Private inputs and outputs stay local. This narrower path cannot validate automatic annual normalization.
- **Regression** · Existing offline tests verify arithmetic and refusal paths only. No eligible real two-year equity forecasts or live priced panel row. No new example companies.

## Metric dictionary

Version **1** for each ID below, local to this audit. Chapter numbers map to the checks below. Links at each group identify the defining code. The named checks there and in the corresponding chapter are the verification for each row. Unless qualified, use one consolidated issuer, one eligible common claim, one vintage and currency. Case totals in USD millions, counts in millions, watch facts in base units converted to millions by normalize, prices and per-share results in USD per common share. The equity kernel accepts any consistent single basis and cannot detect a mixed one. Stocks are snapshots, flows sum only across disjoint periods on a comparable basis. Use signed additions unless subtracted explicitly. Recompute ratios from matched totals, never sum rates, per-share numbers, alternative scenarios or overlapping periods. Rates are annual decimals. Missing required evidence blocks the dependent stage, with no inferred zero. Pure functions generally raise on invalid numbers, higher layers can withhold.

### Common equity and price

[claims.reconcile_claim](../valuation/claims.py), [case.verify](../valuation/case.py), [research.check_statement](../valuation/research.py), [model](../valuation/model.py) and [returns.implied_return](../valuation/returns.py). Checks in [claims](../tests/test_claims.py), [case](../tests/test_case.py), [model](../tests/test_model.py) and [inverse return](../tests/test_extra.py).

ID · display | Origin and definition | Scope, use and limits
---|---|---
B · common book | Calculated from reported assets − liabilities − minority − preferred, tie parent book before preferred | Ch 2, period end becomes next opening. Claim or positive opening failure blocks. Claim.book_per_share uses B/S. Case requires independent common-only evidence.
E · common earnings | Reported period net attributable to same claim in case. Assumed annual earnings in project | Ch 2, positive profits add. Basic and diluted EPS use corresponding weighted counts for statement checks, never automatically feed forecasts. No generalized participating-security allocation.
D · net distribution | Assumed annual payout, positive outflow, negative net contribution. In project B′ = B + E − D | Ch 2, closing book roll. Case instead checks opening + net + signed movements including OCI, compensation, release taxes, buybacks and declared dividends. These movements are not all dividends. No separate direct-movement argument in project.
S · ending shares | Reported and checked opening × split + issues − repurchases, flows in closing units | Ch 2, claim and per_share require positive ending count. Weighted basic and diluted are period averages, positive and ordered. Case checks releases and retirements on its fixed basis.
RE · residual earnings | Calculated E − r × opening B, annual excess to common, can be negative | Ch 2, project.Year.residual discounted at t by (1+r)^t. Positive hurdle r assumed for equity. A return on average book would change this charge.
V · equity value | Calculated opening B + discounted RE + discounted continuation. At T continuation = RE_T × (1+g)/(r−g), or zero for expiry | Ch 2–3, project.value in input units. Annual residual growth g assumed, −1 < g < r. Explicit T counted once. Check distributions plus terminal book and premium. Expiry can end at zero book.
P · observed close | Reported historical market input, raw session price on matched claim and split basis | Ch 1,3. [Market import · resolve and join](../valuation/market_observations.py) and [checks](../tests/test_market_observations.py) separate from statement selection. No adjacent-session substitution. model.compare uses positive P and reference V on identical basis, margin 1−P/V, upside V/P−1, review V×(1−assumed cushion). No trading rule.
G · implied residual growth | Market-implied model.implied solves r − [RE_T/(1+r)^(T−1)]/(P−anchor), anchor = B + PV of RE before T | Ch 3, conditional annual growth, default interval [−50%,20%], spread above 0.000001, rejects expiry and weak identification. Never sales growth.
R · implied return | Market-implied two-year hurdle solving V(r,g)=P with fixed g, including r in each charge | Ch 3, implied_return retains one feasible quadratic root in [1%,40%] by default with spread above 0.000001. Rejects repeated, multiple or absent feasible roots. Neither inverse is the annual watch output.

### Operations and market comparison

[accounting.operations and operating_value](../valuation/accounting.py), [cashflow.Period, Operations, residual and fcff](../valuation/cashflow.py), [reconciliation.reconcile](../valuation/reconciliation.py), [case.economics, calculate and scenario](../valuation/case.py). For annual use see [batch.prepare](../valuation/batch.py), [annual_feed.normalize](../valuation/annual_feed.py) and [assessment.forecast and evaluate](../valuation/assessment.py). Checks in [accounting](../tests/test_accounting.py), [cash flow](../tests/test_cashflow.py), [reconciliation](../tests/test_reconciliation.py) and [views](../tests/test_assessment.py).

ID · display | Origin and definition | Scope, use and limits
---|---|---
NFO · net financial obligations | Calculated debt current + noncurrent − cash − short investments. Case includes verified payable in debt until payment | Ch 4. Snapshot, negative for net cash. Annual path requires explicit zero payable. Assumes all liquidity financial and leases operating. No general liability classifier.
NOA · net operating assets | Calculated (assets − financial assets) − (liabilities − financing obligations) = B + NFO for simple claim | Ch 4–5. End balance K starts forecast. Other claims add to required funding in operations. Positive, reconciled, no annual minority or preferred balance supported.
OP · operating profit | Reported pretax annual operating income, interim case rolls annual + current − comparative quarter. Adjusted by subtracting lease interest outside operations and adding signed judgment J | Ch 4,9. Outside portion must be supported for a point. Annual feed blocks an unresolved nonzero split. Case brackets it. Profit field in economics precedes J.
H · hurdle and tax inputs | Assumed operating hurdle h and tax fraction t. Annual prepare sets 10% and 25%, case reads configuration | Ch 6. Forecast requires 2% < h < 100%, 0 ≤ t < 100%, varies h by ±2 percentage points. Operating and equity rates have different scopes.
N · NOPAT | Calculated forecast annual after-tax operating income = OP − operating tax, tax = OP × t here. Period.nopat uses explicit tax amount | Ch 4–7. Positive earnings add. Excludes financing expense beyond lease reclassification. No discrete tax attribution. This is a forecast, distinct from the filed pretax subtotal.
RO · RNOA | Calculated N / opening NOA = operating margin (N/sales) × turnover (sales/opening NOA) for matching annual totals | Ch 4–5. operations requires positive sales and capital. Ratio per year, no average balances. For terminal_return the flat path uses forecast N/K. No empirical future return verification.
LEV · leverage and common return | Calculated opening NFO/B, financing effect = leverage × RO − net financial expense/B, after tax. Common return = (N − net financial expense − other income attributable to other claims)/B | Ch 4, operations. With other claims add (RO × other capital − other income)/B to RO plus financing effect. Annual borrowing cost = net financial expense/NFO, absent at zero NFO. Library diagnostic only.
I · net operating investment | Assumed annual change in K, positive uses cash. Forecast closing K = opening K + I | Ch 5. Operations requires each balance positive. Zero in watch and case. No historical investment forecast inferred.
RI · ReOI | Calculated N − h × opening K each year, signed excess over operating charge | Ch 4–5. residual flows. Next RI = last RI × (1+g), g assumed annual growth. No charge against closing or average K.
CF · FCFF | Calculated N − I at each year end, signed cash available to all capital providers | Ch 5,7. fcff next flow = closing K × (terminal return − g). Missing terminal return withholds cash reconciliation. No substitution of reported cash from operations.
EV · enterprise value | Calculated K₀ + discounted RI, or discounted CF, each including its own next flow divided by h−g at horizon and discounted back | Ch 5–7. Operations requires g > −1 and h−g > 0.000001. g = 0 in annual use. reconcile attributes CF less RI value per weighted diluted share to terminal return less (h + next RI / closing K), capitalized and discounted. Flags tail or unexplained gaps above 1e−9/share. No averaging.
PS · per-share reference | Calculated (F × EV − NFO)/S, F = (1+h)^(days/365) from statement end to cutoff before first projected payout | Ch 6–7. Lag 0–364 days. Enterprise only carried. CapitalStructure.convert instead reports statement-date common less competing claims on ending and diluted bases without carry. Different dates and denominators cannot be interchanged.
IM · implied operating income | Market-implied constant annual after-tax income (P × S + NFO) × h/F | Ch 3,6–7. Requires matched close. Grid N is projected, IM is required by price. Premium = P − central PS in USD/share. Range = min to max PS across rates, no probability attached. Absent quote leaves comparison unavailable.

### Review and changes

[batch.decisions](../valuation/batch.py), [judgments.Event.delta and apply](../valuation/judgments.py), [case_change.decision, scenario_changes and render](../valuation/case_change.py) and [assessment.attribute](../valuation/assessment.py). Checks in [case](../tests/test_case.py), [receipts](../tests/test_receipt.py), [decisions](../tests/test_decisions.py) and [watch CLI](../tests/test_watch_cli.py).

ID · display | Origin and definition | Scope, use and limits
---|---|---
J · pretax judgment | Adjusted, sum signed operating changes in USD millions for one reviewed target through cutoff. Each after-tax effect per ending share = signed change × (1−t)/S | Ch 9. Gross exclusion negative, undo positive, restoration negative. Already declared after-tax effects skip tax. Require valid target, evidence, timing and linked before/after chain. Case is retrospective. No universal adjustment across claims.
CH · value change | Calculated later PS − earlier PS, same claim, matched lease endpoint. Each ordered effect is the new reference minus preceding reference. Unexplained = CH − sum of effects | Ch 9–10. Case additionally isolates each change against first state, interaction = CH − sum of isolated effects. Never add interaction to ordered changes. No point change on unresolved lease split. No annual change without comparable values.
PC · close movement | Calculated later P − earlier P, raw USD/share | Ch 10. Separate from CH, excludes distributions. Requires comparable dated quotes. Annual attribute also requires a comparable forward pair. No return on invested wealth.
FV · recognized remeasurement | **Missing** identification of a dated signed mark by asset or liability through earnings or OCI and its later reversal or realization | Ch 8. B can include the recognized amount. No dedicated field, offset matching or recurrence control. No generic correction available from aggregate balances.

## Chapter checks

### 1 · Business evidence and the price challenge — partial

Reader locator · opening investment principles and later discussion of uncertainty in prices. A quoted price cannot establish earning power. Inspect the business and separate defensible records from beliefs about the future. [annual_feed.sec_directory and normalize](../valuation/annual_feed.py) preserve missing dimensions. [assessment.evaluate](../valuation/assessment.py) and [watch_report.detail](../valuation/watch_report.py) separate evidence, assumptions, price and recovery. Both actual MSFT annual JSON views say withheld for claim, with no scenario range in HTML. An available P cannot repair missing ownership evidence. The Costco statements anchor B, E and S, but sustainability, tax, financing classification and risk remain judgments. Business durability and investor-specific safety margins require human review.

### 2 · Accrual timing and the residual anchor — supported arithmetic, partial scope

Reader locator · contrast of investment with cash generation, then the opening-capital return discussion around valuation principle 3 and the flat residual benchmark. Charge prior capital, carry retained earnings forward and distinguish reinvestment from expense. In the case, FY assets less liabilities = 89,045 − 53,242 = 35,803. Independently 29,164 + 9,226 + 150 + 929 − 361 − 847 − 2,458 = 35,803. Next quarter 35,803 + 2,514 − 351 + 492 − 351 − 274 − 13,967 = 23,866, also 95,167 − 71,301. Exact USD millions on both rolls. FY S = 443.237 + 0.920 − 0.891 = 443.266, distinct from weighted 443.953 basic and 444.427 diluted. All 10 then 11 statement checks passed within half the displayed unit. Omitting OCI or substituting weighted shares breaks these ties.

For V, test_bridge matches the distribution route to 1e−10 absolute and distinguishes expiry from persistence. test_investment confirms retaining funds at the hurdle adds no premium. This verifies clean-surplus algebra given aligned E and D. It cannot authorize simply projecting reported net with dividends when other movements exist. The case uses an operating model instead.

### 3 · Price decomposition and implied expectations — supported conditional inverses, partial application

Reader locator · price components around figure 3.1, growth benchmarks and chapter note 4. Hold the anchor and near-term forecasts fixed, then ask what the remaining price requires. For two years, model.chapter3 gives B + (RE₁ + RE₂/(r−g))/(1+r). Folding the last explicit year into the perpetuity recovers G without duplicating it. test_chapter3 recovers all three growth inputs within 1e−10. test_return recovers the fixed-growth hurdle to 1e−10 and rejects competing roots. Both inverse implementations reprice at relative 1e−10 or absolute 1e−9.

If both remaining price and residual vanish, growth is unidentified (test_investment). Opposite signs do not sustain this perpetuity. Negative residuals can reprice (test_bridge), but increasing their magnitude destroys value. [engines.inverse](../valuation/engines.py) refuses a negative last residual and [bridge.adjustment_path](../valuation/bridge.py) requires a positive one for growth. This deliberate restriction matters when interpreting library results. The case solves for a level of operating income instead and repriced both actual closes at both endpoints within USD 1e−8/share. These are different questions. No joint estimate of risk and growth.

### 4 · Leverage and the operating anchor — partial

Reader locator · leverage around exhibit 4.3 and the subsequent operating charge. A positive borrowing spread can lift common returns at unchanged RO. It need not create business value. test_operating isolates the financing effect and rejects an inconsistent capital bridge. At zero NFO a borrowing ratio is undefined. The library exposes the decomposition, the watch does not show LEV or infer a leverage-adjusted risk premium.

Case trace, USD millions. B + NFO gives 35,803 + 6,162 − 21,301 = 20,664 and 23,866 + 19,475 − 23,198 = 20,143. A matched payment reduces cash and its payable equally. [Lease evidence](CASE.md#evidence-and-disposition) supports 64 total, not the split. Subtracting only the outside portion gives annual OP 11,621–11,685. Next, 11,685 + 2,920 − 2,463 − 289 gives 11,853 before the lease proxy, or 11,789–11,853 after bracketing it. Both endpoints matched. No second lease debt deduction. Using cash paid or all interest as this allocation could bias both engines in the same direction.

### 5 · Investment and accounting-induced growth — supported identity, missing diagnosis

Reader locator · accounting timing around exhibits 5.1–5.2. Earlier expensing can lower recorded capital and lift later returns even without better economics. At unchanged h, change in RI equals change in N less h times prior I. Incremental earnings just covering this charge yield no incremental residual. test_operating checks investment at the hurdle, test_separate_terminals verifies cash can be negative despite positive RI. test_write_down pairs a changed book with offsetting income. Neither engine reconstructs the economics of expensed investment.

**Shared N trace.** On the installed wheel follow [case reproduction](CASE.md#financial-control). In each comparison JSON read both dates, both sensitivities, grid and methods. Independently multiply the four OP endpoints above by one minus the frozen tax fraction using Decimal. Expected two equal annual CF flows of N and two RI flows of N − hK. All eight pairs of engine flows agreed within 1e−9 USD million. Terminal return agreed with N/K within 1e−10. Each terminal matched its respective flow divided by h and each EV matched N/h within 1e−8 USD million at the central rate. N matched every grid row. Thus both consumers use the same profit. They cannot detect a common error in the forecast.

### 6 · Risk and conditional returns — partial

Reader locator · discussion of estimating the cost of capital and the growth versus return profile. A scenario hurdle is a judgment. The reader's operating return conditional on a growth path is missing from the annual comparison. R solves a different equity problem. [Case HTML](../valuation/case_change.py) shows the rate rows and IM. Annual detail exposes H and the price challenge only where eligible (test_view_contract). No implied return for an abstention.

For the case, recompute PS with EV = N/h, days 39 and 25, S 443.266 and 443.801. Both engine columns and the control agreed in all twelve rate/date/allocation cells within USD 1e−8 per share. HTML matched six-place formatting. Higher h reduced PS in every corresponding row pair. Rates too low for the downward stress fail forecast validation. No statistical confidence or empirical calibration follows.

### 7 · Deferred recognition and growth risk — partial

Reader locator · accounting principle 6 and joint interpretation of earnings and book yields near exhibit 7.2. Deferred gains may be risky. A simple multiple cannot identify mispricing. The watch avoids a multiple-based ranking. Yet even flat N perpetuates the operating spread. After two years the discounted cash tail alone contributes (1+h)^−2 of EV, about 82.64% at the annual default. This ratio matched both case dates and endpoints within 1e−12 at their own central hurdle. The RI tail contributes (N−hK)/[h(1+h)²] in amount. It vanishes at the hurdle while capital still has value.

In the private run IM exceeded N and the comparison direction survived both lease endpoints and all three rates. At fixed financing, shares, lag and hurdle the sign reverses as sustainable N crosses IM. A different duration or reinvestment path invalidates that threshold. test_tail_diagnostic checks incompatible terminal economics. The screen offers no fade or growth-risk distribution. Agreement cannot establish durability or justify a trade.

### 8 · Remeasurement and the independence of the anchor — missing control

Reader locator · fair value as a valuation anchor near exhibit 8.1 and subsequent matching of assets and obligations. A change in market price can enter accounts before realization. Its recognition, hedges and later release matter to sustainable profit. annual_feed.normalize ties opening B + common income + OCI + issues − declarations − repurchases + direct movements to closing B. case.verify ties OCI to comprehensive less net. Neither identifies FV within those aggregates. Positive and negative Costco OCI movements both reconcile. That establishes neither their origin nor recurrence.

If a financial asset is credited in the bridge while its mark also inflates recurring OP, the same benefit may be capitalized twice. A balance tie will not catch that. test_write_down verifies offsetting book and flow changes under expiry only. No real matched remeasurement and reversal has been verified. Projecting through such an item requires note review. Financial intermediary valuation and standard setting are outside this workflow.

### 9 · Shareholder reporting and sustainable profit — partial

Reader locator · shareholder perspective on standards and the income statement discussion of transparency and one-time items. Inspect components before extrapolating totals. annual_feed.observations requires a context and US GAAP taxonomy, normalize retains selected IDs. A general note-to-classification trace is missing. [Reading](PROVIDER-TRIAL.md#m9b-numeric-inventory) has distinct classes and unresolved precision conflicts. Accepting the headline total as the listed claim would overstate what is known.

In the [next case filing](CASE.md#reproduction-evidence) the gross recovery enters operating costs, refund interest does not. J removes 289 USD million before tax. Reversing it raised both PS endpoints and restoration reproduced both exactly (test_frozen_pair_and_reversal also exercises this path). It does not prove the whole recovery is nonrecurring after related pricing decisions. Replaying the first date after the second preserved its ID. The case retains rationale. Annual detail shows dates, replacement and effect, not the full reasoning. Equivalent receipts can preserve a reviewed target, a different fact needs review (test_receipt_only_and_price).

### 10 · Judgment at the point of use — supported abstention, partial explanation

Reader locator · closing synthesis on separating evidence from uncertain outcomes and assessing the accounting behind a price challenge. Checked annual.json and annual.html from both installed runs against watch_report.detail. Each had ten withheld rows. Every view ID, reason and recovery appeared in HTML. No grid, PS, premium or IM was returned for those rows. [Coverage](../valuation/coverage.py) shows quote eligibility separately. test_unavailable_comparisons_visible_before_expansion checks the overview. The positive comparison path has regression coverage only. No positive row was available here.

Case comparisons label uncertainty and show no point estimate. CH in case_change replaces evidence, shares, time, forecast and judgment in order. Both endpoint remainders were below USD 1e−10/share. Isolated effects plus interaction also tied within that tolerance. Annual attribute instead groups shares into filing, then applies judgment, assumptions and timing. test_mixed_change_bridge checks this sequence. Interaction allocations can therefore differ even for equivalent economics. PC remains separate. A reason to investigate, a rate range and an unaided label convey no independent assessment of franchise quality or instruction to trade.

## Findings for independent review

The audit supports conditional arithmetic, reproducible changes and abstention on the evidence tested. It does not validate automatic annual valuation, fair-value normalization, a required return, or a persistence assumption. No material numerical error was observed in the narrow real comparisons above. The biggest risk is which inputs reach the calculation and what the comparison implies.

**Eligibility diagnostic.** From the installed baseline run the following in a Python shell. Before expecting any annual valuation, compare required economic fields with actual mapping destinations.

```python
from valuation.annual_feed import MAP
fields = set("minority split issued_shares repurchased_shares oci issues buybacks direct lease_inside lease_outside".split())
print(sorted(fields.difference(MAP.values())))
```

Observed all ten absent. A complete bridge needs verified observations or supported derivations for the first eight and, for nonzero lease interest, the final two. A caller can supply canonical names through the tag fallback. That is no proof that a filing supports them. The actual local SEC adapter stops even earlier with unknown claim and context. [Stage classification](../valuation/coverage.py) in `classify` separates this failure from unavailable prices. The [queue](../BACKLOG.md) governs changes. The following recommendations confer no adoption authority.

Rank and exposure | Smallest correction for review | Check before accepting
---|---|---
1 · Eligibility and denominators | M9B-01/02/04, connect dated inline evidence to a single claim and one required roll at a time. Preserve unknowns, conflict and class boundaries | Prove two layouts against statement totals, retain Reading refusal, retry untouched holdout under M9B-06. No implicit zero, weighted substitution or substitutions for missing sessions.
2 · Value and recurring income | Review disjoint cash, obligations, matching remeasurements and expense scope before qualifying a point. Preserve bounds for unsupported allocations | Tie B and NOA on both dates. Verify each adjustment once, payment neutrality and prior ID replay. Require a real note and subsequent reversal for FV. Leave point unavailable without proof.
3 · Persistence and implied expectations | Surface continuing share, horizon, fixed inputs and the IM crossing alongside the rate grid. Review any change to rates, taxes, reinvestment, fade or an operating growth-return profile separately | Check the chapter 7 tail fraction, spread at hurdle, negative RE refusal and incompatible tails. Reprice IM with lag and ending S on a real eligible pair. Do not infer G and R simultaneously.
4 · Investor interpretation | Identify OP before and after J, show source and reversal context within display rights and label the order of CH. Distinguish availability from historical possession | Require parity for withheld and priced rows, a price-only refresh, mixed-change remainder and a receipt-only rerun. Verify the earlier view is unchanged after later filings.

### Verification record

Checked all ten chapters and 26 unique dictionary IDs including the missing FV control. Traced N from the recorded operating controls through the independent CF and RI formulas and both rendered method columns. The material differences found were scope, timing and display coverage. No reset of results or thresholds. See [public checks](../ACCEPTANCE.md#public-commands) and [checkpoint evidence](PROGRESS.md#m10-04-attempt-1). All 45 packaged files under `valuation/` in the clean rebuild matched the pinned wheel byte for byte. The original historical replays used their own archived runtime separately.

## R16-22 Dated output dependency audit

This addendum covers the installed ticker path. The original dictionary and its chapter dispositions remain scoped to M10. The chapter references use the existing verified topic index above. No new textual interpretation or policy approval is claimed.

[Executable graph](../valuation/output_dependencies.py) · [Equations](METHODOLOGY.md#dated-output-dependencies) · [Method boundaries](METHOD-AUDIT.md#evidence-withdrawal)

| Stage | Requirement and reason | Installed check |
|---|---|---|
| Common book and income | Accounting integrity. Establish the issuer, class, ownership, outside interests and income attribution independently of price. Temporary capital sits outside permanent equity. Shares are units, never the common stock dollar column. | `ledger_repository.snapshot`, `ledger_transform.reconcile_periods` and `share_checks`. `statement_election` requires a positive temporary amount and exact balance ties for its mezzanine election. |
| Capital charge, residual, level | Chapters 2 and 3, accrual timing and price decomposition. Opening common book, explicit hurdle and sustainable forward common earnings are operands. | `anchor.level` checks the kernel and capitalization identity. Positive earnings, explicit payout and supported days are implementation limits. |
| Dated per-share claim | Chapters 5 and 9, reinvestment and shareholder reporting. Establish outstanding units after financing, rights, carry and distribution timing. | `ledger_penman.forward` checks basis and reconciled share counts. `ticker_review.run` separately routes the opt-in retirement period through `period_sensitivity` and `dated_rights`. A statement-date scenario alone gives no dated authority. |
| Close and inverse | Evidence and rights, then chapter 3 conditional expectations. | `financial_store.Archive.get` rechecks lineage and permissions. `ledger_market.verify` and `compare` bind the frozen claim. `required_growth.solve` rejects unstable opening prices, nonpositive residuals, inadmissible roots and failed repricing. |
| Challenge | Chapters 5–7. Incremental returns, funding and finite duration are downstream scenarios. Comparable history is independently necessary for sustainability. | `funding.challenge` only adds grids after inversion. The ticker output does not establish sustainable growth by computing those grids. |
| Special cases and controls | `operating_gap` and `ledger_penman.freeze` restrict scope. A specialist route requires a supported method. Movement and settlement checks can corroborate a claim without being operands. | `equity_diagnostic.column` and `output_dependencies.quarter` preserve unknowns. An unexplained settlement affecting allocation or net delivery reopens ownership or forecast inputs. |

The graph traces necessary conditions, including the stricter installed release gates. An empty missing set is never approval. The separate private matrix binds original periods, columns, equations, direct corroboration and outstanding decisions. Reopen on amendments, unit or class changes, rights withdrawal or conflicting sources. Independent review of any new corroboration or recognition rule must precede use.
