# Historical comparisons and review

See [settlement comparison](#settlement-comparison) for the latest coverage. Earlier matrices describe the preserved studies.

## Local closing observations

For a fresh installation, follow the [optional filing reader setup](TICKER.md) before running the private financial refresh. The public demo and price import do not require the XML reader.

The optional structured reader accepts a reviewed, private JSON export. It does not download data or grant rights. Verify the original source, license and exact security first. Use only material permitted for local storage and derived research. Never include credentials. Keep the [SEC filing reader](BENCHMARK.md#independent-close-acquisition) and existing profiles for older runs.

```powershell
python -m valuation.bulk_close private-export.json private-store
valuation refresh --offline --growth --config private-profile.json
```

- Set `schema` to `close-export-1`, `universe` to the symbol-to-security map and `dates` to the decision sessions. Security IDs are ten-digit CIK, NYSE or Nasdaq, and common, separated by colons. Require a unique `attempts` row per combination, with `symbol`, `security`, `date` and `receipts`. Preserve an empty list with a `reason` if unavailable.
- For a populated row include `instrument` with symbol, security, session, currency USD, basis raw, identity_source, last_split, split_source, through, distribution_source, entitlement (unchanged, detached or settled-ex) and offset-aware reviewed time. Use ISO dates and HTTPS references. Require a matching decision-specific claim check before pricing.
- Each receipt has source ID, canonical underlying origin ID, HTTPS locator, observed timestamp, session, symbol, security, currency USD, basis raw, kind `session close`, two-decimal string `close` and `rights`. The latter records the terms URL and explicit booleans `local` and `derived`. Use independently obtained records. Identify the actual upstream tape provider or filing origin, never two websites carrying one feed. A reviewer must verify this mapping. Even a single-source export or manual scenario needs nonblank source and origin identifiers. Under `tiers-1`, use JSON booleans for all four permission and quality flags in the receipt and in the active grant. A numerical 1 or 0 will fail validation. The validator cannot detect dishonest declarations. Require matching unadjusted session observations, obtained after the session date in UTC. Keep original artifacts and pin their identifiers as additional receipt metadata.
- The command returns an immutable attempt index. Set `bulk_close` in the profile with `root` pointing to the store, the returned `index` and `grants` keyed by origin with the identical current rights fields. Avoid editing original versions. Import records are evidence pending validation. At use, verify each receipt again, after freezing the accounting snapshot. Existing issuer and annual-feed permissions still apply. Remove a grant to revoke, restore only on valid authorization. Withhold using an empty grants map. Removing the whole option selects the separate legacy mode.

The local trial converted the four permitted original [filing observations](BENCHMARK.md#independent-close-acquisition) to structured records programmatically. Each preserves the original evidence ID. The new reader uses no EDGAR text parsing. It reproduces two corroborated sessions on one issuer, with 18 missing slots. This is a second input format for existing evidence and adds no independent price source. Screening public material did not establish a second usable pair. For example [Investing Data](https://investingdata.com/data-sources) and [CatalystPit](https://www.catalystpit.com/terms) name the same provider and restrict automated extraction. Do not import those observations. Reopen a missing session only with independent authorized export records, reviewed identity, corporate actions and current grants. Never redistribute observations or derived private reports.

## Participating units

Use a successor company-2 profile and the [existing intervention store](REFRESH.md#interventions-and-the-standalone-case). The opt-in `participating-units` record links each selected filing and instrument evidence. Set the reviewed parameters `class` common, `liquidation` pro-rata, `award` rights-on-delivery and `dividend` equivalents only for a compatible instrument. A new period, missing terms or inconsistent direct movements requires review. Retain the predecessor for rollback.

The Texas Instruments [common security description](https://www.sec.gov/Archives/edgar/data/97476/000009747620000009/q42019txnex4l.htm) assigns the residual after creditors and preferred claims to outstanding common holders. The [earlier award form, section 13](https://www.sec.gov/Archives/edgar/data/97476/000156459017002142/txn-ex10l_1018.htm) and [later form, section 11](https://www.sec.gov/Archives/edgar/data/97476/000009747624000007/q42023txnex10l.htm) defer stockholder rights until delivery. This supports the issued common book basis, subject to the actual award population and outstanding contractual obligations. No separate senior book claim follows from an EPS allocation. An unissued award can still dilute owners.

`filed_bridge.awards` checks the reported participating allocation independently. On each span tie common plus allocation to parent profit. Verify issue proceeds against both deposited capital and the release of treasury cost, then tie opening cost plus purchases less release to closing treasury cost. Reconcile comprehensive income and direct changes to book. Dividend equivalents reduce retained earnings separately from common distributions. Do not subtract both equivalents and the full EPS allocation from the same earnings stream.

The note quantities are in millions. A displayed gap between exercises plus vesting and treasury delivery cannot identify withheld shares. Retain withholding cash separately. On the earlier trailing span repurchase cash and the debit agree. On the later one a difference remains. Keep the cash and equity series distinct. The original and current share schedules identify gross quantities. Where the comparative contains only balances retain just net movement. Resolve settlement dates, finer unit counts and coverage of actual awards before using a recurring replacement cost. Reopen the dated profile and run the [offline command](#local-closing-observations).

## Retirement and treasury checks

A `share-bridge` intervention pins both filing links and the presentation, payout and split parameters. Retain each rejected match and the original profile. Use only on the reviewed reporting periods. Inspect `share_review.periods` alongside the recovery ledger. It records signed amounts, dimensional contexts, direct entries, precision and limitations.

- [Chipotle transition](https://www.sec.gov/Archives/edgar/data/1058090/000105809025000014/0001058090-25-000014-index.htm) and [later annual](https://www.sec.gov/Archives/edgar/data/1058090/000105809026000009/0001058090-26-000009-index.htm). Compare restated opening shares to the earlier display on a 50-for-one basis. Cancellation removes equal issued and treasury shares and reclassifies cost without reducing total equity twice. No comparable replacement rate for the mixed year. In a full immediate-retirement year, use the retirement debit less withholding divided by program shares. Multiply by net plan deliveries. Include service and plan credits less withholding once and scale the net amount with sales. Verify each EPS pair and the end-book roll. Item 5 and the interim retirement policy support an explicit `no-cash-dividends` case with no excess repurchases forecast. Surplus returns of capital have exceeded operating cash after productive investment. This conditional retention assumption requires review. Keep the ordinary positive-payout requirement for all existing callers. No new pricing authority.
- [Waste Management](https://www.sec.gov/Archives/edgar/data/823768/000110465926012049/0001104659-26-012049-index.htm). Use `net-awards`. Separate stock issued in acquisitions from net award deliveries, separate business acquisitions from productive capex and keep signed outside earnings. Include the prior opening adoption adjustment once. Verify the award credit and its components separately from cash withholding. Only calculate a replacement sensitivity with identified positive program volumes. A paused or accelerated program cannot automatically supply recurring prices.
- `precision-control` confirms the independent share columns against [Union Pacific](https://www.sec.gov/Archives/edgar/data/100885/000010088526000037/0000100885-26-000037-index.htm). Use exact issued less treasury when available, otherwise verify implied treasury against the independent displayed component. Each rounded fact contributes half its reported increment to the uncertainty of a sum. Preserve exact count differences. Reject this treatment on missing treasury columns or conflicting quantities. Restoration of the predecessor removes these checks without changing either standalone estimate.

## Activity bridges

An assisted `activity-bridge` pins the selected annual and interim links and one named presentation. Check `activity.periods` for receipts and dimensional facts. Match complete intervals. Explicit authorization for the presentation is required before using extension roles. Revert to the predecessor to remove the analysis. Preserve the original conflicts. The sensitivity removes a single line, keeping other economics and outside claims unchanged. It applies the observed effective tax ratio to pretax changes only. A change in sustainable owner earnings would move the same-date total level value by the change divided by the hurdle. This diagnostic does not establish actual incremental taxes, sustainable earnings or a per-share estimate.

| Presentation | Evidence and consequence |
|---|---|
| equity-method | CVX product sales, affiliate earnings and other income tie to gross revenue. Exclude debt interest from the cost proxy. Separate productive asset purchases. Verify each repeated inline tax and pretax fact against the most precise display and the profit identity. Retained earnings dividends agree with parent cash payments. Outside dividends explain the larger declaration. Test affiliate sensitivity. Reconcile acquisition shares and the recurring tax basis before valuation. |
| finance-products | CAT finance interest stays within operating costs. Separate other debt interest. The after-tax affiliate amount reconciles to consolidated income. Signed accelerated settlement explains the difference between treasury debit and cash. Retain the original count conflicts. Resolve delivery and consolidated finance economics. |
| expense-bridge | JNJ rebuild gross profit less administration, research including in-process cost and restructuring. Separate interest and signed other income. Check reported net income plus OCI against comprehensive income without converting an annual consolidated observation to a parent observation. Test other income sensitivity and review the underlying litigation and investment components. |
| services-annual | DHI annual consolidated pretax includes the financial services segment. Its removal leaves other activities including eliminations. Reconcile both parent and outside movements including the ownership transaction. Reconcile the share debit separately from payment. Test the effect of financial services. Confirm post-year-end dividend timing, repurchases and tax attribution before carrying a level estimate to the session. |

The paired parent confirmation requires independent reported balance and flow components. It was applied across the equity-method, finance-products and services presentations. It refused the incomplete expense presentation. It corroborates the existing signed identity and adds an independent balance check. Do not count the income subtraction twice.

## Rolling trial

Use a new output directory and a separate private settings copy. Supply `"rolling": {"start":"2025-12-19"}` and per-issuer `inbox` directories under the [refresh protocol](REFRESH.md). Keep only initial inventories and approved scopes in the starting set. Use the same installed `valuation refresh --offline --growth --config rolling.json` throughout. Copy each original verified quarter inventory to its issuer inbox under its content ID. Retain previous files. Losing or changing one blocks that company. Restore the original or open a separate reviewed study. Read the immutable run and page identified by `watch/current`. The latest exports are convenience copies.

The installed ten-company trial began with three anchors and one match in 23.76 seconds. No network or new acquisition. Three manual inventory copies and three filing evaluations followed. No edits to settings, dates, mappings or approval records. Acquisition timestamps identify when historical evidence was captured for replay. They do not establish contemporaneous possession.

| Stage | Fiscal end | Decision on availability | First possible session | Reused | Seconds |
|---|---|---|---|---|---|
| TXN | 2026-06-30 | Jul 25 | Jul 27 | 9 | 4.45 |
| TXN | 2026-09-30 | Oct 24 | Oct 26 | 9 | 5.53 |
| CMG | 2026-09-30 | Oct 30 | Oct 30 | 9 | 5.34 |

The first two decisions fell on Saturdays. The last followed an after-close acceptance. No matching session supplied. Each stage changed exactly one row. Recheck participation on each new TXN period and retirement on CMG. Both final profiles excluded one expired or unapproved intervention each. No new approvals. Unchanged replay reused ten snapshots in 4.49 seconds. Withdrawing quote permission changed only the matched row and preserved accounting. Withdrawing financial permission changed one other row. Removing the last staged filing caused one error with nine hits. Restoration reproduced both files byte for byte. The final wheel repeated the sequence in 25.62 seconds initially, then 5.51, 5.01 and 4.25 seconds per event. Its clock links a historical interim receipt only to the same accession. The older weekly export lacks a capture time on this path and displays it as unavailable. Public tests also interrupt publication, check amendments and reject mismatched sessions.

## Two-date results

The [baseline](REFRESH.md#measured-coverage) and final installed runs used the same two decisions and filing population. Open a ticker to compare the annual and trailing figures with the conditional estimate. The watchlist shows later levels and changes. An anchor assumes constant dollar residual earnings after year one. A matched price tests the growth required to sustain that premium. The duration test counts how many years residual earnings must grow at a specified rate before leveling off. No recommendation follows.

| Coverage by decision | R8 Dec 19 2025 | R9 Dec 19 2025 | R8 Dec 18 2026 | R9 Dec 18 2026 |
|---|---:|---:|---:|---:|
| Reconciled / attempted | 10/10 | 10/10 | 10/10 | 10/10 |
| Parent balances and trailing income | 10 | 10 | 10 | 10 |
| Indicative anchors | 3 | 3 | 3 | 4 |
| Verified raw closes | 1 | 1 | 1 | 1 |
| Full matches | 1 | 1 | 1 | 1 |
| Supported growth at 10% | 1 | 1 | 1 | 1 |
| Conditional-only matches | 0 | 0 | 0 | 0 |
| Valuation withheld | 7 | 7 | 7 | 6 |
| Processing errors | 0 | 0 | 0 | 0 |

Each cell below compares R8 to R9. **Same** means the strongest layer stayed unchanged. Every case retains the reconciled financial layer. A refusal can still include additional measurements. The new retention case is indicative. A conditional-only *match* requires an eligible price.

| Issuer | 2025 | 2026 | Evidence for review and next action |
|---|---|---|---|
| MSFT | Same matched growth | Same matched growth | Price fell and the anchor rose. Reported trailing gains more than offset the nonoperating adjustment. The required residual growth rate fell. The three-year recast returns support initial financing. Greater investment intensity, declining turnover and a smaller cash cushion challenge persistence. Check utilization and future margins. Ten-year comparability remains unavailable. |
| COST | Same anchor | Same reference and two unpriced stresses | Preserve the special payment once. Reassess whether lower interest persists and verify independent ex-rights evidence. |
| UNP | Same anchor | Same anchor | Standalone only. The later detached dividend reduces the claim once. Check financing, transaction probabilities and price rights. |
| TXN | Same refusal | Same refusal | Review net award delivery and repurchase settlement before projecting owner earnings. |
| CMG | Same refusal | Refusal to anchor | Mixed split and retirement history prevents an earlier cost proxy. Review the later retention policy and recurring credit before pricing. |
| WM | Same refusal | Same refusal | Verify paused purchases and award replacement pricing. |
| CVX | Same refusal | Same refusal | Tie acquisition shares and sustainable affiliate taxes. |
| CAT | Same refusal | Same refusal | Reconcile gross delivery conflicts and finance economics. |
| JNJ | Same refusal | Same refusal | Confirm parent comprehensive attribution and components of other income. |
| DHI | Same refusal | Same refusal | Check the post-year-end dividend, repurchases and financial services allocation. |

Two additional anchors earlier and one later would reach five. Four additional matched growth comparisons on each date would reach five. Seven would require four and three additional anchors respectively and six additional comparisons each. The first dependency for R9-02 is an independently corroborated compatible session on COST or UNP. Neither has a permitted pair on either date. The remaining seven unpriced issuers lack active price permission. Do not enable grants by inference. Only resume from [authorized records](#local-closing-observations). Rerun all twenty after a repair.

### Reuse and reversal

Ten assisted setups reused, zero new companies and zero unattended onboardings. Eight profiles gained 16 dated interventions in addition to 18 earlier records. Four earlier basis reviews retained. No new acquisitions for this trial. Human review time unknown. No repeat data entry for unchanged refresh. The [rolling trial](#rolling-trial) measures separate filing work. Keep these three corroborated patterns experimental pending review.

| Pattern | Real transfer | Near miss and reversal |
|---|---|---|
| Signed outside income, retained from R8 | Two derivations and six confirmations across 16 recovered decisions | Eight rejected. Prior exclusion and reinstatement replayed. |
| Independent parent balance check alongside the income tie | Fourteen period checks across CVX, CAT and DHI, including comparative spans | Six JNJ spans lack the independent pair. Restoring predecessor profiles removed the checks. |
| Share columns at declared precision | Twelve period checks across UNP and WM, including comparative spans | Two current CMG retirement presentations refused the treasury check. Reversal restored prior results. |

Period checks include repeated historical evidence at successive cutoffs. They are not distinct filings or additional valuations. No other observed pattern qualified for the stretch target of five. Test delivery reconciliations and outside distributions on different presentations before promotion.

For the correction trial, copy the company store and use a separate output. Keep the source inventory intact. Start CMG on its preceding version 3. Restore the reviewed version 4 record for immediate retirement, refresh and open the later anchor. Follow the program share count through the dimensional fact in the [annual filing](https://www.sec.gov/Archives/edgar/data/1058090/000105809026000009/0001058090-26-000009-index.htm) and inspect the separate withholding adjustment. The trace contains 22 calculation inputs at 10%. Both dates were reconsidered, 18 peers reused, only the later anchor admitted. Restore version 3 in the trial copy and refresh. All 20 snapshots were reused and both original exports reproduced byte for byte.

The numerical checks independently rebuilt the weekly, standalone and retirement inputs from filings and tested all three hurdles. Verify the dated level by carrying book plus capitalized residual and subtracting any detached right once. Reprice the inverse via the first distribution plus closing book and the continuing stream starting with the second residual, discounted one year and carried to the same date. Six supported inverses repriced within one cent. The matched issuer retained its R6 freeze, financial history and change attribution. The bulk receipt has a different source ID and adds underlying origins and entitlement. No new independent price was created.

## Versioned price imports

See [ADR 012](ADR-012.md) for the opt-in grading rules. Preserve legacy files. A reviewed, permitted export may be historical or a new local delivery. The following commands import it without network access, subscriptions or polling.

```powershell
python -m valuation.bulk_close private.csv private-store
python -m valuation.bulk_close private.json private-store
```

Use either format. JSON retains the existing contract. The UTF-8 CSV header is `symbol,security,date,close,instrument,receipt,reason`. Use one row per source. Keep the decimal close as text. Encode the complete instrument and the receipt excluding close as JSON objects in properly quoted CSV fields. An absent slot has only symbol, security, date and reason. Include the complete requested symbol/session grid. Use a new index for each delivery, retain previous ones and recheck grants before use. A corrected or revoked source requires another refresh. Approval covers private use only. Never export the data or results into the repository.

A raw price still needs a verified exchange session, split record through that day and compatible distribution rights. Use a supported historical session after the last split or withhold pending rebasing. Never deduct a detached payment twice. Retain the source record even when the price is unusable. Test with one source removed, another grant withdrawn, an adjusted basis and a changed close. Separate new receipts from a replay of existing evidence.

### Failures to deliver

The [SEC file description](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data) associates the price with the preceding day, not the settlement date. A dot signals missing data. Securities with no reported balance can be absent. Publication lags the half-month and the SEC warns about differences from other prices. Investigate the following settlement observations for each Friday, with independent evidence for the weekend mapping, actual class and split basis. Do not equate the settlement date to the trading day. At review the December 2026 second half was unavailable. No verified row was admitted for either cutoff. A downstream copy of the same clearing data cannot corroborate itself. The [SEC permissions FAQ](https://www.sec.gov/about/webmaster-frequently-asked-questions) addresses government-created material and public filings. Verify origin-specific rights and [automated access rules](https://www.sec.gov/about/developer-resources) independently. No new SEC contact or grant was used.

## Independent session progression

In the separate rolling settings, choose a fixed replay ceiling `rolling.through` and an issuer-specific `session_inbox` directory. Use `tiers-1`. Publish the digest returned by the local import to a file named `current` in that inbox, replacing it atomically. Run the same offline refresh. Only the enrolled issuer considers this delivery. Missing or revoked evidence cannot fall back to the original close.

Only session metadata is consulted to propose a new day. Rebind the profile and filings, then freeze accounting on that day before resolving the receipt. The newest staged trading day must be between this issuer's current decision and the replay ceiling. A missing or incompatible receipt cannot advance the clock. A verified raw observation can advance a financial review even if the claim still prevents valuation. Access withdrawal preserves the last decision, removes the comparison and does not rewind peers.

The Saturday-to-Monday test exercises scheduling with a reader double and no invented price. Separately, delivering the two existing corroborated sessions in sequence moved one issuer through real financial reselection while nine complete peer rows stayed equal. Removing the pointer dropped the match and retained all ten accounting snapshots. Restoration reproduced both files. A Monday price for the staged Saturday filing still depends on a permitted receipt.

## Annual award reserve

`award-reserve` is an assisted one-date intervention for review. Keep the original `participating-units` or `share-bridge` and require the indicated class presentation. The additional parameters are `presentation`, `cost_period`, `period`, `declared`, `ex`, `record`, `payment` and `amount`. Pin the annual and interim filing URLs and reviewed distribution source. Changing either selected filing invalidates the decision. To undo, switch to the preceding company file and refresh. Do not project an acquisition or an investment recommendation.

Apply the existing one-year operating, median carry and pooled tax assumptions. Subtract the signed outside amount or the filed participating allocation once after tax. Keep this trailing dollar deduction level. Add the annual net plan credit less the award reserve, scaled by trailing over annual sales. Require positive observed purchase volume. Use the annual purchase debit per share or, only when the annual program is absent, a reviewed interim proxy. This is a cost sensitivity independent of price.

- For net awards, use net plan deliveries and the reconciled aggregate plan credit. Never add compensation or deduct withholding twice. Exclude shares issued for a business purchase. Require all three signed book rolls and share intervals. Keep business acquisition cash separate from productive investment. See [WM dividend history](https://investors.wm.com/why-invest/dividends/) and the [annual filing](https://www.sec.gov/Archives/edgar/data/823768/000110465926012049/0001104659-26-012049-index.htm). Both dates reached indicative anchors. The later cost uses the interim program. Leverage, integration and accelerated settlement can change the outcome.
- For participating units, use annual option exercises plus vesting as the gross cost proxy, with service credit and proceeds. Do not deduct withholding or dividend equivalents again. Gross units are rounded and can differ from treasury deliveries. Retain that difference and the separate cash versus equity timing difference. Review [TI dividend history](https://investor.ti.com/stock-information/dividends-stock-splits) and [later interim](https://www.sec.gov/Archives/edgar/data/97476/000009747626000169/0000097476-26-000169-index.htm). Earlier cash after investment falls short even before replacing awards. Later coverage remains sensitive to faster interim deliveries and financing of the proposed transaction. Keep recorded charges and exclude prospective deal effects.

Use issued less treasury shares. Test four quarterly payments at the latest declared rate against common earnings and cash after productive investment and a scaled gross replacement reserve, with no reliance on exercise proceeds for the cash test. Keep the existing level residual calculation. For an ex payment made after the balance date by the decision date, deduct the paid amount carried to the session once and restore that amount for inversion. Do not subtract it from opening book. Payout affects funding and closing book. It cancels from the balance-date level anchor.

One opt-in mechanism passed the two presentations with different credits and counts. Swapping presentations was rejected. Reopening the previous files removed both estimates. These are assisted standalone sensitivities pending review, with no promotion to a general default.

## Tiered results

The following installed rerun supersedes the original coverage counts for the [opt-in policy](ADR-012.md). Keep the earlier runs intact. No change to the original fixed company set, historical cutoffs, R6 estimates or purchase ineligibility.

| Measure | Dec 19 2025 at b6edc47 | Dec 19 2025 extended | Dec 18 2026 at b6edc47 | Dec 18 2026 extended |
|---|---:|---:|---:|---:|
| Reconciled | 10 | 10 | 10 | 10 |
| Indicative anchors | 3 | 4 | 4 | 6 |
| Corroborated close | 1 | 1 | 1 | 1 |
| Single source B | n/a | 0 | n/a | 0 |
| Manual scenario C | n/a | 0 | n/a | 0 |
| Comparison withheld | 9 | 9 | 9 | 9 |
| Matched comparisons | 1 | 1 | 1 | 1 |
| Full implied growth | 1 | 1 | 1 | 1 |
| Conditional only | 0 | 0 | 0 | 0 |
| Valuation withheld | 7 | 6 | 6 | 4 |
| Processing error | 0 | 0 | 0 | 0 |

The changes from the [earlier matrix](#two-date-results) are the two WM decisions and the later TXN decision. All three passed [the reserve checks](#annual-award-reserve). The remaining eight issuer rows and the earlier TXN row retain the prior strongest assessment. These are four additional private interventions on two established profiles. No new onboarding counted. Analyst time unknown. Keep any configurable priority list outside Git and separate from watchlist execution.

The earlier assessment still needs one more anchor and both need four more matched growth comparisons to reach five. A missing comparison can reflect source rights, absent observations, ineligible ownership, unreviewed entitlement or insufficient earnings evidence. Recheck the cause shown on the affected date. No additional real A or B session was admitted. The C path and the single-source path were exercised separately with existing observations. These controls add no coverage.

In JSON inspect `counts` per cutoff. `tiers` classifies the comparison evidence. A conditional-only comparison counts once separately, even with multiple bounds. `conditional_growth` requires a valid central-hurdle inversion at every bound. Distinct-issuer tiers across dates report the strongest tier observed. Refusals of financial estimates and refusals of price comparisons overlap. Errors are separate. The HTML uses the same payload. Open the ticker and inspect each date, its decision evidence, the gap, role checks and filing dimensions. Restore earlier settings to replay the previous treatment.

The first installed twenty-slot run took 42.11 seconds. The repeat reused 20 snapshots in 8.20 seconds. An independent staged filing trial began with four anchors in 18.63 seconds. Three further events took 3.28, 3.25 and 3.24 seconds, with nine peers reused each. The separate delivery-only trial retained all ten snapshots on unchanged replay and pointer withdrawal. See [independent session progression](#independent-session-progression) for limits.

## Settlement comparison

R9-02 added one indicative Tier B result for UNP on 19 December 2025. Keep the earlier [tiered study](#tiered-results) and [legacy reader](ADR-012.md) intact. The original two-source policy still rejects this single observation.

| Measure | 19 Dec 2025 | 18 Dec 2026 |
|---|---:|---:|
| Reconciled / attempted | 10/10 | 10/10 |
| Level anchors | 4 | 6 |
| A / B / C / D | 1 / 1 / 0 / 8 | 1 / 0 / 0 / 9 |
| Usable comparisons / valid growth at 10% | 2 / 2 | 1 / 1 |
| Conditional-only / manual | 0 / 0 | 0 / 0 |
| Valuation withheld / comparison withheld | 6 / 8 | 4 / 9 |
| Processing errors | 0 | 0 |

Valuation and price refusals overlap. Against five per date, the first period still needs one anchor and three comparisons with growth. The second needs four comparisons with growth. Keep the two COST refusals, both later interest endpoints, the later UNP refusal and all other unsupported cases. No change in financial eligibility. A single manually supplied export, one owner decision and a source review were required. Human effort was not timed. The offline refresh reused 20 accounting snapshots. No new company profiles.

### Why the observation qualifies

- **Permission.** The SEC's [Data.gov entry](https://catalog.data.gov/dataset/fails-to-deliver-data) names the exact second-half December 2025 resource and classifies the dataset as an open government data asset. Its [license link](https://www.usa.gov/government-copyright) cautions that third-party content can have separate rights. The SEC [FAQ](https://www.sec.gov/about/webmaster-frequently-asked-questions) links its [Website Dissemination policy](https://www.sec.gov/privacy.htm), which allows copying information on the site. The [SEC dataset instructions](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data) specifically describe processing the supplied fields in another program. Together these support the approved private local use and derived calculations on this export. No rights inferred for other data feeds, publication, commercial use or automated collection.
- **Session.** Use the [SEC previous-close definition](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data) with [NSCC Rule 1, Current Market Price](https://www.dtcc.com/-/media/Files/Downloads/legal/rules/nscc_rules.pdf#page=16) and its [earlier text](https://www.dtcc.com/-/media/Files/Downloads/legal/rule-filings/2021/NSCC/SR-NSCC-2021-006.pdf#page=37). For listed shares the normal reference is the principal exchange's prior traded close. The [NYSE calendar](https://www.nyse.com/publicdocs/ICE_NYSE_2025_Yearly_Trading_Calendar.pdf) places Friday 19 December immediately before Monday 22 December settlement. The [NSCC disclosure framework, p. 63](https://www.dtcc.com/-/media/Files/Downloads/legal/policy-and-compliance/NSCC-DISCLOSURE-FRAMEWORK-2025-Q1-Marked.pdf#page=63) establishes USD settlement. The archive was published later. It supplies retrospective comparison evidence only.
- **Limits.** The unique numeric field passed the SEC availability threshold. The same settlement's control agreed with the existing corroborated session. No contrary observation, intervening action or indication of a missing last sale was found. Rule 1 permits a discretionary price when a prior last sale is unavailable. The file does not attest to that choice row by row, and SEC warns of potential differences across sources. Treat this as an indicative unadjusted USD close under the ordinary convention. Withdraw it if evidence of substitution or conflict emerges. The control is not a second source for UNP.
- **Claim.** The [issuer FAQ](https://investor.unionpacific.com/ir-resources/faqs) confirms common CUSIP 907818108, NYSE symbol and June 2014 split. The [declaration](https://www.up.com/press-releases/financial/4q25-dividend-declared-251118) and [NYSE Rule 235 change](https://www.sec.gov/files/rules/sro/nyse/2024/34-99871.pdf) support a detached December 5 entitlement payable December 30. Carry the September anchor 80 days, deduct the discounted 11-day payment once, then restore it once to invert the ex-rights price. The declaration stays in the equity roll.
- **Interpretation.** The [December 19 filing](https://www.sec.gov/Archives/edgar/data/100885/000010088525000347/unp-20251219.htm) describes a merger application. Its role here is to explain uncertainty. The frozen standalone case retains reported costs but excludes the proposed combination, financing and synergies. Required residual growth could reflect deal expectations. Neither sustained reinvestment returns nor a purchase decision follows from the gap.

### Verification

Use the [reviewed export workflow](#versioned-price-imports) in a private successor profile. Retain the previous receipt index. After freezing, require exactly one changed receipt and identical financial snapshots. Withdraw only the new origin and verify that the other 19 assessments still match. Restore the same grant and compare both output files byte for byte. At each hurdle independently compute the price from the first distribution, closing book and capitalized second residual, discount one year, carry to the session and remove the detached amount once. Verify first crossings against the prior year and check funding against retained earnings. See [test evidence](PROGRESS.md#r9-02-verified).
