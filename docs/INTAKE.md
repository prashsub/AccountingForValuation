# Ticker intake · local research

The [product charter](../CHARTER.md) defines the coverage denominator and the [support table](SUPPORT.md) defines claim eligibility. Keep the entire working store and provider settings private. Historical receipts and accepted R14 commands remain readable without conversion.

## Dated discovery

`valuation.ticker_discovery.plan` takes a financial archive, a sequence of ticker and ISO date pairs, shared settings and an optional bounded transport. It emits an `intake-1` plan with version `ticker-1`. Each normalized pair has a resumable request under `requests` and the body remains under `plans` by digest. A retry points to its new plan without replacing the earlier body. Inspect the gap and the next step before retrying.

The default route retrieves the [SEC ticker and exchange file](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) once per provider vintage. Discovery uses it only to locate submissions. The symbols in a private list never form part of a URL. Recheck current [source permissions](https://www.sec.gov/about/webmaster-frequently-asked-questions) before acquisition. The user agent is process-only. The existing transport restricts hosts and paths, refuses redirects, journals attempts, waits a second between calls and stops on denial. Use one writer per store and retain its cumulative journal through interruptions.

A retained submissions archive can be searched offline with `lookup` set to `retained-submissions` and its original retrieval vintage. This mode cannot establish completeness beyond the retained candidate set. Previously captured directory vintages can be included via `prior_directories`. A historical alias absent or reused in the current directory requires prior lookup evidence. A reviewed lead in `historical_leads` supplies `issuer`, `aliases`, `since` and `through` only to narrow the search. Overlapping different issuers remain unresolved. Neither a lead nor the current directory proves a historical listing.

For each cutoff the ledger selects accepted eligible filings from a four-calendar-year lookback starting January 1. It checks older submissions pages, accession indexes and primary documents. It uses actual fiscal boundaries, including prior-year interim comparatives, and retains amendments and post-period event review. A later disclosure cannot enter the earlier selection. The original reporting context must tie issuer, symbol, security title and venue together. Unconfirmed or competing claims stay out of valuation. Review amendment and listing changes before relying on the accounts. Foreign and specialist structures can stop earlier than the ordinary-company path.

A successful response can still fail admission. For example, a historical `dei/2021q4` namespace and full English month names with an optional day zero are supported. The reported calendar date must match exactly. A wrong issuer, form, ambiguous index entry or unexplained length mismatch still stops admission. Keep rejected evidence separate from accepted sources. A fresh offline search may report a missing document where a live search stopped at its request limit. Use the frozen report to reproduce the original diagnostic.

A complete annual package can still lack the current and comparative interim slots required by the accounting bridge. Check the latest available period before requesting more documents. Never use a later release to complete a historical cutoff.

Run `python -m pytest -q tests/test_ticker_discovery.py tests/test_filing_selection.py tests/test_ledger_intake.py`. Offline archive checks additionally remove and restore original evidence on a copy. Never delete the working request journal to reset a limit.

## Issuer memory

The ledger maintains `issuers/<ten-digit issuer>.json` under the private store. A verified original cover creates an `issuer-1` record even if the security is unsupported, an amendment is unresolved or no financials can be prepared. An unknown alias remains only a request. The profile is never the authority for establishing ownership.

- Each dated case retains the alias, security if confirmed, exact title, venue, cover context and receipt ID, fiscal ends, selected filings and unresolved questions. Cases and review notes are keyed by content. A later date or changed filing adds a case.
- Review notes link the financial ID and mapping versions to reporting periods, presentation, applied and rejected decisions, issues and status. Existing financial snapshots retain the original amounts, scoped adjustments and effects. Keep price observations, access grants and forward assumptions outside this file.
- `decisions` starts empty. Only supported, reviewed, active rules with a matching security and dates may be offered to the existing ledger checks. Evidence, rationale, exclusions, invalidation and rollback instructions are required. Changed sources must pass the applicable evidence checks again. Never infer an adjustment from a blank list.
- The `issuer-history-1` envelope records the current digest and previous versions. Writers lock the individual issuer through the OS, re-read, validate and publish flushed bytes by atomic replacement. A retry leaves an identical version unchanged. The empty lock marker holds no profile data. Do not share active files across machines.
- Work on a copy for migration. After discovery, `issuer_profiles.migrate(root, cik, legacy)` accepts the prior ledger's decisions and classification for that issuer. It preserves evidence identifiers and refuses conflicting decisions, unknown settings and out-of-scope approvals. Archive unrelated legacy settings separately. Keep the original file unchanged. `issuer_profiles.rollback(root, cik, revision)` restores an intact prior version without deleting history. Subsequent discovery still checks the current evidence. Previously exported copies remain subject to their original permissions.

Run `python -m pytest -q tests/test_issuer_profiles.py tests/test_ledger_profiles.py`. The batch audit must find every verified issuer and the exact recorded case. An empty verified population is unmeasured.

## Installed workflow

Install the [local package](../README.md) with the `filings` extra for original documents. Run from a separate private directory. In `private/provider.json` set `store` to a data directory, `rights` to a grant JSON file, `vintage` to the UTC date of the submissions capture and `limit` to the cumulative request ceiling (1 to 250). Use ISO dates. For a live run reserve at least one request for price with `price_reserve` below the limit. Keep a stable vintage for replay. Change it only for an intentional discovery refresh. A new filing uses a new review cutoff.

Use the [grant contract](FINANCIAL-REPLAY.md) for SEC-EDGAR and verify automation rights before supplying `SEC_USER_AGENT` through a private process environment. A ticker and a date are sufficient to initiate a request. The default is offline. `--config` overrides the settings path. Explicit filing acquisition retrieves only the selected source documents. A historical price request is a separate opt-in stage after the estimate exists.

```text
valuation research --ticker SYMBOL --as-of YYYY-MM-DD --acquire-filings
valuation research --ticker SYMBOL --as-of YYYY-MM-DD --offline
valuation research --list queue.txt --as-of YYYY-MM-DD --as-of YYYY-MM-DD --offline
valuation research --ticker SYMBOL --as-of YYYY-MM-DD --acquire-price
```

Replace placeholders with the requested symbol and distinct dates. Use one symbol per line or the existing private batch format. The console returns private JSON. Open the relative `html` file under the store and its companion `review.json`. A successful command can contain unresolved rows. Inspect their issues. The `run` digest addresses a `ticker-review-1` record with plan, profiles, accounts, policy, frozen estimates, quote pointers and report ID. The profile audit counts verified issuers once regardless of dates or classes. Reopen a financial record alone via the [ledger reader](MODULE-RELIABILITY.md#installed-verification).

### Resume a judgment

The console's `profiles` entries give the relative `forms` for each request in input order. Open the relevant local form. Leave `scope` unchanged. The program supplies evidence references. No analyst enters internal keys. Review the original evidence, fill in the applicable fields and set `approved` to true only for a defensible treatment. Repeat the same command offline. A changed scope produces a separate form. No empty form approves a calculation.

1. **Accounts.** The supported treatments are `employee-plan`, `quarter-columns`, `combined-capital` and `retained-income-1`. Confirm the components and every applicable event, reason, exclusions, invalidation and reversal. A signed decision enters the issuer history. The reconciliation must still pass. To withdraw an approved treatment disable its form, restore the earlier profile revision and repeat. A different treatment needs conflict resolution first.
2. **Forecast.** For a reconciled supported claim, review the selected one-year method, continuation, hurdles, replacement, taxes, distribution rights and explicit exclusions. Supply the stated distribution dates and amount if the treasury method requires them. The estimate and method assumptions are stored separately before reading prices. Unsupported methods and missing approvals withhold the estimate.
3. **Price.** The integrated [indicative](ADR-012.md) route requires explicit `tiers-1`, a current session-specific SEC-NSCC-CNS grant and a reviewed archive digest. Confirm CUSIP, identity, split, distribution, session, settlement and fallback evidence, reference links, review vintage, rationale and research purpose. Use `no contrary evidence` only after resolving conflicts. The prior-session check and instrument match still apply. Withdrawn rights remove the comparison on replay. Protect earlier static reports separately. The existing independent export path remains available through the ledger. No price access occurs inside Penman.

The [investment history](INVESTMENT-HISTORY.md) command can link eligible frozen rows. Keep the original configuration, grants, private issuer versions and signed forms with each run. Never place this material in the repository.

### Assisted deferred units and net treasury activity

Choose `deferred-units` on the accounts form only after reading the balance sheet, EPS, equity and repurchase notes. Verify a single ordinary claim, a separate fixed one-for-one deferred-unit balance, employee surrenders included in treasury acquisitions and no cash dividend or entitlement change. Reject competing allocations, unexplained changes and uncertain rights. The generic “other common” tags alone cannot identify a deferred unit. This is an analyst assertion bound to the selected mappings, events and claim.

Each selected event requires a written assessment. A historical earnings release amendment can qualify only if the analyst has read the amended primary, verified it corrects outlook alone and explained why the projections are unused. Prefix that assessment with `outlook-only:`. The application checks the date, unique same-period original lead, form, items, amendment source and scope. It does not infer the economic effect of attachments. Stop if the primary alone is inconclusive. A statement amendment still blocks this path. Review any credit changes for principal drawn, interest, refinancing risk and conversion or change to rights. Reopen all decisions at a new cutoff.

Reported outstanding shares remain separate from deferred units. Compare issued less treasury with the reported count using the sum of input half-units from XBRL decimals. Check the cash proceeds less equity issuance against gross treasury cost less net treasury movement. Annual settlement must tie exactly. Interim differences must fit disclosed precision, counting each separate quarter once. Preserve both differences and bounds. Require exact book, income, comprehensive income and component rolls, including combined paid-in capital with deferred units. No gross treasury reissue count is imputed.

The separate `net-delivery` forecast is a sensitivity for this presentation. Count all outstanding deferred units as common equivalents assuming full vesting. Use trailing operations, three-year median nonoperating income including financing, three-year pooled tax and no cash dividends. Assume historical carry remains representative after refinancing. Capacity is not a draw. Keep this scenario disabled if those assumptions cannot be defended.

* Annual discretionary program units and cost equal gross treasury acquisitions less employee surrenders and withholding respectively.
* Net deliveries equal the change in common plus deferred units plus discretionary shares bought. This measures dilution before discretionary repurchases.
* Direct credit equals plan proceeds plus recognized compensation less withholding. Subtract replacement of net deliveries at average program cost and scale the difference by trailing sales divided by annual sales. This replaces the recorded plan economics once. Show the alternative retaining recorded compensation.
* Hold common equivalents flat. The one-year forecast, dated level-residual anchors, inverse, funding and duration use the existing engines. The illustrative cash check deducts replacement cost from trailing operating cash less capex before plan proceeds and tax settlements. It cannot establish future funding or determine an investment action.

Rollback uses the existing profile and form procedure. The new treatment is opt-in. Earlier versioned financial and model records remain readable. A changed amendment set generates a new form. Unresolved cases retain their partial financials.

## Locating a first stop

Read `outcomes.valid_growth` over `outcomes.attempts` in the installed command's JSON. Each requested date contributes once. A successful inverse requires every requested hurdle and a finite growth rate repricing within one cent. The first unresolved step appears under `outcomes.rows` with its detail and downstream dependencies. `first_stops` ranks these counts. A blocked step has no credit for completion. Partial observations and the other diagnostics remain available in the dated reports. Command summaries are derived from the verified report and plan and do not change their identifiers.

A successful HTTP response can still fail original-document validation. Newly rejected filing bodies remain private under `raw` with a separate `rejected` receipt pointer. They cannot supply financial inputs. Offline replay checks the original scope, grant and content and reruns admission before reuse, retaining the cause on failure. A corrected validator can admit the original bytes. To investigate a changed upstream response, preserve the existing store and use a separately authorized capture in a fresh store. Never edit or promote a receipt by hand. Historic failures without preserved bytes still require an authorized source.

## Explicit share disclosures

The optional `employee-plan-share-proof` accounting treatment applies only to an otherwise supported employee-plan roll when annual cash repurchase cost is absent. In the dated accounts form select this treatment only after reviewing common ownership, dividend and repurchase disclosures, competing facts, all selected events and the existing employee-plan checks. Document the basis, exceptions, invalidation, rollback and each event. Leave forecast approval separate.

The application reopens the source-linked, undimensioned GAAP share disclosures for the year, current and previous interim periods and the later filed comparative. It requires the explicit word “no” with a supported `fixed-zero` transformation, even on nested facts. A program-specific statement or rounded number alone cannot supply this proof. The original reader's rejected observations stay intact. Supplemental mappings preserve the precise fact locators. Read `accounts.share_disclosures` and trace `repurchased` back to each primary. Missing cash purchases stay missing. The result applies through the statement date only. The application withholds forecasting and pricing on this treatment.

To reverse a decision on a copy, disable its dated form and restore the prior issuer revision with `issuer_profiles.rollback`. Keep later versions and all original records. Restore both inputs to reinstate. Never replace source values or alter an archived report.

## Reusing an accounting check

Only `retained-income-1` on an accounts form accepts an optional later `through` date in ISO format. Omitting it limits the review to the original cutoff. This confirmation compares a single full-year retained earnings credit with the annual parent income fact. Review allocation, other ownership, evidence and event limitations first. Record a separate rationale and evidence for each issuer. A later filing must pass both the old and new checks under the same verified security, original permissions and review interval. Missing or conflicting observations reopen the question. A confirmation cannot clear other outstanding issues. All other accounts forms remain limited to their own dates.

Inspect the dated `reviews` in the private issuer history. An intervention links the signed rule to its original and resulting financial snapshots and accounting status. A verified component can still leave partial accounts. Rejected confirmations remain unresolved. Reuse the same dated facts and decision to replay. To undo an interval, disable the originating form and restore the preceding profile version on a copy. Preserve the form and version to reinstate. Forecast judgments belong to separate policies keyed to the financial snapshot. Changing a quote cannot approve either stage.

| Intervention | Classification and evidence |
|---|---|
| Exact venue spelling and rejected-response retention | Ingestion fixes, validated against the dated cover or original member |
| Named reconciliation and retained credit checks | Shared accounting rules, with an independently scoped approval for each claim |
| Selection of a treatment, reading subsequent events, forecast assumptions and dated price compatibility | Analyst judgments, retained separately at their corresponding stages |

No industry rule or issuer exception was added. Keep such cases unresolved until a supported treatment is reviewed.

## Offline field availability diagnostic

Use [diagnose_ticker.py](../tools/diagnose_ticker.py) with the installed environment and private working directory used for `afv_financials`. Supply the pinned ordinary ticker run digest, the original `request-list-1` inventory and an unused private output path. The script reopens the run through the reader with current local permissions. It makes no requests and refuses to overwrite an existing output.

```text
python "<repo>/tools/diagnose_ticker.py" --config "<config>" --run "<run digest>" --inventory "<request list>" --pass-type assisted --output "<new private file>"
```

Use a separate run for each of `first`, `assisted` and `refresh`. The label is supplied by the operator. Preserve the evidence of how each run was produced. Positions are one-based in the original inventory. Excluded rows retain their positions. Unattempted in-scope dates remain in the denominator.

- `first_stop` reports the reader's decision once per in-scope date. Independently verify the financial result.
- `all_slots_available` checks the displayed R18 core fields across all five fiscal slots. Verify applicability, scope and supporting originals before scoring [statement completeness](../ACCEPTANCE.md#statement-completeness-for-coverage-recovery).
- `dates_to_check_by_absent_balance_input` counts candidates once per missing input per date. The categories can overlap. Inspect the original mappings to determine whether a balance issue has obscured unrelated reported lines. Keep partial evidence and withheld valuations intact.

Run `python -m pytest -q tools/test_diagnose_ticker.py` from the repository root. The period-loss test characterizes the R18 behavior. When correcting it, require a precise explanation, continued refusal of the unsupported claim and preservation of independently supported lines. Keep diagnostic output private.

## Core statement measurement

Add `--verify-core` to the diagnostic command in the installed environment with the filings extra. Use a new output file for each pass. The extra section is private. It records run and financial IDs, periods and mapping references, per-field reasons and complete statement counts. The normal availability summary remains separate.

`core-field-1` freezes the original reader fields below. Every ordinary date requires the oldest, previous and latest full fiscal years and both current and comparable prior interim year-to-date spans. A first quarter is itself year to date. Use closing instants for balance fields. An annual-only file, missing period, unsupported claim or unknown applicability earns no completion credit. There are no presumed inapplicable fields within this ordinary-company list. Keep original route exclusions outside the denominator and unavailable in-scope requests inside it.

| Statement | Required fields per slot |
|---|---|
| Income | Sales, operating profit, pretax, tax, parent income, weighted basic and diluted shares, basic EPS |
| Balance | Assets, liabilities, parent book equity, cash and outstanding shares |
| Cash flows | Operating, investing, financing and cash capital expenditure |

`statement_audit.verify` reopens the pinned graph under current permissions and re-extracts original inline rows. It checks receipt, issuer, period, mapping, ordinal, context, unit and value. Direct points must be present in the selected evidence. For the supported component calculations, require every distinct component and recompute the sum of obligations or issued shares less treasury shares. Unresolved contexts, unlocated amounts and unsupported transformations withhold credit. A report can still show L1 or L2 with incomplete statements. Completion does not establish distribution rights, common allocation or eligibility.

For a first-stop investigation, join the one-based position to the private request list, then the run's plan, accounts and frozen row. Inspect the first requested original that failed and the selected fiscal slots before blaming a mapping. Preserve rejected pending receipts on copies or a member-length failure can appear as a missing download. Check tax, ownership and other conflicts independently after isolating a failed balance test. Keep unmeasured human time unknown. Run `python -m pytest -q tools/test_diagnose_ticker.py tools/test_core_statements.py`.

### Scoped recovery on original filings

The installed ticker path keeps original assertions separate from usable lines. A missing liability input can block ownership while independently sourced sales survive. A conflicting parent allocation also removes dependent income and EPS from usable lines. The reader retains reported points and gaps. The new reconciliation key is `period-5`. Prior records remain addressable. Rerun from retained originals to obtain a new result.

When multiple securities share a symbol, require a unique explicit common member, with only distinctly identified coupon notes alongside it, and matching issuer, dates and exchange. Multiple listings, incomplete members or unresolved rights changes remain blocked.

Use the generated private accounts form only after checking the original statements, filing versions, axes, units, comparative periods and narrative. Record the reason, exclusions, invalidation conditions and rollback instructions. Never copy an approval between issuers.

* `reported-precision-1` confirms individual points for a reviewed pattern of duplicate consolidated facts. It requires a single finest integral amount compatible with every coarser observation at its stated precision. It preserves conflicting evidence and cannot clear a claim. An explicit `through` permits rechecking the same claim and field/concept pattern against later filings. New conflicts, changed units or incompatible amounts require review.
* `separate-retirement-1` applies to a single statement-date common claim with separate par, paid-in capital, retained earnings and accumulated other comprehensive income. Require affirmative evidence of one common class, no competing participation or treasury activity, no preferred issuance, the precise issuance and retirement basis, complete movements and consistent basic and diluted EPS. Review the broader productive asset purchase caption including any intangibles. Never substitute a missing older purchase amount. Confirm any retrospective split, reported recast opening columns and both original and comparative periods. Read each selected subsequent event and record the consequence under `events`. Approval expires at this cutoff.
* For a separately disclosed acquisition award credit, add `award_credits` to that second form. Map only applicable `annual`, `prior` or `current` slots to the reviewed observation row key from the paid-in capital column. Verify its original caption and matching undiscounted total. An extension or differently tagged caption requires this explicit decision. No amount is supplied by the analyst. Direct service-period credits, cash-flow expense, proceeds, withholding, equity retirement debits and cash settlements remain separate. A missing movement cannot be filled with a balancing entry.

After review, set `approved` to true locally and repeat the identical offline request. Compare the before and after IDs, mapping evidence, component residuals and withheld outputs. Inspect `accounts.common_rolls`, `periods` and `adjusted_sources` in the private statement record. The core check recognizes the exact common share member on the equity components axis only for this reconciled bridge. No field or period was removed from the inventory. For reversal restore the original unapproved form and the previous issuer revision via `valuation.issuer_profiles.rollback`. Restore the recorded approval and corresponding revision to reinstate. Keep all revisions. These historical checks grant no forward assumptions or price use. Later financing, award terms, share changes and distribution entitlement need separate evidence.

### Optional statement-date sensitivity

In a private provider configuration set `"statement_sensitivity": true` and run the ordinary offline `valuation research` command. This applies only to a reconciled `separate-retirement-1` historical claim. It does not authorize a dated forecast. Keep the original config for comparison. Check the run's `profiles[].forms.period` path under the private store. The first run creates an unapproved form bound to the financial ID, period, security and cutoff. Read the assumptions, record `reason` and `exclusions` and approve only after reviewing the original filings. Repeat the identical command. Restoring the original form withdraws this scenario. A changed financial ID requires a fresh election.

The reporting-date question is how much of a conditional level anchor depends on persistence. Use three profitable pretax years, a current nine-month span, matching prior interim and signed investment gain evidence. Check the year-to-date declaration against three latest quarterly rates and the previous fiscal fourth quarter against that same rate. This cross-check alone cannot establish a dividend entitlement. Changed rates, conflicting declarations, missing gains, unreviewed event types or changed terms withhold the scenario.

The calculation holds trailing operating profit and sales for one year. Nonoperating income uses the median annual pretax less operating result. Tax uses aggregate signed tax divided by aggregate pretax. Scale the annual signed plan settlement once by trailing sales over annual sales. Include the service-period equity credit and proceeds, subtract withholding and offset net delivered shares at the annual retirement debit per retired share. Keep acquisition credits outside the recurring scenario. The cash comparison omits the noncash credit and precedes other commitments. Check investment marks, historical margins and interim unit costs separately.

At each hurdle `r`, charge opening book `B`, then compare `B + (E − rB)/r` with `B + (E − rB)/(1+r)` per closing share. The first expression holds residual earnings level and the second ends them after year one. These figures refer to the last statement date. Information learned when a statement was filed remains subject to the requested cutoff.

The frozen `period_check` is a report linked to the financial snapshot. The HTML and JSON show `sensitivity` separately from any cutoff estimate. It carries no price, provides no estimate ID to the market stage and receives no valuation, price or growth credit. A comparison still requires separate review of intervening share activity, distribution rights, financing and awards.

## Optional post-record comparison

The reporting-date check above stays unpriced. A **separate** assisted estimate can cover one narrow case. The quarter ends before a disclosed discretionary repurchase interval. One ordinary quarterly cash dividend goes to holders of record after the interval and before the research date, with payment still pending. A new buyer is assumed to lack the right. An exact exchange ex-date is unknown. Withhold for special distributions, due bills, conflicting or new events, changed share rights or insufficient support for stable units.

1. Retain the permitted original in the same private archive using `Archive.retain`. Use the verified event index identity with role `EX-99.1`, actual receipt time, release availability, original bytes and direct exhibit URL. Keep the acquisition journal and grant. Review the primary link and membership offline. Where delivery adds a single empty root-relative script inside a filing envelope, validate the type, filename, envelope and exact listed length without that element. Retain the received bytes. The length check cannot authenticate content on its own.
2. Alongside `statement_sensitivity`, set `dated_rights` to a private mapping from event accession to the archive source ID. Repeat the same offline ticker command. A single verified event, matching filing, ordinary payment wording, stable declaration, disclosed post-quarter program and compatible cover count are required. The supported text patterns are deliberately narrow. Review the original documents and independent policy disposition even if a form appears.
3. Inspect `profiles[].forms.rights`. Supply the review reference, reasons, exclusions, and stress inputs with source locators. Use actual shares, USD, USD per share and rates as fractions. Program units and unit cost describe a further historical-pace stress. Dilution is extra net units. Tax endpoints and midpoint, one quarter of other income, a gross inventory charge and provision releases are separate challenges to persistence. Principal and investment, conditional and other commitments enter the funding test. The downside reduces operating cash by the specified fraction. Check for overlap with operating expenses and other assumptions. Leave the form unapproved without adequate evidence.
4. Preserve the reviewed period election. Approve the separate rights form only for that security, evidence and date. Rerun offline with no price approval. Check the resulting financial and decision parents and independently reproduce every anchor before approving a price. A price requires its own review against the identical distribution source. Restore either prior form to withdraw that step. Changed originals or terms need renewed review. Preserve the original settings, store and reports for replay.

For each hurdle, carry aggregate period value to the research date with ACT/365. Subtract discretionary program spending carried from the last interval day. Divide by closing units less repurchases, then subtract the discounted payment per unit. The annual distribution budget already includes this installment. Keep employee replacement separate from the discretionary purchase. For the inverse, restore both deductions before undoing carry. Use the same remaining-unit denominator throughout. Book and capital charges still originate at the reporting date.

The report shows earlier spending, rounding, alternative earnings, immediate expiry, cover endpoints, denominator-only dilution and an additional program after record. The last case preserves the original aggregate right. The cover endpoints describe rounding at the cover date only. These stresses cannot establish actual later ownership or bound later trades. A level residual assumes incremental capital earns the hurdle. Historical cash coverage cannot establish future financing or sustainable growth. This election never enables a purchase verdict or changes default eligibility.

## Dated evidence and bounded renewals

The opt-in `valuation.evidence_manifest.build(archive, intake_plan, report)` joins the intake plan with financial observation references by symbol, date and slot. `persist` retains the result by digest under `manifests`. Save the ID with the private input and code versions. Rebuild after admission and after offline research. The report is optional and cannot supply a new financial fact. A null extraction reference gives no extraction credit. Original admission, a complete statement and valuation eligibility are different checks.

The inventory includes the original and amended accessions, selected fiscal roles, subsequent events, indexed attachment leads and dated governance and ownership leads. Review earnings distributions, class changes, award and debt terms against the relevant originals before relying on them. A lead alone supplies no rights or financial conclusions. Pending bytes are downloaded only. Unverified listings can request their cover first. A missing interim remains unknown unless a dated, approved `due_reviews` entry identifies the cover, source, locator, reason and later due date. Even a supported “not yet due” classification cannot enable an annual-only valuation. Optional `exhibits` map direct URLs to retained source IDs. Supply the journal rows to distinguish a denial from a missing receipt.

Ranking compares the marginal number of dates whose outstanding request lists could be filled per unique URL. Shared dependencies cost one request. An identity probe can only recover a cover. Replan once its contents establish the dated listing. These are potential advances in evidence, never predicted valuations. The planner cannot certify the completeness of an issuer's event disclosures.

### Single authorized successor

Keep the original request files in place. Never point a new acquisition at an empty store to refresh a cap. With **fresh explicit authorization**, use `valuation.ledger_transport.renewal` to bind a unique grant name, private scope digest, canonical predecessor journal followed by supplemental journals, specific permitted URLs, total request limit and price reserve. Preserve the original grant records and reservations separately. The maximum is 250 per grant and a lower provider or owner cap governs. `register` is a one-time operation. All output stores must use the same pinned grant, predecessor locations and single writer. Save its private definition before starting. No setting automatically authorizes the next grant.

Use `RenewedBudget(grant)` for both the initial run and any resumption. The successor ledger lives beside the canonical journal directory, independent of the financial store. It verifies predecessor contents, access stops, journal sequence and a separate copy of every debit and response. Exclusive registration and an operating system lock reject replay and overlapping transfers. An interrupted attempt consumes a request. A partial write that disagrees with its copy stops processing for reconciliation. Preserve both copies. Do not delete the registration, reissue under another ID, copy the predecessor to reset an allowance, or run two writers. This local safeguard assumes the authoritative directory is protected against replacement.

After confirming grants, rates, availability and private process-only identification, iterate `valuation.evidence_manifest.acquire(archive, plan, manifest, budget)` and retain each result privately. The normal ticker command remains offline for replay. Pause on access denial. Do not treat rejection as a reason to request the same bytes again. Revalidate retained copies against the original index, form and issuer. Use the reserved price capacity separately only after a new estimate is frozen and the particular archive and session have been approved. To roll back, reopen the earlier offline store and pinned manifest without modifying either request history.

### Investigating a failed claim

With `--verify-core`, inspect `core.rows[].support` in the private diagnostic. Each period retains the mapping ID, standardized points and original fact IDs, plus rejected keys by cause and competing candidates for missing lines. Resolve a fact ID in the financial statement view or a candidate key in the mapping's parent observation. An empty candidate list calls for inspection of the original, including extensions and the classification of the line. A missing period cannot earn completeness credit. Use the intake manifest for the missing document or identity.

The signed comparisons identify each operand. A null difference lists unavailable inputs. A difference between reported parent income and basic common allocation requires investigation of participation or preferred claims. Ending common shares, gross issues, treasury activity, awards and weighted EPS shares answer different questions. Compare changes only after checking the class, retrospective splits and comparative vintages. Retained earnings debits, cash repurchases, payable changes, recognized compensation, withholding and plan proceeds can settle in different periods. Other financing can include debt. No comparison is a plug, approval or automatic estimate.

Where an earlier annual end implies an irregular oldest period, the standard reader checks for a separate transition quarter. A full annual duration must be independently present in consolidated profit, operating cash flow and weighted basic shares with the same issuer, units and boundaries. The intervening interval must be a quarter. Keep the annual points separate, flag fiscal comparability for review and leave the transition unexplained until its original is checked. No quarter is annualized or silently added to a year. Earlier financial records remain addressable.

### Reviewed historical lines

`statement-lines-1` is an optional accounts treatment for partial histories. It does not approve ownership, change a reported point, release a model or resolve subsequent events. The original gap remains in the audit trail. A separate confirmation records the supported lines and the account stays partial. Use the existing accounts form only after inspecting the dated originals, including the face captions, other claim classes, changes in presentation and omitted or conflicting facts.

Set `face_review` to true to attest to that inspection. Supply `field` as an object with `kind`, `slots` (distinct selected fiscal roles) and `precision` (boolean). Choose one kind below. Precision additionally invokes the full existing duplicate test and requires qualifying points. Leave it false otherwise. Record reason, exclusions, invalidation, rollback and approval. The rule is bound to the verified security and all five original mappings. An optional later `through` cannot authorize changed evidence. A different security has no applicable rule. Different mappings on the same security reopen review. For a new election use nonoverlapping dates. Save the unapproved form and previous issuer version before approval. Restore both and replay offline to reverse. Retain history and request records.

| Kind | Required original evidence and interpretation |
|---|---|
| `mezzanine` | A separately presented positive redeemable minority carrying amount between liabilities and permanent equity. No other temporary claims. Assets must equal the published grand total and liabilities plus redeemable plus permanent total. Restore directly reported parent book only when parent plus signed permanent minority equals that total. Never derive a missing parent, minority or settlement amount. |
| `gross` | Unambiguous full consolidated Revenues equal signed gross profit plus one matching cost line. Neither a contract revenue alternative nor tax-inclusive sales may compete. |
| `operating` | Same consolidated sales test using operating profit, cost, one marketing line, R&D and general administration. Approve only where those are exhaustive and disjoint on the face. A pretax bridge is insufficient. |
| `outstanding` | Prior or current interim only. Unchanged single-class issued basis and exact common treasury units with a direct opening annual issued less treasury tie. Derive units only where the interim subtotal is absent. Never substitute later cover or weighted shares. |

The parser records evidence. Shared accounting checks exact identities without materiality bounds. Industry eligibility remains separate. Each issuer needs an independent review of presentation and competing interests. The analyst owns the election and exceptions. Reuse the arithmetic only. A form, class or filing from another issuer is never transferable. The private issuer history retains before and after IDs, observations, decision version, impact and exact locators. Measure changes against the old financial ID before exposing any price.

### Private recovery matrix

Add `--matrix` alongside `--verify-core` on the diagnostic command above. Keep the JSON local. Match `matrix.cases` to the original request order using the one-based position, including excluded securities. The first stop is counted once. Other gaps and signed comparisons may overlap. Use the period mapping, fact IDs and locators to inspect the dated originals. A missing operand gives a null residual. A computed difference may reflect timing or different economic scopes. An untested stage earns no credit.

Read `matrix.ranking` for distinct dates affected by a task and `matrix.statement_opportunities` for exact sets of missing fields on five-period histories. Inspect other tasks and unique known URL counts before committing analyst time. These counts are upper bounds on possible repairs. They confer no authority to fetch, approve, price or forecast. Record actual elapsed time, active review time, interventions and reused decisions separately. Leave unavailable measures unknown.

### Checking equity movements

Inspect `matrix.cases[].equity` for the annual and matched interim filings. Each period references the original observation and mapping. For a supported GAAP column, inspect the opening instant, signed activity and closing instant from the same filing. Use the full duration once or a contiguous partition. Check opposing signs for treasury cost versus treasury units. Leave unsupported movements or incomplete operands unresolved. `review` lists additional facts to investigate, including extensions and extra dimensions. Review the original table even when the arithmetic ties. The check does not certify completeness, distinguish every overlapping concept, or grant a common claim.

Reconcile class conversions, employee settlement, temporary claims, financing and actual distributions to the notes and cash flows separately. Weighted EPS shares do not establish the closing count. Verify subsequent events and rights before considering an estimate.

### Tracing share classes

For a dated equity period, inspect `physical_units.opening` and `physical_units.closing`. The original row keys, contexts, units, precision and rejected observations accompany each amount. Class counts, consolidated totals and the common equity column are separate. Compare issued less treasury against outstanding only where the operands exist. The class sums use the union of classes at both instants. A missing or contested point leaves the affected calculation unknown. The `differences` signs are class sum less reported total. `column_less_aggregate` compares the common column labelled outstanding with each independent total. An apparent tie to issued units can expose a misclassified denominator.

A custom class member retains its qualified name. Any arithmetic including it appears separately in `provisional_with_extensions` and requires original-note review. An unclassified class axis suppresses aggregation for that instant. Inspect authorization, voting and distribution rights, conversions, splits and renamings before linking periods. `change` means closing less opening on the same filing basis. Reconcile gross deliveries, retirements and settlements separately. These results do not modify an accounting election.

## Inspecting alternate statement captions

With the package and filing extra installed, run this read-only command from the checkout. Keep the inputs and output private.

```text
python -I tools/check_statement_recovery.py STORE RIGHTS FINANCIAL_ID CUTOFF --face
```

Each period's `review.face` links original occurrences to the primary digest. Table indexes and inline ordinals start at zero. A missing table indicates text outside a table. The displayed sign uses the cell's parentheses while the tagged value keeps the filing's convention. A missing sign indicates that the display could not be verified. The precision check identifies boundary cases without ranking observations.

`proposals` lists candidates separately from reported values. For equipment purchases, compare the exact caption and signed investing components to the total. Review inclusions and any other purchase disclosures. General revenue requires agreement with cost, gross profit and operating expenses. Check the dated net-tax policy before considering a mapping. Tax-inclusive and pre-equity-method lines stay separate. Inspect the refusal reason if a check fails.

A candidate applies only to that filing and context. Rerun on any changed source. Omitting `--face` removes the proposed view. Nothing is written, and no candidate becomes a normalized ledger entry, approved claim or valuation.
