# Evidence and refresh

## Market compatibility

Run `valuation watch --offline --growth --config "private-profile.json"` with the [private research setup](WATCHLIST.md). Transfer verifies the stored snapshot digest before any market read. Keep the original R6 identity, raw session, split, regular distribution and two independent source requirements. Other assessments can pass the same matcher through `claim_basis.py`. A mapping name grants no access. Both local permissions and the market evidence must pass. Removing price leaves the stored accounting vintage intact.

The private issuer entry can point `claim_reviews[cutoff]` to an immutable `basis` record under the company directory. Use `assessment.store`. Include schema `claim-basis-1`, security, accession, cutoff, last_split, through, basis raw, review assisted, sources, rationale and treatment. Recheck at each filing and session. The unchanged case excludes an unresolved payable. The settled-ex case requires the declared, ex, record, paid and known dates, amount, per_share and interest_reduction with original references. Reject unmatched timing, new splits and unsupported entitlement. Restrict settled-ex to the verified ordering. A different order requires review.

For the second weekly case compare the [declaration](https://www.sec.gov/Archives/edgar/data/909832/000090983226000134/costex9918-k111026.htm), [ex-date](https://infomemo.theocc.com/infomemos?number=60200) and [subsequent payment and guidance](https://www.sec.gov/Archives/edgar/data/909832/000090983226000185/cost-20261122.htm). Declaration November 10, ex and record November 24, cash December 4. The decision is ex and settled. November 22 equity already reflects the declaration. Keep the payable out of repeating distributions and never deduct it again. The earlier weekly decision has no such outstanding amount. Review [split history](https://companiesmarketcap.com/costco/stock-splits/) separately.

The guidance reduction is relative to the prior remaining fiscal months. For a conditional sensitivity start with annual nonoperating income less prior Q1 plus current Q1. Hold other items and the following Q1 at comparable levels. Subtract each guidance endpoint once before the pooled tax and retain the settlement adjustment. Use the original charge, timing, shares and payout. This does not establish future rates or sustainable interest. Keep the R7 reference separate and withhold the inverse on unresolved carry. Check the next quarter before choosing a sustainable estimate. Neither weekly date has two permitted corroborating raw-close sources. A different session or adjusted series cannot fill the gap.

## Filing discovery

Keep historical company-1 files and outputs. In a new directory use company-2, increment the version and include a persistence rationale plus an interventions list of local decision keys. Only maintain reviewed historical scopes or dated exceptions. An empty scopes list enables ordinary discovery. Supply an original submissions path in the issuer entry with its receipt digest in the second hashes slot. Use the preferred issuer identity and an alias interval that covers the request. Run `valuation.company.bind(config, issuer, cutoff)`. Each selection retains the fiscal window and original submission metadata under `selections`. This is an information-date reconstruction, not a claim of contemporaneous collection.

Select the latest original annual and eligible interim, aligned prior fiscal interim and up to three annual flow periods. Use the prior boundary only for the fiscal start. Require consecutive fiscal years and matching calendar ends or fiscal week counts. Block an amendment to an input period, duplicate accession, unexplained span, alias change or mismatch to a pinned historical scope. A new date reuses the mapping and fiscal convention but creates a distinct decision. The annual ledger retains its actual year end when a more recent quarter has only metadata. Check the selected filing contents before promoting a newer observation. The review window does not verify historical instrument rights or authorize a purchase.

## Recovering later periods

Use `Capture.get` with the approved SEC identifier in memory only and a bounded request ledger. Its allowlist now includes SEC Company Facts. Keep the receipt and original body. The private `capture` directory uses the existing object layout. For each company put the facts receipt in `facts_receipt` and its SHA-256 in the first hashes slot. Use existing submissions and the exact primary document URL for each selected interim. For a pinned local inventory, use the optional EdgarTools 6.7.0 reader on captured bytes.

```python
from valuation.annual_notes import primary_xml
from valuation.assessment import store
from valuation.quarter_roles import inventory

item = dict(receipt=receipt, submissions=submissions_hash, accession=accession)
facts = inventory(raw, primary_xml(raw), item, filename)
quarters[accession] = store(root, "quarters", dict(
    receipt=item, reader="edgartools-6.7.0", inventory=facts))
```

Attach the `quarters` index to the issuer. Reuse the annual primary, inventory and normalization. Load the staged inputs with the same offline watch command. Never infer access from possession. A fresh reader is optional at replay. Check the exact end, inclusive fiscal start, filing form, accepted version, context, dimensions and unit. Compare original and later comparative disclosures within the cutoff and flag differences. Use cumulative flows, never sum quarters with year-to-date. The reported balance at the new end is an instant. Keep unallocated movement visible. Original parent minus participating allocation and consolidated profit less outside income are different operations.

| Business | Both decisions and remaining work |
|---|---|
| Texas Instruments | Both nine-month common numerators available. Resolve book sharing, gross award flows and treasury purchases. |
| Chevron | Tie minority equity and income. Resolve tax contexts, operating and equity-method split, cash capex and declaration differences. |
| Caterpillar | Signed outside interest matters. Verify conflicting treasury purchases and separate finance operations. |
| Union Pacific | Treasury debit, direct credit and declarations tie on all six annual and interim bridges. Review standalone conditions, the merger, issuance and ordinary distribution entitlement. |
| Chipotle | Map issued versus outstanding shares, split and retirement history, equity compensation and non-dividend distribution policy. |
| Johnson & Johnson | Later primary supplies parent equity independently of consolidated annual reporting. Separate operating, nonoperating and comprehensive income. |
| D.R. Horton | Latest annual already eligible. Preserve outside interests. Verify operating versus financial services and reconcile other direct changes. |
| Waste Management | Reconcile precision of the outstanding count against issued less treasury, outside income, award flows and capex. |

The report retains period-specific missing roles and rejected matches. The gap list identifies unsupported mappings separately from unavailable evidence. For a missing primary restore its verified bytes and receipt, stage its inventory, reopen the affected decision and check the original source hash. Do not infer a zero from an empty observation. A price requires independent rights and corroboration even with complete statements.

## Interventions and the standalone case

Store each private `intervention-1` decision with `assessment.store(company_directory, "interventions", item)`. Reference its digest in `interventions` on a new company version. See `interventions.applicable` for the closed fields. Include the source links, observed pattern, reason, parameters, effect, exclusions, review, effective window, actor, triggers and predecessor. Preserve original profiles and receipts. Each selection links active decisions, rejected IDs and expired treatments. The snapshot links original filing observations and the effect. To narrow a decision use an exclusion with its own rationale. Overlapping decisions need an explicit supersedes link. Remove a local override in a successor profile and reopen the original for exact replay.

The original signed noncontrolling allocation appeared on Caterpillar's statements. `signed-outside-1` requires consolidated profit and signed outside earnings on the same fiscal flow, scope, filing and USD basis. Subtract the signed allocation. Confirm the resulting amount where the parent numerator is also reported. Independent presentations on Chevron, Waste Management and D.R. Horton corroborated this identity. A participation allocation is not outside income. An `exclude-signed` decision disables derivation. Keep reported parent income where available. No change to operating or financial classification follows.

The treasury case remains a local assisted choice. It requires a matching current filing and a separate review of physical distribution rights. Tie the component sum to the parent, check EPS, require all direct entries and reconcile net share delivery. The sum of the share-plan credits is the direct equity amount. Deduct economic replacement once using net deliveries times annual debit per acquired share. Scale the net settlement with sales. Apply the shared one-year operations, median nonoperating result, pooled tax, declared dividend, common book and level residual calculation.

Use `treasury-proxy` only for an explicitly reviewed standalone case. [First interim](https://www.sec.gov/Archives/edgar/data/100885/000010088525000321/unp-20250930.htm) and [second interim](https://www.sec.gov/Archives/edgar/data/100885/000010088526000321/unp-20260930.htm) document the transaction and financing risks. Replacement is a proxy while purchases pause. No combined-company model or legal admission. Recheck issuance, funding, transaction status, taxes and volume. Use the [first](https://www.up.com/press-releases/financial/4q25-dividend-declared-251118) and [later](https://www.up.com/press-releases/financial/4q26-dividend-declared-261123) declarations, [ex dates](https://stockanalysis.com/stocks/unp/dividend/) and [split history](https://investor.unionpacific.com/ir-resources/faqs). After the September book date an ordinary entitlement separated before each cutoff. The December cash still belongs to the previous holder. Carry the anchor ACT/365 and subtract the present value of that detached payment once at the same hurdle. Keep the full declaration in the annual equity roll. Add the detached present value back only to invert a compatible close. The report separates inputs from supporting checks. This is opt-in indicative research pending independent review.

## One local command

After setup use the installed application outside the checkout.

```powershell
valuation refresh --offline --growth --config "private-profile.json"
```

With no inbox this refreshes the fixed pair and writes `watch/watchlist.html` and `watch/watchlist.json` under output. Revalidate permissions before reading prior private results. The authoritative commit is `watch/current`, published last. Resolve its digest in `watch/runs/<digest>.json` and `watch/pages/<digest>.html`. Use those files after interruption. The two convenience exports may be mid-update until the command succeeds. Rerun after resolving errors. This is a local single-writer application.

### Staged progression

On a separate copy of the configuration keep one authorized issuer, the reference date, matching annual inventories and the prior reference quarter. Configure an empty `inbox` directory on the issuer. Only copy content-addressed quarter inventories from that issuer into it. Keep originals in `capture/quarters`. Do not pre-enter the incoming accession or later date. Use a company-2 profile without dated scopes. Stage the first later quarter, run the command, add the next quarter, repeat twice. The most recent available staged event determines the later decision across the run. Use an isolated study directory to keep the fixed comparison intact.

The Texas Instruments demonstration advanced from June to September 2026. Discovery chose July 25 and October 24 under the conservative eligibility convention. These are information dates, not price sessions. The original annual accession must match. If assessed on a new date its numeric ledger is rebuilt from the checked primary and inventory without transferring the former dated review. A new annual requires a staged annual normalization. A changed submission requires a matching updated source receipt. Unknown and ambiguous amendments require review. This path processes prepared evidence. It neither polls providers nor schedules acquisition.

The console distinguishes selected accessions added since the preceding report, retained identities and reused accounting snapshots. A restored source can also appear as added after an outage. Treat only the time-ordered first processing of a real new filing as new work. Refresh quote rights separately. An unchanged accounting snapshot may never grant market access. Removal of a required inventory invalidates just its dependency and preserves eligible annual evidence.

## Measured coverage

The same ten assisted companies ran at both cutoffs. Count a company once in the last column if it qualified at either date. Reconciliation here covers the supported statements and flows. A parent balance can include claims requiring further allocation before a common equity charge.

| Measure | R7 each date | 2025-12-19 | 2026-12-18 | R8 distinct |
|---|---:|---:|---:|---:|
| Reconciled fundamentals | 10 | 10 | 10 | 10 |
| Parent balance | 9 | 10 | 10 | 10 |
| Indicative level anchor | 2 | 3 | 3 | 3 |
| Matched close with implied growth | 1 | 1 | 1 | 1 |
| Valuation withheld | 8 | 7 | 7 | 7 |
| Processing error | 0 | 0 | 0 | 0 |

All 20 slots have trailing parent profit. Seven new nine-month bridges per date and one eligible annual case complement the two existing studies. The later Johnson & Johnson statements supply the missing balance at each decision. Comparing trailing profit reverses the direction of annual change for CAT, CVX, WM, CMG and JNJ. Check the interim drivers before extrapolating. Open each row to see periods, rejected mappings, current actions and supporting evidence.

Union Pacific adds a standalone anchor. Two more anchors per date would be necessary to reach five. The [eight-company inventory](#recovering-later-periods) lists the required claim, payout and operating work. Seven companies remain partial at both dates. Reopen a slot once the missing role or judgment has been reconciled to the original filing. Microsoft remains the only matched comparison. Four additional comparisons per date would require eligible forecasts and permitted independent raw-session evidence. Reassess Costco carry and validate the standalone claim before relying on additional matches. Never fill a missing comparison with an adjusted quote. No purchase decisions.

### Effort and automation

- Setup reused 10/10 assisted R7 cases. All ten received a versioned profile. Eight use derived scopes and two preserve historical scopes. Zero unattended onboardings. Active analyst minutes were not measured.
- The private profiles link 18 intervention records across ten issuers. Ten document setup, four review claim presentations, two cover standalone and detached-payment decisions and two reject gross projection proposals. Four separate dated basis reviews cover the two additional anchor cases.
- One proposed signed allocation rule passed independent presentation and rejection checks. Among 16 recovered slots it derived two CAT parent flows, automatically confirmed six on three other issuers and rejected eight without a matching pair. Participating claims remain separate. The standalone projection stays local. No active exclusion overrides. A private exclusion, conflict refusal and reversal reproduced the original.
- Bounded online capture used 23 requests for eight facts exports, 14 comparison primaries and one prior quarter for the staged trial. Offline progression processed one of one newly introduced filings without changing the company file. One prior filing was retained. The next trial reused both. The fixed watchlist rerun reused 20/20 snapshots and processed no new filings. These counts measure different operations and must not be added as new coverage.

Keep private outputs and evidence local. After adding a verified inventory or replacing a reviewed profile, run the [same command](#one-local-command) and compare the affected dates with the preceding immutable run. Preserve withheld states until their dependencies pass.
