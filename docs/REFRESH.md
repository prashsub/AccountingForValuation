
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
