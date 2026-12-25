# What growth is in the price?

Opt-in individual research for one operating common claim under [ADR 011](ADR-011.md). No personal hurdle, purchase rule or verified allocation. Keep subscriptions, receipts, inventories and results private. The [five-year study](TICKER.md) remains available unchanged without the option.

## Local setup

Start from a private copy of the [business profile](TICKER.md#business-experiment-before-price) for each date, with annual and Q1 evidence, hashes and an output folder separate from prior runs. The annual feed must be quote-free and permit metrics. Set `quarter_store` to an absolute directory named `quarters`. Stage each already captured inline primary once with the existing EdgarTools 6.7.0 reader, offline. In a local environment with the project and optional readers installed, use the following Python with `AFV_PROFILE` pointing to the new private copy.

```python
import json, os
from pathlib import Path
from valuation.annual_screen import read
from valuation.earnings_power import stage
path = Path(os.environ["AFV_PROFILE"])
cfg = read(path)
for p in cfg["profiles"]:
    p["inventory_id"] = stage(cfg, p)
path.write_text(json.dumps(cfg, indent=2), encoding="utf8")
```

For subsequent runs the wheel needs the existing optional lxml reader. Check the pinned receipt, content address, issuer, periods, contexts and presentation cells each time. The private profile and staged digests are part of the local trust boundary.

```powershell
valuation evaluate MSFT --as-of 2025-12-19 --growth
valuation evaluate MSFT --as-of 2026-12-18 --growth
```

Inspect the HTML and adjacent JSON under `growth` in the configured output. The forward record is content-addressed independently of market comparison. The history store retains private vintages. Refresh by rerunning. Do not rely on an old static export after a failure or permissions change.

## Interim bridge

Use the original [annual and quarter dates](TICKER.md#two-original-information-sets) and [review controls](reviews/46f3437/README.md). The following are retrospective public-as-known calculations using only permitted inputs. Availability differs from local observation time. The later annual outcome is outside the earlier forecast.

- For each additive flow remove the comparable first quarter from the annual filing and insert the newly reported quarter. This also describes a simple full fiscal year if demand, capacity and operating margins in the remaining nine months repeat the prior nine months. The prior model required remaining sales to shrink 5.59% and 5.75%, with operating income shrinking 11.67% and 9.58%. The updated fiscal sales baselines are 293.812 and 346.445 billion USD. No extra quarter is added to that sum.
- Use September balances. Verify both common numerators, EPS and awards. Reconcile opening book plus income, OCI and direct equity movements less net distributions to closing book for each quarter and the trailing interval. Equity distributions use declarations and retirement debits less issuance proceeds. Keep actual cash outflows and their timing differences separately. Exact program counts and rounded endpoint shares bound implied net issues to within one million shares of the displayed estimate. They cannot establish gross settlement counts.
- Model one year starting at September close. Hold the latest trailing operating level, including the observed cost structure, to avoid extrapolating high first-quarter growth. Normalize the volatile nonoperating component to its trailing three-annual median and use the pooled effective tax rate. Apply the annual [replacement bridge](TICKER.md#business-experiment-before-price) in proportion to revenue. Dividends repeat trailing equity declarations. Retention adds to book. No second charge for already expensed depreciation or compensation. Hold shares constant through replacement. The central estimate is conditional on stable unit economics and adequate capacity.
- Show repetition of reported income separately. The original 2025 annual filing lacks the full after-tax investment reconciliation. Only its latest Q1 exclusion can be stressed directly here. For 2026 the reconciled trailing sensitivity is USD 134.375 billion before replacement, versus reported 142.631 billion. Preserve the original prior quarter, signed adjustments and reversal. No second tax or additional asset credit. These alternatives never stack on the normalized operating case.
- September book already excludes the declared December payment. From September close to the decision date assume the same ex-payable continuing claim with no further entitlement change. Use actual days over 365. Do not charge for the June payable again. The Q1 period is observed, outside the forward charge. An uncovered bridge cannot support a comparison. A changed share basis, material subsequent financing effect or challenged class allocation requires reassessment.
