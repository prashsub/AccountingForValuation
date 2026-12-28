# Explain two conditional values

Use the [installed reader](ADR-014.md#select-one-method-or-compare-both) with both methods, `--required-return 0.10` and `--audit`. A private single request looks like this.

```text
afv_financials --config private/provider.json --run RUN_ID --ticker SYMBOL --as-of YYYY-MM-DD --method penman --method capitalization --earnings-basis repeat-trailing-common --required-return 0.10 --audit --output private/views
```

Replace the ticker and date filters with `--inventory private/requests.json` for the full request set. Keep all generated files local. Check the original grant again before use. Removing the flag returns the original financial review. No input version or journal is migrated.

## What is being compared?

The [methodology](METHODOLOGY.md) distinguishes the common equity identity from forecast assumptions. The [chapter audit](PENMAN-AUDIT.md) calls for common claim and period checks before interpreting a price. The reader follows a pinned record into both calculations. This attribution supports the existing vesting-proxy treatment only. It leaves the original outputs intact and requires the same financial ID, common claim, currency, balance date and positive hurdle.

| Question | Calculation and evidence | Boundary |
|---|---|---|
| Who owns the earnings? | `financial_platform.statements` retains source, unit, original context, alternatives and mapping for each fiscal slot. `capitalization.calculate` checks preferred interests, allocation, participation, matching periods and outstanding shares. `ledger_penman.freeze` rechecks scope and the existing dated judgment. | A verified historical share count alone cannot clear future conversion or financing. |
| Does the book roll? | `method_audit.reconcile` retests reported assets less liabilities, the share rolls, trailing comprehensive income and direct plan credits. `plan_estimate` requires all component residuals to vanish. | Historical OCI and direct movements are outside income. The forecast assumes clean surplus after settlement with closing book equal to opening plus owner earnings less payout. |
| What repeats? | Replace the prior interim flows in annual results with the new interim. Hold sales and operating income at that level. Rebuild median annual nonoperating carry and separately median after-tax investee income. | Operating income already includes compensation. The net carry proxy mixes financing and other items. No separate operating asset valuation, lease recast, investment mark or proof of sustainability. |
| What changed after the balance date? | Recalculate gross coupons using disclosed principal, rate and days to forecast end. Apply signed pooled annual tax after adjusting pretax income. Trace the dated debt event keys and tax conflicts in the financial view. | No return credited on proceeds. Fees, effective yields, future tax benefits and an exact operating tax split remain uncertain. |
| What would keeping shares fixed cost? | Offset scaled direct plan credit against annual net deliveries at observed average vesting cost, both scaled by sales. Compare operating cash less cash investment before and after gross replacement. | The credit differs from income expense. It is not a cash inflow. Net interim changes cannot identify gross deliveries. Reversing both terms restores the recorded-compensation sensitivity. A deficit could force borrowing, dilution or lower investment. |
| Where does capital enter? | `anchor.level` charges beginning book once. The first residual persists in dollars. Incremental retained funds earn the hurdle under this assumption. | No second charge for the observed quarter. Capitalizing the same annual earnings on the same basis gives the same value. Different distributions need not imply different anchors under this continuation. |

For each matched numerator, compare `[B + (E − rB)/r]/S` with `E/(rS)` and carry both by the same ACT/365 factor. This tests the identity, not the forecast. For the original difference start at the reported reference and end at dated Penman. Substitute operating level, median carry, investee result, incremental coupon, tax, plan credit and replacement at the original shares and date. Change shares, then carry the revised anchor. The tax step includes the financing shield. The timing step includes carrying the changed numerator. These overlaps are memo amounts only. Adding the total earnings change to its own components would double count it. Report the endpoint difference less all contributions before rounding. Separately show the discrepancy when endpoints and effects are individually rounded to cents.

## Eligibility experiment

`straightforward-1` is an opt-in diagnostic only. A possible standard case would require one verified operating common claim, positive reconciled earnings, matching consecutive periods, independently confirmed ownership and distributions, stable comparable tax and operating history, unambiguous award treatment and no material unreviewed events. A reviewed unchanged earnings basis and a dated persistence decision are separate requirements. The diagnostic cannot grant either.

- Missing evidence calls for the original document, dated identity or restored permission. An unsupported class or participating claim needs its own allocation analysis. No alias alone establishes common ownership.
- Competing contexts, unusual taxes, settlement, financing or dilution require accounting review. A reconciled historical roll with later financing uncertainty is a near miss. Keep the statements and withhold the estimate.
- A rigid requirement for an actual note sale is specific to the existing vesting model. A verified debt-free interval might justify a simpler policy, but a missing event feed cannot establish that fact. Identical filing checks can be reused. Requiring the same manual entry on unchanged evidence adds no protection.
- Recheck profile, claims, source permissions, mapping, period, events, award basis, cash capacity and payout at every new cutoff. Reopen affected judgments on change. Removing scoped approval leaves the reference independent. Any new standard forecast policy needs its own independent review.

No changes to default valuation, acquisition, approved assumptions, eligibility or benchmark credit follow from this audit.

## Evidence withdrawal

For the dated ticker path, `output_dependencies.evaluate` reports missing upstream conditions and `experiment` compares isolated and joint withdrawals without changing a financial decision. See `test_price_and_settlement_do_not_change_frozen_anchor` and `test_shared_gaps_and_unknown_endpoints`. Distinguish algebraic level value from permission to report the anchor. Equality with E/r in one constrained case gives no exemption from the common-claim proof or permission to select another engine.

A revoked close removes comparison and downstream challenges. A withdrawn entitlement can suppress the dated estimate with the statement snapshot intact. A missing historical column endpoint leaves that diagnostic unmeasured. Independent proof of closing book does not certify gross movements. If the missing detail instead affects income allocation, share compensation or funding, reopen the corresponding upstream conditions as well. Unknown effects remain unbounded. Treat exact reported zero, missing observation and rounded dash separately. See [code and chapter crosswalk](PENMAN-AUDIT.md#r16-22-dated-output-dependency-audit).
