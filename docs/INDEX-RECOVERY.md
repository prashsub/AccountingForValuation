# Recover more dated growth sensitivities

Start with the original [November settlement review](INDEX-SETTLEMENT.md) and [implied growth method](INDEX-IMPLIED.md). Compare distinct companies on one session. The roster was selected later. This retrospective exercise cannot establish historical membership or backtested returns.

## Evidence rules

- Keep existing annual book cases on their original basis. For recovery, require the same Company Facts archive, CIK, 10-K accession, period, filing date, USD or share units and unique values. Check only tags used by the method. Preserve nonpositive equity and filing conflicts as holds.
- Prefer reported parent equity. If absent, subtract separately reported minority interest from consolidated equity when both exist. Otherwise use consolidated equity only as a conditional ceiling, except where common components reconcile exactly to that total. Flag those ties separately.
- Use direct preferred evidence where supported. Alternatively require exact equality to the sum of reported common contributed capital, retained earnings and accumulated other comprehensive income, less reported treasury cost when present. Require either combined common capital or common stock value and explicitly common additional paid-in capital. A reported treasury share balance without cost blocks this tie. No residual plug or generic additional paid-in capital. An exact tie is a proxy. Omitted or offsetting interests and redeemable claims may still matter.
- When senior evidence exists, require positive common income and weighted basic shares that reproduce basic EPS within half a cent. Only a conditional range can follow. Assume positive common book no greater than the stated equity ceiling under the share stress. The ceiling requires nonnegative intervening claims including any unseparated minority interest. Do not interpret the limit as a zero balance. Corroborating EPS does not settle ownership.
- Prefer direct fiscal shares. Accept issued less common treasury shares only with a unique same-filing cover observation within 90 days of year-end and agreement within 1%. Otherwise retain only an eligible original cover proxy. Withhold recoveries with more than 5% disagreement between the selected and corroborating counts. When a direct count differs from fiscal arithmetic by more than 5%, require a unique cover observation within 5% of the direct count for recovery. Flag that difference. Original annual cases are preserved separately without reclassification. These are diagnostic filters. They do not reconcile individual transactions.
- For a late filing, independently reselect the annual using only facts filed before the close. Bind both accessions, clearing identity and CIK to a separate private decision. Recheck the exact symbol, share evidence, session, exclusions and known actions using the earlier basis. No automatic transfer of prices or exceptions.

The [existing inverse and stress test](INDEX-IMPLIED.md#calculation-and-limits) still applies at 8%, 10% and 12%. Fiscal counts use the annual stress. Cover proxies use the wider cover stress. No forecast, investment recommendation or full corporate-action review follows.

## Workstation replay

Keep all inputs and reports private. The newly approved scope needs approval.json with scope `common-recovery-1`, the ISO session, consent_sha256 computed from canonical JSON with valuation.index_sources.encoded, and an earlier object. Each earlier entry is keyed by approved symbol and contains the ten-digit cik, cusip, accession for the earlier filing and superseding for the later accession. Review these bindings separately. An empty object inside earlier opts out of rematches. The local controls pin evidence but cannot verify human judgment.

```text
python -m valuation.index_recovery --run RUN --facts companyfacts.zip --archives cnsfails202611a.zip cnsfails202611b.zip --review review-v2.json --grant grant-v2.json --consent consent.json --approval approval.json --session 2026-11-12 --out private-recovery
```

Use a dedicated output directory. Omit grant, consent or approval to withdraw market results. A changed pin aborts publication. Check latest before using any copy. Retire superseded results. Five files identify coverage, run inputs, all listings (companies.csv), points (growth.csv) and conditional ranges (bounds.csv). Read before and after at 10%. The route identifies earlier filings. Read equity, denominator and proof together to understand each proxy. Growth and endpoints are annual fractions. A blank field indicates a hold or an inapplicable calculation.

## November 12 recovery

The December 27 roster contains 500 issuers and 503 listings. The earlier [November 12 screen](INDEX-IMPLIED.md#november-12-2026-results) is preserved. The new run keeps the same price session. Matching earlier annuals increased dated price comparisons from 301 to 322. Of 24 previously late filings, one retained a spin-off exclusion. The reader reselected the other 23, withheld two with nonpositive earnings and rematched 21. Ten yielded points and one yielded a range at 10%.

| Hurdle | Points | Ranges only | Distinct companies with either | Held |
|---|---:|---:|---:|---:|
| 8% | 176 | 54 | 230 | 270 |
| 10% | 157 | 48 | 205 | 295 |
| 12% | 143 | 38 | 181 | 319 |

At 10%, 107 prior points remained points. Twenty-nine prior ranges became points. Of 331 previously withheld issuers, 21 gained a point and 19 gained a range. Four previous ranges were withheld for divergent share counts. The remaining 29 prior ranges stayed ranges. There were 143 companies with points at all three rates.

Of 157 points, 120 use reported fiscal shares, 29 use corroborated issued less treasury shares and eight use cover counts. Twenty of the original 107 estimates changed when a cover proxy was replaced by fiscal arithmetic. The other 87 were unchanged. By equity evidence, 38 points use exact common component ties, including four against consolidated equity. These counts overlap the denominator groups. Thirteen of 48 ranges include senior exposure and corroborated common EPS. Excluding those leaves 192 points or ranges. This distinction matters when comparing with the prior experiment.

The largest remaining holds are specialists (104), no convergent solution (41) and nonpositive annual EPS (25). Additional quotes cannot resolve those cases. The annual book and reviewed growth scorecards are unchanged.
