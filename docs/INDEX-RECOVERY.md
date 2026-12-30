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
