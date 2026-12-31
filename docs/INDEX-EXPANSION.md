# Historical claim and interim expansion

[Decision](ADR-024.md) · [Prior event review](INDEX-EVENTS.md)

This private, opt-in calculation starts with the earlier November 12 screen. It covers one price session on a roster selected later. Historical membership is unverified. Use issuers.csv to count companies, companies.csv for listings and financials.csv for the financial cohort. At 10%, growth.csv and bounds.csv are disjoint. Values are annual fractions of perpetual residual earnings growth. These calculations use different reporting periods and are unsuitable for ranking expected returns.

## Replay

```text
python -m valuation.index_expansion --run ANNUAL_RUN --facts FACTS_ZIP --archives FIRST_ZIP SECOND_ZIP --session 2026-11-12 --review PRICE_REVIEW --grant PRICE_GRANT --consent GROWTH_CONSENT --approval RECOVERY_APPROVAL --sector-review SECTOR_REVIEW --sector-grant SECTOR_GRANT --claims-review CLAIMS_REVIEW --claims-grant CLAIMS_GRANT --eps-review EPS_REVIEW --eps-grant EPS_GRANT --events-review EVENTS_REVIEW --events-grant EVENTS_GRANT --expansion-review EXPANSION_REVIEW --expansion-grant EXPANSION_GRANT --out NEW_PRIVATE_DIRECTORY
```

Bind run, session and entries for every previously held or range-only non-REIT issuer by selected symbol. Record company, padded cik, prior next step in prior, route and reason. Use retain for unchanged holds. Check each new claim against its filing, intervening actions and the exact settlement symbol, description and cusip. Record claim_reviewed only after checking those facts manually. A matching link and hash cannot establish economic equivalence. Use grant_for on that review, the event grant and session. It pins both canonical encoded inputs with SHA-256 under filing-expansion-1. Keep all reviews and grants private. Withdraw all affected results from use upon loss of permission.

## Calculation paths

- **Components.** For an existing annual range, require a parent amount or consolidated less minority, an unchanged basic EPS basis and no conflicting senior evidence. Accept generic additional paid-in capital only if the recorded common components reconcile exactly. Retain the original share basis and stress. Require the new point to lie in the earlier range at 10%. Each conversion improves precision without increasing company coverage.
- **Rolling.** Use latest original pre-session 10-Q and annual income plus current year-to-date less prior comparable year-to-date. Require contiguous dates, the same numerator concept across periods, and comparable ends 358 to 372 days apart. Inspect the original annual EPS note when supplying an absent annual numerator. No sum of quarterly EPS. Use the interim balance sheet. For financials with preferred claims use common income after preferred distributions and deduct confirmed carrying capital once. Never substitute liquidation preference or par value. If capital is unresolved, retain a ceiling when common earnings are supported. Subsidiary preferred units already outside parent equity require specific noncontrolling-interest evidence.
- **Conversion.** Divide annual parent earnings and book by the same reviewed, if-converted closing units. Assume specified conversion rights are exercised and participating claims included. Use one price class. Earnings distribution, voting rights, preferred conversions and contingent conversion rates can change the outcome.
- **Printed annual.** A superseded structured period can be replaced with the pre-session annual statement. Require a comparable annual interval, direct printed earnings, positive share counts, a basic EPS check within half a cent and corroborating comparative equity in a later pre-session quarter.

For rolling reviews pin annual and interim accessions, end dates, filed date, income_tag, amounts, parent, basis, count, shares, stamp, source url and any preferred carrying amount. A predecessor bridge requires a documented one-for-one exchange and unchanged prior book and count in the successor filing. For a split, compare adjusted prior average units with the new closing count and use whole income amounts across the break. Never adjust the historical price. Check the current mean within 10% of closing count, or explicitly review classes if no mean is reported. The mean does not replace shares outstanding. A reported direct count, issued less treasury, unambiguous cover, printed class total or a documented net-count correction must support the chosen denominator. A printed correction needs matching same-date cover evidence. A direct count labeled as both issued and outstanding requires a confirming nearby cover when treasury is also tagged.

Read expansion, review_reason, previous_hold, prior_method, prior_route and prior_accession with the previous screen. For new income routes eps represents income per closing unit. reported_eps preserves the earlier annual figure where available. The interim fields identify the latest balance sheet. The prior annual comparison is still available even when the newer basis fails at a different hurdle. Manually selected cases can include unusual gains, losses, acquisitions and material issuance. An observed trailing amount can include months before a transaction. It does not represent a pro forma combined entity.

Apply the [same inversion](INDEX-IMPLIED.md) at 8%, 10% and 12%. On income per closing unit, include [joint share stress](INDEX-EVENTS.md#trailing-income) in addition to book and half-cent shocks. Hold unstable results. An interval remains conditional on the unresolved claim. No ranking, growth forecast or promotion to reviewed status follows from these calculations.

## November 12 results

At the same 10% hurdle, 249 existing points were preserved and all 53 previous intervals retained coverage. Fifteen of those intervals became points. New coverage consists of 22 points and two intervals. These are distinct issuers on the same 500-company roster. There are 503 listings and 412 matched prices.

| Previous group | Reviewed population | New points | New ranges | Remaining |
|---|---:|---:|---:|---:|
| Financial model holds | 17 | 5 | 0 | 12 held |
| Annual, class and identity gaps | 52 | 7 | 1 | 44 held |
| Ranges | 53 | 15 | 0 | 38 ranges |
| Other economic holds | 102 | 10 | 1 | 91 held |

The first three groups alone give 276 points and 39 ranges across 315 companies. Extending the same reported-income work to other economic holds added another 11. Manual recalculation was selective. Of 171 non-REIT holds, 27 received a new calculation and three of those still failed the 10% test. The other 144 retained the existing hold. All 27 REITs remain paused. The 77 financial companies include 50 points, four ranges and 23 holds.

| Hurdle | Points | Ranges | Distinct results | Held | Gained | Lost |
|---|---:|---:|---:|---:|---:|---:|
| 8% | 301 | 46 | 347 | 153 | 18 | 1 |
| 10% | 286 | 40 | 326 | 174 | 24 | 0 |
| 12% | 248 | 28 | 276 | 224 | 17 | 0 |

Gains and losses are relative to the [previous run](INDEX-EVENTS.md#november-12-results) at each hurdle. A price overlapped the new cover-based book range in one earlier 8% case. Retain the previous comparison separately. There are 246 points common to all three hurdles. The 10% total includes 253 points and 37 intervals using annual evidence, plus 33 points and three intervals using trailing evidence. A conversion is conditional. One annual replacement has positive year-end equity followed by negative interim equity. The dated fiscal comparison does not represent its later balance sheet.

The original annual screen and the count of two fully reviewed growth comparisons remain unchanged. See the [roadmap](../ROADMAP.md#sp-500-coverage-roadmap) for the remaining groups.
