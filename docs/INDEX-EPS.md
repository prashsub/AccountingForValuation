# Missing basic EPS on the annual screen

The [supplement](ADR-022.md) follows the [priced-hold review](INDEX-CLAIMS.md). Use the same inputs and add a private review for every remaining nonfinancial listing with a basic EPS absent hold. No forecast or current-price inference. Historical index membership is unverified.

```text
python -m valuation.index_eps --run ANNUAL_RUN --facts FACTS_ZIP --archives FIRST_ZIP SECOND_ZIP --session 2026-11-12 --review PRICE_REVIEW --grant PRICE_GRANT --consent GROWTH_CONSENT --approval RECOVERY_APPROVAL --sector-review SECTOR_REVIEW --sector-grant SECTOR_GRANT --claims-review CLAIMS_REVIEW --claims-grant CLAIMS_GRANT --eps-review EPS_REVIEW --eps-grant EPS_GRANT --out NEW_PRIVATE_DIRECTORY
```

The review pins run (annual directory ID), session and entries keyed by exact symbol. Each entry identifies company, cik, accession, end, filed, decision and reason. For a match include the original annual source URL, reported basic eps, average basic shares, fiscal shares, common_reviewed set to true, and the reviewed settlement description and cusip. Use whole units. Check the per-share class and annual column, outstanding share basis, equity attribution and intervening events manually. A digest and an issuer URL cannot establish those facts.

The reported positive basic EPS must be within half a cent of annual common income divided by the positive weighted mean. Where common income is absent, use parent income only after common allocation review and senior exclusions. Reject conflicting facts or a new mean inconsistent with the original one. Use positive reported parent equity. Confirm outstanding counts with any direct observation, fiscal arithmetic and comparable cover. Compare average and closing shares within 5%. Keep basic earnings and closing book denominators separate.

An aggregate requires classes and equivalent set to true. Exclude intra-group holdings. A reviewed one-for-one conversion is a conditional basis, even if the smaller class is immaterial. A same-filing cover may supply subsequent evidence with date and classes. Require each count within 5% of the corresponding fiscal count, a post-year-end date within 90 days and filing before the close. Retain original observations and all settlement checks. The original 8%, 10% and 12% solver and fiscal stress remain unchanged.

The EPS grant pins scope annual-eps-supplement-1, session, review_sha256 and upstream_sha256 over canonical index_sources.encoded bytes of the EPS review and claims grant respectively. If permission changes, withdraw every affected export from use. Use issuers.csv for unique companies. The claim column identifies the prior share work and new filed basic EPS supplements. Use original_hold, note and sources for context. The annual screen and reviewed scorecard remain unchanged.

## November 12 results

The private November 12, 2026 screen now has 392 distinct matched closes on a roster of 500 issuers and 503 listings. Of nine nonfinancial cases with absent basic EPS, six gained a supported annual observation and price. Five gained a point at 10%. One had no convergent solution at that rate. The remaining three require separate class economics, a pre-close annual review or a positive book basis.

| Hurdle | Points | Ranges only | Companies with either | Held |
|---|---:|---:|---:|---:|
| 8% | 252 | 61 | 313 | 187 |
| 10% | 225 | 52 | 277 | 223 |
| 12% | 200 | 41 | 241 | 259 |

Four of the six supplementary weighted averages matched structured observations. Two rely on manual reading of annual tables. The two recovery steps preserved the original 200 points and 51 ranges. They added 25 points and one range at 10%, exceeding the 220 point and 275 combined objectives. Of the 225 points, 198 also have a point at both other rates. No issuer is counted twice within a rate. Fourteen ranges depend on a senior-claim ceiling. Excluding those leaves 263 companies. See the [earlier limitations](INDEX-CLAIMS.md#november-12-results), including manual ownership judgments and three EPS quotient differences. The 27 REIT holds remain. These preliminary scenarios do not change the count of two reviewed growth comparisons.
