# Compare a frozen annual screen with a single trading session

This optional offline workflow reuses the [annual run](INDEX-SCREEN.md) and the [existing price tiers](ADR-012.md). It keeps quote evidence, permissions and reports private. The rank answers one question. What fraction of that close exceeds the flat annual earnings benchmark? A low fraction can reflect temporary profits, cyclical exposure, stale earnings or distress. It supplies a research order only.

## Run

Supply the immutable run folder named by the annual output's `latest` file. Keep this report in a separate directory. The reader checks the whole run ID and the price-independent digest before matching. Never edit or rename the source run.

```sh
python -m valuation.index_market --run ../index-results/runs/RUN_ID --session 2026-12-18 --receipts ../reviewed.json --grants ../grants.json --out ../research
```

Omit both private inputs for specialist diagnostics and a full refusal report. Omit grants or use an empty object to withdraw all price permissions. Refresh after a withdrawal and use the new `latest` pointer. Preserve required evidence subject to its terms. Retire older outputs from use. Passing changed inputs creates another output directory. Repeating identical inputs verifies the prior files. The reader does no downloading, authorization, automatic grant renewal or financial forecasting.

## Review a price

Choose one US exchange session for the whole batch. Evidence must be available by the original run cutoff. To compare a later close, build a fresh annual run. Using a newer roster with an earlier quote produces a retrospective comparison of those listings and cannot establish contemporaneous index membership. This is unsuitable as a backtest.

For public SEC evidence, find a final pricing supplement in [EDGAR](https://www.sec.gov/edgar/search/) for the precise company and date. Verify its actual closing statement for the listed common share. Reject hypothetical examples, total-return series, barriers, payout amounts, split-adjusted history, wrong dates or mismatched shares. Record the observation time on receipt. A later filing reporting the close may be used only as retrospective evidence. Multiple publications from the same data origin cannot create independent corroboration.

Use the structured [local receipt format](INVESTOR-REVIEW.md#local-closing-observations) as a JSON array. The minimal shape is exercised in `tests/test_index_market.py`. Test data are never price evidence.

- Each item identifies `symbol`, `security` (ten-digit CIK, exchange and common claim joined with colons), `date`, the matching annual `accession`, `instrument` and `receipts`. Set `same_claim`, `split_checked` and `events_checked` to true only after separate review.
- The instrument records `security`, `symbol`, `basis` of raw, `currency` of USD, `session`, `last_split`, `through`, `reviewed`, `entitlement`, and HTTPS references `identity_source`, `split_source` and `distribution_source`. Review issuer filings, the full split history through the session, distributions, financing and claim changes. Reject a split after fiscal year end or a distribution that still needs a detached-payment adjustment. Use unchanged for unchanged entitlement or settled-ex for an already settled payment.
- Each receipt requires `symbol`, `security`, `origin`, `source`, HTTPS `locator`, `observed`, `mode`, `session`, `basis`, `currency`, `kind` of session close, `close` as a positive two-decimal string and pinned `rights`. Use actual time-zone-aware timestamps. Store structured exports separately from manual scenarios. Automated collection requires an explicit automation right.
- Current grants are a JSON object keyed by origin. Each must match the pinned rights including `terms` (HTTPS), `local`, `derived`, `reputable` and `automation` booleans. Review these externally. The software checks consistency and cannot prove a source's accuracy, independence or terms. One approved export is indicative tier B. Agreeing independent origins qualify as A. Conflicting, manual, missing and revoked evidence stays out of rankings.
- For inversion supply nonnegative numeric `book_error` and `eps_error` as absolute USD per share. Establish bounds from source precision and rounding of equity, shares and EPS. Withhold growth when uncertain. These bounds cover numerical precision only.

## Outputs

The report directory has a complete `comparisons.csv`, ranked `research.csv`, separate `specialists.csv`, `coverage.json` and `report.json`. Follow the `latest` pointer for the run ID. Keep issuer identifiers as text when importing.

Flat earnings value is reported annual basic EPS divided by the required return. The dollar gap is raw close minus benchmark and its signed fraction divides that gap by price. A negative gap means price is below the benchmark. Rank ascending by fraction at 10% and then by symbol. Show all three hurdles even when inversion is withheld. Only compatible book cases use the [existing conditional residual growth solver](INDEX-SCREEN.md#optional-price-input). Historical book and repeated annual earnings remain fixed proxies. No interim roll-forward, dividend carry, investment decision or estimated future return is implied.

For financials, show parent net income divided by opening parent equity and parent income less the 8%, 10% or 12% charge on that equity. This includes preferred capital where applicable. It cannot establish a return to common holders. REITs show consolidated cash flow from operations and, when positive common cash payments are directly reported, the ratio to those payments. This omits important cash demands including capital expenditure, financing and other claims. It cannot substitute for [Nareit FFO](https://www.reit.com/glossary/funds-operation-ffo), AFFO or a distribution safety assessment. Neither group enters the common-share ranking.

## First session

The December 30, 2026 local trial applied the December 18 session to the frozen December 27 roster. The owner authorized private use of explicitly stated closes in public SEC filings. The selected filings are a convenience sample with limited coverage. No broad daily feed, index backtest, manual scenario or price redistribution is implied.

| Stage | Distinct companies |
|---|---:|
| Processed across 503 listings | 500 |
| Positive flat earnings benchmarks | 348 |
| No reviewed session observation among those | 335 |
| Dated SEC closing observations reviewed | 13 |
| Withheld for detached, unpaid distributions | 3 |
| Ranked comparisons, all indicative tier B | 10 |
| Ranked with no common book proxy | 7 |
| Ranked with book but no convergent inverse | 1 |
| Implied growth supported at all three rates | 2 |

The investor should interpret a missing comparison as a data gap. Ranking covered 2% of issuers. Financial reach remains below the charter targets. The 104 specialist cases were reported separately. Of 77 financial companies, 64 supported parent equity returns. All 27 REITs reported operating cash flow and 12 permitted the common cash payment ratio. No specialist is included in the ranking.

The run tested revocation and restoration, exact replay, ranking and all 30 signed gaps. Six growth results repriced within a cent. The filings, split and distribution references, local review settings, ranks and numeric results stay private. See the [SEC reuse statement](https://www.sec.gov/files/about/webmaster-faq.htm). Review applicable permissions before using any additional source.
