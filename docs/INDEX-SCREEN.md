# Annual index screen

Use this opt-in screen for a first look at reported earnings. It does not write to issuer profiles or the assisted ledger. The product scorecard counts each CIK once. The [one-year independent control](INDEX-CONTROL.md) has a different source and earnings basis.

## Obtain a dated snapshot

Use Python 3.11 or newer with the package installed or from the repository root. Work outside version control for data and results. Allow several gigabytes of disk space. [SEC bulk files](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) are rebuilt nightly. Preserve the ZIPs for replay. [The pinned roster](https://raw.githubusercontent.com/datasets/s-and-p-500-companies/fdd500cd04c66d58f2174e506c41e79f08670ff7/data/constituents.csv) was retrieved from a December 27, 2026 revision and represents current membership at that snapshot only.

Set `AFV_SEC_AGENT` locally to a descriptive application name followed by your contact email for SEC requests. Never put it in the repository. The following command requests the roster and two public ZIP files. It reuses a completed snapshot when digests still match. Choose a new input directory for a later capture. Omit `--submissions` for Company Facts alone.

```sh
python -m valuation.index_screen fetch ../index-input --submissions
```

Alternatively save `constituents.csv`, [companyfacts.zip](https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip) and optional [submissions.zip](https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip) directly. The offline runner reads only requested CIK files without extracting the entire ZIP.

## Run locally

```sh
python -m valuation.index_screen run --roster ../index-input/constituents.csv --roster-date 2026-12-27 --cutoff 2026-12-30 --facts ../index-input/companyfacts.zip --submissions ../index-input/submissions.zip --out ../index-results
```

Omit the submissions argument if unavailable. A roster supplied by the user must have exactly 500 distinct CIKs and columns Symbol, Security, CIK, GICS Sector and GICS Sub-Industry. Keep all listed share classes. Use the roster's actual date. Newer membership must not be projected backwards. The cutoff excludes same-day filings. A current archive filtered by filing date is a reconstruction, not proof of real-time historical availability.

The command prints coverage, cache reuse and a run directory. Open `screen.csv` to see each listing and `annual.csv` for up to five years of observations and metrics per issuer. `annual.json` preserves missing reasons, source hashes, accessions, dates, alternative tags, units and zero-based positions in the original tag arrays. `screen.json` retains all rate scenarios and price refusals. `coverage.json` counts outcomes and first obstacles. Distinguish any filing candidate (`with_filing`), a latest annual period with an identifiable start (`current_annual`), five observed durations (`five_periods`) and usable consecutive history (`five_years`). `manifest.json` records source digests, assumption and a digest of the pre-price screen. `latest` points to the last completed run. Unchanged member bytes, methodology version and cutoff reuse cached annual selections. Each pass still reads and verifies archive members. Removing this separate output directory reverses the local screen without changing source data or earlier workflows.

## Scope and assumptions

Use full-year US GAAP 10-K flows spanning 350–380 days and fiscal-end balances within the same accession. Filing lag must be 0–200 days. Reject mixed durations, incompatible units and unequal candidate amounts for the affected field. Keep amended periods flagged. SEC submissions, when present, supplement the fact file with recent filing identities. No inferred zeroes, IFRS translation, missing-field plugs or later comparative replacements. Custom tags, late or transition filings and absent observations need review. A usable five-year history requires five contiguous periods with assets, parent equity, net income and basic EPS. Reject disputed filings and a stale or split-affected latest year. Prior-year age or a later split still permits historical reported amounts, never a split-adjusted EPS trend. Late annuals, 10-KT transitions and known amendments can block fallback even when no eligible facts were selected. Company Facts alone cannot reveal amendments without facts. It is not a count of complete financial statements.

- **Limited.** Positive annual basic EPS stands in for next year's earnings. Its capitalization at rate r is EPS divided by r. There is no forecast adjustment for unusually high or low earnings. Company Facts alone cannot prove all class rights, subsequent splits or normal earnings.
- **Moderate.** With a compatible positive parent equity proxy, affirmative zero preferred evidence (outstanding shares, carrying value or issued shares in that filing at year end, recorded in `preferred_source`), no detected conflicting senior claim and fiscal-end common shares, B is parent equity divided by closing shares. The first residual is EPS minus r times B. Constant residual earnings give B plus residual divided by r. This equals EPS divided by r. Never count those two representations twice. Authorization, par value or silence cannot establish zero preferred shares. A positive conflicting claim or disputed required units withholds book. Use direct common shares only. Weighted average shares stay separate. Disputed basic share observations or a weighted-to-closing ratio outside the open interval (0.5, 2) withhold the book calculation. High confidence requires deeper review outside this screen.
- **Unavailable.** Multiple indexed classes, financial companies, REITs, holding specialists, stale filings, known subsequent splits, amendments and incompatible inputs restrict the applicable output. A missing revenue or cash flow line does not prevent an independent EPS calculation.

All rates are decimals. Ratios with undefined or nonpositive denominators remain blank. No-growth assumptions can be particularly misleading for cyclical, distressed or rapidly changing businesses. None of these outcomes is a recommendation.

## Optional price input

For a single-session comparison with explicit grants and an earnings-only ranking, use the [private comparison reader](INDEX-MARKET.md).

Use `--prices ../quotes.json` only with authorized same-claim raw closes. Supply a JSON array with one record per symbol, fields `symbol`, zero-padded string `cik`, `accession`, ISO `session`, positive numeric `close`, `basis` equal to `raw USD`, `source`, and explicit booleans `permitted`, `same_claim`, `split_checked` and `events_checked`. These are caller attestations. Independently check the exchange calendar and intervening distributions, financing and corporate actions. The session must follow the filing and precede or equal the review date. Supply nonnegative absolute per-share uncertainty bounds `book_error` and `eps_error` for inversion.

The premium fraction is (price minus anchor) divided by price. The implied growth of perpetual residual earnings is r minus residual divided by (price minus B). Use rational arithmetic on the supplied decimal amounts, including original equity and shares. Suppress inversion when the absolute price-to-book dollar gap is at most book_error plus half a cent or the absolute residual is at most eps_error plus r times book_error, on incompatible signs, outside the existing solver policy or if the result fails to reprice within one cent. Report the age of the book. Growth is conditional on the annual proxy and hurdle. It is not expected EPS growth. An absent quote leaves the standalone calculation in place.

## Verification

Run `python -m pytest -q tests/test_index_screen.py`, then the full offline suite and planner. Reproduce from a clean wheel and repeat the same batch. Check identical run IDs, actual cache reuse and issuer counts. Compare selected outputs to filed 10-Ks before claiming broad financial coverage. Keep generated reports private. Credit Wikipedia's [List of S&P 500 companies](https://en.wikipedia.org/wiki/List_of_S%26P_500_companies), the [datasets maintainers](https://github.com/datasets/s-and-p-500-companies) and SEC EDGAR, and observe the source's [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/) terms for derived tables.

## December 30, 2026 workstation run

The December 27 roster contained 503 listings. All 500 CIKs matched Company Facts members. The local run used the full Company Facts archive without a submissions ZIP or quotes. This limits visibility into filing amendments and corporate events. No price-based result is claimed.

| Outcome | Companies | Charter target |
|---|---:|---:|
| Attempted | 500 | 500 |
| Latest filing candidate with an annual duration | 495 | — |
| Five observed annual durations | 477 | — |
| Five usable consecutive years | 349 | 450 |
| Basic earnings capitalization, including the book group | 348 | — |
| With common book proxy and residual earnings | 117 | 400 |
| Growth inversion with an actual close | 0 | 375 after price integration |

Of 2,438 issuer-period records, 2,433 have a selected annual duration and five retain filing exceptions. Three issuers had no annual candidate and two lacked an eligible current duration. For the 480 companies with five candidate slots, missing or disputed inputs affected 65 for net income, 51 for parent equity, 28 for basic EPS and four for assets. These counts overlap. A usable series must also pass continuity and filing checks.

### Why a company stopped

Each row below uses the first applicable reason. All counts are at issuer level.

| Outcome | Companies |
|---|---:|
| Book and earnings | 117 |
| Earnings only, unresolved closing shares | 107 |
| Earnings only, no affirmative preferred evidence | 70 |
| Earnings only, nonpositive or uncertain equity | 31 |
| Earnings only, senior claims | 23 |
| Specialist treatment required | 104 |
| Nonpositive earnings | 23 |
| Missing basic EPS | 9 |
| Subsequent split | 7 |
| Multiple indexed classes | 3 |
| Missing or unsuitable current annual | 5 |
| Amendment | 1 |

The 104 specialists and three multi-listing issuers leave at most 393 companies under the present rule, even before data gaps and losses. The 400 target requires expanding method coverage. Keep the original denominator and track this constraint in product planning.

### What changed with the second screen

The first screen produced 109 book calculations. Eight additional companies reported zero preferred shares **issued** and passed the other checks. The 348 earnings indications did not change. No company lost a result. All eight newly supported cases were traced back to the same filing's EPS, parent equity, direct closing common shares and preferred evidence. Zero authorization, silence and conflicting senior evidence remain insufficient.

A separate check of the latest direct common share counts against common shares issued less common treasury shares yielded 104 exact matches and 42 disagreements among 146 comparable issuers. Possible rounding and reporting differences were not resolved. This subtraction was not used to fill the missing counts.

At 10%, NVIDIA's annual basic EPS of $4.93 produces $49.30 under the repeat-earnings assumption. A book proxy of $6.47190 implies $4.28281 of residual earnings per share. Microsoft has $18.00 of basic EPS and a $180.00 capitalization. The preferred proof is missing so no common book is shown. Neither number includes normalization or growth. These illustrations are specific to this screen.

Reproduction identifiers for the local run

- Company Facts SHA-256 `47a5f76ac717df1f7d3882ceff96d19a210fd8ca34a115e6db3e7a56dc699676`
- Roster SHA-256 `2d77a78a569d00c0ecc915d982c023d3a91598f21045877dd975c364eb276c0f`
- Run `fda052cf09b03416c9a3b05602393b0b47474b7340dfd6c51322e5560d2ecce9`

Use the retained archive to reproduce these numbers. Fetching new SEC data changes the input even if the cutoff is held constant.
