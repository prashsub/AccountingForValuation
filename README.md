# AccountingForValuation

**Current priority** · [Compare price changes and review the research shortlist](docs/INDEX-REPRICING.md), [test growth sustainability](docs/INDEX-SUSTAINABILITY.md), [open the Unified Penman Investment Assessment](docs/INDEX-ASSESSMENT.md), [review the charter](CHARTER.md), [run the SEC batch](docs/INDEX-SCREEN.md), [compare historical closes](docs/INDEX-SETTLEMENT.md), [test implied residual growth](docs/INDEX-IMPLIED.md), [recover annual evidence](docs/INDEX-RECOVERY.md), [screen financials](docs/INDEX-FINANCIAL.md), [recover priced holds](docs/INDEX-CLAIMS.md), [check missing EPS](docs/INDEX-EPS.md), [review share events and trailing income](docs/INDEX-EVENTS.md), [test financial and common claim evidence](docs/INDEX-EXPANSION.md), [refresh financial statements and isolate five-year EPS sensitivities](docs/INDEX-REFRESH.md), [plan coverage of all 500 issuers](ROADMAP.md#sp-500-coverage-roadmap), [compare reviewed closes](docs/INDEX-MARKET.md) and [reproduce the annual earnings control](docs/INDEX-CONTROL.md). Report earnings-only results separately from book-based screens and detailed research.

[Product charter](CHARTER.md) · [Milestones](ROADMAP.md#v1-shipping-plan) · [Implementation queue](BACKLOG.md)

The local workflow supports assisted research on eligible operating companies. [Read financial statements and compare methods](docs/ADR-014.md#use-the-installed-reader) from a private ticker run. Review gaps before relying on any result. Issuer profiles preserve prior decisions for revalidation. Unfamiliar tickers can still require assistance. Governed Databricks review remains planned.

[Open a private ticker list offline](docs/LOCAL-LIST.md) with no account or API key.

[Ticker intake](docs/INTAKE.md#installed-workflow) | [Investment history](docs/INVESTMENT-HISTORY.md) | [Supported claims](docs/SUPPORT.md) | [Local verification and metric definitions](docs/MODULE-RELIABILITY.md) | [Financial replay](docs/FINANCIAL-REPLAY.md)

AccountingForValuation helps long-term investors [review a business over time](VISION.md#long-term-investment-reviews). Start with its filings, assess sustainable earnings power and compare a Penman residual earnings estimate with a dated closing price. Review on demand when new evidence matters. The report explains changes and flags missing evidence.

**What growth am I paying for, and can this business sustain it?** With [private growth-study setup](docs/GROWTH.md), run `valuation evaluate MSFT --as-of 2026-12-18 --growth`. Inspect a price-independent earnings anchor, implied residual growth, funding, duration and the historical challenge in local HTML and JSON. It is opt-in, indicative and offline.

For a private annual filing study, see [single-ticker setup and report](docs/TICKER.md). After setup, run `valuation evaluate MSFT --as-of 2025-12-19`. This opt-in workflow requires local evidence and produces an indicative estimate only.

[Archived local candidate](docs/RELEASE-CANDIDATE.md) · [Roadmap handoff](docs/ROADMAP-HANDOFF.md) · [Earlier handoff](docs/HANDOFF.md) · [Current implementation](docs/IMPLEMENTATION.md) · [Financial methodology](docs/METHODOLOGY.md) · [Status and tests](docs/STATUS.md)

[Product](PRODUCT.md) · [Vision](VISION.md) · [Target architecture](ARCHITECTURE.md) · [Roadmap](ROADMAP.md) · [Backlog](BACKLOG.md) · [Acceptance](ACCEPTANCE.md) · [Agent instructions](AGENTS.md)

## Two-date watchlist

After [private setup](docs/REFRESH.md#one-local-command), run `valuation refresh --offline --growth --config "private-profile.json"`. Compare ten companies across two information cutoffs. Open any ticker to inspect the fiscal periods, earnings, parent equity, decisions, source records and valuation gaps. All ten have reconciled financial evidence per date. The [extended R9 review](docs/INVESTOR-REVIEW.md#tiered-results) supports four earlier and six later indicative anchors under assisted assumptions. One issuer has independently corroborated price comparisons. The [optional evidence tiers](docs/ADR-012.md) distinguish those from single-source comparisons and manual scenarios. Open its growth test for funding, duration and contrary evidence. No purchase decision follows. See [earlier watchlist setup](docs/WATCHLIST.md) for historical profiles.

## Real filing research

The [development matrix](docs/BENCHMARK.md#development-transfer-results) covers nine companies at two dates. Eight dates support annual common earnings. See the [one-company command](docs/INPUTS.md#onboard-one-development-company) and [frozen rules and remaining gaps](docs/BENCHMARK.md#frozen-development-run).

The [assisted evidence matrix](docs/BENCHMARK.md#paired-purchase-demonstration) distinguishes historical basic EPS, conditional earnings capitalization, a price-implied earnings requirement and forecast-backed intrinsic value. The [quarterly bridge](docs/BENCHMARK.md#quarterly-common-evidence) verifies two trailing common flows, two parent balances and a reversible investment sensitivity. The installed [private research command](docs/BENCHMARK.md#conditional-common-earnings) takes separately authorized local evidence. It does not retrieve new filings. The [entry rule](docs/ADR-008.md) uses a conservative scenario and an explicit margin. Two historical assisted forecasts remain reproducible. [Neither date currently qualifies for a new purchase screen](docs/BENCHMARK.md#filing-history-recheck). See the [single-ticker roadmap](ROADMAP.md#priorities) for scope. Use `--demo-margin` with an eligible private thesis and permitted closes to demonstrate a 20% cushion. Personal margins remain unset by default. Independent review and the broader operating benchmark remain open. The public demo below exercises different, illustrative inputs.

## Run the offline demonstration

Use Python 3.11 or newer. From the repository root in PowerShell, create an environment and install the package with the test dependencies. Installation requires a package index or a local wheel cache. After installation the demo and tests work without a network connection, credentials, private data or a running database server.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install ".[test]"
```

Use the installed executable. This relative path assumes the repository root.

```powershell
.\.venv\Scripts\valuation.exe demo
```

On macOS or Linux use `.venv/bin/python` and `.venv/bin/valuation`. With the environment active the command is `valuation demo`. The demo reads the two packaged synthetic CSVs from any writable working directory. Override either with `--watchlist FILE` or `--prices FILE`. Other commands below use the checkout examples. Open `private/demo/watchlist.html` in a browser, expand DEMO and compare the projection with `private/demo/watchlist.json`. The local DuckDB file retains prior runs.

The default demo also writes a six-company [annual watchlist](docs/WATCH.md) to `private/demo/annual.html`. Open ALTO for an amended filing or FERN for a recoverable provider failure. Read the reason before interpreting a missing comparison.

For your own staged annual evidence, activate the environment and run one command. Substitute your input directory, symbols and eligible historical session.

```powershell
valuation watch --tickers MSFT,TXN --as-of 2026-07-30 --inputs PATH
```

Open `private/watch/annual.html`. Check the priced count and each row’s recovery message. See [watchlist input troubleshooting](docs/WATCH.md#recover-a-rejected-command) if the command rejects your inputs. The [input contract](docs/WATCH.md#annual-evidence-input) requires contextual filing observations and permitted raw closes for a priced comparison. Tickers alone cannot supply these. Plain SEC Company Facts support triage only. The [ten-industry trial](docs/BENCHMARK.md) withheld all 20 comparisons. The [bounded retry](docs/BENCHMARK.md#bounded-retry-after-annual-review) verified 18 annual contexts, four assisted EPS roles and two independent closes. No date passed all ownership and financing checks. No network fetch runs.

| Synthetic example | What to expect |
|---|---|
| DEMO | Book $100, annual earnings $15 and $16, net payouts $5 and $6. At 10% the flat residual value is $150. Expiry gives $108.68. |
| DEMO at $125 | Price less flat value is −$25. The implied annual residual growth rate is −12.22%. The separate flat-growth return is 11.87%. |
| PAR | Earning exactly the required charge gives zero residuals. Growth is unidentified at book value. |
| BANK | Operating-company analysis is withheld because the funding model requires a separate review. |

## Inspect and reproduce a result

```powershell
$v = ".\.venv\Scripts\valuation.exe"
& $v explain DEMO
& $v scan --offline --config examples/settings.toml --out private/scan
& $v scan --offline --as-of 2025-12-30 --out private/scan
.\.venv\Scripts\python.exe -m pytest -q
```

The earlier cutoff excludes the later anchor. See [decision review](docs/REVIEW.md) to move the price, exclude a one-time gain, supersede the decision and replay an exact stored assessment. Keep each ledger in its own output directory.

## Scope

- The equity engine handles annual clean-surplus paths, growing or flat residuals, expiry, a distribution cross-check and separate growth and return inversions. The CLI uses two forecast years and a limited rate and earnings grid.
- Operating profitability, financing effects, residual operating income and cash-flow reconciliation are available as Python functions for independently classified inputs. The filing path does not classify a complete operating balance sheet.
- [Filing import](docs/FILINGS.md) supports recent SEC submissions, selected US GAAP Company Facts, local raw USD quotes, dated evidence checks and two analyst-reviewed historical case types. General imports can stop at a fiscal reference. The public example contains no real quotes or private research files.
- There is no automatic forecast service, intraday trading model, general bank valuation, universal restatement resolver, full XBRL parser, interchangeable engine framework or hosted service. The session calendar covers 2025–2027. A scenario range does not bound all possible outcomes.

## Contributing and review

Start with the [extension guide and private security reporting instructions](CONTRIBUTING.md). Run `python -I examples/adapter.py` with the installed package to trace a synthetic disclosure across its public cutoff.

Run `python tools/check_plan.py` to validate the queue and identify the next eligible implementation task. Read the [progress log](docs/PROGRESS.md) before resuming. The planner runs locally and only reads project files. It does not start an agent, schedule work or change GitHub.

Run the synthetic tests before proposing changes. Include original minimal fixtures, units, opening balances, dates and expected failure behavior. Keep all real data, contacts, credentials, databases and generated reports outside commits. [Reuse decisions](docs/REUSE.md) explain the upstream candidates. [Milestones](docs/SPRINT.md) and [execution boundaries](docs/AUTOMATION.md) describe what was validated locally. The earlier notebook and Spark scripts remain historical material and are unnecessary for the package.

The repository [license](LICENSE) remains unchanged. Data providers and reference works have separate terms.

**Research only.** Estimates depend on uncertain forecasts, accounting judgments and discount rates. This software provides no investment advice or trading recommendation. Verify source statements, claim rights and assumptions before relying on a result.

## Two-date comparison

After installation, run `valuation compare --offline --config examples/periodic.json --out private/comparison` from the checkout. Open `comparison.html` and `comparison.json` in that output folder. The [synthetic watchlist](examples/periodic.json) compares eight issuers across two dates. It shows quote and filing changes, the residual grid, cash-flow differences, review thresholds and withheld results. Match the comparison ID in both files before using them. This is an offline research example. See the [financial assumptions](docs/METHODOLOGY.md#periodic-example-m5).
