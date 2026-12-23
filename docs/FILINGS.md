# Filing and quote inputs

The default demo has no external data dependency. The separate `refresh` command accepts an issuer list in TOML. Paths are relative to the process working directory. The [example settings](../examples/settings.toml) identify public issuers to exercise the scope checks. They do not supply a reviewed forecast or a personal portfolio.

## Supply a local snapshot

Copy `examples/settings.toml` into a private directory. For each configured issuer, save its original [submissions](https://data.sec.gov/submissions/CIK0000909832.json) and [Company Facts](https://data.sec.gov/api/xbrl/companyfacts/CIK0000909832.json) responses as `private/imports/<ten-digit-CIK>-submissions.json` and `private/imports/<ten-digit-CIK>-facts.json`. Use separate directories for different vintages. Keep the provider's original bytes. An existing cache can supply a missing submissions file if its mapping version matches.

Use the header in [quotes-template.csv](../examples/quotes-template.csv) for `private/prices.csv`. Supply security, ISO session date, positive unadjusted USD close, currency `USD`, provider name and basis `raw`. Match the common share class and split basis manually. Only the latest eligible row per symbol is used. Duplicate latest observations fail. A missing quote can still allow an accounting report. The program cannot detect a provider mislabeling a total return series as raw.

```powershell
$v = ".\.venv\Scripts\valuation.exe"
& $v refresh --offline --config private/settings.toml --out private/filings
& $v explain COST --out private/filings
& $v refresh --offline --config private/settings.toml --out private/filings --as-of 2026-10-07
```

These commands require your own inputs. No financial data comes with this guide. For online acquisition, review the [SEC API documentation](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) and [fair access guidance](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data). Set `SEC_USER_AGENT` only in the current process with an organization or application name and a valid contact email. Omit `--offline` only for an intentional request. The direct client waits half a second per attempt and retries HTTP 429 and 503 up to three attempts in total. Use a single process. A top-level `force = true` bypasses the network metadata shortcut.

## Evidence gates

1. The current mapping `gaap-2` in `valuation/edgar.py` selects recent 10-K, 10-Q, 8-K and amendment metadata. Match CIK, accession, form, filing date and expected units. Retain tags, periods, fiscal labels and source URLs. US GAAP totals do not establish extension, dimensional or class-level completeness.
2. Wait through both the filed day and the UTC acceptance day if known. The next calendar day sets eligibility. A close must also be a supported US session. This intentionally forgoes same-day use. `sessions.py` has a finite holiday table and no intraday model.
3. Filter availability before selecting an annual or interim observation. Distinguish end-date balances from flows. A year uses 364, 365, 366 or 371 inclusive days. Quarter and longer year-to-date windows use duration ranges. Match the comparative dates and duration before subtracting income. A conflicting context needs review. A later amendment can change a later screen. Event and amendment warnings can prevent forecast generation.
4. Check assets less liabilities against common book and inspect preferred and noncontrolling claims. The general path checks other-claim tags when present. Absence alone cannot prove zero. Use `net_is_common` only after reviewing common attribution. Closing shares determine book per share. Basic and diluted averages reconcile EPS and are not substitutes for ending shares.
5. The general annual reference needs a reporting increment in dollars, four reconciled consecutive years, `stable = true`, the exact `reviewed_through` accession and three signed equity bridges. Changes above 5% in share count, ROE dispersion above ten percentage points or ROE above 50% require review. A qualifying median ROE gives an illustrative annual amount. The reference alone does not authorize a price comparison.
6. Historical comparison additionally needs the reviewed annual and first-quarter statements, exact event set, dates, ordinary dividend, claim and normalization choices. `valuation/research.py` checks totals, EPS, equity movements, comprehensive income, and comparable periods. The study estimate allows up to 45 elapsed days. The optional private checks expect the specific two studies and bank exclusion in their original order. See [methodology](METHODOLOGY.md).

## Delayed and legacy evidence

An empty 10-K/A or 10-Q/A remains pending. The client requests Company Facts on the next ordinary online refresh even with unchanged submission metadata. After three empty online observations in total the amendment becomes unresolved. This state survives a restart. A deliberate forced refresh or a new filing can supply the missing facts. Check amendment scope manually. Earlier eligible periods remain available at their own cutoff.

The local cache records selection changes independently of stored payloads. An older database may lack an observed order. Such cache-only results carry a warning until a full observation establishes the selected version. Keep a private backup before upgrading. [ADR 001](ADR-001.md) explains the limits.

## Interpretation

`watchlist-diff.json` is produced when statement references are configured. Its rows include derived checks and overlapping observations. Count by accession and economic field when distinguishing unique evidence. A load failure and an economically ineligible issuer are different states. Inspect the run status and warnings even after a zero exit code. A failed filing or study check can return exit code 2 with a report.

The daily cutoff rule cannot recover every original data vintage. Recent submissions omit older history, mappings and quote labels can change, and the reader selects the latest locally stored version per accession. Preserve raw inputs privately alongside policy, source version and exports for independent replay.
