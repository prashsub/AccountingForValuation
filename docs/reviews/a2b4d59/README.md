# Independent roadmap review · a2b4d59

**Decision on 2026-12-23 — changes requested before M1-05 clearance.** Keep the opt-in architecture and the completed implementation history. Retain the existing financial defaults. The first two cases below block acceptance of the new accounting and selection contracts. The later cases are early findings for downstream gates.

[Reviewed implementation](https://github.com/prashsub/AccountingForValuation/tree/a2b4d599446cdc0a3a5e0e80d1f6ab2e62ebec00) · [17 commits since the framework](https://github.com/prashsub/AccountingForValuation/compare/c535ae7db87e8b54ee427b9242468d0fef742971...a2b4d599446cdc0a3a5e0e80d1f6ab2e62ebec00) · [Original handoff](../../ROADMAP-HANDOFF.md) · [Live queue](../../../BACKLOG.md)

## How to reproduce

Install the reviewed wheel and test extra. From the checkout root run the [independent cases](acceptance_cases.py) explicitly.

```shell
python -I -m pytest -q --tb=short docs/reviews/a2b4d59/acceptance_cases.py
```

The baseline has five failures and two passing controls. The file is outside default collection. Add focused maintained tests alongside each implementation change. Preserve this archive, keep existing tests passing and rerun the seven checks. Report any remaining baseline failures by name while the sprint is in progress.

## M1-05 · Evidence trace

With the Q2 fixture, both dates give 500 − 260 − 20 − 30 = 190 common equity. The closing roll starts from 160 − 10 and adds 50 + 1 + 2 − 5 − 7 − 1. Ending shares are 50 × 2 + 2 − 7 = 95. Book per ending share equals 2. Basic 97 and diluted 101 have separate uses. Q2 income is 50 − 24 = 26.

| Evidence cut | Prior YTD | Trailing income |
|---|---:|---:|
| Public on November 2, 2024 | 40 | 110 |
| Public on November 3 after A2 | 45 | 105 |
| November 3 cutoff, observed through November 6 UTC | 40 | 110 |
| Same cutoff, observed at November 7 00:00 UTC | 45 | 105 |
| November 3, frozen original references | 40 | 110 |

The supported weekly and calendar examples pass. Restrict claims to reviewed single-class, consolidated USD inputs. Preserve explicit competing claims, unknown dimensions, matched YTD periods, fiscal week differences and the existing bank exclusion. No authority to infer these classifications from Company Facts alone. These controls demonstrate selection over supplied facts. They do not prove that a live filing automatically maps to the required evidence.

### M1-06 · High · Reconciliation depends on the caller's Decimal precision

[claims.py](../../../valuation/claims.py) and [snapshot.py](../../../valuation/snapshot.py) use ambient Decimal arithmetic for equalities. Scale the monetary fixture to millions and set assets to 500,000,001 with liabilities 260,000,000 and total equity 240,000,000. Precision 28 withholds the snapshot. At precision 8 the same one-dollar imbalance disappears and trailing income of 110,000,000 is published. The use of a lower caller precision is deliberate. The original demonstration remains correct under the default context.

Use exact arithmetic for finite reported inputs, or preflight supported bounds and use a private, sufficiently precise context with inexact-operation detection. Keep division and display rounding separate. Test valid and invalid assets, share multiplication, opening-to-closing rolls and cumulative flows under multiple caller precisions. Reject unsupported magnitudes explicitly and leave the caller's context intact.

### M1-07 · Medium · Filtering and ordering disagree on availability

[selection.py](../../../valuation/selection.py) filters on the later of provider availability and the conservative filing rule. It then ranks different filings by the provider date alone. A filed February 2 with availability February 3 gives 100. B filed February 3 with same-day provider availability gives 90. The selector correctly withholds B until February 4, then returns an ambiguous tie. Under the specified conservative rule B has a distinct later effective date.

Use one effective date for eligibility and priority. Keep genuinely tied conflicting filings ambiguous. Preserve separate local observation and frozen ID constraints. Include UTC day rollover and a provider embargo later than the filing rule. Current built-in fixtures generally supply already-normalized dates. This affects the adapter contract.

## Downstream findings

### M2-05 · High · Year-one event applied to year two

[comparison.py](../../../valuation/comparison.py) applies all events to E2. Set the late fixture increment to zero so E1 and E2 both equal 15. Set D1 to remove one dollar from E1. The before-value check now succeeds and the value falls from 129.521215 to 121.191876, an erroneous 8.329339 per share change. Under the flat two-year convention, changing only E1 leaves (E2 / r + d1) / (1 + r) unchanged.

Reject unsupported fields explicitly in this narrow example or route the event to its declared year. Cover identical and different opening earnings, mixed fields, supersession and undo. Preserve the original E2 example and attribution. The unchanged fixture still yields a premium change of 50.870983.

### M5-04 · High · A malformed provider label aborts the watchlist

A numeric quote provider reaches `.strip()` in [screen.py](../../../valuation/screen.py) and raises AttributeError outside [watchlist.py](../../../valuation/watchlist.py) handling. Validate the quote schema before using string operations. Withhold the offending issuer with a bounded reason and finish other issuers. Avoid broad exception swallowing. Test the invalid issuer first and last.

### M5-05 · Medium · Invalid initial evidence binds a filing key

In [watchlist.py](../../../valuation/watchlist.py) a zero-share first response installs a binding before rejection. A subsequent valid response under that filing ID is then treated as a conflicting revision. Proposed policy for the staged adapter — retain rejected attempts for diagnosis, but establish authoritative bindings only after structural and economic evidence validation. Valid evidence must remain bound even if the quote is unavailable. Preserve conflict quarantine for subsequent changes to previously accepted evidence. This policy is about rejected input, not silent replacement of valid facts.

## Other checks and limits

- Linux verified 182 application tests and 12 planner tests. The installed wheel passed 182 outside the checkout and the 16 focused historical cases also passed. Ruff and pip check passed. The empty-directory demo worked. Setuptools warned about package discovery for `valuation.examples`. The built wheel contained both expected demo CSVs. Resolve the warning before release.
- The matched example yields enterprise value 1750 / 11, common 1750 / 11 − 31, and a 1.053719 per diluted share difference when the cash terminal return rises one percentage point. These examples pass. Financial default approval awaits the ordered gates.
- Local staged output exactly matched comparison JSON. Both dates had eight issuers, the second had five withheld cases, HOLD had a quote change of 30 and no value change. Report IDs matched HTML. This is local execution only.
- [Real inline filing trial](provider-trial.md) gives a candidate and independent numeric checks. M3-02 remains blocked pending actual staged evidence. No production provider, cloud deployment, private study, book-wide fidelity, release or licensing decision was validated.
