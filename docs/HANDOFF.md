# Reviewer handoff · AccountingForValuation

This document preserves the earlier implementation baseline. See the [roadmap handoff](ROADMAP-HANDOFF.md) for current results, review ranges and outstanding decisions.

**Review target** · `codex/penman-v2` · Python package `accounting-for-valuation` 0.1.1.dev1 · [Architecture](IMPLEMENTATION.md) · [Equations](METHODOLOGY.md) · [Test map](STATUS.md) · [Reuse decisions](REUSE.md)

The objective is to explain what a share price assumes, which observations support an earnings forecast and how a changed judgment affects value. This branch gives the reviewer a small working application to examine before selecting broader architecture. The main review question is whether the evidence and assumption boundaries can support a second provider and model without duplicating the decision history.

## Reproduce the public implementation

Use a fresh checkout on the feature branch, Python 3.11 or newer and PowerShell. Start at the repository root. Installation needs access to the declared dependencies through pip or a populated local wheelhouse. Everything after installation below runs offline. No SEC identity, market feed, book, cloud service or private configuration is required. Do not use Python optimization during testing.

```powershell
python -m venv .venv
$py = ".\.venv\Scripts\python.exe"
$v = ".\.venv\Scripts\valuation.exe"
& $py -m pip install ".[test]"
& $py -m pip check
& $py -I -c "from valuation import cli; print(cli.__file__)"
& $py -I -m pytest -q -ra tests --import-mode=importlib
& $v demo
& $v explain DEMO
& $v scan --offline --as-of 2025-12-30 --out private/earlier
```

The import should point inside the virtual environment. Open `private/demo/watchlist.html` and compare the DEMO card with `private/demo/watchlist.json`. Two $5 residuals at a 10% hurdle give $150 with flat continuation and $108.68 with expiry. At a synthetic $125 close, the annual residual growth implied by price is −12.22%. Separately, the flat-growth implied return is 11.87%. PAR lacks an identifiable growth rate. BANK requires different economics. The earlier cutoff excludes the later synthetic anchor.

Now use an unused output path for the append-only review. These examples are repository files. The command line does not fetch them from a provider.

```powershell
$out = "private/reviewer"
$scan = @("scan","--offline","--watchlist","examples/review.csv","--out",$out)
& $v @scan --decisions examples/initial.json
& $v @scan --decisions examples/initial.json --prices examples/moved.csv
& $v @scan --decisions examples/exclude.json --prices examples/moved.csv
$id = (Get-Content -Raw "$out/assessments/latest").Trim()
& $v @scan --decisions examples/reverse.json
& $v replay $id --out $out
```

| Observation | Close | Year-two earnings | Flat value | Price less value |
|---|---:|---:|---:|---:|
| Reported | 125 | 16 | 150 | −25 |
| Price only | 155 | 16 | 150 | 5 |
| Exclude gain | 155 | 14 | 131.818182 | 23.181818 |
| Undo and restore close | 125 | 16 | 150 | −25 |

The original and final economic input IDs match. Run IDs differ because the decision history differs. Inspect `review.json` for the final state and `stored-<id>.html` for the earlier adjustment. Quote precedes earnings in the displayed comparison. JSON includes reverse order, standalone effects, interaction, display rounding and residual. The interaction is part of the ordered total. Changing the quote alone leaves the forward projection intact. See [the full contract](REVIEW.md).

## What was built and why

1. The original notebook and Spark experiments remain outside the application. The Python prototype introduced annual residual earnings, a matched distribution identity, reverse valuation, operating helpers and a local scanner.
2. Subsequent work added filing and evidence controls, a separate return solver, eligibility checks, guarded terminal policies, quote-independent forecasts and dated historical cases. A raw USD CSV keeps price acquisition separate from accounting. HTML and JSON render locally.
3. A [reuse evaluation](REUSE.md) favored keeping the direct SEC reader and DuckDB. Filing contexts are an optional adapter candidate. None of the evaluated external valuation frameworks was integrated. Keep source identity, claim selection, eligibility and scenario accounting under project control.
4. The review sprint added an optional synthetic decision ledger with frozen source text, a historical earnings bridge with linked counterfactual reversals, finite persistence sensitivity, independent Decimal checks and ordered attribution. It also fixed a source-only package version lookup issue. The review and legacy run stores intentionally remain separate for compatibility.

5. The evidence repair separates filing payloads from ordered selections, preflights ordinary assessment cutoffs across all aliases, binds decisions to their original economic source and limits delayed amendment checks. Review [ADR 001](ADR-001.md) before reusing old caches. The earlier ledger remains readable. Recomputing an earlier snapshot still requires its compatible package.

### Inspect these files first

| Order | Files | Question to answer |
|---|---|---|
| 1 | [model.py](../valuation/model.py), [returns.py](../valuation/returns.py), [test_review.py](../tests/test_review.py) | Are timing, identifiability and numerical boundaries defensible? |
| 2 | [edgar.py](../valuation/edgar.py), [sec.py](../valuation/sec.py), [interim.py](../valuation/interim.py) | Where can unit, period, issuer, vintage or claim identity be lost? |
| 3 | [research.py](../valuation/research.py), [bridge.py](../valuation/bridge.py), [test_bridge.py](../tests/test_bridge.py) | Can another analyst reproduce an exclusion and distinguish accounting from forecasting? |
| 4 | [decisions.py](../valuation/decisions.py), [review.py](../valuation/review.py), [attribution.py](../valuation/attribution.py), [test_decisions.py](../tests/test_decisions.py) | Which adjustments and comparisons could become general contracts? |
| 5 | [cli.py](../valuation/cli.py), [history.py](../valuation/history.py), [screen.py](../valuation/screen.py), [report.py](../valuation/report.py) | Can storage, assessment rules and rendering be separated without changing economic results? |

## Verification and evidence boundary

The historical baseline of 52 tests is intact. The decision suite adds 37 and the bridge suite seven. The subsequent review contributed five independent tests and eleven additional boundary cases. **112 passed, zero failed, zero skipped** on Windows with Python 3.12.16, pytest 9.2.0, DuckDB 2.0.1 and tzdata 2026.6. The public suite uses synthetic records, including an amendment introduced after the initial cutoff, a stale prior-year fact, supported zero versus missing evidence, unsupported quotes, reversals, duplicate decisions, damaged snapshots and numerical edge cases. Installation and external import checks use the built distribution. No operating-system matrix has been established.

The following are separate local observations from retained study inputs. They cannot be independently reconstructed from this repository alone.

| Private check | Outcome |
|---|---|
| COST, December 17, 2026 | Original normalized and reported cases reproduced. The special distribution had already reduced book before the ex-dividend close. No second deduction. Tax benefit, refunds and interest assumptions were isolated. |
| MSFT, October 29, 2026 | Both cases reproduced. Management adjustments use annual plus current quarter less the prior comparative quarter. The equity statement and dividend note differ by $2 million. The equity movement governs reconciliation and the difference remains open. |
| JPM | Withheld from the operating-company model. Deposit funding, credit losses and regulatory capital need a banking method. |
| Cross-checks | 48 comparison rows across four statements had zero discrepancies. These include derived rows. Repeated imports retained 239 filing records, two forecasts and three assessments. Both unrounded growth and flat-return solutions repriced to within one cent per share. |

An independent standard-library Decimal audit reconstructed annual flows, the two-year identity, inverse solutions and finite fade from exported inputs. It tests arithmetic against the same underlying evidence, so source interpretation still needs review. Repeated cutoff checks excluded later filings. Both price-only and missing-price trials preserved forecasts. These controls do not establish complete point-in-time coverage across every restatement or ticker.

## Readiness for the next architecture

| Goal | Current evidence | Gap or review decision |
|---|---|---|
| Interchangeable providers | Direct SEC reader and offline import share extraction | `sec.py` expects SEC-shaped dictionaries. Define a minimal observation boundary and compare one alternate adapter. |
| Canonical normalized statements | Native units, fields, provenance and period gates | No complete schema for dimensions, scope, currency, classification and competing claims |
| Immutable observations | Versioned filing bodies and frozen synthetic files | Ordinary runs omit raw file snapshots. The selection journal starts at first observation under this version. Earlier selection order and raw inputs cannot be reconstructed from unique payloads alone. |
| Reversible adjustments | Synthetic supersession and two configured historical bridges | Separate semantics, no general multi-claim or journal-level ledger |
| Versioned financial snapshots | DuckDB runs and hash-checked review manifests | No shared identity, schema migration path, full dependency capture or authentication |
| Interchangeable engines | Pure valuation functions | CLI, grid, cache, inversions and report all assume the same projection structure |
| Shared economic assumptions | Annual pairs and a forecast dictionary | No capital, tax, reinvestment and dilution contract bridging enterprise and equity cases |
| Model reconciliation | Residual versus distributions, operating versus matched cash flows | No independent second forecast model or real-company cross-model attribution |
| Historical attribution | Synthetic ordered counterfactuals and matched historical decomposition | Cannot generally separate filing revisions, share changes and simultaneous assumptions. Preserve unexplained effects. |
| Independent assessment policy | Configurable grid, hurdle and cushion | Eligibility and inference remain coupled in `screen.py`. A valid forward value can coexist with unavailable inference. |
| Local DuckDB | Tested single-process storage | SQL and JSON serialization are coupled to orchestration. Assessment pointers move together, but filing imports and filesystem output have separate commit boundaries. |
| Databricks Free Edition | No runtime support in the package | Establish a justified workload, dependency, private data and cost boundary before any trial. |
| Declarative Automation Bundles | No bundle or deployment | Defer until an execution target and explicit operational approval exist. |
| Delta and Unity Catalog | No adapters | Define snapshot identity, write semantics, access control, lineage and parity tests first. |
| Third-party contributions | Source install, synthetic fixtures, modular tests | Add small public interface contracts, compatibility matrix and contributor guidance before broad extensions. |
| Permissive reuse | Separate dependency review and original fixtures | Existing GPL license retained. Any separate grant requires provenance and appropriate permission. |

## Limitations and review priorities

- **Accounting.** Resolve the dividend disclosure difference without plugging it. Review closing shares versus diluted claims, stock compensation, noncontrolling interests, leverage, ordinary payout rights, and treatment of one-time investment effects. A missing other-claim tag in the general path is not evidence of zero.
- **Mathematics.** Smooth stub accrual, fixed shares, fixed payouts, the two-year persistence proxy and a terminal growth spread near zero are material sensitivities. The flat valuation can conceal opening-book errors. A limited scenario range is not a probability interval. Neither hurdle nor growth is a recommendation.
- **Software.** The 2025–2027 calendar is finite. Ordinary historical recalculation uses the supplied current configuration. Same-accession fact corrections can halt processing. The synthetic replay checks its immediate predecessor, not every ancestor. A crash can leave a stale writer lock. Report and pointer updates are separate file operations. No broad restatement, security-master or multi-user guarantees.
- **Decisions requested.** Review observation identity and effective versus retrieval time first. Decide whether synthetic and historical adjustments should share a ledger, when a policy change creates a new assessment, and what equivalence a second engine must demonstrate.
- **Recommended sequence.** Define a small conformance suite for source selection and claim evidence. Reconcile historical changes against those fixtures. Then test one real inline filing bundle against an optional reader and independently reproduce the upstream amendment case. Review forecast and policy boundaries before any provider, cloud or licensing expansion.

Excluded from this branch's changes are credentials, personal contacts, private watchlists, vendor quotes, SEC caches, databases, original company reports, reader content, evaluation archives, upstream checkouts, unpublished drafts, development environments and inactive workflow sketches. These are unnecessary to run the public suite or have separate privacy and redistribution constraints. No workflow, deployment, package release or licensing change is part of the handoff.
