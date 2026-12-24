# Independent review of the first M11 sprint

24 December 2026 · [Reviewed commit](https://github.com/prashsub/AccountingForValuation/commit/95a5563b596ae70ba58e74bb721404a73fd87184) · [Eight commits](https://github.com/prashsub/AccountingForValuation/compare/8c222db8374d8abcd35fc59e701ac7dbd3ad716c...95a5563b596ae70ba58e74bb721404a73fd87184) · [Issue 3](https://github.com/prashsub/AccountingForValuation/issues/3)

**Decision.** Retain the diagnostic results. Prioritize a verifiable opening common book. Permit the [scoped evidence method](../../ADR-009.md) for opt-in implementation. No company has been certified by this review. Keep both December intrinsic values withheld and both screens at insufficient evidence. M11-08 and the original operating gate stay open.

## Why adding more tags would stall

| Code at the reviewed revision | Consequence |
|---|---|
| `valuation/ownership.py`, `reconcile` and `lines` | Always emit an unresolved set and withhold common book. Even a future complete evidence package cannot succeed through this interface. Preserve this parent diagnostic for legacy replay. |
| `valuation/quality.py`, `interim_bridge` | Exports support a parent flow. Common and adjusted trailing fields are unconditionally empty. Annual MD&A parsing addresses only one period. Primary interim roles need their own verification. |
| `valuation/earnings.py`, `research` | Calls the purchase rule with only a margin. Withholding is correct. Eligible scenarios and quotes do not yet reach the rule. |
| `valuation/earnings.py`, `rates` and `repeat` | Decimal normalization after duplicate validation can merge scenarios. Division also inherits caller precision. This is a reproducible library defect. There is no evidence the reported CLI figures were affected. |

No additional broad dictionary trial is warranted by the [reported comparison](../../BENCHMARK.md#five-mapping-candidates). The next unit of progress is a real filing whose class, period, source column and economic use can be verified and replayed.

## Primary-source checks

Numbers below are USD millions, except shares in millions. They are independent expectations for review only. No runtime constants, ingestible fixtures, rights certificates or new acquisition permissions. Use only the original vintage available by each cutoff.

- [FY2025 10-K](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) and [FY2026 10-K](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) · Item 8 balance sheet, stockholders' equity and EPS note. Item 7 in FY2026 supplies the annual adjustment. The respective exhibit indexes point to 4.26 and 4.24, both incorporating the [2024 description of securities](https://www.sec.gov/Archives/edgar/data/789019/000095017024087843/msft-ex4_26.htm).
- [September 2025 10-Q](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm) and [September 2026 10-Q](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm) · Part I Item 1, balance sheet, cash flows, equity and Note 2. Item 2, non-GAAP reconciliation of net income, including comparative columns. Check that the original comparative agrees before use.

### Common ownership

| June | Common stock and paid-in capital | Retained earnings | AOCI | Parent total | End shares |
|---|---:|---:|---:|---:|---:|
| 2024 opening comparative | 100,923 | 173,144 | −5,590 | 268,477 | 7,434 |
| 2025 | 109,095 | 237,731 | −3,347 | 343,479 | 7,434 |
| 2026 | 117,406 | 328,265 | −3,284 | 442,387 | 7,427 |

These independently tie to the presented equity. The incorporated description authorizes 100 million preferred shares and conditions common rights on outstanding preferences. It cannot establish the amount outstanding at a later date. The filing's investment holdings are a different question. Verify the applicable exhibit version, incorporation and any subsequent changes. An old generic class link alone is inadequate.

Annual common numerators of 101,832 and 133,749 accompany weighted basic shares of 7,433 and 7,429 and incremental dilutive awards of 32 and 24. Equality with parent income in a particular period does not allocate future cash or establish an undiluted perpetual claim. Retain the [TXN control](../../BENCHMARK.md#common-claim-evidence). Its 24 and 28 allocations belong in basic earnings and cannot be deducted again from the gross roll. A zero reported preferred balance leaves the participating award analysis open.

### Quarterly roles and recurrence

| Decision | Annual common | September common | Prior September common | Trailing control |
|---|---:|---:|---:|---:|
| 2025-12-19 | 101,832 | 27,747 | 24,667 | 104,912 |
| 2026-12-18 | 133,749 | 36,629 | 27,747 | 142,631 |

Both quarterly EPS notes present the common numerator for both columns. September weighted basic shares were 7,433 and 7,426 in the two current columns. Keep each period's stock, average, basic and diluted roles distinct.

The later investment sensitivity can be checked two ways.

1. Apply the signed after-tax changes. The annual gain removal is −4,963. The current quarter gain removal is −207. Subtract the prior quarter's +3,086 loss addback when that quarter leaves the window. The combined change is −8,256. Thus 142,631 − 8,256 = **134,375**.
2. Reconcile each issuer-adjusted subtotal first. Then 128,786 + 36,422 − 30,833 = **134,375**.

This is an analyst sensitivity constructed from issuer reconciliations. It is neither management guidance nor a sustainable earnings estimate. Assess persistence, capital tied up in the investment, related obligations and taxes consistently before forecasting. Avoid counting the same investment income and asset twice. Do not backfill FY2025 from the later annual comparative.

### A separate bridge through the valuation date

The June books are already stale by December. The same two quarterly filings provide a useful independent control on the next step.

| September | June parent | Net change in common capital | Change in retained earnings | OCI | September parent |
|---|---:|---:|---:|---:|---:|
| 2025 | 343,479 | 689 − 1,801 + 2,983 − 2 | 27,747 − 6,764 − 3,841 | +586 | **363,076** |
| 2026 | 442,387 | 598 − 1,566 + 3,134 − 1 | 36,629 − 7,277 − 2,822 | −573 | **470,509** |

Cash paid of 6,169 and 6,757 would break these rolls if substituted for equity declarations. The controls establish neither a payable settlement nor December entitlement. Document subsequent known events, price basis, distribution status, time value and any supported stub forecast through each decision date. Never use the subsequently published December quarter. A September result must retain its true anchor when a later bridge is unsupported.

## Verification and handoff

I verified the public source revision, 362 application tests, 17 planner tests and 21 earlier archived checks. Private input replay, the installed wheel and browser results remain implementation reports. The [nine new checks](acceptance_cases.py) give seven passes on public arithmetic and two reproducible failures on the reviewed code. Run `python -m pytest -q --import-mode=importlib docs/reviews/*/acceptance_cases.py` with the archive paths expanded by the shell or enumerate them in PowerShell.

- With one digit of caller precision, 8%, 10%, 12% become 8%, 10%, 10%. At nine digits the FY2026 repeat calculation differs from its ordinary stored value. Isolate the arithmetic, preserve existing normal results, reject unsupported rates before rounding and never modify global settings. Prove all archived checks pass without editing them.
- Inventory permitted local evidence first. For each gap distinguish missing source, unsupported parser, unresolved accounting and missing forecast. Report the exact accession, role and smallest next action. The public cross-check above cannot substitute for a locally pinned source. No contact reuse or fresh financial downloads.
- Keep restricted assets and associated obligations, distribution settlement, lease expense location and operating tax treatment in their existing diagnostic lane. If one affects the equity forecast, resolve its effect there too. Preserve Costco, TXN, historical replay and PG. No purchase result from capitalization, inverse arithmetic or parent totals.

See the [queue](../../../BACKLOG.md) and [checks](../../../ACCEPTANCE.md#m11-intrinsic-value-and-entry-price). No broad rollout or release decision follows from this review.
