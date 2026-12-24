# Independent review of the first two-date decision

24 December 2026 · [Reviewed SHA](https://github.com/prashsub/AccountingForValuation/commit/10310c96ec60e31b1dff65dc5e6b291a6b50985e) · [Reproducible checks](acceptance_cases.py) · [Next work](../../../ACCEPTANCE.md#m14-transfer-beyond-microsoft)

**Disposition.** The two Microsoft estimates reproduce under the stated experimental assumptions. Keep them opt-in. M11-08 remains open for independent verification of the original restricted inputs, claim evidence, permissions and frozen replay. Do not promote the demonstration policy. The original M9B-04 operating prerequisites are unresolved. Keep PG sealed and preserve the [88d59d4 freeze](../../BENCHMARK.md#frozen-development-run).

## Arithmetic and scope

I reviewed the nine commits after 452ae82. The application passed 392 tests from source and 392 in an isolated interpreter with the newly built wheel. The planner passed 18 tests. All 33 previous independent cases and eight additional cases passed against source and the installed package. Use the [archive command](../../../ACCEPTANCE.md#m11-intrinsic-value-and-entry-price). The new cases reconstruct statement amounts from public sources in millions. They do not create an eligible feed.

A separate geometric dividend calculation reproduced all six estimates and 54 sensitivities per date within USD 0.000000000001 per share. It uses the same economic assumptions and financing schedule. It checks mathematical consistency. Business forecasts still require independent support. I separately checked the first interest accrual, full principal redemption and amortization totals. Market data are excluded from this archive. The exact unrounded ceiling, its whole-cent floor, the next cent, quote suppression, investment reversal and participating allocation were tested as arithmetic controls. Private Windows files, vendor rights, private report replay and browser tests were unavailable to this reviewer.

### What changed in the valuation

| USD per common share, holding the base business path fixed | Dec 19, 2025 | Dec 18, 2026 |
|---|---:|---:|
| Opening book at estimated decision date | 51.72 | 67.08 |
| Discounted residuals in the five explicit years | 40.92 | 50.18 |
| Expiry including any subsequent financing runoff | 92.64 | 117.17 |
| Fade over five years | 106.49 | 133.52 |
| Flat residual indefinitely | 176.09 | 215.60 |
| Highest tested sensitivity across the full grid | 294.44 | 344.51 |

The earlier December 2025 base was 175.94. Under revised share treatment with a flat terminal residual it is 176.09. Changing only the continuation rule reduces that result by 69.60. The earlier September 2026 estimate has a different anchor. Comparing it directly with December would conflate timing, financing and forecast policy. Reinstating reported earnings in the 2026 experiment and recomputing the associated caps gives a base of 139.72. Reversing the election restores 133.52.

The central fade pays 80%, 60%, 40%, 20% and then zero of the last explicit business residual. The core holds terminal book constant, pays out its normal charge and the remaining residual, and accounts separately for financing runoff. Earnings do not go to zero. A ten-year total horizon for the competitive advantage remains a judgment. The midpoint return on incremental reinvestment is a modeling choice. The model also assumes a steady issuance volume, a replacement cost that scales with income, and a reserve held against the financing through maturity. Withholding is separate from program purchases. The benchmark yield used as a reset and reinvestment proxy is not observed future SOFR. Neither the financing use, grant utilization nor tail duration is established by a successful roll.

The current [inverse](../../../valuation/challenge.py) spans only expiry to 100% survival of a constant residual. A price above that interval cannot be explained by extending the life of the same flat residual. A growing residual, stronger reinvestment economics or a different hurdle poses a different question. For an optional diagnostic hold the explicit base path and financing fixed. Let E be expiry, F flat persistence, r the hurdle and P a matched price. Then K = r(F − E) is the discounted last business residual per share. Under a perpetually growing residual from year six, P = E + K(1+g)/(r−g). Require a unique admissible g below r and check the original price. This algebra provides no evidence that reinvestment or margins can sustain g. Challenge it against an explicit feasible path and keep it out of forward value. See the [CFA Institute residual income overview](https://www.cfainstitute.org/insights/professional-learning/refresher-readings/2026/residual-income-valuation).

### Public control sources

- [FY2025](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) and [FY2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) equity, employee award and repurchase disclosures. Distinguish reported share counts from weighted counts.
- [September 2025](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm) and [September 2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm) cover shares, equity, interim income, taxes and adjusted subtotals. See [prior review](../95a5563/README.md).
- [Final pricing](https://www.sec.gov/Archives/edgar/data/789019/000119312526439794/d799291dfwp.htm), [prospectus supplement](https://www.sec.gov/Archives/edgar/data/789019/000119312526442618/d150456d424b2.htm) and [issued terms](../4c63284/README.md#the-2026-events). Public arithmetic cannot establish private custody.
- [TXN](https://www.sec.gov/Archives/edgar/data/97476/000009747626000059/txn-20251231.htm) basic allocation. Participating awards prevent equating the basic common numerator and parent income. Retain that refusal.

## What the provider trial establishes

I joined the [47 published field counts](../../BENCHMARK.md#field-reuse) to the exact [reader](https://github.com/prashsub/AccountingForValuation/blob/10310c96ec60e31b1dff65dc5e6b291a6b50985e/valuation/statement_comparison.py) candidate set. For this reader, eligible keys are FIELDS intersected with TAGS and LABELS, excluding BROAD. Across 18 development dates the counts reconcile.

| Generic reader scope | Slots | Standardized | Filing fallback | Missing |
|---|---:|---:|---:|---:|
| 32 candidate keys | 576 | 367 | 22 | 187 |
| 15 outside this mapping | 270 | 0 | 152 | 118 |
| All keys | 846 | 367 | 174 | 305 |

The reader matched 367 of 389 observed values in its supported set. That is 94.3% conditional on an accepted observation being available, 63.7% of the 576 candidate slots, and 43.4% of all 846 slots. None is a valuation success rate. The 15 excluded fields include opening and closing parent book, share movements, OCI, dividends, lease and split information. Some exclusions deliberately prevent scope errors. Do not enable broad mappings indiscriminately.

In `compare`, the combined route first builds the full original snapshot. An upstream-only value without a matching original is rejected. This is useful for validation but demonstrates no avoided parsing. The [historical common path](../../../valuation/common_metrics.py) also starts from independent original evidence. Alternative statement layouts inflate the raw gap count. The actionable question is which missing input independently blocks the next output. Five development pairs currently stop before the accepted basic numerator and denominator. CAT and CVX already reach annual common earnings. The next test should move beyond those earnings on a second company with no special investment requirement.

## Operating decision

Do not infer settlement from a small declaration-versus-cash difference, allocate recognized lease interest from cash paid, treat a restricted investment as freely distributable, or ignore competing claims. The [remaining evidence](../../BENCHMARK.md#operating-eligibility-after-the-freeze) is unchanged. Keep bounds separate from supported point estimates. The next independent work can use another operating issuer if it actually satisfies the original checks. Never add the equity result to the operating count. No new acquisition or release follows.
