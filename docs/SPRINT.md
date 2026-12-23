# Implementation milestones

| Stage | Delivered | Verification |
|---|---|---|
| Accounting prototype | Annual equity and operating calculations, explicit forecast periods, reverse growth, separate return inversion, offline CLI and local history | Numerical regression fixtures and matched cash distributions |
| Evidence controls | Accession and unit mapping, interim periods, eligibility, policy boundaries, statement comparisons and dated reporting | Expanded the earlier 32-case suite to 52. Tested growth near the convergence limit, an earlier loss with price equal to book, expiry and independent repricing. |
| Historical studies | Analyst-reviewed operating-company scenarios, earnings normalization and a separate banking exclusion | Offline replay of four statements across two issuers. The independently checked figures depend on restricted inputs. |
| Reuse evaluation | Compared direct filing access and local valuation with existing projects | Retained the small runtime. See [reuse evidence](REUSE.md). |
| Decision review | Synthetic append-only decisions, stored replay, attribution, historical reversible scenarios, separate fade and independent arithmetic | 37 decision tests and seven bridge tests added to the unchanged 52 cases. |
| Public handoff | Source package, example data, tests, support scripts and reviewer documentation | See [current status](STATUS.md) and [handoff](HANDOFF.md). |

The legacy notebook and Spark experiments predate the Python package. They are outside the supported validation path. The repository does not contain private evaluation archives or the historical study datasets.
