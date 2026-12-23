# Contributing

Start with [AGENTS.md](AGENTS.md), [the product question](PRODUCT.md), [the current implementation](docs/IMPLEMENTATION.md) and the [live queue](BACKLOG.md). Use an isolated environment and a fresh output directory for each experiment. The Python distribution requires Python 3.11 or newer, DuckDB 1.2 through the 2.x series and tzdata 2025.1 or newer. Use pytest 8 or later for the public suite. Install with `python -m pip install ".[test]"` or supply a populated local wheelhouse and `--no-index --find-links`. Test without private data.

## A small disclosure reader

From the checkout with the package installed, run the [example](examples/adapter.py).

```console
$ python -I examples/adapter.py
2025-02-04 missing
2025-02-05 selected 1200 USD DEMO-01
```

The source reports consolidated assets of 1.2 thousand and regional assets of 0.4 thousand. The example maps both. The selection request specifies a consolidated total with empty dimensions. Adding the regional amount would count part of the total twice. The filing-day cutoff rejects both. Public availability starts the following day. A local reconstruction before the observed time on February 6 also withholds the result. Try adding the keyword argument `known="2025-02-05T12:00:00Z"` to the selection call in a copy to see the distinction.

1. Implement a function returning `providers.Batch` with immutable observations and explicit rejection reasons. Keep a reference and digest of the original payload, provider, mapping version, accession, filing and observation times, currency and unit. Use Decimal amounts. Preserve dimensions and scope. Use `None` for unknown, an empty tuple for proven absence of dimensions and a numeric zero only with evidence.
2. Keep network clients and storage out of the mapper. Pass supplied candidates to `selection.select`. Bind reviews to claim, period and evidence versions. Avoid inventing a class, share count or reported fact. Repeat the provider contract tests for unsupported units, extensions, segments and amendments.
3. For a new method, state the date, claim and units and reuse a compatible forecast. Keep market quotes out of the forward calculation. Show a matched independent calculation and a deliberate mismatch including the terminal assumption. Preserve valid forward output if inversion fails. New defaults need independent review.
4. Run `python -m pytest -q tests/test_contributor.py tests/test_providers.py`, then the [full acceptance checks](ACCEPTANCE.md). Include the task ID, exact revision, input provenance, observed outcome, financial impact, limitations and how to undo persistent changes.

## Environment and failure reports

| Environment | Evidence |
|---|---|
| Windows, Python 3.12.16, DuckDB 2.0.1, tzdata 2026.6, pytest 9.2.0 | Source and freshly installed wheel, public synthetic suite, command-line replay and staging |
| Linux | Earlier independent M0 verification only. Current roadmap changes require a fresh run. |
| Other Python and OS combinations | Untested for this checkpoint |
| Databricks | Local packaging harness only. No remote parity or availability claim. |

For an ordinary bug include the commit, OS, Python and dependency versions, command, expected and observed results and a minimal invented failing input. Capture the smallest failing assertion before fixing it. State units, economic interpretation, tolerance and the independent control. Check that a clean wheel reproduces the issue. Remove local paths and personal information from error messages.

## Security, rights and privacy

Keep suspected vulnerabilities and exposed data out of public issues, pull requests and attachments. Use GitHub private vulnerability reporting if available under the repository Security tab. Otherwise use an established private channel to the repository owner. If no private channel is available, request a private reporting route without technical details. Include the affected revision, impact and a sanitized local reproduction. Never include credentials or live personal data.

The [existing GPL version 3 license](LICENSE) is unchanged. Contribute only work you have rights to share under the project terms. Record licenses, versions, notices and data permissions for dependencies or imported materials. Review [reuse decisions](docs/REUSE.md) before adding dependencies. Prefer original synthetic inputs. Keep book material, provider archives, API identifiers, databases, generated reports, proprietary data and institutional or personal configuration out of patches and wheels. Inspect staged paths, diffs and wheel members explicitly.
