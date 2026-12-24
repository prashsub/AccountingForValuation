# Local release candidate · 2026-12-23

**Review only** · [f0d2fc6567c817d9e1340dc644806134537e8bc6](https://github.com/prashsub/AccountingForValuation/commit/f0d2fc6567c817d9e1340dc644806134537e8bc6) on `codex/penman-v2`. The closing documentation checkpoint follows this build. The development version remains `0.1.1.dev1`. No public package, tag, release, deployment or owner approval.

| Evidence | Result |
|---|---|
| Candidate artifact | `accounting_for_valuation-0.1.1.dev1-py3-none-any.whl`, 114678 bytes in the private build directory |
| SHA-256 | `79cda77cb45b86bfeaded67fc1a84159c4d4883d80646fa54b12b5a627bb478f` for this archive only. Rebuild timestamps can change the digest. |
| Environment | Windows x64, Python 3.12.16, setuptools 84.2.1, pip 26.3, DuckDB 2.0.1, tzdata 2026.6, pytest 9.2.0 |
| Package | Clean single-branch clone. Offline local wheels. Fresh virtual environment. Isolated import from site-packages, dependency check and CLI from an empty writable directory. Explicit examples namespace resolved the earlier setuptools warning. |
| Public checks | 290 application tests from source and the same 290 installed, no skips or failures. Separate 12 planner tests and 7 + 4 archived review cases. The 16 evidence and boundary cases also ran separately and are included in 290. Ruff passed. |
| Functional checks | Offline equity and annual demos, contributor adapter, earlier cutoff, two inverse repricings, four-step quote and adjustment sequence, replay without pointer advancement, matching HTML and JSON, and the staged comparison twice with the same result ID. |
| Private checks | [Costco](CASE.md#lease-allocation-and-replay) conditional lease endpoints, statement ties, bridges, reversals, 16 preserved file hashes and original replay. [Reading](PROVIDER-TRIAL.md) amendment control withheld the unresolved common claim. [Watchlist](BENCHMARK.md) ten invented pairs passed and all twenty actual comparisons remained withheld. |
| Distribution review | Checked all 13 commits from f975026 exclusive through the candidate, changed paths, staged patches and whitespace. No changes to license, review archives or workflows. Checked tracked paths, new lines and wheel payloads for sensitive files, contact strings and credential patterns. Excluded private sources, prices, notes, generated reports, research databases, environments, reader material and provider caches. |
| Archive inspection | 48 unique members, integrity check passed. Matched 40 Python sources and two original CSVs to Git after newline normalization. Six distribution entries cover metadata, wheel format, entry points, top-level package, record and matching GPL license. No bundled runtime dependency. |

## Reproduce in PowerShell

Use a fresh directory, a local repository with this commit and a populated local wheelhouse with compatible build and test dependencies. Use separate environments to avoid shadowing an older installation. Stop on any failed command. Substitute the two local paths before running.

```powershell
git clone --no-hardlinks --single-branch --branch codex/penman-v2 LOCAL_REPOSITORY review
Set-Location review
git switch --detach f0d2fc6567c817d9e1340dc644806134537e8bc6
$env:PIP_NO_INDEX = "1"
$house = (Resolve-Path WHEELHOUSE).Path
python -m venv ../builder
$build = (Resolve-Path ../builder/Scripts/python.exe).Path
& $build -m pip install --find-links "$house" "setuptools>=68" wheel
& $build -m pip wheel . --no-build-isolation --no-deps --wheel-dir ../artifacts
$wheel = (Get-ChildItem ../artifacts/*.whl).FullName
Get-FileHash $wheel -Algorithm SHA256
& $build -m zipfile -l $wheel
python -m venv ../runtime
$python = (Resolve-Path ../runtime/Scripts/python.exe).Path
$bin = Split-Path $python
& $python -m pip install --find-links "$house" "$($wheel)[test]"
& $python -I -m pip check
& $python tools/check_plan.py
& $python -m pytest -q tools/test_check_plan.py
& $python -m pytest -q -ra tests
& $python -I -m pytest -q -ra --import-mode=importlib tests
& $python -I -m pytest -q docs/reviews/a2b4d59/acceptance_cases.py
& $python -I -m pytest -q docs/reviews/1676988/acceptance_cases.py
New-Item -ItemType Directory ../empty
Push-Location ../empty
& $python -I -c "import sys, pathlib, valuation; assert pathlib.Path(valuation.__file__).is_relative_to(sys.prefix)"
& "$bin/valuation.exe" demo
Pop-Location
```

The candidate itself still shows M7-03 active. Use the latest [queue](../BACKLOG.md) for status. See [public acceptance](../ACCEPTANCE.md), [review commands](HANDOFF.md), [resource overrides](../README.md) and [contributor matrix](../CONTRIBUTING.md). The historical probe runs require local evidence and are excluded from the public suite.

## Limits and rollback

- Exact Costco lease allocation and the subsequent period proxy remain uncertain. The two methods share a forecast. Agreement alone cannot validate input classifications. The watchlist is opt-in, requires reviewed contextual inputs and supplies no live market feed. M9-04 needs permitted statement evidence, amendment history and matching historical closes. Issue #3 remains open. At this checkpoint #4 depended on the benchmark. The [current plan](../BACKLOG.md) makes the audit and metric dictionary independent.
- This build was tested only on the Windows environment above. Mobile-width Chrome checks use emulation. No physical-device, screen reader, other Python version, current Linux, macOS, Databricks workspace, Delta or production cloud result is asserted. The local staging harness establishes only local parity.
- Preserve old environments, wheels, inputs and stores by revision. Use separate writable copies for testing. Revert by reopening the original directory with the matching prior wheel. Follow [case rollback](ADR-005.md) and [watchlist rollback](ADR-006.md). Never write old schemas over new results. Make code corrections as reviewed follow-up commits.
- Owner decisions remain open for live execution, release scope, visibility, merge and distribution terms. No new financial default is approved by these checks.
