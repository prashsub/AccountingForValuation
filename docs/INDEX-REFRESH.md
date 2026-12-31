# Repeatable financial statement refresh

[Decision](ADR-025.md) · [Annual intake](INDEX-SCREEN.md) · [Earlier historical comparison](INDEX-EXPANSION.md)

Use the refresh to see which companies have new financial information before reviewing prices. It runs locally on demand with an SEC Company Facts ZIP and a frozen annual run. It does not download anything, schedule a job, carry quotes forward or authorize a new market comparison.

## Refresh procedure

Choose a dedicated private output directory. Preserve the previous ZIP. For a new filing cycle, save the new SEC ZIP separately and choose the first day **after** the desired filing window. To change membership, prepare a fresh dated roster and [annual run](INDEX-SCREEN.md) first. To measure filing changes in a fixed cohort, reuse its annual run.

```text
python -m valuation.index_refresh --run ANNUAL_RUN --facts FACTS_ZIP --as-of 2026-11-12 --out STATEMENTS
python -m valuation.index_refresh --run ANNUAL_RUN --facts FACTS_ZIP --as-of 2026-12-30 --previous STATEMENTS/runs/FIRST_ID --out STATEMENTS
python -m valuation.index_refresh --run ANNUAL_RUN --facts FRESH_ZIP --as-of NEXT_CUTOFF --previous STATEMENTS/runs/SECOND_ID --out STATEMENTS
```

Substitute the snapshot ID printed after each run. Read `STATEMENTS/latest` for the last successful ID, `runs/ID/statements.json` for records by CIK and `changes/COMPARISON.csv` for the comparison printed by the command. An unchanged rerun on the same source, cohort and cutoff must have the same ID. Compare to the same snapshot for a no-change check. Selecting an earlier ID restores access to that version without overwriting it.

- Inspect added and removed CIKs and changed listing sets. For both annual and quarterly periods, inspect advances, same-period revisions, aging, regressions, losses and missing records. A change in the five-year series is flagged separately. A revision here means changed evidence or flags for that period. It does not establish a formal restatement.
- Inspect filing dates, accessions, periods, original tags, units and exceptions. Annual selection uses the original 10-K rules on Company Facts. The quarterly extract takes the latest available 10-Q family filing and retains period-end stocks and discrete 70–105 day flows. No YTD substitution. Conflicting values, amendments and stale periods need review. A record count includes partial and flagged records.
- Keep the archive and member hashes. Cache keys use the statement method, CIK, member hash and exclusive cutoff. Changing the cutoff triggers new selection, even on identical source bytes. Missing members stay visible. Corrupt caches, mismatched CIKs, damaged snapshots and backward comparisons fail. Use a new empty directory for independent recovery.
- A cutoff restricts filing dates in a later archive. Neither archived availability at that moment nor historical index membership is established. A refreshed statement alone cannot change a previously dated valuation.

## Optional historical comparison

Use the same private inputs and flags as [the prior calculation](INDEX-EXPANSION.md#replay), with module `valuation.index_history`, a separate output directory and three extra arguments.

```text
--snapshot STATEMENTS/runs/FIRST_ID --history-review PRIVATE_REVIEW --history-grant PRIVATE_GRANT
```

The statement cutoff must equal the market session. The original roster run and exact facts archive must match. Use a new annual run and fresh permissions for a different archive. Bind `snapshot`, `session` and `entries` in the review. Key each prior non-REIT hold and range by selected symbol. Include padded `cik`, prior next step in `prior`, `route` and `reason`. Keep unresolved entries as `retain`. For each change, manually check the SEC source, claim, share units, corporate actions and matching settlement identity. Set `claim_reviewed` only after review. Record the `annual` accession, `description` and `cusip`. A digest cannot establish economic equivalence.

| Route | Required evidence |
|---|---|
| rolling | Use the [existing interim review](INDEX-EXPANSION.md) and match the snapshot interim accession. Retain the actual reported combination, including partial acquisition periods. |
| components | Tie signed common parent components to the annual balance sheet and reuse the original fiscal denominator. The point must fall within its former range. |
| median | Only for prior economic holds. Pin all five history entries and the fiscal common claim, including the share date. Exclude unresolved splits and ambiguous, incomplete or discontinuous earnings histories. |

For annual claims record `annual_url`, `parent`, `shares`, `stamp` and `count`. Use fiscal outstanding or issued less treasury, an existing reviewed fiscal count, a corroborated printed net outstanding count or a near-year-end printed cover for two classes sharing the filed EPS basis. Record signed components in dollars or explicit zero preferred evidence. Inspect `annual_count` and `tie` for the route-specific fields. Use `index_history.grant_for(review, expansion_grant, session)` only after approval. Removing any required grant suppresses dependent values on rerun. Prior files remain private.

The five-year case takes the latest presentation of each contiguous annual basic EPS from the three most recent eligible original annual filings. It keeps losses. The median is a historical earnings sensitivity. It may obscure deterioration or changes in the business. Selection is conditional on an earlier hold and reviewed evidence. Avoid treating this subset as an unbiased cross-sectional comparison. Read the earlier hold, original inputs, reported EPS and all five observations alongside the result. The existing inverse and stress rules still apply.

## November 12 results

The fixed December roster has 503 listings and 500 issuers. The November 12, 2026 historical comparison uses 419 indicative SEC settlement matches. Count each CIK once in `issuers.csv`. At 10%, the earlier 286 points and 40 ranges retain coverage. One range becomes a point and one hold gains a trailing point. That gives **288 points and 39 ranges** before the optional median cases. Those 13 cases lift combined coverage to **301 points and 39 ranges**. Nine of the 65 annual EPS observations were nonpositive. The two fully reviewed growth comparisons remain separate.

| Hurdle | Points | Range only | Held | Additions | Losses |
|---|---:|---:|---:|---:|---:|
| 8% | 316 | 44 | 140 | 13 | 0 |
| 10% | 301 | 39 | 160 | 14 | 0 |
| 12% | 258 | 27 | 215 | 9 | 0 |

The same local ZIP at exclusive November 12 and December 30 cutoffs produced 497 annual records at both dates and 499 then 500 quarterly records. There were 27 annual advances, 38 quarterly advances, one newly available quarter and two quarters that aged without changed financial evidence. The 66 issuers with new periods include 18 prior holds, 46 points and two ranges. Revisit these first for a later session. None of those later disclosures entered the November calculation. Five-year basic EPS series increased from 428 to 431. These are narrower than the charter's full statement-history requirement.

See the [coverage roadmap](../ROADMAP.md#sp-500-coverage-roadmap) for the remaining holds. Price and company data stay private. The default screen, paused REITs, forecasting and interface are unchanged.
