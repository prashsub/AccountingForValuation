# Historical share events and trailing income

[Decision](ADR-023.md) · [Previous screen](INDEX-EPS.md)

Use the same annual run and authorized private inputs. Append the new arguments to the previous command and change the module and output directory.

```text
python -m valuation.index_events --run ANNUAL_RUN --facts FACTS_ZIP --archives FIRST_ZIP SECOND_ZIP --session 2026-11-12 --review PRICE_REVIEW --grant PRICE_GRANT --consent GROWTH_CONSENT --approval RECOVERY_APPROVAL --sector-review SECTOR_REVIEW --sector-grant SECTOR_GRANT --claims-review CLAIMS_REVIEW --claims-grant CLAIMS_GRANT --eps-review EPS_REVIEW --eps-grant EPS_GRANT --events-review EVENTS_REVIEW --events-grant EVENTS_GRANT --out NEW_PRIVATE_DIRECTORY
```

Use issuers.csv for counts, companies.csv for listing evidence and growth.csv and bounds.csv for the two mutually exclusive 10% outcomes. Filter route for reviewed annual event or trailing income. Keep the earlier annual-only run for comparison. Historical membership is unverified and settlement observations are single-source indications. Withdraw all affected exports from use if any permission changes.

## Event review

Pin run, session, trailing set to true and entries keyed by every outstanding symbol in the filing, share and identity groups. Include company, cik, hold, decision and reason. For match include accession, annual source, cusip, description, shares and common_reviewed set to true. Confirm the security and ownership, allocation and intervening events manually. Record corroboration and confirmed date for identity overrides, senior evidence or splits. Dated evidence review is a human judgment. A pin cannot verify what a document says. Use grant_for with the review, previous EPS grant and session. It binds SHA-256 hashes of canonical encoded inputs and scope event-and-trailing-1.

Use fiscal parent equity, positive reported basic EPS and a closing count within 5% of the basic average. Check income per average share within half a cent plus 0.5% for rounded tables. If EPS is absent use the earlier half-cent supplement rule. Manual average and eps fields fill absent observations only. Use reported common income where available. A paid historical preferred dividend requires checking the remaining claim and common allocation. Common equity review includes manual checks where structured evidence is absent.

For two indexed listings select only the reviewed Class A observation. Record all equivalent fiscal classes in whole shares and set equivalent to true. This assumes comparable economic participation at year-end despite different votes. Book and earnings can predate later capital changes, including a preferred issuance. An issuance can materially change the current economics. For a two-for-one split require a dated tag, confirmed effective trading date and counts within 5% on both sides. Double the share denominator and halve EPS. Leave the price unchanged. For an exactly thousandfold cover error require the printed cover and later corroboration. Use the printed count with 5% book stress. A manual cover contains date and count. The grant binds the entire review.

## Trailing income

After the priority cases, examine previously priced nonfinancial operating issuers held for model limitations at 10% with an annual, cover or parent-bound basis. An earlier success at a different hurdle does not control selection. Apply the same basis at all three hurdles. Preserve the prior report even when an 8% or 12% result changes. Unavailable evidence keeps the earlier row with a reason in trailing_review.

Use the last pre-session 10-Q, excluding amendments. Compute annual income plus current year-to-date less the comparable prior period from that same quarterly filing. Require contiguous starts and comparable ends 358 to 372 days apart, allowing fiscal calendars. Take income available to common for all three periods or parent income if that series is entirely absent. Cross-check each with reported basic EPS and average shares. Do not add quarterly EPS. A partial series, senior evidence, inconsistent share basis or unresolved equity prevents substitution.

Divide both trailing income and interim parent equity by the same outstanding count. Use direct or issued less treasury, otherwise a same-filing cover within 60 days. Check the current mean within 5% and all three means within 15% of the closing count. Carry the previous common attribution assumption through the interim period. An unresolved parent ceiling remains a range only. The eps column on these rows is historical income per latest share. reported_eps retains the annual figure. Use interim, interim_end and interim_filed for the new balance sheet and accession. The original annual fields identify the starting record.

Apply the existing 8%, 10% and 12% solver, half-cent price and earnings shocks, and 1% book stress or 5% for a cover. Additionally vary the common share denominator jointly for both quantities by 1% or 5% respectively and retain the outer envelope. Withhold if either extra solve fails. Reported trailing income can include unusual gains, restructuring, acquisitions or discontinued operations. It does not establish recurring earnings or forecast growth.

## November 12 results

The initial 225 points and 52 ranges at 10% were preserved. Of 62 priority issuers, ten gained a price and nine gained a point. These nine comprise three security matches, two splits, two Class A comparisons and two share-count reviews. One new price did not yield a convergent result. This brings annual coverage to **234 points and 52 ranges** before adding interim evidence.

Of 66 separate model holds tested, 32 supported the trailing calculation. Fifteen of those produced new points and one produced a range. Sixteen still failed the 10% model. The remaining 34 retained their earlier annual rows. The combined display is a fallback screen selected using the prior 10% outcome. It mixes reporting periods and cannot estimate predictive accuracy or establish a uniform ranking.

| Hurdle | Points | Ranges only | Distinct companies | Held | Added | Lost |
|---|---:|---:|---:|---:|---:|---:|
| 8% | 268 | 62 | 330 | 170 | 19 | 2 |
| 10% | 249 | 53 | 302 | 198 | 25 | 0 |
| 12% | 218 | 41 | 259 | 241 | 18 | 0 |

Added and lost refer to issuers with any result relative to the [prior screen](INDEX-EPS.md#november-12-results) at that rate. Two 8% outcomes no longer pass under the trailing basis. Both earlier calculations remain available in the earlier run. A total of 216 issuers had points at all three hurdles. There were 402 price matches, 500 companies and 503 listings. The fully reviewed comparison count remains two. See the [remaining coverage priorities](../ROADMAP.md#sp-500-coverage-roadmap).
