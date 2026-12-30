# S&P 500 screening control

This standalone check answers a narrow question. If annual diluted earnings persisted indefinitely, what would they support at 8%, 10% and 12%? It uses one reported year and does not infer common book, fiscal-end shares or prices. Keep this count separate from the direct SEC bulk scorecard. A low benchmark relative to a price can reflect a temporary loss of profitability, stale share basis, or unusually high expectations. It cannot establish which explanation applies.

## Reproduce the December 30, 2026 control

Save the unmodified [December 27 roster](https://raw.githubusercontent.com/datasets/s-and-p-500-companies/fdd500cd04c66d58f2174e506c41e79f08670ff7/data/constituents.csv) and [December 28 annual extract](https://raw.githubusercontent.com/datasets/s-and-p-500-companies-financials/4c9c4decf6211d6077794c6d7457fff06f4d9e3a/data/constituents-financials.csv) outside Git. Use Node 18 or newer for this optional cross-check. The Python application has no Node dependency.

```sh
node tools/index_snapshot.mjs ../constituents.csv ../constituents-financials.csv > ../control.json
```

The command checks the Git blob IDs before reading the inputs. Each JSON row has a symbol, issuer, sector and reason. When available it also contains fiscal end, filing date, diluted EPS, and USD per share at the three hurdles. This extract lacks filing accessions, confirmation of subsequent splits and a reliable fiscal-end share count. Do not treat weighted diluted shares as closing shares. Do not use these indications for market inversion. All three cases of multiple listed classes are withheld.

| First reason per company | Count |
|---|---:|
| Positive diluted EPS and usable dates, earnings-only indication | 352 |
| Financial company or REIT | 104 |
| Nonpositive EPS | 25 |
| Missing EPS | 10 |
| Multiple listings | 3 |
| More than 500 days from fiscal end | 3 |
| Missing or invalid dates | 2 |
| Issuer mismatch | 1 |
| **Companies attempted** | **500** |

The roster has 503 listings. The extract uses a different CIK for XOM. Never join on symbol alone. We tightened the age screen from 550 to 500 days because the source identifies one superseded observation inside the longer window. This removed two otherwise positive observations. A cutoff cannot guarantee freshness. Require filing before December 30, 2026 and within 200 days of period end. Roster and financial data are based on [Wikipedia's List of S&P 500 companies](https://en.wikipedia.org/wiki/List_of_S%26P_500_companies) and [SEC EDGAR](https://www.sec.gov/edgar) via the datasets maintainers. Respect [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/) for reused tables. No company data or generated output is committed.
