# Second source: SSB region codes

## Why

The catch data gives each landing a municipality and county code, but Norway's county
reform on 1 January 2024 renumbered many municipalities and counties. Catch year 2023
already contains both structures (for example county 54 *Troms og Finnmark* next to 55
*Troms* and 56 *Finnmark*), so the same coast appeared as several regions in Gold, and
regions could not be compared across 2023–2025.

We join SSB's official code lists to map every landing to the region structure valid on
1 January 2024.

## Source

Statistics Norway (SSB), KLASS classification system, licence CC BY 4.0:

| File | Content | URL |
|---|---|---|
| `municipality_codes.json` | Municipalities valid on 2024-01-01 (classification 131) | `https://data.ssb.no/api/klass/v1/classifications/131/codesAt.json?date=2024-01-01` |
| `municipality_changes.json` | Code changes 2020–2025, old → new | `https://data.ssb.no/api/klass/v1/classifications/131/changes.json?from=2020-01-01&to=2025-12-31` |
| `county_codes.json` | Counties valid on 2024-01-01 (classification 104) | `https://data.ssb.no/api/klass/v1/classifications/104/codesAt.json?date=2024-01-01` |

Dataset page: <https://www.ssb.no/klass/klassifikasjoner/131>. The URLs and dates are in
`config/dev.yaml` and `config/prod.yaml` under `references:`.

## How it flows through the pipeline

| Layer | What happens | Code |
|---|---|---|
| Bronze | Fetched on every run and stored unchanged under `bronze/landing_municipality/source_version=<sha256>/`. Unchanged lists are skipped; a changed list becomes a new version. Recorded in the run manifest. | `src/bronze/reference.py` |
| Silver | The newest version is turned into one row per municipality code (see rules below) and joined to every catch line with the existing validated many-to-one join. | `src/silver/references.py`, `src/silver/transform.py` |
| Silver check | The share of rows with a municipality code that match SSB is recorded in the Silver snapshot (`reference_match`); below `min_match_ratio` (95%) Silver fails. | `transform.py`, `_check_match_rate` |
| Gold | The region dimension uses SSB's 2024 county where the join matched, and the source's county otherwise. Totals are unchanged, so Gold validation still proves nothing was lost. | `src/gold/build.py`, `_county_columns` |

The Silver folder name includes the SSB version (`model_version=a5-proposal-1+ssb-<hash>`),
so a new code list rebuilds Silver and Gold. Retention keeps only the newest Silver build.

## Mapping rules

1. A code valid on 2024-01-01 maps to itself.
2. An older code follows SSB's change table step by step (e.g. 1902 → 5401 → 5501 Tromsø).
3. A municipality that was split maps to its county if all parts are in the same county
   (e.g. 1507 Ålesund → Ålesund + Haram, county 15); the municipality is left blank.
4. A split across counties, or a code SSB doesn't know (e.g. 9990), is **not guessed**: the
   row is marked unmatched and keeps the source's own county.
5. Codes are padded to SSB's format before the join ('301' → '0301', county '3' → '03').
6. The source's own columns are kept; SSB's values are added as `ref_landing_municipality_*`.

## Limitations

- Mapping is to one fixed structure (2024). A later reform needs a new `target_date`.
- Splits across counties stay unmatched rather than being divided between counties.
- Only the landing municipality is mapped; vessel and fisher municipalities are not.
