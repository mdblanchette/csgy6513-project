# Stage 1 handoff: clean tables and the county-disaster panel

Status: **v2.1 (30 Nov): all tables ready, including the two large datasets.** v2 only adds tables and columns.
Nothing from v1 was renamed or removed, so code written against v1 keeps working.

**v2.1 fix (30 Nov): Puerto Rico and the other territories.** NOAA gives the territories its own state codes
(Puerto Rico 99, Virgin Islands 96, Guam 98, American Samoa 97) instead of the FIPS codes FEMA uses (72, 78, 66,
60). Their storms therefore never met FEMA's counties: Hurricane Maria showed $0 damage in all 78 Puerto Rico
municipios, and Puerto Rico's $19.05bn of storm damage sat in made-up "99xxx" counties among the undeclared
cases. `storm_damage` and the panel were rebuilt with the fix; **re-read any numbers you took from v2.**

Where (NYU Dataproc HDFS, read-only for the team): `/user/mdb9910_nyu_edu/georisk/`
- `silver/`: six clean tables (described below)
- `gold/county_disaster_panel`: the analysis table, one row per case
- `bronze/usaspending_assistance`: every USAspending assistance transaction FY2015-2024, 26 columns, for re-filtering

Snapshot: FEMA declarations, FEMA public assistance and NOAA as published 2026-11-27; NWS zone lookups 2026-11-28;
USAspending award archive files dated November 2026; FEMA household-aid file 2026-11-29.

On Dataproc:
```python
panel = spark.read.parquet("/user/mdb9910_nyu_edu/georisk/gold/county_disaster_panel")
```
Want a local copy? On Dataproc run `hdfs dfs -get /user/mdb9910_nyu_edu/georisk/silver ~/silver && tar czf silver.tgz silver`,
download `silver.tgz` from the browser terminal, unpack it, and read the folders with `pandas.read_parquet`.
(Skip `fema_ihp_registrations` if you only need county totals: it is 0.62 GB.)

## Data size: decided and done

We went with the full addition. **Retire the 830 GB figure**; these are the measured numbers:

| Source | Raw size | Records | After cleaning | Spark time |
|---|---|---|---|---|
| USAspending assistance awards, FY2015-2024 | 117.07 GB CSV (98 files; 13.5 GB zipped) | 92.5M transactions | 7.06 GB Parquet (all rows), then 98.9 MB of disaster aid | 26 min to read and convert, 15 min to filter |
| FEMA household-aid registrations, 2002-2026 | 11.31 GB CSV | 26.3M households | 0.62 GB Parquet, then 0.4 MB county totals | 6 min |
| FEMA declarations and public assistance, NOAA storms, NWS zones | about 0.26 GB compressed | about 1.6M | | |
| **Total** | **about 128.6 GB** | **about 120M** | | |

Suggested wording for slides and report: "The pipeline processes 128.6 GB of federal data, about 120 million
records. Its heaviest step reads 117 GB of USAspending CSV (92.5M transactions) in 26 minutes on NYU Dataproc and
keeps the 2.5M that are disaster aid." That run used the default 2 cores; the same step took 7.4 minutes on 16
cores, 6.2 on 32 and 5.4 on 46 (`scripts/benchmark_usaspending.sh`).

## Rules that apply to every table

- FIPS codes are **text**: `state_fips` is 2 characters (`"01"`), `county_fips` is 5 (`"01001"`). Do not cast to numbers.
- `county_fips` ending in `000` means the whole state, not one county.
- Dollars are nominal (not inflation-adjusted yet).
- Dates are plain dates in UTC.
- FEMA tables include COVID-19 declarations (`incident_type = 'Biological'`). Filter them out for weather analysis.
- FEMA household-aid amounts are **awards** (approved), not payments.

## Start here: `county_disaster_panel`, one row per case

The table the funding-to-damage ratio and the model are built from. Split into one folder per `year`.

Two kinds of case, told apart by `declared`:
- `true`: one FEMA major disaster (DR) in one designated county. It carries the NOAA storm damage recorded in
  that county during the incident period and all federal money for it (see below).
- `false`: one NOAA storm episode in one county that had damage but no matching declaration. This is the
  comparison group for cause and effect: storms that got no federal declaration.

How storms are linked to disasters: same county, dates overlapping the incident period widened by 2 days on each
side (an incident with no end date counts as 30 days). A storm that overlaps two disasters goes to one only,
preferring the matching hazard and then the closest start date, so no damage is counted twice.

Federal money per declared case comes from four sources:

| Column | What | From | How it is linked |
|---|---|---|---|
| `aid_total_usd` | FEMA public assistance (rebuilding public facilities) | FEMA project file | disaster number and county |
| `ihp_usd` | FEMA household aid (housing and other needs) | FEMA household file | disaster number and county |
| `usda_disaster_usd` | USDA emergency conservation, emergency watershed, wildfire and hurricane indemnity | USAspending | county and date |
| `sba_loans_usd` | SBA disaster loans to homes and businesses (repayable) | USAspending | county and date |

SBA and USDA records carry no FEMA disaster number. Each one goes to the most recent declared case in the same
county whose incident began at most 730 days before it.

**Funding-to-damage ratio (FDR) = `federal_grants_usd / damage_total_usd`**, where
`federal_grants_usd = aid_total_usd + ihp_usd + usda_disaster_usd`. SBA loans are kept out because they are
repaid. v1's public-assistance-only ratio (`aid_total_usd / damage_total_usd`) still works. The FDR is undefined
when `damage_total_usd = 0`.

Scope: major disasters (DR) only, weather incidents only (no COVID-19), county-level designations only,
incidents that began 2015-2024.

| column | type | meaning |
|---|---|---|
| case_id | string | `D4611-22051` (disaster and county) or `E123456-22109` (storm episode and county) |
| declared | boolean | see above |
| disaster_number | int | FEMA disaster ID; null for undeclared cases |
| episode_id | long | NOAA storm episode; undeclared cases only |
| state_fips, county_fips | string | 2 and 5 characters |
| incident_type | string | FEMA's incident type; declared cases only |
| fema_hazard | string | FEMA's incident type as a hazard group; declared cases only |
| storm_hazard | string | NOAA hazard with the most damage in the case (Harvey's damage, for example, is mostly flood) |
| incident_begin, incident_end, declaration_date | date | declared cases only |
| first_event_date, last_event_date | date | first and last NOAA event in the case |
| n_episodes, n_events | long | NOAA storm episodes and event rows in the case |
| damage_total_usd, property_damage_usd, crop_damage_usd | double | NOAA damage in this county |
| damage_share_name_matched | double | share of the damage placed by zone or county name rather than zone number |
| n_projects | long | FEMA public assistance projects |
| aid_total_usd | double | FEMA public assistance, federal share, all obligations up to the snapshot |
| aid_6m_usd, aid_12m_usd, aid_24m_usd, aid_36m_usd | double | public assistance first committed within 6, 12, 24 and 36 months of declaration |
| **ihp_households, ihp_households_eligible** | long | **v2.** households that registered for FEMA household aid, and those found eligible |
| **ihp_usd, ihp_housing_usd, ihp_other_needs_usd** | double | **v2.** FEMA household aid awarded: total, housing, other needs |
| **usda_disaster_usd** | double | **v2.** USDA disaster payments linked to the case |
| **federal_grants_usd** | double | **v2.** `aid_total_usd + ihp_usd + usda_disaster_usd`, the FDR numerator |
| **sba_loans_usd** | double | **v2.** SBA disaster loans (face value) linked to the case |
| **fema_verified_loss_usd** | double | **v2.** FEMA inspectors' verified loss to registered homes and belongings: a second damage measure |
| **homes_destroyed** | long | **v2.** registered homes FEMA marked destroyed |
| days_to_declaration | int | incident start to declaration |
| days_to_first_aid | int | declaration to the first public-assistance dollar committed |
| days_to_half_aid | int | declaration to the date half of the dated public assistance had been committed |
| months_observed | int | months from declaration to the 2026-11-27 snapshot; drop cases too recent for 36-month figures |
| ia_declared, pa_declared | boolean | individual and public assistance programs declared; false for undeclared cases |
| year | int | incident year (declared) or first event year (undeclared); folder split |

Undeclared cases have 0 in every money column by definition. Timing uses each public-assistance project's first
obligation date; household aid, SBA and USDA money is not timed.

### First look (for orientation, not final results)

Declared cases with NOAA damage, 2015-2024, $bn (v2.1, after the territory fix). Pooled = total grants / total
damage; median = the typical case.

| FEMA hazard | cases | NOAA damage | FEMA verified loss | public asst | household | USDA | grants | SBA loans | FDR pooled | FDR median case |
|---|---|---|---|---|---|---|---|---|---|---|
| hurricane | 1,253 | 163.49 | 9.59 | 32.71 | 9.28 | 0.69 | 42.68 | 6.36 | 0.26 | 0.97 |
| flood | 1,215 | 16.70 | 2.72 | 4.95 | 2.44 | 0.22 | 7.61 | 0.58 | 0.46 | 1.64 |
| wildfire | 50 | 14.88 | 0.75 | 1.22 | 0.25 | 0.35 | 1.82 | 0.69 | 0.12 | 0.69 |
| severe storm | 1,724 | 7.74 | 0.91 | 2.81 | 0.94 | 0.33 | 4.08 | 0.40 | 0.53 | 1.46 |
| tornado | 138 | 3.16 | 0.07 | 0.23 | 0.04 | 0.02 | 0.29 | 0.21 | 0.09 | 0.57 |
| winter | 282 | 0.94 | 0.14 | 0.39 | 0.18 | 0.03 | 0.60 | 0.17 | 0.64 | 1.23 |
| all (incl. 12 "other") | 4,674 | 206.91 | 14.18 | 42.32 | 13.13 | 1.64 | 57.09 | 8.41 | 0.28 | |

Pooled and median differ a lot: a few huge events (Ian alone is $112.9bn of NOAA damage) pull the pooled
ratio down, while in the typical flood or severe-storm county, grants exceed NOAA's damage estimate. That points
at NOAA undercounting damage as much as at generous aid (see the NOAA caveat below).

## `declarations`: one row per (disaster, county). Source: OpenFEMA Disaster Declarations Summaries v2

| column | type | meaning |
|---|---|---|
| disaster_number | int | FEMA disaster ID, joins to `fema_pa_aid` and `fema_ihp_by_county` |
| declaration_type | string | DR major disaster, EM emergency, FM fire |
| incident_type | string | Hurricane, Flood, Fire, Severe Storm, ... |
| declaration_date, incident_begin, incident_end | date | `incident_end` can be null |
| state_fips, county_fips | string | see rules above |
| is_statewide | boolean | true when county_fips ends in 000 |
| designated_area | string | FEMA's name for the area |
| ia_declared, pa_declared, hm_declared | boolean | which aid programs were turned on |

## `fema_pa_aid`: one row per funded project. Source: OpenFEMA Public Assistance Funded Projects Details v2

| column | type | meaning |
|---|---|---|
| disaster_number | int | joins to `declarations` |
| project_number | string | project worksheet number (unique within a disaster) |
| incident_type, damage_category | string | category A-B = emergency work, C-G = permanent rebuilding |
| state_fips, county_fips, is_statewide | | where the project is |
| federal_share_usd | double | federal dollars obligated |
| first_obligated_date | date | when money was first committed to the project (use this for funding-lag analysis) |
| last_obligated_date | date | most recent obligation (later amendments add money after the first date) |
| declaration_year | int | partition column |

## `storm_damage`: one row per (storm event, county). Source: NOAA Storm Events + NWS zone-county file

| column | type | meaning |
|---|---|---|
| event_id, episode_id | long | `episode_id` groups every record of one storm system |
| event_type | string | NOAA's label (Flash Flood, Hurricane (Typhoon), ...) |
| hazard_group | string | hurricane, flood, tornado, wildfire, winter, severe_storm, other |
| cz_type | string | C = recorded by county, Z = recorded by forecast zone and spread to counties |
| zone_match | string | how the county was found: `county` (recorded by county), `code` (zone number), `zone_name`, or `county_name` (zone name such as LOWER LAFOURCHE matched to Lafourche) |
| state_fips, county_fips, cz_name | string | |
| begin_date, end_date | date | |
| alloc_weight | double | share of a zone event given to this county (1.0 for county events) |
| property_damage_usd, crop_damage_usd, total_damage_usd | double | already multiplied by `alloc_weight` |
| year | int | partition column |

Key: `(event_id, county_fips)`. `event_id` alone repeats for zone events. **Sum the damage columns; don't re-weight.**

## `fema_ihp_by_county` (v2): one row per (disaster, county). Source: OpenFEMA IHP Valid Registrations v2

8,144 rows covering every disaster with household aid since 2002. Joins to the panel and `declarations` on
`(disaster_number, county_fips)`.

| column | type | meaning |
|---|---|---|
| disaster_number, county_fips | int, string | key |
| state, county_name, incident_type_code | string | as FEMA recorded them |
| declaration_date | date | |
| households_registered, households_eligible | long | valid registrations, and those eligible for aid |
| ihp_usd, ihp_housing_usd, ihp_other_needs_usd | double | awards: total = housing + other needs |
| fema_verified_loss_usd | double | inspectors' verified loss, home plus belongings |
| homes_destroyed, renter_households, homeowners_insured, flood_insured, sba_approved | long | household counts |
| first_applied, last_applied | date | first and last registration |

## `fema_ihp_registrations` (v2): one row per household registration

26.3M rows, split by `declaration_year`. Use this for household-level questions (renters vs owners, insurance,
income range, destroyed homes). Main columns: `disaster_number`, `county_fips`, `state`, `city`, `zip`,
`gross_income` (a range), `own_rent` (O/R), `household_size`, `homeowners_insurance`, `flood_insurance`,
`ihp_eligible`, `ihp_usd`, `housing_usd`, `other_needs_usd`, `repair_usd`, `rental_usd`,
`verified_loss_home_usd`, `verified_loss_belongings_usd`, `destroyed`, `sba_approved`, `applied_date`.
No personal details: FEMA publishes location only down to ZIP code.

## `usaspending_disaster_aid` (v2): one row per disaster-aid transaction. Source: USAspending award archive

2.5M transactions (2.7% of all 92.5M federal assistance transactions FY2015-2024), split by `fiscal_year`.
COVID-19 relief is left out: $2.22 trillion in grants and $1.20 trillion in loans.

| column | type | meaning |
|---|---|---|
| program_group | string | fema_public_assistance, fema_individual_aid, fema_hazard_mitigation, sba_disaster_loans, usda_emergency, other_disaster_program, disaster_fund_code, ... |
| cfda_number, cfda_title | string | federal program (assistance listing) |
| obligation_usd | double | dollars committed (0 for loans) |
| loan_face_value_usd | double | loan amount (loans only) |
| disaster_number | int | FEMA number, read from FEMA award IDs such as `4619DRCAP00000001`; null for other agencies |
| county_fips | string | where the money was used |
| county_basis | string | `county_total` (a county-level total) or `single_site` (one recipient's address); see limits |
| action_date | date | transaction date |
| recipient_name, awarding_agency, fain, description, ... | string | award details |

## Known limits

- Coverage: NOAA 2015-2024; FEMA tables cover every year FEMA publishes. Restrict to overlapping years.
- `declarations`: 69,052 rows covering 5,288 disasters; 885 rows are statewide.
- `fema_pa_aid`: 852,114 projects, $285.96bn federal share. Only 3.3% of dollars are recorded statewide, so
  almost all aid can be placed in a county.
- `storm_damage`: 671,229 rows from 639,489 NOAA events. **$255.69bn of $260.99bn (98.0%) of damage is placed
  in a county.** By how the county was found: `county` $124.48bn, `code` $109.68bn, `county_name` $13.07bn,
  `zone_name` $8.46bn. Territories: Puerto Rico $19.05bn (all placed), Guam $4.04bn of $6.09bn, American Samoa
  $0.08bn; NOAA recorded essentially no dollar damage in the Virgin Islands (84 events, $0.0bn).
- Dropped ($5.30bn): Oregon $2.76bn and Washington $0.21bn, where zones were renamed outright; Guam $2.05bn of
  zone events with no county lookup; California $0.16bn; every other state under $0.1bn. Every Gulf state
  (TX, LA, MS, AL, FL) loses under $0.01bn. Marine events are dropped by design.
- `county_disaster_panel`: 83,757 cases. 9,202 are declared (537 major disasters, $206.92bn damage) and 74,555
  are undeclared ($48.77bn damage). All $255.69bn of 2015-2024 storm damage is accounted for, and 80.9% of it
  falls inside a declared disaster.
- **4,528 declared cases (49%) have no recorded NOAA damage, and they hold $60.0bn (58.6%) of the $102.3bn of
  public assistance in the panel.** So the FDR covers 41% of public-assistance dollars. 82% of the gap is two
  places (from `src/diag_no_damage.py`):
  - Puerto Rico, $31.8bn: NOAA recorded $18.3bn for Maria in 48 of 78 municipios, but $30.8bn of Maria's $35.6bn
    of public assistance sits in the other 30. Island-wide projects (power grid, water, schools) are probably
    filed under a few municipios. **Suggestion: compare Puerto Rico at the disaster level, not by municipio.**
  - Virgin Islands, $17.5bn: NOAA has almost no dollar damage for the 2017 hurricanes, so the ratio is
    meaningless there (one island has a tiny NOAA figure against billions of aid). **Leave the Virgin Islands out
    of the FDR, or report them separately.**
  - The other $10.7bn: mostly mainland hurricanes where FEMA designated more counties than NOAA recorded damage
    in (Ian: no NOAA damage in 36 of 67 counties; Helene in Georgia: 61 of 94).
  Tell "no events" (1,052 cases) from "events recorded at $0" (3,476 cases) with `n_events`.
- Extreme ratios: a county with a few thousand dollars of NOAA damage and millions in aid gets an FDR in the
  thousands. Use medians or log(FDR), or set a floor on damage, rather than plain averages.
- 90.1% of FEMA public assistance for these disasters lands in a county case. The other $11.2bn is recorded
  statewide or in counties outside FEMA's designation list.
- Household aid: $17.75bn lands in county cases. 3.3% of registrations nationwide (874K) have no county code
  and are left out of `fema_ihp_by_county`; 15 registrations had impossible dates (e.g. year 0001), set to null.
- SBA and USDA: 67.8% of SBA loan dollars ($12.08bn of $17.81bn) and 58.5% of USDA disaster dollars ($2.99bn of
  $5.11bn) fall within 730 days after a declared incident in the same county. The rest follows SBA-only or USDA
  declarations, droughts and other events with no FEMA major disaster, and is not in the panel.
- SBA FY2020 looks inflated: $7.33bn against $1-1.5bn in most years, probably COVID loans that USAspending did not
  tag as COVID. Only $2.43bn of it links to a case, and SBA loans are outside the FDR, so the ratio is unaffected.
- USAspending records grants to a state at the state agency's office (New York's FEMA public assistance lands in
  Albany County, Puerto Rico's in San Juan), so it cannot place state grants in counties. That is why public
  assistance comes from FEMA's project file, and why about $40bn of HUD disaster rebuilding grants (CDBG-DR)
  stays out of the panel. `county_basis = 'single_site'` is reliable for SBA borrowers, not for state grants.
- Drought livestock payments ($4.2bn) and the non-insured crop program are left out of `usda_disaster_usd`: they
  are not tied to one storm.
- Disasters from recent years have had less time to receive aid: compare like with like using `months_observed`.
- NOAA damage figures are rough estimates, often far below total economic losses reported elsewhere, and
  many events record $0. Use them to compare counties and disasters with each other, not as true dollar losses.
  `fema_verified_loss_usd` is a second measure, but covers only registered households' homes and belongings.

## Possible next steps

- Split the large USAspending CSVs before reading them. Each file is read by a single task, so 98 files means at
  most 98 tasks at once, and the 117 GB step gains little past 16 cores.
- Inflation-adjusted dollars. Every amount is still nominal.
