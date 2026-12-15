# GeoRisk-Spark Stage 2 v2 handoff

NYU CS-GY 6513 · NYU Dataproc · Spark 3.5.3

Stage 2 builds a county grant baseline, a federal declaration classifier, and a household eligibility classifier. Stage 3 consumes the scored cases, the county scorecard, and the descriptive household income summary.

## Inputs and execution

The attached scripts use the HDFS paths below by default. Edit the path constants in your working copy to use another Stage 1 snapshot or output directory. See [README.md](README.md) for the Dataproc commands.

| Script | HDFS inputs |
| --- | --- |
| `stage2_causal_pipeline.py` | `/user/mdb9910_nyu_edu/georisk/gold/county_disaster_panel`, `/user/mdb9910_nyu_edu/georisk/silver/fema_ihp_by_county`, `/user/mdb9910_nyu_edu/georisk/silver/declarations` |
| `stage2_model3_household_26m.py` | `/user/mdb9910_nyu_edu/georisk/silver/fema_ihp_registrations` |

Each model uses an 80/20 row-level split with seed `42`. The Spark MLlib pipeline fits `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler`, and the estimator on the training partition. The code evaluates the models in Spark.

## Models and reference metrics

The values below come from the calibrated Stage 2 reference handoff dated December 9, 2026.

| Model | Reference data | Estimator | Held-out result |
| --- | --- | --- | --- |
| 1 · County grant amount | 4,112 declared county-disaster cases with at least 12 months of observation and $10,000 or more in recorded NOAA damage | Linear regression | R² 0.2792, RMSE 3.4057 on `log1p(grants_usd)` |
| 1 · County grant baseline for the scorecard | Same subset | Random forest, 100 trees, maximum depth 8 | R² 0.2936, RMSE 3.3715 on `log1p(grants_usd)` |
| 2 · Federal declaration | 83,757 county-storm cases in the reference panel, including 74,555 undeclared | Logistic regression | ROC-AUC 0.9043 |
| 3 · Household IHP eligibility | 26,303,700 registrations, about 5.26 million held out | Logistic regression | ROC-AUC 0.7538 |

- **Model 1** uses NOAA damage, hazard, event count, observation time, election year, and IHP applicant vulnerability proxies. It drops verified loss and the IHP data availability flag. The grant target takes `federal_grants_usd` when present, falls back to `aid_total_usd`, and floors the result at zero. The fitted renter-share coefficient is +0.621 on the standardized feature scale. The election-year coefficient is −0.229 across three observed presidential election cycles.
- **Model 2** uses positive-damage rows for classification, including the undeclared comparison group. It uses log damage, the election-year flag, log event count, and storm hazard. The feature vector excludes `n_episodes` because undeclared cases were constructed as single episodes. With other fitted features held fixed, the reference coefficients for hurricanes and floods are positive and the coefficients for severe storms and wildfires are negative.
- **Model 3** predicts `ihp_eligible` using household and damage features, including FEMA-verified loss. Its score describes eligibility discrimination after loss verification. The grouped approval and award rates use the full cleaned registration data. Renters averaged 18.5% less in awards than the owner/other group in the reference run. The script preserves source income labels and maps blank or null income to `Unknown`. Consult the upstream income coding when labeling the source `0` category.

The observational models estimate conditional associations. For a test of performance on unseen disasters, hold out whole disaster groups or later years.

## County scorecard

The random forest predicts `log1p(grants_usd)`. The uncalibrated dollar estimate is `expm1(pred_log_grants)` and is exported under the existing column name `expected_grants_median_usd`. The pipeline multiplies it by the training ratio `sum(actual grants) / sum(uncalibrated predictions)` and floors the calibrated estimate at zero. The reference training factor was **2.5782**, and the aggregate actual-to-expected ratio across scored cases was **1.03×**.

The model subtracts `pred_log_grants` from `log1p(grants_usd)` to obtain each case residual. The scorecard averages residuals by county and selects the 20 most negative averages from counties with at least two cases and `total_damage_M >= 10.0`. The code rounds damage totals to two decimals in millions of dollars before applying this filter and rounds `avg_residual` to three decimals before sorting. The dollar gap is `grants_usd - expected_grants_usd`. Use average log residual to rank counties and the dollar gap to show the amount associated with the model's calibrated baseline.

In the calibrated v2 run, Johnson County, Wyoming ranked first (`avg_residual = -7.725`). St. James Parish, Louisiana ranked ninth (`avg_residual = -4.694`). Use the exported scorecard for the full ranking. The scores identify cases for review against a modeled baseline.

## Stage 3 handoff

The reference output base is `/user/wn2147_nyu_edu/georisk/gold`. Set read access for the intended team members before handing off the outputs.

| Dataset | Format | Load and display guidance |
| --- | --- | --- |
| `county_disaster_scored` | Parquet | 4,112 reference cases. Use `case_id` for the case key. Keep `county_fips` and `state_fips` as five- and two-character strings. Use `residual` for log-scale comparisons and `funding_gap_usd` for dollar comparisons. |
| `top20_underfunded_counties` | CSV directory with one data part | Load the 20 rows and sort by `avg_residual` ascending. Dollar totals use millions in columns ending `_M`. Preserve FIPS strings. |
| `household_approval_by_income` | CSV directory with one data part | Plot `approval_rate_pct` and `avg_award_usd` by `income_bracket`. The `households` column counts registrations in that bracket. |

```python
output_base = "/user/wn2147_nyu_edu/georisk/gold"
scored = spark.read.parquet(f"{output_base}/county_disaster_scored")
top20 = spark.read.option("header", True).csv(f"{output_base}/top20_underfunded_counties")
income = spark.read.option("header", True).csv(f"{output_base}/household_approval_by_income")
```

Cast the CSV measures to numeric types after reading so leading zeros in FIPS keys survive ingestion. In MongoDB, index `state_fips` and `county_fips` for county lookups. Build a `2dsphere` index when the serving layer adds GeoJSON geography. Use Stage 1’s `county_disaster_panel` for time-to-aid plots.

## Spark History Server evidence

| Reference application | Application ID |
| --- | --- |
| Calibrated county models | `application_1788279331828_15363` |
| Household approval model | `application_1788279331828_13709` |

The household application ran for about 10 minutes end to end. Two worker executors completed 111 and 124 tasks, respectively, for 235 successes and zero failures. Spark reported 18.9 GiB of application input, including repeated reads, 77.8 MiB of shuffle read, and 31.3 MiB of shuffle write. Model 3 persists prepared household records with `MEMORY_AND_DISK`.

Stage 19 took 2.9 minutes. The 13 subsequent cached local aggregation passes took 3–4 seconds each, with 2.6 KiB of shuffle write per pass. These timings describe different stages of the same run. A measured cache speedup would require matched application runs with caching enabled and disabled.

The reference figures and timing evidence come from the December 9 calibrated Stage 2 handoff and its Spark History Server appendix.
