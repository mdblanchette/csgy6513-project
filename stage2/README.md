# GeoRisk-Spark Stage 2

Stage 2 trains two county-level models and a household-level eligibility classifier with PySpark MLlib. The county pipeline also writes the residual-based county scorecard used by Stage 3.

## Run on NYU Dataproc

From the repository root on a host configured for the NYU Dataproc YARN cluster, use Spark 3.5.3 and read access to the Stage 1 HDFS Parquet tables. The county script already sets `MODE = "dataproc"`. Both scripts read the HDFS path constants at the top of the file.

```bash
spark-submit --master yarn --deploy-mode client stage2/stage2_causal_pipeline.py
spark-submit --master yarn --deploy-mode client stage2/stage2_model3_household_26m.py
```

The scripts run independently. Verify the input paths and set `OUTPUT_BASE` in your working copy to an HDFS directory you can write. Both scripts overwrite their named output directories. Use a separate `OUTPUT_BASE` for a reproduction run that needs to preserve the shared Stage 3 outputs.

The county job writes `county_disaster_scored` and `top20_underfunded_counties`. The household job writes `household_approval_by_income`. The default output base is `/user/wn2147_nyu_edu/georisk/gold`.

[STAGE2_HANDOFF.md](STAGE2_HANDOFF.md) documents the input tables, recorded metrics, output schemas, and Stage 3 loading instructions.
