# GeoRisk-Spark: Does Federal Disaster Aid Follow the Damage?

A team project for NYU CS-GY 6513. For each U.S. county hit by a disaster from 2015 to 2024, we compare the federal
money that came afterwards with the storm damage that was recorded there. The data is processed with Apache Spark
on NYU's Dataproc cluster.

## Stages

| Stage | Folder | What it does |
|---|---|---|
| 1. Data ingestion | [`stage1-ingestion/`](stage1-ingestion/) | Downloads and cleans FEMA, NOAA and USAspending data, then builds the county-disaster panel |
| 2 | coming soon | |
| 3 | coming soon | |

## Stage 1 at a glance

- 128.6 GB of federal data (about 120 million records) from FEMA, NOAA Storm Events and USAspending.
- The heaviest step reads 117 GB of USAspending CSV (92.5M transactions) in 26 minutes and keeps the 2.5M that
  are disaster aid.
- Output: a panel of 83,757 county-level cases, covering both declared disasters and storms that got no federal
  declaration, each with its storm damage and four kinds of federal aid.

[`stage1-ingestion/README.md`](stage1-ingestion/README.md) explains how to run it.
[`stage1-ingestion/HANDOFF.md`](stage1-ingestion/HANDOFF.md) describes the output tables.
