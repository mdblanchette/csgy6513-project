# GeoRisk-Spark: Does Federal Disaster Aid Follow the Damage?

A team project for NYU CS-GY 6513. For each U.S. county hit by a disaster from 2015 to 2024, we compare the federal
money that came afterwards with the storm damage that was recorded there. The data is processed with Apache Spark
on NYU's Dataproc cluster.

Read the [final report](Final_Report.pdf) or the [presentation slides](presentation.pdf).

**Team:** Michael Blanchette (Stage 1), William Ng (Stage 2), Leo Ho (Stage 3)

## Stages

| Stage | Folder | What it does |
|---|---|---|
| 1. Data ingestion | [`stage1-ingestion/`](stage1-ingestion/) | Downloads and cleans FEMA, NOAA and USAspending data, then builds the county-disaster panel |
| 2. Spark MLlib modeling | [`stage2/`](stage2/) | Models county grants, federal declarations and household eligibility, and builds a Top 20 county funding scorecard |
| 3. Serving and analysis | [`stage3-serving/`](stage3-serving/) | Loads the Stage 2 results into MongoDB, runs the funding analyses, and draws the charts and interactive county map |

## Stage 1 at a glance

- 128.6 GB of federal data (about 120 million records) from FEMA, NOAA Storm Events and USAspending.
- The heaviest step converts 117 GB of USAspending CSV (92.5M transactions) to Parquet. It took 26 minutes on the
  default 2 cores and 5.4 minutes on 46. A second step keeps the 2.5M transactions that are disaster aid.
- Output: a panel of 83,757 county-level cases, covering both declared disasters and storms that got no federal
  declaration, each with its storm damage and four kinds of federal aid.

[`stage1-ingestion/README.md`](stage1-ingestion/README.md) explains how to run it.
[`stage1-ingestion/HANDOFF.md`](stage1-ingestion/HANDOFF.md) describes the output tables.

## Stage 2 at a glance

- The county grant analysis covers 4,112 declared county-disaster cases. The 100-tree random forest reached
  a held-out R² of 0.2936 on `log1p(grants_usd)`.
- The federal declaration classifier reached a held-out ROC-AUC of 0.9043 on positive-damage county-storm cases.
- The household eligibility model used 26.3 million FEMA registrations and reached a held-out ROC-AUC of
  0.7538 with FEMA-verified loss among its inputs.

Stage 3 uses the scored county-disaster cases, the Top 20 county scorecard ranked by average residual, and the
household approval summary by income.

Dataproc run commands are in the [Stage 2 README](stage2/README.md). Model metrics and Stage 3 output schemas
are in the [Stage 2 handoff](stage2/STAGE2_HANDOFF.md).

## Stage 3 at a glance

- MongoDB serves three collections: 1,854 county profiles (each with its disasters and map outline embedded),
  4,112 scored county-disaster cases and the Top 20 scorecard. Indexed queries return in 1.0–2.2 ms, including a
  2dsphere lookup of which county contains a given point.
- $48.7bn of recorded storm damage (21% of $236.6bn in the 50 states and DC) came from storms with no federal
  major disaster declaration.
- The typical county disaster above $1bn received about 6¢ in federal grants per dollar of recorded damage,
  against $2.55 for disasters under $1M.
- 63% of hurricane public assistance was obligated within 24 months, against 77–81% for floods and storms (50
  states and DC). With Puerto Rico and the U.S. Virgin Islands included, the hurricane figure is 32%.
- Output: presentation and report charts, an interactive county map, and `facts.json` with every number behind
  the charts.

[`stage3-serving/README.md`](stage3-serving/README.md) explains how to run it.
