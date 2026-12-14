"""Which disasters send FEMA aid to counties where NOAA recorded no storm damage?

68% of public assistance in the panel's declared cases sits in cases with damage_total_usd = 0, so the
funding-to-damage ratio only covers the other third. This lists where that money goes.

Run on Dataproc:  spark-submit --deploy-mode client src/diag_no_damage.py --base $GEO
"""
import argparse

from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--base", default="data")
a = p.parse_args()
spark = SparkSession.builder.appName("georisk_diag_no_damage").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
bn = lambda c: F.round(F.sum(c) / 1e9, 2)

panel = spark.read.parquet(f"{a.base}/gold/county_disaster_panel").filter("declared")
none = F.col("damage_total_usd") == 0

print("\n=== declared cases: with vs without NOAA damage ===")
(panel.groupBy(F.when(~none, "has damage")
                .when(F.col("n_events") > 0, "no damage: storm events recorded at $0")
                .otherwise("no damage: no storm events in the window").alias("kind"))
      .agg(F.count("*").alias("cases"), bn("aid_total_usd").alias("public_asst_$bn"), bn("ihp_usd").alias("household_$bn"))
      .orderBy("kind").show(truncate=False))

print("=== top 15 disasters by public assistance in counties with no NOAA damage ===")
(panel.groupBy("disaster_number").agg(
        F.max_by("state_fips", "aid_total_usd").alias("state"),
        F.first("incident_type").alias("incident"),
        F.min("incident_begin").alias("began"),
        F.count("*").alias("counties"),
        F.sum(none.cast("int")).alias("no_damage_counties"),
        bn("damage_total_usd").alias("noaa_damage_$bn"),
        bn("aid_total_usd").alias("public_asst_$bn"),
        bn(F.when(none, F.col("aid_total_usd"))).alias("asst_in_no_damage_$bn"))
      .orderBy(F.desc("asst_in_no_damage_$bn")).show(15, False))

print("=== by state (state_fips): public assistance in counties with no NOAA damage ===")
(panel.filter(none).groupBy("state_fips").agg(F.count("*").alias("cases"), bn("aid_total_usd").alias("public_asst_$bn"))
      .orderBy(F.desc("public_asst_$bn")).show(10, False))
spark.stop()
