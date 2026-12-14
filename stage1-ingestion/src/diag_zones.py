"""Diagnose NOAA zone events that found no county in the zone lookup file.
Run: spark-submit --deploy-mode client src/diag_zones.py $GEO
"""
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

from clean_noaa import fips, dollars, hazard_group, ZONE_FILE_COLUMNS

base = sys.argv[1] if len(sys.argv) > 1 else "data"
spark = SparkSession.builder.appName("georisk_zone_diag").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

ev = (spark.read.csv(f"{base}/raw/noaa/", header=True, pathGlobFilter="StormEvents_details-*.csv.gz",
                     multiLine=True, escape='"')
      .filter(F.col("CZ_TYPE") == "Z")
      .select(fips("STATE_FIPS", 2).alias("state_fips"), F.col("STATE").alias("state"),
              fips("CZ_FIPS", 3).alias("cz_code"), F.upper(F.trim("CZ_NAME")).alias("cz_name"),
              F.col("YEAR").cast("int").alias("year"), hazard_group("EVENT_TYPE").alias("hazard"),
              (dollars("DAMAGE_PROPERTY") + dollars("DAMAGE_CROPS")).alias("damage")))

schema = StructType([StructField(c, StringType()) for c in ZONE_FILE_COLUMNS])
zf = (spark.read.csv(f"{base}/raw/nws/", sep="|", header=False, schema=schema, pathGlobFilter="zone_county*.dbx")
      .filter(F.col("FIPS").rlike("^[0-9]{5}$"))
      .withColumn("state_fips", F.substring("FIPS", 1, 2)))
codes = zf.select("state_fips", F.lpad("ZONE", 3, "0").alias("cz_code")).distinct().withColumn("hit", F.lit(True))
zone_names = zf.select("state_fips", F.upper(F.trim("NAME")).alias("cz_name")).distinct().withColumn("zname", F.lit(True))
county_names = zf.select("state_fips", F.upper(F.trim("COUNTY")).alias("cz_name")).distinct().withColumn("cname", F.lit(True))

j = (ev.join(F.broadcast(codes), ["state_fips", "cz_code"], "left")
     .withColumn("matched", F.coalesce("hit", F.lit(False))).drop("hit"))
j.cache()
u = j.filter(~F.col("matched"))
bn = lambda c: F.round(F.sum(c) / 1e9, 2)

print("\n=== 1. zone events: matched by zone number vs not ===")
j.groupBy("matched").agg(F.count("*").alias("events"), bn("damage").alias("damage_$bn")).show()

print("=== 2. unmatched: would a NAME match rescue them? ===")
(u.join(F.broadcast(zone_names), ["state_fips", "cz_name"], "left")
  .join(F.broadcast(county_names), ["state_fips", "cz_name"], "left")
  .groupBy(F.coalesce("zname", F.lit(False)).alias("zone_name_found"),
           F.coalesce("cname", F.lit(False)).alias("county_name_found"))
  .agg(F.count("*").alias("events"), bn("damage").alias("damage_$bn")).show())

print("=== 3. unmatched damage by state (top 12) ===")
u.groupBy("state").agg(F.count("*").alias("events"), bn("damage").alias("damage_$bn")) \
 .orderBy(F.desc("damage_$bn")).show(12, truncate=False)

print("=== 4. unmatched damage ($bn) by year and hazard ===")
u.groupBy("year").pivot("hazard").agg(F.round(F.sum("damage") / 1e9, 1)).orderBy("year").show(20)

print("=== 5. top unmatched zones by damage ===")
u.groupBy("state", "cz_code", "cz_name").agg(
    F.count("*").alias("events"), F.round(F.sum("damage") / 1e6, 0).alias("damage_$m"),
    F.min("year").alias("first_yr"), F.max("year").alias("last_yr")
).orderBy(F.desc("damage_$m")).show(20, truncate=False)

print("=== 6. first lines of the zone file, raw ===")
spark.read.text(f"{base}/raw/nws/").show(3, truncate=False)
spark.stop()
