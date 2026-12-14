"""Clean NOAA Storm Events into one row per (event, county) with damage in dollars.

Reads   <base>/raw/noaa/StormEvents_details-*.csv.gz
        <base>/raw/nws/zone_county_*.dbx    (NWS forecast-zone -> county lookups, one per version)
Writes  <base>/silver/storm_damage          partitioned by year

Why the zone step matters: NOAA records many hurricane, flood and surge events by
NWS forecast zone (CZ_TYPE = 'Z'), not by county. Keeping only county rows would
quietly throw away much of the hurricane damage. Zone events are spread across the
counties the zone touches, split equally (alloc_weight = 1 / number of counties).
See the zone section in main() for how renumbered zones are handled.

Run on a laptop:   spark-submit src/clean_noaa.py
Run on Dataproc:   spark-submit src/clean_noaa.py --base hdfs:///user/<netid>_nyu_edu/georisk
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

# First matching rule wins, so the more specific patterns go first.
HAZARD_RULES = [
    ("hurricane", "hurricane|typhoon|tropical|storm surge"),
    ("flood", "flood"),
    ("tornado", "tornado|funnel|waterspout"),
    ("wildfire", "wildfire"),
    ("winter", "winter|ice storm|blizzard|snow|sleet|freez|frost|cold"),
    ("severe_storm", "thunderstorm|hail|lightning|high wind|strong wind|heavy rain"),
]

# Words stripped from the front of a zone name before comparing it with county names (tier 3).
QUALIFIER_PREFIX = (r"^((UPPER|LOWER|NORTHERN|SOUTHERN|EASTERN|WESTERN|CENTRAL|COASTAL|INLAND|INTERIOR|"
                    r"NORTHWEST|NORTHEAST|SOUTHWEST|SOUTHEAST|NORTH|SOUTH|EAST|WEST|EXTREME|MAINLAND) )+")

# NOAA gives the territories its own state codes instead of the standard FIPS codes FEMA uses (99 for Puerto
# Rico, for example), so their storms never matched FEMA's counties: Hurricane Maria showed $0 damage in all 78
# Puerto Rico counties. Map them by NOAA's state name instead.
TERRITORY_FIPS = {"PUERTO RICO": "72", "VIRGIN ISLANDS": "78", "GUAM": "66", "AMERICAN SAMOA": "60",
                  "NORTHERN MARIANA ISLANDS": "69"}

ZONE_FILE_COLUMNS = ["STATE", "ZONE", "CWA", "NAME", "STATE_ZONE", "COUNTY", "FIPS",
                     "TIME_ZONE", "FE_AREA", "LAT", "LON"]


def fips(col, width):
    """Turn 1, '1', 1.0 or '001' into a zero-padded string like '001'. FIPS codes are text, never numbers."""
    return F.lpad(F.col(col).cast("double").cast("int").cast("string"), width, "0")


def dollars(col):
    """NOAA writes damage as text: '10.00K', '1.5M', '2B', '0', or blank. Convert to a number of dollars."""
    text = F.upper(F.trim(F.col(col)))
    number = F.regexp_extract(text, r"^([0-9.]+)", 1)
    number = F.when(number == "", None).otherwise(number).cast("double")
    multiplier = (F.when(text.endswith("K"), 1e3)
                   .when(text.endswith("M"), 1e6)
                   .when(text.endswith("B"), 1e9)
                   .otherwise(1.0))
    return F.coalesce(number * multiplier, F.lit(0.0))


def norm(col):
    """Upper-case, keep letters only, single spaces: 'St. Johns' -> 'ST JOHNS'."""
    return F.trim(F.regexp_replace(F.regexp_replace(F.upper(F.col(col)), "[^A-Z]", " "), " +", " "))


def with_weights(mapping, keys):
    """Add alloc_weight = 1 / (number of counties) for each key, so a zone's damage is split equally."""
    n = mapping.groupBy(*keys).agg(F.count("*").alias("n"))
    return mapping.join(n, keys).withColumn("alloc_weight", 1.0 / F.col("n")).drop("n")


def hazard_group(col):
    lowered = F.lower(F.col(col))
    expr = F.lit("other")
    for name, pattern in reversed(HAZARD_RULES):
        expr = F.when(lowered.rlike(pattern), name).otherwise(expr)
    return expr


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="data", help="root folder that holds raw/ and silver/")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("georisk_clean_noaa")
             .config("spark.sql.session.timeZone", "UTC")  # keep dates from shifting a day
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")  # hide the INFO chatter so the summary is readable

    # Read everything as text first (no inferSchema: it scans the data twice and guesses wrong on FIPS)
    raw = spark.read.csv(f"{args.base}/raw/noaa/", header=True, pathGlobFilter="StormEvents_details-*.csv.gz",
                         multiLine=True, escape='"')  # narratives contain commas, quotes and line breaks

    events = raw.select(
        F.col("EVENT_ID").cast("long").alias("event_id"),
        F.col("EPISODE_ID").cast("long").alias("episode_id"),     # groups all records of one storm system
        F.col("EVENT_TYPE").alias("event_type"),
        hazard_group("EVENT_TYPE").alias("hazard_group"),
        F.col("CZ_TYPE").alias("cz_type"),                          # C = county, Z = forecast zone, M = marine
        F.coalesce(F.create_map(*[F.lit(x) for kv in TERRITORY_FIPS.items() for x in kv])[F.upper(F.trim("STATE"))],
                   fips("STATE_FIPS", 2)).alias("state_fips"),
        F.upper(F.trim("STATE")).alias("state_name"),               # only for the territory report below
        fips("STATE_FIPS", 2).alias("noaa_state_fips"),
        fips("CZ_FIPS", 3).alias("cz_code"),                        # county code if C, zone number if Z
        F.col("CZ_NAME").alias("cz_name"),
        # Build dates from YEARMONTH + DAY. The BEGIN_DATE_TIME text uses 2-digit years, which Spark reads wrong.
        F.make_date((F.col("BEGIN_YEARMONTH").cast("int") / 100).cast("int"),
                    (F.col("BEGIN_YEARMONTH").cast("int") % 100), F.col("BEGIN_DAY").cast("int")).alias("begin_date"),
        F.make_date((F.col("END_YEARMONTH").cast("int") / 100).cast("int"),
                    (F.col("END_YEARMONTH").cast("int") % 100), F.col("END_DAY").cast("int")).alias("end_date"),
        dollars("DAMAGE_PROPERTY").alias("property_damage_raw"),
        dollars("DAMAGE_CROPS").alias("crop_damage_raw"),
        F.col("YEAR").cast("int").alias("year"),
    )

    # ---------------------------------------------------------------- zone -> county lookup
    # Every zone_county_<valid-date>.dbx file in raw/nws is used. Zone numbers get renumbered over the
    # years, so a zone event is matched in three tiers (the tier is kept in the `zone_match` column):
    #   1. code:        same state + zone number, using the OLDEST file that has it (closest to 2015-2024)
    #   2. zone_name:   same state + zone name (catches zones that kept their name but got a new number)
    #   3. county_name: zone name minus words like UPPER/LOWER/COASTAL equals a county name exactly
    #                   ("LOWER LAFOURCHE" -> Lafourche). Exact only, so "SACRAMENTO VALLEY" is NOT
    #                   matched to Sacramento County.
    # Anything left (renamed regions, Pacific territories) is reported and dropped.
    zone_schema = StructType([StructField(c, StringType()) for c in ZONE_FILE_COLUMNS])
    zf = (
        spark.read.csv(f"{args.base}/raw/nws/", sep="|", header=False, schema=zone_schema,
                       pathGlobFilter="zone_county_*.dbx")
        .filter(F.col("FIPS").rlike("^[0-9]{5}$"))                  # drops a header line if a file has one
        .select(F.substring("FIPS", 1, 2).alias("state_fips"),
                F.lpad(F.col("ZONE"), 3, "0").alias("cz_code"),
                norm("NAME").alias("zone_name"),
                norm("COUNTY").alias("county_name"),
                F.col("FIPS").alias("county_fips"),
                F.regexp_extract(F.input_file_name(), r"zone_county_([0-9-]+)\.dbx", 1).alias("version"))
        .distinct()
    )
    zf.cache()
    print("\n=== zone files used ===")
    zf.groupBy("version").agg(F.countDistinct("state_fips", "cz_code").alias("zones")).orderBy("version").show()

    def oldest_version_map(key):
        first = zf.groupBy("state_fips", key).agg(F.min("version").alias("version"))
        return with_weights(zf.join(first, ["state_fips", key, "version"])
                            .select("state_fips", key, "county_fips").distinct(), ["state_fips", key])

    code_map = oldest_version_map("cz_code")
    name_map = oldest_version_map("zone_name").withColumnRenamed("zone_name", "cz_norm")
    county_map = (zf.select("state_fips", F.col("county_name").alias("cz_stripped"), "county_fips").distinct()
                  .withColumn("alloc_weight", F.lit(1.0)))

    county_events = (events.filter(F.col("cz_type") == "C")
                     .withColumn("county_fips", F.concat("state_fips", "cz_code"))
                     .withColumn("alloc_weight", F.lit(1.0))
                     .withColumn("zone_match", F.lit("county")))

    zone_events = (events.filter(F.col("cz_type") == "Z")
                   .withColumn("cz_norm", norm("cz_name"))
                   .withColumn("cz_stripped", F.trim(F.regexp_replace(F.regexp_replace(
                       F.col("cz_norm"), QUALIFIER_PREFIX, ""), r" (PARISH|COUNTY|BOROUGH)$", ""))))

    # The lookup tables are small, so broadcast them: every worker gets a copy and the big table is not shuffled.
    tier1 = zone_events.join(F.broadcast(code_map), ["state_fips", "cz_code"]).withColumn("zone_match", F.lit("code"))
    left1 = zone_events.join(F.broadcast(code_map.select("state_fips", "cz_code").distinct()),
                             ["state_fips", "cz_code"], "left_anti")
    tier2 = left1.join(F.broadcast(name_map), ["state_fips", "cz_norm"]).withColumn("zone_match", F.lit("zone_name"))
    left2 = left1.join(F.broadcast(name_map.select("state_fips", "cz_norm").distinct()),
                       ["state_fips", "cz_norm"], "left_anti")
    tier3 = left2.join(F.broadcast(county_map), ["state_fips", "cz_stripped"]).withColumn("zone_match", F.lit("county_name"))
    unmatched = left2.join(F.broadcast(county_map.select("state_fips", "cz_stripped").distinct()),
                           ["state_fips", "cz_stripped"], "left_anti")

    # Report what could not be placed before dropping it, so the loss is documented.
    raw_damage = F.col("property_damage_raw") + F.col("crop_damage_raw")
    print("=== zone events with no county match (dropped), by state ===")
    unmatched.groupBy("state_fips").agg(
        F.count("*").alias("events"), F.round(F.sum(raw_damage) / 1e9, 2).alias("damage_$bn")
    ).orderBy(F.desc("damage_$bn")).show(10)

    helpers = ["cz_norm", "cz_stripped"]
    storm_damage = (
        county_events.unionByName(tier1.drop(*helpers))
        .unionByName(tier2.drop(*helpers))
        .unionByName(tier3.drop(*helpers))
        .withColumn("property_damage_usd", F.col("property_damage_raw") * F.col("alloc_weight"))
        .withColumn("crop_damage_usd", F.col("crop_damage_raw") * F.col("alloc_weight"))
        .withColumn("total_damage_usd", F.col("property_damage_usd") + F.col("crop_damage_usd"))
        .drop("property_damage_raw", "crop_damage_raw", "cz_code", "state_name", "noaa_state_fips")
    )
    storm_damage.write.mode("overwrite").partitionBy("year").parquet(f"{args.base}/silver/storm_damage")

    # ---------------------------------------------------------------- quick sanity numbers
    out = spark.read.parquet(f"{args.base}/silver/storm_damage")
    total_raw = events.agg(F.sum(F.col("property_damage_raw") + F.col("crop_damage_raw"))).first()[0] or 0.0
    marine = events.filter(F.col("cz_type") == "M").agg(
        F.sum(F.col("property_damage_raw") + F.col("crop_damage_raw"))).first()[0] or 0.0
    kept = out.agg(F.sum("total_damage_usd")).first()[0] or 0.0
    print("\n=== storm_damage ===")
    print(f"input events: {events.count():,} | output rows: {out.count():,}")
    print(f"damage in raw files: ${total_raw / 1e9:,.2f}bn | kept: ${kept / 1e9:,.2f}bn "
          f"| marine (dropped by design): ${marine / 1e9:,.2f}bn")
    print("\nrows and damage by how the county was found:")
    out.groupBy("zone_match").agg(F.count("*").alias("rows"), F.round(F.sum("total_damage_usd") / 1e9, 2)
                                  .alias("damage_$bn")).orderBy(F.desc("damage_$bn")).show()
    out.groupBy("year").agg(F.round(F.sum("total_damage_usd") / 1e9, 2).alias("damage_$bn")).orderBy("year").show(50)

    print("territories: NOAA's own state code -> the FIPS code we use, and damage placed in counties:")
    placed = (out.filter(F.col("state_fips").isin(list(TERRITORY_FIPS.values())))
                 .groupBy("state_fips").agg(F.round(F.sum("total_damage_usd") / 1e9, 2).alias("placed_$bn")))
    (events.filter(F.col("state_name").isin(list(TERRITORY_FIPS)))
           .groupBy("state_name", "noaa_state_fips", "state_fips")
           .agg(F.count("*").alias("events"), F.round(F.sum(raw_damage) / 1e9, 2).alias("raw_$bn"))
           .join(placed, "state_fips", "left").orderBy("state_name").show(truncate=False))

    spark.stop()


if __name__ == "__main__":
    main()
