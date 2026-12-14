"""Clean the two OpenFEMA files into Parquet tables for the team.

Reads   <base>/raw/fema/DisasterDeclarationsSummaries.parquet
        <base>/raw/fema/PublicAssistanceFundedProjectsDetails.parquet
Writes  <base>/silver/declarations      one row per (disaster, county)
        <base>/silver/fema_pa_aid       one row per funded project

Run on a laptop:   spark-submit src/clean_fema.py
Run on Dataproc:   spark-submit src/clean_fema.py --base hdfs:///user/<netid>_nyu_edu/georisk
"""
import argparse

from pyspark.sql import SparkSession, functions as F


def fips(col, width):
    """Turn 1, '1', 1.0 or '001' into a zero-padded string like '001'. FIPS codes are text, never numbers."""
    return F.lpad(F.col(col).cast("double").cast("int").cast("string"), width, "0")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="data", help="root folder that holds raw/ and silver/")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("georisk_clean_fema")
             .config("spark.sql.session.timeZone", "UTC")  # keep dates from shifting a day
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")  # hide the INFO chatter so the summary is readable
    raw, silver = f"{args.base}/raw/fema", f"{args.base}/silver"

    # ---------------------------------------------------------------- declarations
    dds = spark.read.parquet(f"{raw}/DisasterDeclarationsSummaries.parquet")
    dds.printSchema()  # if a column below is missing, compare against this output

    declarations = (
        dds.withColumn("state_fips", fips("fipsStateCode", 2))
        .withColumn("county3", fips("fipsCountyCode", 3))
        .select(
            F.col("disasterNumber").cast("int").alias("disaster_number"),
            F.col("declarationType").alias("declaration_type"),        # DR = major disaster, EM = emergency, FM = fire
            F.col("incidentType").alias("incident_type"),              # Hurricane, Flood, Fire, ...
            F.to_date("declarationDate").alias("declaration_date"),
            F.to_date("incidentBeginDate").alias("incident_begin"),
            F.to_date("incidentEndDate").alias("incident_end"),        # can be null for ongoing incidents
            "state_fips",
            F.concat("state_fips", "county3").alias("county_fips"),
            (F.col("county3") == "000").alias("is_statewide"),         # 000 = whole state, not one county
            F.col("designatedArea").alias("designated_area"),
            F.col("iaProgramDeclared").cast("boolean").alias("ia_declared"),   # individual assistance
            F.col("paProgramDeclared").cast("boolean").alias("pa_declared"),   # public assistance
            F.col("hmProgramDeclared").cast("boolean").alias("hm_declared"),   # hazard mitigation
        )
        .dropDuplicates(["disaster_number", "county_fips"])
    )
    declarations.coalesce(1).write.mode("overwrite").parquet(f"{silver}/declarations")

    # ---------------------------------------------------------------- public assistance aid
    pa = spark.read.parquet(f"{raw}/PublicAssistanceFundedProjectsDetails.parquet")
    pa.printSchema()

    pa_aid = (
        pa.withColumn("state_fips", fips("stateNumberCode", 2))
        .withColumn("county3", F.coalesce(fips("countyCode", 3), F.lit("000")))
        .select(
            F.col("disasterNumber").cast("int").alias("disaster_number"),
            F.col("pwNumber").cast("string").alias("project_number"),
            F.col("incidentType").alias("incident_type"),
            F.col("damageCategoryCode").alias("damage_category"),     # A-B emergency work, C-G permanent work
            "state_fips",
            F.concat("state_fips", "county3").alias("county_fips"),
            (F.col("county3") == "000").alias("is_statewide"),
            F.col("federalShareObligated").cast("double").alias("federal_share_usd"),
            F.to_date("firstObligationDate").alias("first_obligated_date"),
            F.to_date("lastObligationDate").alias("last_obligated_date"),
            F.year(F.to_date("declarationDate")).alias("declaration_year"),
        )
    )
    pa_aid.write.mode("overwrite").partitionBy("declaration_year").parquet(f"{silver}/fema_pa_aid")

    # ---------------------------------------------------------------- quick sanity numbers
    d = spark.read.parquet(f"{silver}/declarations")
    a = spark.read.parquet(f"{silver}/fema_pa_aid")
    print("\n=== declarations ===")
    print("rows:", d.count(), "| disasters:", d.select("disaster_number").distinct().count(),
          "| statewide rows:", d.filter("is_statewide").count())
    print("\n=== fema_pa_aid ===")
    a.agg(
        F.count("*").alias("projects"),
        F.round(F.sum("federal_share_usd") / 1e9, 2).alias("federal_share_$bn"),
        F.round(F.sum(F.when(F.col("is_statewide"), F.col("federal_share_usd"))) / F.sum("federal_share_usd") * 100, 1)
        .alias("pct_dollars_statewide"),
    ).show()

    spark.stop()


if __name__ == "__main__":
    main()
