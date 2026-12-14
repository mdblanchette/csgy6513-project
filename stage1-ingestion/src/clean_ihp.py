"""Clean FEMA's household-aid file (Individuals and Households Program, 26.3M registrations, 10.5 GB of CSV).

Reads   <base>/raw/fema_ihp/IndividualsAndHouseholdsProgramValidRegistrations.csv
Writes  <base>/silver/fema_ihp_registrations   one row per household that applied, typed (by declaration_year)
        <base>/silver/fema_ihp_by_county       one row per (disaster, county): households, aid, FEMA-verified loss

Each row of the raw file is one household's valid registration after a major disaster (DR1439, 2002, onward).
Amounts are FEMA AWARDS (approved), not payments: ihpAmount = haAmount (housing) + onaAmount (other needs).
rpfvl / ppfvl are FEMA inspectors' verified loss to the home and to belongings: a second, independent measure of
damage that we can compare with NOAA's storm damage estimates.

Run on Dataproc:  spark-submit --deploy-mode client src/clean_ihp.py --base $GEO
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F

STATE_FIPS = {  # for the rare row whose county code has only 3 digits
    "AL": "01", "AK": "02", "AZ": "04", "AR": "05", "CA": "06", "CO": "08", "CT": "09", "DE": "10", "DC": "11",
    "FL": "12", "GA": "13", "HI": "15", "ID": "16", "IL": "17", "IN": "18", "IA": "19", "KS": "20", "KY": "21",
    "LA": "22", "ME": "23", "MD": "24", "MA": "25", "MI": "26", "MN": "27", "MS": "28", "MO": "29", "MT": "30",
    "NE": "31", "NV": "32", "NH": "33", "NJ": "34", "NM": "35", "NY": "36", "NC": "37", "ND": "38", "OH": "39",
    "OK": "40", "OR": "41", "PA": "42", "RI": "44", "SC": "45", "SD": "46", "TN": "47", "TX": "48", "UT": "49",
    "VT": "50", "VA": "51", "WA": "53", "WV": "54", "WI": "55", "WY": "56", "AS": "60", "FM": "64", "GU": "66",
    "MH": "68", "MP": "69", "PW": "70", "PR": "72", "VI": "78",
}


def flag(col):
    """'1', 'true', 'True', 'Y' ... -> True; '0', 'false' ... -> False; blank -> null."""
    v = F.lower(F.trim(F.col(col)))
    return F.when(v.isin("1", "true", "t", "yes", "y"), True).when(v.isin("0", "false", "f", "no", "n"), False)


def money(col):
    return F.col(col).cast("double")


def day(col):
    """'2017-08-25T00:00:00.000Z' -> 2017-08-25. Impossible dates (a few rows say e.g. year 0001) become null:
    the file starts in 2002, and Spark 3 refuses to write dates before 1582 to Parquet anyway."""
    d = F.to_date(F.substring(F.col(col), 1, 10))
    return F.when(d.between(F.lit("2000-01-01").cast("date"), F.lit("2030-12-31").cast("date")), d)


def date_dropped(col):
    """True when the raw file had a date here that day() threw away."""
    raw = F.trim(F.col(col))
    return F.coalesce(raw.isNotNull() & (raw != "") & day(col).isNull(), F.lit(False))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="data")
    a = p.parse_args()

    spark = (SparkSession.builder.appName("georisk_clean_ihp")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")   # safety net for odd dates
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    raw = f"{a.base}/raw/fema_ihp"
    silver = f"{a.base}/silver"

    # One big CSV with no line breaks inside fields, so Spark can split it into ~128 MB pieces and read them
    # in parallel (unlike USAspending's multi-line CSVs, where each file had to be read by a single task).
    df = (spark.read.option("header", True).option("escape", '"').option("pathGlobFilter", "*.csv").csv(raw))

    state_map = F.create_map(*[F.lit(x) for kv in STATE_FIPS.items() for x in kv])
    code = F.regexp_replace(F.trim(F.col("fips")), r"\.0$", "")
    county = (F.when(code.rlike(r"^\d{4,5}$"), F.lpad(code, 5, "0"))
               .when(code.rlike(r"^\d{1,3}$"),
                     F.concat(state_map[F.upper(F.trim("damagedStateAbbreviation"))], F.lpad(code, 3, "0"))))
    county = F.when(~county.endswith("000"), county)

    reg = df.select(
        F.col("disasterNumber").cast("int").alias("disaster_number"),
        F.col("incidentTypeCode").alias("incident_type_code"),
        day("declarationDate").alias("declaration_date"),
        F.upper(F.trim("damagedStateAbbreviation")).alias("state"),
        F.col("county").alias("county_name"),
        county.alias("county_fips"),
        F.col("fips").alias("fips_raw"),
        F.col("damagedCity").alias("city"),
        F.col("damagedZipCode").alias("zip"),
        F.col("applicantAge").alias("applicant_age"),
        F.col("householdComposition").cast("int").alias("household_size"),
        F.col("grossIncome").alias("gross_income"),
        F.col("ownRent").alias("own_rent"),                         # O = owner, R = renter
        F.col("residenceType").alias("residence_type"),
        flag("primaryResidence").alias("primary_residence"),
        flag("homeOwnersInsurance").alias("homeowners_insurance"),
        flag("floodInsurance").alias("flood_insurance"),
        flag("ihpEligible").alias("ihp_eligible"),
        money("ihpAmount").alias("ihp_usd"),                        # housing + other needs, awarded
        money("haAmount").alias("housing_usd"),
        money("onaAmount").alias("other_needs_usd"),
        money("repairAmount").alias("repair_usd"),
        money("replacementAmount").alias("replacement_usd"),
        money("rentalAssistanceAmount").alias("rental_usd"),
        money("personalPropertyAmount").alias("personal_property_usd"),
        money("rpfvl").alias("verified_loss_home_usd"),             # FEMA-verified loss, real property
        money("ppfvl").alias("verified_loss_belongings_usd"),       # FEMA-verified loss, personal property
        flag("destroyed").alias("destroyed"),
        flag("floodDamage").alias("flood_damage"),
        flag("sbaApproved").alias("sba_approved"),
        day("appliedDate").alias("applied_date"),
        (date_dropped("declarationDate") | date_dropped("appliedDate")).alias("date_dropped"),
        F.col("id"),
    ).withColumn("declaration_year", F.year("declaration_date"))

    (reg.repartition("declaration_year")            # one file per year
        .write.mode("overwrite").partitionBy("declaration_year").parquet(f"{silver}/fema_ihp_registrations"))
    t1 = time.time()

    r = spark.read.parquet(f"{silver}/fema_ihp_registrations")
    keys = ["disaster_number", "county_fips"]
    by_county = (r.filter(F.col("county_fips").isNotNull()).groupBy(*keys).agg(
        F.first("state", ignorenulls=True).alias("state"),
        F.first("county_name", ignorenulls=True).alias("county_name"),
        F.first("incident_type_code", ignorenulls=True).alias("incident_type_code"),
        F.min("declaration_date").alias("declaration_date"),
        F.count("*").alias("households_registered"),
        F.sum(F.col("ihp_eligible").cast("int")).alias("households_eligible"),
        F.sum("ihp_usd").alias("ihp_usd"),
        F.sum("housing_usd").alias("ihp_housing_usd"),
        F.sum("other_needs_usd").alias("ihp_other_needs_usd"),
        F.sum(F.coalesce("verified_loss_home_usd", F.lit(0.0)) + F.coalesce("verified_loss_belongings_usd", F.lit(0.0)))
         .alias("fema_verified_loss_usd"),
        F.sum(F.col("destroyed").cast("int")).alias("homes_destroyed"),
        F.sum((F.col("own_rent") == "R").cast("int")).alias("renter_households"),
        F.sum(F.col("homeowners_insurance").cast("int")).alias("homeowners_insured"),
        F.sum(F.col("flood_insurance").cast("int")).alias("flood_insured"),
        F.sum(F.col("sba_approved").cast("int")).alias("sba_approved"),
        F.min("applied_date").alias("first_applied"),
        F.max("applied_date").alias("last_applied"),
    ))
    by_county.coalesce(1).write.mode("overwrite").parquet(f"{silver}/fema_ihp_by_county")
    t2 = time.time()

    # ---------------------------------------------------------------- summary
    bn = lambda c: F.round(F.sum(c) / 1e9, 2)
    jvm = spark._jvm
    def size(path):
        pth = jvm.org.apache.hadoop.fs.Path(path)
        s = pth.getFileSystem(spark._jsc.hadoopConfiguration()).getContentSummary(pth)
        return s.getLength(), s.getFileCount()

    print("\n=== size ===")
    rb, rf = size(raw)
    pb, pf = size(f"{silver}/fema_ihp_registrations")
    cb, cf = size(f"{silver}/fema_ihp_by_county")
    print(f"raw CSV: {rb / 1e9:.2f} GB | registrations Parquet: {pb / 1e9:.2f} GB in {pf} files "
          f"({rb / pb:.1f}x smaller) | by_county: {cb / 1e6:.1f} MB")
    print(f"CSV -> Parquet: {t1 - t0:.0f} s | county roll-up: {t2 - t1:.0f} s")

    print("\n=== quality checks ===")
    r.agg(
        F.count("*").alias("registrations"),
        F.sum((F.coalesce(F.trim("id"), F.lit("")) == "").cast("int")).alias("rows_missing_id"),
        F.sum(F.col("date_dropped").cast("int")).alias("rows_with_impossible_date"),
        F.round(F.avg(F.col("county_fips").isNotNull().cast("int")) * 100, 2).alias("pct_with_county"),
        F.round(F.avg(F.col("disaster_number").isNotNull().cast("int")) * 100, 2).alias("pct_with_disaster"),
        F.round(F.avg(F.col("ihp_eligible").isNotNull().cast("int")) * 100, 2).alias("pct_eligible_flag_read"),
    ).show(truncate=False)
    print("county code formats in the raw file (digits -> rows):")
    (r.groupBy(F.length(F.regexp_replace(F.trim("fips_raw"), r"\.0$", "")).alias("digits")).count()
      .orderBy("digits").show())

    print("=== by declaration year ===")
    (r.groupBy("declaration_year").agg(
        F.count("*").alias("households"),
        F.sum(F.col("ihp_eligible").cast("int")).alias("eligible"),
        bn("ihp_usd").alias("ihp_$bn"),
        bn(F.coalesce("verified_loss_home_usd", F.lit(0.0)) + F.coalesce("verified_loss_belongings_usd", F.lit(0.0)))
         .alias("verified_loss_$bn"),
    ).orderBy("declaration_year").show(30, False))

    print("=== top 10 disasters by household aid ===")
    c = spark.read.parquet(f"{silver}/fema_ihp_by_county")
    (c.groupBy("disaster_number").agg(
        F.max_by("state", "households_registered").alias("state"),     # the state with the most households
        F.max_by("incident_type_code", "households_registered").alias("type"),
        F.min("declaration_date").alias("declared"), F.count("*").alias("counties"),
        F.sum("households_registered").alias("households"), bn("ihp_usd").alias("ihp_$bn"),
        bn("fema_verified_loss_usd").alias("verified_loss_$bn"))
      .orderBy(F.desc("ihp_$bn")).show(10, False))
    print(f"by_county rows: {c.count():,} | total time: {time.time() - t0:.0f} s | Spark app: "
          f"{spark.sparkContext.applicationId}")
    spark.stop()


if __name__ == "__main__":
    main()
