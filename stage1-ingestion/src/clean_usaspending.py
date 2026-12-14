"""Clean the USAspending assistance archive (117 GB of CSV) into two Parquet tables.

Reads   <base>/raw/usaspending/FY<year>/*.csv      every federal assistance transaction, FY2015-FY2024
Writes  <base>/bronze/usaspending_assistance       ALL rows, only the ~26 columns we use, as Parquet (by fiscal_year)
        <base>/silver/usaspending_disaster_aid     only disaster-aid transactions, with county and disaster number

Phase 1 (heavy, reads all 117 GB): CSV -> Parquet, done once. Later steps never touch the CSVs again.
Phase 2 (light): pick out disaster aid from the Parquet copy and print a summary. After changing the program
         list below, re-run phase 2 alone with --from-bronze: a minute or two instead of re-reading 117 GB.

A transaction counts as disaster aid (program_group) when, in this order:
  1. its assistance listing number (cfda_number) is one of DISASTER_PROGRAMS, or
  2. its award ID carries a FEMA disaster number (any other FEMA disaster program), or
  3. its program title mentions disaster, hurricane or wildfire, or
  4. its money is tagged with a disaster-supplemental fund code (DEFC; agencies tag these from about FY2020).
COVID-19 relief is left out, but counted in the summary: SBA's COVID loans share a program number with its
storm loans, and COVID money makes FY2020-21 several times bigger than other years.

Columns that link to our other tables:
  county_fips      where the money was used (place of performance), 5 digits; null when state-wide or unknown
  county_basis     county_total = a county-level total (FEMA household aid, USDA payments): trust the county.
                   single_site  = one recipient's address. Right for SBA loans (the borrower's home or business),
                   but for grants to a state agency (FEMA public assistance, HUD's Sandy grants) it is the state
                   agency's office, e.g. Albany for New York, NOT where the damage was. For public assistance by
                   county keep using OpenFEMA's project-level file (silver/fema_pa_aid).
  disaster_number  FEMA's number, read from award IDs like 4619DRCAP00000001 (= DR-4619, California, Public
                   Assistance) or from text like "FEMA-4332-DR" in the description

Test on the smallest year:  spark-submit --deploy-mode client src/clean_usaspending.py --base $GEO --first-year 2015 --last-year 2015
Full run:                   spark-submit --deploy-mode client src/clean_usaspending.py --base $GEO
Phase 2 only:               spark-submit --deploy-mode client src/clean_usaspending.py --base $GEO --from-bronze
Benchmark phase 1 only:     ... --phase1-only --bronze-out $GEO/bench/usa_test   (see scripts/benchmark_usaspending.sh)
"""
import argparse
import time
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

# Our name -> the USAspending column name(s) it may come from (first one found wins).
COLUMNS = {
    "transaction_key": ["assistance_transaction_unique_key"],
    "award_key": ["assistance_award_unique_key"],
    "fain": ["award_id_fain"],
    "uri": ["award_id_uri"],
    "modification_number": ["modification_number"],
    "action_date": ["action_date"],
    "obligation": ["federal_action_obligation"],
    "loan_face_value": ["face_value_of_loan"],
    "loan_subsidy": ["original_loan_subsidy_cost"],
    "defc": ["disaster_emergency_fund_codes_for_overall_award"],
    "awarding_agency": ["awarding_agency_name"],
    "awarding_sub_agency": ["awarding_sub_agency_name"],
    "cfda_number": ["cfda_number", "assistance_listing_number"],
    "cfda_title": ["cfda_title", "assistance_listing_title"],
    "assistance_type": ["assistance_type_code"],
    "record_type": ["record_type_code"],
    "action_type": ["action_type_code"],
    "recipient_name": ["recipient_name"],
    "pop_scope": ["primary_place_of_performance_scope"],
    "pop_state_fips": ["prime_award_transaction_place_of_performance_state_fips_code"],
    "pop_county_fips": ["prime_award_transaction_place_of_performance_county_fips_code",
                        "primary_place_of_performance_county_code"],
    "pop_county_name": ["primary_place_of_performance_county_name"],
    "recipient_state_fips": ["prime_award_transaction_recipient_state_fips_code"],
    "recipient_county_fips": ["prime_award_transaction_recipient_county_fips_code", "recipient_county_code"],
    "description": ["transaction_description"],
}
REQUIRED = ["action_date", "obligation", "cfda_number", "fain", "pop_county_fips"]
MONEY = ["obligation", "loan_face_value", "loan_subsidy"]

# Assistance listing number -> program group. Edit this list, then re-run with --from-bronze.
DISASTER_PROGRAMS = {
    "97.036": "fema_public_assistance",      # Disaster Grants - Public Assistance
    "97.039": "fema_hazard_mitigation",      # Hazard Mitigation Grant
    "97.048": "fema_individual_aid",         # Individuals and Households: housing
    "97.049": "fema_individual_aid",         # Individuals and Households: disaster housing operations
    "97.050": "fema_individual_aid",         # Individuals and Households: other needs
    "97.030": "fema_disaster_loans",         # Community Disaster Loans
    "97.032": "fema_other",                  # Crisis Counseling
    "97.033": "fema_other",                  # Disaster Legal Services
    "97.034": "fema_other",                  # Disaster Unemployment Assistance
    "97.088": "fema_other",                  # Disaster Case Management
    "97.046": "fema_fire_management",        # Fire Management Assistance Grant
    "97.047": "fema_pre_disaster_mitigation", # Pre-Disaster Mitigation / BRIC: spent BEFORE disasters, not aid after one
    "59.008": "sba_disaster_loans",          # SBA Disaster Assistance Loans (homes and businesses)
    "10.054": "usda_emergency",              # Emergency Conservation Program
    "10.923": "usda_emergency",              # Emergency Watershed Protection
}
TITLE_PATTERN = r"disaster|hurricane|wildfire"
# Fund codes from api.usaspending.gov/api/v2/references/def_codes. Disaster supplementals (2017 hurricanes on):
DISASTER_DEFC = ["A", "B", "C", "D", "E", "H", "S", "Y", "4", "AAD", "AAG", "AAI", "AAO", "AAP"]
COVID_DEFC = ["L", "M", "N", "O", "P", "U", "V"]
LOAN_TYPES = ["07", "08"]   # assistance_type_code: 07 direct loan, 08 guaranteed loan


def hdfs_size(spark, path):
    """(bytes, files) under a path, read from HDFS (or the local disk when testing)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return None
    s = fs.getContentSummary(p)
    return s.getLength(), s.getFileCount()


def gb(n):
    return f"{n / 1e9:.2f} GB"


def blank_to_null(col):
    return F.when(col != "", col)


def five_digit_fips(county, state):
    """County FIPS as 5 digits from either a full code ('48201', or '1001' with its zero lost) or a 3-digit code
    plus the 2-digit state. Null when missing, and null for '000' (= the whole state, not one county)."""
    c = F.regexp_replace(F.trim(county), r"\.0$", "")
    s = F.regexp_replace(F.trim(state), r"\.0$", "")
    full = (F.when(c.rlike(r"^\d{4,5}$"), F.lpad(c, 5, "0"))
             .when(c.rlike(r"^\d{1,3}$") & s.rlike(r"^\d{1,2}$"), F.concat(F.lpad(s, 2, "0"), F.lpad(c, 3, "0"))))
    return F.when(~full.endswith("000"), full)


def read_year(spark, base, year):
    """One fiscal year of CSVs, cut down to our columns. Returns (DataFrame, missing column names)."""
    df = (spark.read
          .option("header", True)
          .option("multiLine", True)      # some descriptions contain line breaks inside quotes
          .option("escape", '"')
          .option("pathGlobFilter", "*.csv")
          .csv(f"{base}/raw/usaspending/FY{year}"))
    have = set(df.columns)
    cols, missing = [], []
    for out, candidates in COLUMNS.items():
        src = next((c for c in candidates if c in have), None)
        if src is None:
            missing.append(out)
            cols.append(F.lit(None).cast("string").alias(out))
        else:
            cols.append(F.col(f"`{src}`").alias(out))
    df = df.select(*cols)
    for m in MONEY:
        df = df.withColumn(m, F.col(m).cast("double"))
    df = df.withColumn("action_date", F.to_date("action_date")).withColumn("fiscal_year", F.lit(year))
    return df, missing


def classify(b):
    """Add program_group, is_covid, disaster_number and county columns to the bronze rows."""
    codes = F.expr("transform(split(coalesce(defc, ''), '[;,]'), x -> trim(split(x, ':')[0]))")
    b = (b.withColumn("_codes", codes)
          .withColumn("_covid_defc", F.coalesce(F.arrays_overlap("_codes", F.array(*map(F.lit, COVID_DEFC))), F.lit(False)))
          .withColumn("_disaster_defc", F.coalesce(F.arrays_overlap("_codes", F.array(*map(F.lit, DISASTER_DEFC))), F.lit(False))))

    text = F.upper(F.concat_ws(" ", F.coalesce("cfda_title", F.lit("")), F.coalesce("description", F.lit(""))))
    fain = F.coalesce("fain", F.lit(""))
    is_fema = F.trim("cfda_number").startswith("97.")      # only FEMA award IDs carry FEMA disaster numbers
    from_id = F.when(is_fema, F.coalesce(blank_to_null(F.regexp_extract(fain, r"^(\d{4})(DR|EM|FM)", 1)),
                                         blank_to_null(F.regexp_extract(fain, r"LN(\d{4})[A-Z]{2}", 1))))
    from_text = F.coalesce(blank_to_null(F.regexp_extract(text, r"\b(?:DR|EM|FM)-(\d{4})\b", 1)),
                           blank_to_null(F.regexp_extract(text, r"\b(\d{4})-(?:DR|EM|FM)\b", 1)))
    b = (b.withColumn("disaster_number", F.coalesce(from_id, from_text).cast("int"))
          .withColumn("disaster_number_source", F.when(from_id.isNotNull(), "award_id")
                                                 .when(from_text.isNotNull(), "description"))
          .withColumn("disaster_type", F.when(is_fema, blank_to_null(F.regexp_extract(fain, r"^\d{4}(DR|EM|FM)", 1)))))

    lookup = F.create_map(*[F.lit(x) for pair in DISASTER_PROGRAMS.items() for x in pair])
    b = b.withColumn("program_group", F.coalesce(
        lookup[F.trim("cfda_number")],
        F.when(F.col("disaster_number_source") == "award_id", "fema_other"),
        F.when(F.lower("cfda_title").rlike(TITLE_PATTERN), "other_disaster_program"),
        F.when(F.col("_disaster_defc"), "disaster_fund_code"),
    ))
    covid_text = text.rlike("COVID|CORONAVIRUS")
    b = b.withColumn("is_covid", covid_text | (F.col("_covid_defc") & F.col("disaster_number").isNull()))

    county = five_digit_fips(F.col("pop_county_fips"), F.col("pop_state_fips"))
    return (b.withColumn("county_fips", county)
             .withColumn("state_fips", F.coalesce(F.substring(county, 1, 2),
                                                  blank_to_null(F.lpad(F.regexp_extract(F.coalesce("pop_state_fips", F.lit("")), r"^(\d{1,2})", 1), 2, "0"))))
             .withColumn("recipient_county_fips", five_digit_fips(F.col("recipient_county_fips"), F.col("recipient_state_fips")))
             .withColumn("county_basis",       # can the county be trusted as where the aid went?
                         F.when((F.trim("record_type") == "1") | (F.upper("pop_scope") == "COUNTY-WIDE"), "county_total")
                          .when(county.isNotNull(), "single_site"))
             .withColumn("is_loan", F.trim("assistance_type").isin(LOAN_TYPES))
             .withColumn("kept", F.col("program_group").isNotNull() & ~F.col("is_covid")))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="data")
    p.add_argument("--first-year", type=int, default=2015)
    p.add_argument("--last-year", type=int, default=2024)
    p.add_argument("--from-bronze", action="store_true", help="skip phase 1 and re-use the Parquet copy")
    p.add_argument("--phase1-only", action="store_true", help="stop after CSV -> Parquet (for benchmarks)")
    p.add_argument("--bronze-out", help="where phase 1 writes (default: <base>/bronze/usaspending_assistance)")
    a = p.parse_args()

    spark = (SparkSession.builder.appName("georisk_clean_usaspending")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # rewrite only the years we process
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    bronze = a.bronze_out or f"{a.base}/bronze/usaspending_assistance"
    silver = f"{a.base}/silver/usaspending_disaster_aid"
    years = list(range(a.first_year, a.last_year + 1))
    t_start = time.time()

    # ---------------------------------------------------------------- phase 1: CSV -> Parquet (all rows)
    raw_bytes = raw_files = 0
    if not a.from_bronze:
        frames = []
        for y in years:
            size = hdfs_size(spark, f"{a.base}/raw/usaspending/FY{y}")
            if size is None:
                print(f"FY{y}: no raw folder, skipping")
                continue
            raw_bytes += size[0]
            raw_files += size[1] - 1      # minus the _DONE marker
            df, missing = read_year(spark, a.base, y)
            print(f"FY{y}: {gb(size[0])} in {size[1] - 1} files; columns not found: {missing or 'none'}")
            bad = [m for m in missing if m in REQUIRED]
            if bad:
                raise SystemExit(f"FY{y} is missing required columns {bad}: paste this output to Claude")
            frames.append(df)
        if not frames:
            raise SystemExit("no USAspending folders found under raw/usaspending")
        everything = reduce(DataFrame.unionByName, frames)
        # No repartition: each CSV is read by one task and belongs to one fiscal year, so each task writes one file.
        everything.write.mode("overwrite").partitionBy("fiscal_year").parquet(bronze)
    t_bronze = time.time()
    if a.phase1_only:
        bz = hdfs_size(spark, bronze)
        print(f"\nraw CSV read: {gb(raw_bytes)} in {raw_files} files")
        print(f"phase 1, CSV -> Parquet: {t_bronze - t_start:.0f} s")
        print(f"Parquet written: {gb(bz[0])} in {bz[1]} files")
        print(f"Spark app: {spark.sparkContext.applicationId}")
        spark.stop()
        return

    # ---------------------------------------------------------------- phase 2: pick out disaster aid
    b = classify(spark.read.parquet(bronze).filter(F.col("fiscal_year").between(a.first_year, a.last_year)))
    keep_cols = ["fiscal_year", "action_date", "program_group", "cfda_number", "cfda_title", "assistance_type",
                 "is_loan", F.col("obligation").alias("obligation_usd"),
                 F.col("loan_face_value").alias("loan_face_value_usd"), F.col("loan_subsidy").alias("loan_subsidy_usd"),
                 "disaster_number", "disaster_type", "disaster_number_source", "county_fips", "county_basis", "state_fips",
                 "pop_scope", "pop_county_name", "recipient_county_fips", "recipient_name", "awarding_agency",
                 "awarding_sub_agency", "fain", "uri", "award_key", "transaction_key", "modification_number",
                 "record_type", "action_type", "defc", "description"]
    (b.filter("kept").select(*keep_cols)
      .repartition("fiscal_year")              # one file per year (the small-files lesson from the panel)
      .write.mode("overwrite").partitionBy("fiscal_year").parquet(silver))
    t_silver = time.time()

    # ---------------------------------------------------------------- summary
    bn = lambda c: F.round(F.sum(c) / 1e9, 2)
    print("\n=== size ===")
    if not a.from_bronze:
        print(f"raw CSV read:      {gb(raw_bytes)} in {raw_files} files (FY{years[0]}-FY{years[-1]})")
        print(f"phase 1, CSV -> Parquet: {t_bronze - t_start:.0f} s")
    bz, sv = hdfs_size(spark, bronze), hdfs_size(spark, silver)
    print(f"bronze Parquet:    {gb(bz[0])} in {bz[1]} files (all years in the folder)"
          + (f"; CSV/Parquet = {raw_bytes / bz[0]:.1f}x" if raw_bytes and not a.from_bronze and years == list(range(2015, 2025)) else ""))
    print(f"silver disaster aid: {sv[0] / 1e6:.1f} MB in {sv[1]} files")
    print(f"phase 2, filter + write: {t_silver - t_bronze:.0f} s")

    print("\n=== every transaction, by fiscal year ($bn = federal_action_obligation; loans_$bn = loan face value) ===")
    (b.groupBy("fiscal_year").agg(
        F.count("*").alias("rows"),
        bn("obligation").alias("all_$bn"),
        bn(F.when(F.col("is_covid"), F.col("obligation"))).alias("covid_$bn"),
        bn(F.when(F.col("is_covid"), F.col("loan_face_value"))).alias("covid_loans_$bn"),
        F.sum(F.col("kept").cast("int")).alias("kept_rows"),
        bn(F.when(F.col("kept"), F.col("obligation"))).alias("kept_$bn"),
        bn(F.when(F.col("kept"), F.col("loan_face_value"))).alias("kept_loans_$bn"),
        F.sum(F.col("action_date").isNull().cast("int")).alias("rows_no_date"),
    ).orderBy("fiscal_year").show(20, False))

    s = spark.read.parquet(silver).filter(F.col("fiscal_year").between(a.first_year, a.last_year))
    print("=== disaster aid kept, by program group ===")
    (s.groupBy("program_group").agg(
        F.count("*").alias("rows"),
        bn("obligation_usd").alias("obligation_$bn"),
        bn("loan_face_value_usd").alias("loan_face_$bn"),
        F.round(F.avg(F.col("county_fips").isNotNull().cast("int")) * 100, 1).alias("pct_rows_with_county"),
        F.round(F.sum(F.when(F.col("county_fips").isNotNull(), F.col("obligation_usd")))
                / F.when(F.sum("obligation_usd") != 0, F.sum("obligation_usd")) * 100, 1).alias("pct_$_with_county"),
        F.round(F.avg((F.col("county_basis") == "county_total").cast("int")) * 100, 1).alias("pct_rows_county_total"),
        F.round(F.avg(F.col("disaster_number").isNotNull().cast("int")) * 100, 1).alias("pct_rows_with_disaster_no"),
    ).orderBy(F.desc("obligation_$bn")).show(30, False))

    print("=== top 20 programs kept, by dollars ===")
    (s.groupBy("program_group", "cfda_number", F.substring("cfda_title", 1, 60).alias("title"))
      .agg(F.count("*").alias("rows"), bn("obligation_usd").alias("obligation_$bn"), bn("loan_face_value_usd").alias("loan_face_$bn"))
      .orderBy(F.desc("obligation_$bn")).show(20, False))

    print("=== where the money was used (place-of-performance scope), kept rows ===")
    (s.groupBy("pop_scope").agg(F.count("*").alias("rows"), bn("obligation_usd").alias("obligation_$bn"))
      .orderBy(F.desc("rows")).show(20, False))

    print("=== 3 example rows per program group ===")
    w = Window.partitionBy("program_group").orderBy(F.desc("obligation_usd"))
    (s.withColumn("_rn", F.row_number().over(w)).filter("_rn <= 3")
      .select("program_group", "fain", "disaster_number", "county_fips", "county_basis", "pop_scope", "record_type",
              F.round("obligation_usd").alias("obligation_usd"), F.substring("description", 1, 50).alias("description"))
      .orderBy("program_group", "_rn").show(60, False))

    print(f"total time: {time.time() - t_start:.0f} s | Spark app: {spark.sparkContext.applicationId}")
    spark.stop()


if __name__ == "__main__":
    main()
