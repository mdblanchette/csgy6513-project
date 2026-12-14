"""Handoff 2: build the county-disaster panel from the three silver tables.

Reads   <base>/silver/declarations, <base>/silver/fema_pa_aid, <base>/silver/storm_damage,
        <base>/silver/fema_ihp_by_county (household aid), <base>/silver/usaspending_disaster_aid (SBA, USDA)
Writes  <base>/gold/county_disaster_panel      partitioned by year

One row per CASE, in two kinds:
  declared   = one FEMA major disaster (DR) x one designated county. Carries the NOAA storm damage recorded in
               that county during the incident period, all FEMA public assistance for it, and how fast it came.
  undeclared = one NOAA storm episode x one county that had damage but matched no declaration. This is the
               comparison group: storms of the same kind that got no federal declaration.

How a storm is linked to a disaster (the time-window join):
  1. Storm rows are first rolled up to one row per (county, NOAA episode): "reduce before you join".
  2. Each episode is joined to the declarations for the same county (equality on county_fips), then kept only
     if its dates overlap the incident period, widened by --buffer-days on each side. An incident with no end
     date is treated as lasting --open-end-days.
  3. An episode that overlaps two disasters is given to ONE: the one whose hazard matches, then the one whose
     incident began closest in time. So no damage is ever counted twice.

Scope, chosen to avoid double counting and to match the NOAA years:
  - DR (major disaster) declarations only. EM/FM declarations often cover the same storm as a DR.
  - Weather incident types only (COVID-19 and other non-weather incidents are left out).
  - County-level designations only (statewide rows are left out; they hold 3.3% of aid dollars).
  - Incidents that began in --first-year .. --last-year.

Federal money per declared case, in four columns plus a total:
  aid_total_usd        FEMA public assistance (rebuilding public facilities), from FEMA's project file
  ihp_usd              FEMA household aid (housing + other needs), from FEMA's household file
  usda_disaster_usd    USDA emergency conservation, watershed protection, wildfire/hurricane indemnity
  federal_grants_usd   = the three above: the numerator of the funding-to-damage ratio
  sba_loans_usd        SBA disaster loans to homes and businesses (repayable, so kept out of the grants total)
SBA and USDA money (from USAspending) carries no FEMA disaster number, so it is linked by place and time: each
transaction goes to the most recent declared case in its county whose incident began at most --usa-window-days
before it. FEMA's own estimate of damage to homes (fema_verified_loss_usd) comes with the household file.

Two hazard labels: fema_hazard = the disaster's FEMA incident type (declared cases only); storm_hazard = the NOAA
hazard with the most damage in the case (e.g. Harvey's damage was mostly recorded as flash flooding).

Run on Dataproc:  spark-submit --deploy-mode client src/build_panel.py --base $GEO
Add --explain to print Spark's physical plan for the time-window join (for the benchmark slides).
scripts/benchmark_panel.sh reruns this build under different settings (--out, --no-compact, --no-broadcast).
"""
import argparse
import time

from pyspark.sql import SparkSession, Window, functions as F

WEATHER_INCIDENTS = ["hurricane", "typhoon", "tropical storm", "tropical depression", "coastal storm", "flood",
                     "severe storm", "severe storms", "severe storm(s)", "tornado", "fire", "winter storm",
                     "snowstorm", "severe ice storm", "freezing", "mud/landslide", "drought"]

# FEMA incident type -> the same hazard groups clean_noaa.py uses. First match wins.
FEMA_HAZARD_RULES = [
    ("hurricane", "hurricane|typhoon|tropical|coastal"),
    ("flood", "flood"),
    ("tornado", "tornado"),
    ("wildfire", "fire"),
    ("winter", "winter|snow|ice|freez"),
    ("severe_storm", "severe storm"),
]
NAME_TIERS = ["zone_name", "county_name"]     # storm_damage.zone_match values placed by name, not number
AID_MILESTONES = [(6, 182), (12, 365), (24, 730), (36, 1095)]   # (months, days after declaration)
USDA_EVENT_PROGRAMS = ["10.054", "10.923", "10.120"]   # emergency conservation, watershed protection, WHIP
# Left out on purpose: drought livestock payments (10.109) and the non-insured crop program (10.451), which are not
# tied to one storm and would be pinned on whatever disaster happened in the county before them.


def fema_hazard(col):
    lowered = F.lower(F.col(col))
    expr = F.lit("other")
    for name, pattern in reversed(FEMA_HAZARD_RULES):
        expr = F.when(lowered.rlike(pattern), name).otherwise(expr)
    return expr


def top_by_damage(df, keys, label_col, damage_col, out_name):
    """For each key, the label with the most damage (ties broken alphabetically)."""
    w = Window.partitionBy(*keys).orderBy(F.desc(damage_col), F.col(label_col))
    return (df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1)
              .select(*keys, F.col(label_col).alias(out_name)))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="data")
    p.add_argument("--first-year", type=int, default=2015)
    p.add_argument("--last-year", type=int, default=2024)
    p.add_argument("--buffer-days", type=int, default=2)
    p.add_argument("--open-end-days", type=int, default=30)
    p.add_argument("--snapshot", default="2026-11-27", help="date the FEMA files were downloaded")
    p.add_argument("--usa-window-days", type=int, default=730,
                   help="how long after an incident SBA/USDA money still counts toward it")
    p.add_argument("--explain", action="store_true", help="print the physical plan of the time-window join")
    p.add_argument("--out", help="output folder (default <base>/gold/county_disaster_panel)")
    p.add_argument("--no-compact", action="store_true",
                   help="write the way the first build did (many small files), for the benchmark's 'before'")
    p.add_argument("--no-broadcast", action="store_true",
                   help="do not broadcast the declarations; pair with spark.sql.autoBroadcastJoinThreshold=-1")
    a = p.parse_args()

    spark = (SparkSession.builder.appName("georisk_build_panel")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    started = time.time()
    silver = f"{a.base}/silver"

    # ------------------------------------------------------------------ declarations in scope
    decl = (
        spark.read.parquet(f"{silver}/declarations")
        .filter((F.col("declaration_type") == "DR") & ~F.col("is_statewide")
                & F.lower(F.col("incident_type")).isin(WEATHER_INCIDENTS)
                & F.year("incident_begin").between(a.first_year, a.last_year))
        .withColumn("decl_hazard", fema_hazard("incident_type"))
        .withColumn("window_start", F.date_sub("incident_begin", a.buffer_days))
        .withColumn("window_end", F.date_add(
            F.coalesce("incident_end", F.date_add("incident_begin", a.open_end_days)), a.buffer_days))
    )
    decl.cache()

    # ------------------------------------------------------------------ storms, rolled up to (county, episode)
    storms = (spark.read.parquet(f"{silver}/storm_damage")
              .filter(F.col("year").between(a.first_year, a.last_year)))      # reads only those year folders
    units = storms.groupBy("state_fips", "county_fips", "episode_id").agg(
        F.min("begin_date").alias("first_event_date"),
        F.max("end_date").alias("last_event_date"),
        F.count("*").alias("n_events"),
        F.sum("total_damage_usd").alias("damage_total_usd"),
        F.sum("property_damage_usd").alias("property_damage_usd"),
        F.sum("crop_damage_usd").alias("crop_damage_usd"),
        F.sum(F.when(F.col("zone_match").isin(NAME_TIERS), F.col("total_damage_usd")).otherwise(0.0))
         .alias("name_matched_usd"),
    )
    unit_hazard = top_by_damage(
        storms.groupBy("county_fips", "episode_id", "hazard_group").agg(F.sum("total_damage_usd").alias("d")),
        ["county_fips", "episode_id"], "hazard_group", "d", "main_hazard")
    units = units.join(unit_hazard, ["county_fips", "episode_id"])
    units.cache()

    # ------------------------------------------------------------------ the time-window join
    # Equality on county first (so Spark never compares every storm with every disaster), then the date overlap.
    # The declarations side is small, so it is broadcast to every worker instead of shuffling the storms.
    decl_side = decl.select("county_fips", "disaster_number", "decl_hazard", "incident_begin",
                            "window_start", "window_end")
    if not a.no_broadcast:
        decl_side = F.broadcast(decl_side)
    candidates = (
        units.join(decl_side, "county_fips")
        .where((F.col("first_event_date") <= F.col("window_end"))
               & (F.col("last_event_date") >= F.col("window_start")))
        .withColumn("hazard_match", (F.col("main_hazard") == F.col("decl_hazard")).cast("int"))
        .withColumn("days_apart", F.abs(F.datediff("first_event_date", "incident_begin")))
    )
    best = Window.partitionBy("county_fips", "episode_id").orderBy(
        F.desc("hazard_match"), F.asc("days_apart"), F.asc("disaster_number"))
    links = (candidates.withColumn("_rn", F.row_number().over(best)).filter(F.col("_rn") == 1)
             .select("county_fips", "episode_id", "disaster_number"))
    if a.explain:
        print("\n=== physical plan: time-window join ===")
        links.explain("formatted")

    linked = units.join(links, ["county_fips", "episode_id"], "left")
    linked.cache()

    # ------------------------------------------------------------------ damage per declared case
    to_disaster = linked.filter(F.col("disaster_number").isNotNull())
    case_keys = ["disaster_number", "county_fips"]
    damage = to_disaster.groupBy(*case_keys).agg(
        F.countDistinct("episode_id").alias("n_episodes"),
        F.sum("n_events").alias("n_events"),
        F.sum("damage_total_usd").alias("damage_total_usd"),
        F.sum("property_damage_usd").alias("property_damage_usd"),
        F.sum("crop_damage_usd").alias("crop_damage_usd"),
        F.sum("name_matched_usd").alias("name_matched_usd"),
        F.min("first_event_date").alias("first_event_date"),
        F.max("last_event_date").alias("last_event_date"),
    )
    case_hazard = top_by_damage(
        to_disaster.groupBy(*case_keys, "main_hazard").agg(F.sum("damage_total_usd").alias("d")),
        case_keys, "main_hazard", "d", "storm_hazard")

    # ------------------------------------------------------------------ aid per declared case, and how fast it came
    pa = (spark.read.parquet(f"{silver}/fema_pa_aid").filter(~F.col("is_statewide"))
          .join(decl.select(*case_keys, "declaration_date"), case_keys))
    lag = F.datediff("first_obligated_date", "declaration_date")
    aid = pa.groupBy(*case_keys).agg(
        F.count("*").alias("n_projects"),
        F.sum("federal_share_usd").alias("aid_total_usd"),
        F.min("first_obligated_date").alias("first_aid_date"),
        *[F.sum(F.when(lag <= days, F.col("federal_share_usd")).otherwise(0.0)).alias(f"aid_{m}m_usd")
          for m, days in AID_MILESTONES],
    )
    # Date by which half of the (dated) aid had been committed: running total over projects in date order.
    dated = pa.filter(F.col("first_obligated_date").isNotNull())
    running = Window.partitionBy(*case_keys).orderBy("first_obligated_date").rowsBetween(
        Window.unboundedPreceding, Window.currentRow)
    half = (dated.withColumn("cum", F.sum("federal_share_usd").over(running))
                 .withColumn("tot", F.sum("federal_share_usd").over(Window.partitionBy(*case_keys)))
                 .filter((F.col("tot") > 0) & (F.col("cum") >= 0.5 * F.col("tot")))
                 .groupBy(*case_keys).agg(F.min("first_obligated_date").alias("half_aid_date")))

    # ------------------------------------------------------------------ household aid (FEMA IHP), by disaster and county
    ihp = (spark.read.parquet(f"{silver}/fema_ihp_by_county")
           .select(*case_keys, "households_registered", "households_eligible", "ihp_usd", "ihp_housing_usd",
                   "ihp_other_needs_usd", "fema_verified_loss_usd", "homes_destroyed"))

    # ------------------------------------------------------------------ SBA loans and USDA payments (USAspending)
    usa = (spark.read.parquet(f"{silver}/usaspending_disaster_aid")
           .filter(F.col("county_fips").isNotNull() & F.col("action_date").isNotNull())
           .withColumn("source", F.when(F.col("program_group") == "sba_disaster_loans", "sba")
                                  .when(F.col("cfda_number").isin(USDA_EVENT_PROGRAMS), "usda"))
           .filter(F.col("source").isNotNull())
           .withColumn("amount_usd", F.when(F.col("source") == "sba", F.col("loan_face_value_usd"))
                                      .otherwise(F.col("obligation_usd")))
           .select("county_fips", "action_date", "fiscal_year", "source", "amount_usd")
           .withColumn("_tid", F.monotonically_increasing_id()))
    decl_dates = decl.select(*case_keys, "incident_begin")
    if not a.no_broadcast:
        decl_dates = F.broadcast(decl_dates)
    latest = Window.partitionBy("_tid").orderBy(F.desc("incident_begin"), F.desc("disaster_number"))
    usa_links = (usa.join(decl_dates, "county_fips")
                 .where((F.col("action_date") >= F.col("incident_begin"))
                        & (F.datediff("action_date", "incident_begin") <= a.usa_window_days))
                 .withColumn("_rn", F.row_number().over(latest)).filter(F.col("_rn") == 1))
    usa_aid = usa_links.groupBy(*case_keys).agg(
        F.sum(F.when(F.col("source") == "sba", F.col("amount_usd")).otherwise(0.0)).alias("sba_loans_usd"),
        F.sum(F.when(F.col("source") == "usda", F.col("amount_usd")).otherwise(0.0)).alias("usda_disaster_usd"))

    # ------------------------------------------------------------------ assemble the panel
    snapshot = F.lit(a.snapshot).cast("date")
    share_named = F.when(F.col("damage_total_usd") > 0, F.col("name_matched_usd") / F.col("damage_total_usd"))
    declared = (
        decl.join(damage, case_keys, "left").join(case_hazard, case_keys, "left")
            .join(aid, case_keys, "left").join(half, case_keys, "left")
            .join(ihp, case_keys, "left").join(usa_aid, case_keys, "left")
            .select(
                F.concat(F.lit("D"), F.col("disaster_number").cast("string"), F.lit("-"), "county_fips").alias("case_id"),
                F.lit(True).alias("declared"),
                "disaster_number",
                F.lit(None).cast("long").alias("episode_id"),
                "state_fips", "county_fips", "incident_type",
                F.col("decl_hazard").alias("fema_hazard"),
                "storm_hazard",
                "incident_begin", "incident_end", "declaration_date",
                "first_event_date", "last_event_date",
                F.coalesce("n_episodes", F.lit(0)).alias("n_episodes"),
                F.coalesce("n_events", F.lit(0)).cast("long").alias("n_events"),
                F.coalesce("damage_total_usd", F.lit(0.0)).alias("damage_total_usd"),
                F.coalesce("property_damage_usd", F.lit(0.0)).alias("property_damage_usd"),
                F.coalesce("crop_damage_usd", F.lit(0.0)).alias("crop_damage_usd"),
                share_named.alias("damage_share_name_matched"),
                F.coalesce("n_projects", F.lit(0)).cast("long").alias("n_projects"),
                F.coalesce("aid_total_usd", F.lit(0.0)).alias("aid_total_usd"),
                *[F.coalesce(f"aid_{m}m_usd", F.lit(0.0)).alias(f"aid_{m}m_usd") for m, _ in AID_MILESTONES],
                F.coalesce("households_registered", F.lit(0)).cast("long").alias("ihp_households"),
                F.coalesce("households_eligible", F.lit(0)).cast("long").alias("ihp_households_eligible"),
                F.coalesce("ihp_usd", F.lit(0.0)).alias("ihp_usd"),
                F.coalesce("ihp_housing_usd", F.lit(0.0)).alias("ihp_housing_usd"),
                F.coalesce("ihp_other_needs_usd", F.lit(0.0)).alias("ihp_other_needs_usd"),
                F.coalesce("usda_disaster_usd", F.lit(0.0)).alias("usda_disaster_usd"),
                (F.coalesce("aid_total_usd", F.lit(0.0)) + F.coalesce("ihp_usd", F.lit(0.0))
                 + F.coalesce("usda_disaster_usd", F.lit(0.0))).alias("federal_grants_usd"),
                F.coalesce("sba_loans_usd", F.lit(0.0)).alias("sba_loans_usd"),
                F.coalesce("fema_verified_loss_usd", F.lit(0.0)).alias("fema_verified_loss_usd"),
                F.coalesce("homes_destroyed", F.lit(0)).cast("long").alias("homes_destroyed"),
                F.datediff("declaration_date", "incident_begin").alias("days_to_declaration"),
                F.datediff("first_aid_date", "declaration_date").alias("days_to_first_aid"),
                F.datediff("half_aid_date", "declaration_date").alias("days_to_half_aid"),
                F.floor(F.months_between(snapshot, "declaration_date")).cast("int").alias("months_observed"),
                "ia_declared", "pa_declared",
                F.year("incident_begin").alias("year"),
            )
    )
    undeclared = (
        linked.filter(F.col("disaster_number").isNull() & (F.col("damage_total_usd") > 0))
        .select(
            F.concat(F.lit("E"), F.col("episode_id").cast("string"), F.lit("-"), "county_fips").alias("case_id"),
            F.lit(False).alias("declared"),
            F.lit(None).cast("int").alias("disaster_number"),
            "episode_id", "state_fips", "county_fips",
            F.lit(None).cast("string").alias("incident_type"),
            F.lit(None).cast("string").alias("fema_hazard"),
            F.col("main_hazard").alias("storm_hazard"),
            F.lit(None).cast("date").alias("incident_begin"),
            F.lit(None).cast("date").alias("incident_end"),
            F.lit(None).cast("date").alias("declaration_date"),
            "first_event_date", "last_event_date",
            F.lit(1).cast("long").alias("n_episodes"),
            F.col("n_events").cast("long").alias("n_events"),
            "damage_total_usd", "property_damage_usd", "crop_damage_usd",
            share_named.alias("damage_share_name_matched"),
            F.lit(0).cast("long").alias("n_projects"),
            F.lit(0.0).alias("aid_total_usd"),
            *[F.lit(0.0).alias(f"aid_{m}m_usd") for m, _ in AID_MILESTONES],
            *[F.lit(0).cast("long").alias(c) for c in ["ihp_households", "ihp_households_eligible"]],
            *[F.lit(0.0).alias(c) for c in ["ihp_usd", "ihp_housing_usd", "ihp_other_needs_usd", "usda_disaster_usd",
                                             "federal_grants_usd", "sba_loans_usd", "fema_verified_loss_usd"]],
            F.lit(0).cast("long").alias("homes_destroyed"),
            F.lit(None).cast("int").alias("days_to_declaration"),
            F.lit(None).cast("int").alias("days_to_first_aid"),
            F.lit(None).cast("int").alias("days_to_half_aid"),
            F.lit(None).cast("int").alias("months_observed"),
            F.lit(False).alias("ia_declared"), F.lit(False).alias("pa_declared"),
            F.year("first_event_date").alias("year"),
        )
    )
    panel = declared.unionByName(undeclared)
    out = a.out or f"{a.base}/gold/county_disaster_panel"
    if not a.no_compact:
        # Gather each year's rows into one task before writing: about one file per year folder instead of
        # one file per task per year (the first build wrote about 9,800 tiny files).
        panel = panel.repartition("year")
    panel.write.mode("overwrite").partitionBy("year").parquet(out)
    built = time.time() - started

    # ------------------------------------------------------------------ summary
    res = spark.read.parquet(out)
    bn = lambda c: F.round(F.sum(c) / 1e9, 2)
    print("\n=== county_disaster_panel ===")
    print(f"in scope: {decl.select('disaster_number').distinct().count():,} major disasters, "
          f"{decl.count():,} disaster-county pairs, {a.first_year}-{a.last_year}")
    res.groupBy("declared").agg(F.count("*").alias("cases"), bn("damage_total_usd").alias("damage_$bn"),
                                bn("aid_total_usd").alias("aid_$bn")).orderBy(F.desc("declared")).show()

    storm_total = units.agg(F.sum("damage_total_usd")).first()[0] or 0.0
    linked_total = to_disaster.agg(F.sum("damage_total_usd")).first()[0] or 0.0
    print(f"storm damage {a.first_year}-{a.last_year}: ${storm_total / 1e9:,.2f}bn, of which "
          f"${linked_total / 1e9:,.2f}bn ({100 * linked_total / storm_total if storm_total else 0:.1f}%) "
          f"falls inside a declared disaster")
    pa_scope = (spark.read.parquet(f"{silver}/fema_pa_aid")
                .join(decl.select("disaster_number").distinct(), "disaster_number")
                .agg(F.sum("federal_share_usd")).first()[0] or 0.0)
    pa_panel = res.agg(F.sum("aid_total_usd")).first()[0] or 0.0
    print(f"FEMA public assistance for these disasters: ${pa_scope / 1e9:,.2f}bn, of which ${pa_panel / 1e9:,.2f}bn "
          f"({100 * pa_panel / pa_scope if pa_scope else 0:.1f}%) lands in a county case")
    ihp_scope = (spark.read.parquet(f"{silver}/fema_ihp_registrations")      # includes rows with no county code
                 .join(decl.select("disaster_number").distinct(), "disaster_number")
                 .agg(F.sum("ihp_usd")).first()[0] or 0.0)
    ihp_panel = res.agg(F.sum("ihp_usd")).first()[0] or 0.0
    print(f"FEMA household aid for these disasters: ${ihp_scope / 1e9:,.2f}bn, of which ${ihp_panel / 1e9:,.2f}bn "
          f"({100 * ihp_panel / ihp_scope if ihp_scope else 0:.1f}%) lands in a county case")
    usa_all = {r["source"]: r["t"] or 0.0 for r in usa.groupBy("source").agg(F.sum("amount_usd").alias("t")).collect()}
    usa_in = res.agg(F.sum("sba_loans_usd").alias("sba"), F.sum("usda_disaster_usd").alias("usda")).first()
    for src, label in [("sba", "SBA disaster loans"), ("usda", "USDA disaster payments")]:
        tot, got = usa_all.get(src, 0.0), usa_in[src] or 0.0
        print(f"{label} with a county, FY2015-2024: ${tot / 1e9:,.2f}bn, of which ${got / 1e9:,.2f}bn "
              f"({100 * got / tot if tot else 0:.1f}%) falls within {a.usa_window_days} days after a declared incident")
    print("\nSBA loans by fiscal year, all vs linked to a case (a jump in FY2020-21 would mean COVID loans slipped in):")
    (usa.filter(F.col("source") == "sba").groupBy("fiscal_year").agg(bn("amount_usd").alias("all_$bn"))
        .join(usa_links.filter(F.col("source") == "sba").groupBy("fiscal_year").agg(bn("amount_usd").alias("linked_$bn")),
              "fiscal_year", "left")
        .orderBy("fiscal_year").show(20, False))

    print("funding-to-damage, declared cases with NOAA damage, by FEMA hazard ($bn; FDR = federal grants / damage):")
    has_damage = res.filter(F.col("declared") & (F.col("damage_total_usd") > 0))
    (has_damage.groupBy("fema_hazard").agg(
        F.count("*").alias("cases"),
        bn("damage_total_usd").alias("noaa_damage"),
        bn("fema_verified_loss_usd").alias("fema_verified_loss"),
        bn("aid_total_usd").alias("public_asst"),
        bn("ihp_usd").alias("household"),
        bn("usda_disaster_usd").alias("usda"),
        bn("federal_grants_usd").alias("grants"),
        bn("sba_loans_usd").alias("sba_loans"),
        F.round(F.sum("federal_grants_usd") / F.sum("damage_total_usd"), 2).alias("fdr_pooled"),
        F.round(F.percentile_approx(F.col("federal_grants_usd") / F.col("damage_total_usd"), 0.5), 3).alias("fdr_median_case"),
    ).orderBy(F.desc("noaa_damage")).show(truncate=False))

    no_damage = res.filter(F.col("declared") & (F.col("damage_total_usd") == 0)).count()
    print(f"declared cases with no recorded storm damage: {no_damage:,}")

    print("\nmedian days from declaration to aid, declared cases with aid, by FEMA incident hazard:")
    (res.filter(F.col("declared") & (F.col("aid_total_usd") > 0))
        .groupBy("fema_hazard").agg(
            F.count("*").alias("cases"),
            F.percentile_approx("days_to_first_aid", 0.5).alias("first_aid"),
            F.percentile_approx("days_to_half_aid", 0.5).alias("half_aid"))
        .orderBy(F.desc("cases")).show())
    print(f"built in {built:,.0f} s")
    spark.stop()


if __name__ == "__main__":
    main()
