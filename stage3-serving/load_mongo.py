"""GeoRisk-Spark Stage 3: load the Stage 2 results into MongoDB (the serving layer).

Collections created in database `georisk` (dropped and rebuilt on every run):
  county_scored    one document per scored county-disaster case (4,094 from Stage 2)
  top20_scorecard  the Top-20 under-funded counties, as Stage 2 wrote them
  county_profiles  one document per county: totals, its cases embedded as an array,
                   and the county's GeoJSON shape for map and location queries

Run:  python load_mongo.py --data ~/georisk
"""
from __future__ import annotations

import argparse
import math
import time

import pandas as pd
from pymongo import ASCENDING, DESCENDING, GEOSPHERE, MongoClient
from pymongo.errors import ServerSelectionTimeoutError, WriteError

from georisk_common import STATE_ABBR, load_counties, load_scored, load_top20


def clean(value):
    """Make a value safe for BSON: numpy -> Python, NaN -> None."""
    if value is None:
        return None
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def records(df: pd.DataFrame) -> list[dict]:
    return [{k: clean(v) for k, v in row.items()} for row in df.to_dict("records")]


def ratio(num, den):
    return num / den if den and den > 0 else None


def build_profiles(scored: pd.DataFrame, shapes: dict) -> tuple[list[dict], int]:
    case_fields = ["case_id", "year", "fema_hazard", "damage_total_usd", "grants_usd",
                   "expected_grants_usd", "funding_gap_usd", "residual", "fdr"]
    docs, with_shape = [], 0
    for fips, g in scored.groupby("county_fips"):
        damage, grants, expected = g.damage_total_usd.sum(), g.grants_usd.sum(), g.expected_grants_usd.sum()
        doc = {
            "_id": fips,
            "county_fips": fips,
            "state_fips": g.state_fips.iloc[0],
            "state": STATE_ABBR.get(g.state_fips.iloc[0]),
            "county_name": g.county_name.iloc[0],
            "n_cases": int(len(g)),
            "hazards": sorted(g.fema_hazard.dropna().unique().tolist()),
            "total_damage_usd": float(damage),
            "total_grants_usd": float(grants),
            "total_expected_grants_usd": float(expected),
            "total_funding_gap_usd": float(g.funding_gap_usd.sum()),
            "fdr_pooled": ratio(grants, damage),               # grants per dollar of NOAA damage
            "actual_vs_expected": ratio(grants, expected),      # < 1 means less than the model expected
            "cases": records(g.sort_values("year")[case_fields]),
        }
        shape = shapes.get(fips)
        if shape is not None:
            doc["geometry"] = shape
            with_shape += 1
        docs.append(doc)
    return docs, with_shape


def timed(label, fn):
    t0 = time.perf_counter()
    out = fn()
    print(f"\n{label}  ({(time.perf_counter() - t0) * 1000:.1f} ms)")
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="folder holding stage2_outputs/ (and panel/)")
    ap.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    ap.add_argument("--db", default="georisk")
    args = ap.parse_args()

    scored = load_scored(args.data)
    scored["fdr"] = [ratio(g, d) for g, d in zip(scored.grants_usd, scored.damage_total_usd)]
    top20 = load_top20(args.data)
    counties = load_counties(args.data)
    shapes = {f["id"]: f["geometry"] for f in counties["features"]}
    print(f"Read {len(scored):,} scored cases in {scored.county_fips.nunique():,} counties; "
          f"top-20 file: {'found' if top20 is not None else 'NOT found'}")

    bad = scored[scored.county_fips.str.len() != 5]
    if len(bad):
        raise SystemExit(f"{len(bad)} rows have a county_fips that is not 5 characters; check the input.")

    db = MongoClient(args.mongo_uri, serverSelectionTimeoutMS=5000)[args.db]
    try:
        db.client.admin.command("ping")
    except ServerSelectionTimeoutError:
        raise SystemExit(f"Can't reach MongoDB at {args.mongo_uri}. Start it with: docker compose up -d "
                         "(run 'colima start' first if you use Colima).")
    for name in ("county_scored", "top20_scorecard", "county_profiles"):
        db.drop_collection(name)

    # 1. Flat case documents
    t0 = time.perf_counter()
    db.county_scored.insert_many(records(scored))
    db.county_scored.create_index([("state_fips", ASCENDING), ("county_fips", ASCENDING)])
    db.county_scored.create_index([("fema_hazard", ASCENDING), ("year", ASCENDING)])
    db.county_scored.create_index([("funding_gap_usd", ASCENDING)])
    print(f"county_scored: {db.county_scored.count_documents({}):,} documents "
          f"({time.perf_counter() - t0:.2f} s with indexes)")

    # 2. Top-20 scorecard
    if top20 is not None:
        db.top20_scorecard.insert_many(records(top20))
        if "rank" in top20.columns:
            db.top20_scorecard.create_index([("rank", ASCENDING)])
        print(f"top20_scorecard: {db.top20_scorecard.count_documents({})} documents")

    # 3. County profiles with shapes. The geo index is created first so MongoDB checks each shape;
    #    a county whose shape MongoDB rejects is stored without it and listed below.
    profiles, with_shape = build_profiles(scored, shapes)
    db.county_profiles.create_index([("geometry", GEOSPHERE)])
    db.county_profiles.create_index([("state_fips", ASCENDING), ("county_fips", ASCENDING)])
    db.county_profiles.create_index([("actual_vs_expected", ASCENDING)])
    rejected = []
    for doc in profiles:
        try:
            db.county_profiles.insert_one(doc)
        except WriteError:
            rejected.append(doc["_id"])
            doc.pop("geometry", None)
            db.county_profiles.insert_one(doc)
    no_shape = sorted(d["_id"] for d in profiles if d["_id"] not in shapes)
    print(f"county_profiles: {len(profiles):,} counties; {with_shape - len(rejected):,} with a map shape")
    if no_shape:
        print(f"  {len(no_shape)} county codes have no shape in the county file "
              f"(often renamed counties, e.g. Connecticut's 2022 planning regions): {no_shape[:12]}")
    if rejected:
        print(f"  {len(rejected)} shapes rejected by MongoDB's geo check, stored without geometry: {rejected[:12]}")

    # Demo queries: what the dashboard asks, with timing and index use (screenshots for the report)
    print("\n=== Demo queries ===")
    la = timed("Louisiana parishes, most under-funded first (compound index on state_fips, county_fips)",
               lambda: list(db.county_profiles.find(
                   {"state_fips": "22"},
                   {"county_name": 1, "n_cases": 1, "total_funding_gap_usd": 1, "actual_vs_expected": 1, "_id": 0},
               ).sort("total_funding_gap_usd", ASCENDING).limit(5)))
    for d in la:
        print(f"  {d['county_name']:<30} cases {d['n_cases']:>3}   gap ${d['total_funding_gap_usd'] / 1e6:>9.1f}M   "
              f"actual/expected {d['actual_vs_expected']:.2f}")
    plan = db.county_profiles.find({"state_fips": "22"}).explain()
    stage = plan["queryPlanner"]["winningPlan"]
    print(f"  plan: {stage.get('stage')} -> {stage.get('inputStage', {}).get('stage')}")

    point = {"type": "Point", "coordinates": [-90.07, 29.95]}  # New Orleans
    hit = timed("Which county contains New Orleans (-90.07, 29.95)? (2dsphere index)",
                lambda: db.county_profiles.find_one({"geometry": {"$geoIntersects": {"$geometry": point}}},
                                                    {"county_name": 1, "state": 1, "n_cases": 1}))
    print(f"  {hit}" if hit else "  no scored county at that point")

    agg = timed("Grants per dollar of damage, by hazard (aggregation pipeline)",
                lambda: list(db.county_scored.aggregate([
                    {"$group": {"_id": "$fema_hazard", "cases": {"$sum": 1},
                                "grants": {"$sum": "$grants_usd"}, "damage": {"$sum": "$damage_total_usd"}}},
                    {"$project": {"cases": 1, "fdr_pooled": {"$divide": ["$grants", "$damage"]}}},
                    {"$sort": {"fdr_pooled": ASCENDING}}])))
    for d in agg:
        print(f"  {d['_id']:<14} cases {d['cases']:>5}   grants per damage dollar {d['fdr_pooled']:.2f}")

    worst = timed("Five largest single-case funding gaps (index on funding_gap_usd)",
                  lambda: list(db.county_scored.find({}, {"case_id": 1, "county_name": 1, "year": 1,
                                                          "fema_hazard": 1, "funding_gap_usd": 1, "_id": 0})
                               .sort("funding_gap_usd", ASCENDING).limit(5)))
    for d in worst:
        print(f"  {d['case_id']:<16} {d['county_name']:<30} {d['year']}  {d['fema_hazard']:<13} "
              f"gap ${d['funding_gap_usd'] / 1e6:,.1f}M")
    print("\nDone. Browse it with MongoDB Compass at", args.mongo_uri)


if __name__ == "__main__":
    main()
