"""Shared helpers for the GeoRisk-Spark Stage 3 scripts (MongoDB serving layer and charts).

Expected folder layout (what the Dataproc download produces):

    <data>/stage2_outputs/county_disaster_scored/        Parquet, Stage 2 (William)
    <data>/stage2_outputs/top20_underfunded_counties/    CSV, Stage 2 (William)
    <data>/panel/year=YYYY/                              Parquet, Stage 1 panel (Michael)
    <data>/geojson-counties-fips.json                    US county shapes (downloaded if missing)
"""
from __future__ import annotations

import glob
import json
import os
import urllib.request

import pandas as pd

COUNTIES_URL = "https://raw.githubusercontent.com/plotly/datasets/master/geojson-counties-fips.json"

STATE_ABBR = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT", "10": "DE",
    "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN", "19": "IA",
    "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD", "25": "MA", "26": "MI", "27": "MN",
    "28": "MS", "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH", "34": "NJ", "35": "NM",
    "36": "NY", "37": "NC", "38": "ND", "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
    "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA",
    "54": "WV", "55": "WI", "56": "WY", "60": "AS", "66": "GU", "69": "MP", "72": "PR", "78": "VI",
}
GULF_STATES = {"48", "22", "28", "01", "12"}  # TX, LA, MS, AL, FL

HAZARD_LABEL = {
    "hurricane": "Hurricane", "flood": "Flood", "severe_storm": "Severe storm",
    "winter": "Winter storm", "tornado": "Tornado", "wildfire": "Wildfire", "other": "Other",
}


def fix_fips(df: pd.DataFrame) -> pd.DataFrame:
    """FIPS codes are text: state 2 characters, county 5. Restore leading zeros lost by CSV type inference."""
    df = df.copy()
    if "state_fips" in df:
        df["state_fips"] = df["state_fips"].astype(str).str.split(".").str[0].str.zfill(2)
    if "county_fips" in df:
        df["county_fips"] = df["county_fips"].astype(str).str.split(".").str[0].str.zfill(5)
    if "state_fips" not in df and "county_fips" in df:
        df["state_fips"] = df["county_fips"].str[:2]
    return df


def _need(path: str, what: str) -> str:
    if not os.path.exists(path):
        raise SystemExit(f"Missing {what}: {path}\nCheck the folder layout described in README.md.")
    return path


def load_scored(data: str) -> pd.DataFrame:
    df = pd.read_parquet(_need(os.path.join(data, "stage2_outputs", "county_disaster_scored"), "Stage 2 scored cases"))
    return fix_fips(df)


def load_top20(data: str) -> pd.DataFrame | None:
    folder = os.path.join(data, "stage2_outputs", "top20_underfunded_counties")
    files = sorted(glob.glob(os.path.join(folder, "*.csv"))) if os.path.isdir(folder) else []
    if not files and folder.endswith("counties") and os.path.isfile(folder + ".csv"):
        files = [folder + ".csv"]
    if not files:
        return None
    df = pd.read_csv(files[0], dtype=str)
    df.columns = [c.strip() for c in df.columns]
    for c in df.columns:  # numbers back to numbers, FIPS stay text
        if "fips" not in c.lower() and "name" not in c.lower() and "county" != c.lower():
            conv = pd.to_numeric(df[c], errors="coerce")
            if conv.notna().all():
                df[c] = conv
    return fix_fips(df)


def load_panel(data: str, columns: list[str] | None = None) -> pd.DataFrame:
    folder = os.path.join(data, "panel")
    nested = os.path.join(folder, "county_disaster_panel")  # hdfs -get into an existing folder nests it
    if os.path.isdir(nested):
        folder = nested
    df = pd.read_parquet(_need(folder, "Stage 1 panel"), columns=columns)
    if "year" in df and str(df["year"].dtype) == "category":
        df["year"] = df["year"].astype(int)
    return fix_fips(df)


def load_counties(data: str) -> dict:
    path = os.path.join(data, "geojson-counties-fips.json")
    if not os.path.exists(path):
        print(f"Downloading US county shapes to {path} ...")
        urllib.request.urlretrieve(COUNTIES_URL, path)
    with open(path) as f:
        return json.load(f)


def clean_name(name: str) -> str:
    """'St. James (Parish)' -> 'St. James Parish'."""
    return str(name).replace(" (", " ").replace(")", "").strip()


def county_label(row) -> str:
    return f"{clean_name(row['county_name'])}, {STATE_ABBR.get(row['state_fips'], row['state_fips'])}"


def load_household(data: str) -> pd.DataFrame | None:
    folder = os.path.join(data, "stage2_outputs", "household_approval_by_income")
    files = sorted(glob.glob(os.path.join(folder, "*.csv"))) if os.path.isdir(folder) else []
    return pd.read_csv(files[0], dtype={"income_bracket": str}) if files else None
