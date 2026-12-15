"""
Generative AI tools were utilized for initial code drafting, syntax structuring, error handling, and debugging. All final implementations were verified and tested independently.
"""


import re
import sys
import types

if "distutils" not in sys.modules:
    class LooseVersion:
        def __init__(self, vstring=None):
            self.vstring = str(vstring) if vstring is not None else ""
            self.version = [int(x) if x.isdigit() else x for x in re.findall(r"\d+|[a-zA-Z]+", self.vstring)]
        def _key(self):
            return [(0, x) if isinstance(x, int) else (1, x) for x in self.version]
        def _other(self, other):
            return other if isinstance(other, LooseVersion) else LooseVersion(other)
        def __eq__(self, o): return self._key() == self._other(o)._key()
        def __lt__(self, o): return self._key() <  self._other(o)._key()
        def __le__(self, o): return self._key() <= self._other(o)._key()
        def __gt__(self, o): return self._key() >  self._other(o)._key()
        def __ge__(self, o): return self._key() >= self._other(o)._key()
        def __str__(self):   return self.vstring

    d = types.ModuleType("distutils")
    dv = types.ModuleType("distutils.version")
    dv.LooseVersion = LooseVersion
    dv.StrictVersion = LooseVersion
    d.version = dv
    sys.modules["distutils"] = d
    sys.modules["distutils.version"] = dv

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, functions as F

# --- 1. Configuration & Data Loading ---
MODE = "dataproc"  # switch to "jupyter" for local testing

if MODE == "dataproc":
    PANEL_PATH  = "/user/mdb9910_nyu_edu/georisk/gold/county_disaster_panel"
    IHP_PATH    = "/user/mdb9910_nyu_edu/georisk/silver/fema_ihp_by_county"
    DECL_PATH   = "/user/mdb9910_nyu_edu/georisk/silver/declarations"
    OUTPUT_BASE = "/user/wn2147_nyu_edu/georisk/gold"
else:
    PANEL_PATH  = "georisk_v21/county_disaster_panel"
    IHP_PATH    = "georisk_v21/fema_ihp_by_county"
    DECL_PATH   = "georisk_v21/declarations"
    OUTPUT_BASE = "georisk_v21_output"

spark = (
    SparkSession.builder.appName("GeoRisk_SparkML_Association_Pipeline_v2")
    .config("spark.sql.debug.maxToStringFields", "200")
    .getOrCreate()
)

panel = spark.read.parquet(PANEL_PATH)
ihp   = spark.read.parquet(IHP_PATH)
decl  = spark.read.parquet(DECL_PATH)
if MODE == "jupyter":
    panel = panel.coalesce(8)

county_names = (
    decl.filter(F.col("is_statewide") == False)
    .groupBy("county_fips")
    .agg(F.first("designated_area").alias("county_name"))
)

ihp_vuln = (
    ihp.select("disaster_number", "county_fips", "households_registered",
               "renter_households", "homeowners_insured", "flood_insured")
    .withColumn("renter_share", F.when(F.col("households_registered") > 0, F.col("renter_households") / F.col("households_registered")))
    .withColumn("uninsured_home_share", F.when(F.col("households_registered") > 0, 1.0 - (F.col("homeowners_insured") / F.col("households_registered"))))
    .withColumn("uninsured_flood_share", F.when(F.col("households_registered") > 0, 1.0 - (F.col("flood_insured") / F.col("households_registered"))))
    .select("disaster_number", "county_fips", "renter_share", "uninsured_home_share", "uninsured_flood_share")
)

clean_panel = (
    panel
    .filter(
        (~F.col("county_fips").endswith("000"))
        & (F.coalesce(F.col("incident_type"), F.lit("")) != "Biological")
        & (F.col("state_fips") != "78")
    )
    .join(county_names, on="county_fips", how="left")
    .join(ihp_vuln, on=["disaster_number", "county_fips"], how="left")
    .withColumn("is_election_year", F.when(F.col("year").isin([2016, 2020, 2024]), 1.0).otherwise(0.0))
    .withColumn("damage_clean", F.greatest(F.coalesce(F.col("damage_total_usd"), F.lit(0.0)), F.lit(0.0)))
    .withColumn("prop_dmg_clean", F.greatest(F.coalesce(F.col("property_damage_usd"), F.lit(0.0)), F.lit(0.0)))
    .withColumn("crop_dmg_clean", F.greatest(F.coalesce(F.col("crop_damage_usd"), F.lit(0.0)), F.lit(0.0)))
    .withColumn("grants_usd", F.greatest(F.coalesce(F.col("federal_grants_usd"), F.col("aid_total_usd"), F.lit(0.0)), F.lit(0.0)))
    .withColumn("log_damage", F.log1p(F.col("damage_clean")))
    .withColumn("log_prop_dmg", F.log1p(F.col("prop_dmg_clean")))
    .withColumn("log_crop_dmg", F.log1p(F.col("crop_dmg_clean")))
    .withColumn("log_grants", F.log1p(F.col("grants_usd")))
    .withColumn("log_events", F.log1p(F.greatest(F.coalesce(F.col("n_events").cast("double"), F.lit(0.0)), F.lit(0.0))))
    .withColumn("declared_label", F.when(F.col("declared") == True, 1.0).otherwise(0.0))
    .na.fill({
        "renter_share": 0.0,
        "uninsured_home_share": 0.0,
        "uninsured_flood_share": 0.0,
        "months_observed": 0,
        "storm_hazard": "unknown"
    })
    .cache()
)

# --- 2. Model 1: Grant Regression (Exogenous NOAA Damage Only — No fema_verified_loss) ---
# Fix #4: Removed log_verified_loss & has_ihp_vuln (endogenous to IHP aid inside target).
# Fix #5: Relaxed months_observed >= 12 so 2024 is included alongside 2016 & 2020 (controlling for months_observed).
print("\n[Model 1] Conditional Associations: Predicting Federal Grant Amounts (Exogenous Features)")

reg_df = clean_panel.filter(
    (F.col("declared") == True)
    & (F.col("state_fips") != "72")
    & (F.col("fema_hazard") != "other")
    & (F.col("damage_clean") >= 10000.0)
    & (F.col("months_observed") >= 12)
    & (~F.isnan("log_grants"))
    & (F.col("log_grants").isNotNull())
).cache()

print(f"Regression sample size: {reg_df.count()} county-disaster cases")
print("Cases by year (verifying 2016, 2020, 2024 coverage):")
reg_df.groupBy("year").count().orderBy("year").show(20)

reg_train, reg_test = reg_df.randomSplit([0.8, 0.2], seed=42)

hazard_indexer = StringIndexer(inputCol="fema_hazard", outputCol="hazard_idx", handleInvalid="keep")
hazard_encoder = OneHotEncoder(inputCols=["hazard_idx"], outputCols=["hazard_vec"])

reg_num_cols = [
    "log_damage", "log_prop_dmg", "log_crop_dmg", "log_events",
    "months_observed", "is_election_year",
    "renter_share", "uninsured_home_share", "uninsured_flood_share"
]
reg_assembler = VectorAssembler(inputCols=reg_num_cols + ["hazard_vec"], outputCol="raw_features", handleInvalid="skip")
reg_scaler    = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)

r2_eval   = RegressionEvaluator(labelCol="log_grants", predictionCol="pred_log_grants", metricName="r2")
rmse_eval = RegressionEvaluator(labelCol="log_grants", predictionCol="pred_log_grants", metricName="rmse")

lr = LinearRegression(featuresCol="features", labelCol="log_grants", predictionCol="pred_log_grants", solver="normal", regParam=0.01)
lr_model     = Pipeline(stages=[hazard_indexer, hazard_encoder, reg_assembler, reg_scaler, lr]).fit(reg_train)
lr_test_pred = lr_model.transform(reg_test)
print(f"Linear Regression  -> Test R2: {r2_eval.evaluate(lr_test_pred):.4f} | Test RMSE: {rmse_eval.evaluate(lr_test_pred):.4f}")

rf = RandomForestRegressor(featuresCol="features", labelCol="log_grants", predictionCol="pred_log_grants", numTrees=100, maxDepth=8, seed=42)
rf_model     = Pipeline(stages=[hazard_indexer, hazard_encoder, reg_assembler, reg_scaler, rf]).fit(reg_train)
rf_test_pred = rf_model.transform(reg_test)
print(f"Random Forest      -> Test R2: {r2_eval.evaluate(rf_test_pred):.4f} | Test RMSE: {rmse_eval.evaluate(rf_test_pred):.4f}")

hazard_labels = lr_model.stages[0].labels
all_reg_names = reg_num_cols + [f"hazard_{h}" for h in hazard_labels]
lr_coefs = lr_model.stages[-1].coefficients.toArray()
rf_imps  = rf_model.stages[-1].featureImportances.toArray()
try:
    lr_pvals = lr_model.stages[-1].summary.pValues
except Exception:
    lr_pvals = [None] * len(lr_coefs)

print("\nModel 1 Feature Associations (Standardized LR Coefs & RF Importances):")
print(f"{'Feature':26s} | {'LR Coef':>9s} | {'p-value':>9s} | {'RF Imp':>8s}")
print("-" * 62)
for i in range(min(len(all_reg_names), len(lr_coefs))):
    p_str = f"{lr_pvals[i]:.4f}" if (i < len(lr_pvals) and lr_pvals[i] is not None) else "N/A"
    print(f"{all_reg_names[i]:26s} | {lr_coefs[i]:+9.4f} | {p_str:>9s} | {rf_imps[i]:8.4f}")

# --- 3. Model 2: Declaration Threshold Classifier (Logistic Regression) ---
print("\n[Model 2] Classification: Association with Receiving a Federal Declaration")

clf_df = clean_panel.filter(F.col("damage_clean") > 0).cache()
clf_train, clf_test = clf_df.randomSplit([0.8, 0.2], seed=42)

storm_indexer = StringIndexer(inputCol="storm_hazard", outputCol="storm_hazard_idx", handleInvalid="keep")
storm_encoder = OneHotEncoder(inputCols=["storm_hazard_idx"], outputCols=["storm_hazard_vec"])
clf_num_cols  = ["log_damage", "is_election_year", "log_events"]
clf_assembler = VectorAssembler(inputCols=clf_num_cols + ["storm_hazard_vec"], outputCol="clf_raw_features", handleInvalid="skip")
clf_scaler    = StandardScaler(inputCol="clf_raw_features", outputCol="clf_features", withMean=True, withStd=True)

log_reg       = LogisticRegression(featuresCol="clf_features", labelCol="declared_label", predictionCol="pred_declared")
clf_model     = Pipeline(stages=[storm_indexer, storm_encoder, clf_assembler, clf_scaler, log_reg]).fit(clf_train)
clf_test_pred = clf_model.transform(clf_test)

auc_score = BinaryClassificationEvaluator(labelCol="declared_label", metricName="areaUnderROC").evaluate(clf_test_pred)
print(f"Logistic Regression -> Test ROC-AUC: {auc_score:.4f}")

storm_labels  = clf_model.stages[0].labels
all_clf_names = clf_num_cols + [f"storm_{h}" for h in storm_labels]
clf_coefs     = clf_model.stages[-1].coefficients.toArray()
print("\nModel 2 Logit Coefficients:")
for i in range(min(len(all_clf_names), len(clf_coefs))):
    print(f"{all_clf_names[i]:26s} | {clf_coefs[i]:+.4f}")

# --- 4. Duan's Smearing Correction & Residual-Ranked Top 20 Scorecard ---
# Fix #1: Apply Duan's smearing factor mean(exp(residual)) from training set so expected_grants_usd
# estimates the conditional mean (not median), and rank Top 20 counties by avg_residual.
train_resid_df = (
    rf_model.transform(reg_train)
    .withColumn("residual", F.col("log_grants") - F.col("pred_log_grants"))
)
cal_tr = train_resid_df.agg(F.sum("grants_usd"), F.sum(F.expm1(F.col("pred_log_grants")))).first(); smearing_factor = cal_tr[0] / cal_tr[1]
print(f"\nRatio calibration factor (train sum_actual / sum_expm1): {smearing_factor:.4f}")

scored = (
    rf_model.transform(reg_df)
    .withColumn("residual", F.col("log_grants") - F.col("pred_log_grants"))
    .withColumn("expected_grants_median_usd", F.expm1(F.col("pred_log_grants")))
    .withColumn("expected_grants_usd", F.greatest(F.lit(smearing_factor) * F.expm1(F.col("pred_log_grants")), F.lit(0.0)))
    .withColumn("funding_gap_usd", F.col("grants_usd") - F.col("expected_grants_usd"))
)

# Verify calibration on dollar scale
cal = scored.agg(
    F.sum("grants_usd").alias("tot_actual"),
    F.sum("expected_grants_usd").alias("tot_expected_smearing"),
    F.avg((F.col("funding_gap_usd") > 0).cast("double")).alias("share_pos_gap")
).first()
print(f"Calibration check -> Actual / Expected (calibrated): {cal['tot_actual'] / cal['tot_expected_smearing']:.2f}x | Share positive gap: {cal['share_pos_gap']*100:.1f}%")

top20_counties = (
    scored.groupBy("state_fips", "county_fips", "county_name")
    .agg(
        F.count("*").alias("n_disasters"),
        F.round(F.sum("damage_clean") / 1e6, 2).alias("total_damage_M"),
        F.round(F.sum("grants_usd") / 1e6, 2).alias("actual_grants_M"),
        F.round(F.sum("expected_grants_usd") / 1e6, 2).alias("expected_grants_M"),
        F.round(F.sum("funding_gap_usd") / 1e6, 2).alias("funding_gap_M"),
        F.round(F.avg("residual"), 3).alias("avg_residual")
    )
    .filter((F.col("total_damage_M") >= 10.0) & (F.col("n_disasters") >= 2))
    .orderBy(F.col("avg_residual").asc())
    .limit(20)
)

print("\nTop 20 Under-Funded Counties (Ranked by avg_residual, >= 2 disasters & >= $10M total damage):")
top20_counties.show(20, truncate=False)

# --- 5. Export Updated Tables for Stage 3 ---
scored_out = f"{OUTPUT_BASE}/county_disaster_scored"
top20_out  = f"{OUTPUT_BASE}/top20_underfunded_counties"

scored.select(
    "case_id", "county_fips", "state_fips", "county_name", "year", "fema_hazard",
    F.col("damage_clean").alias("damage_total_usd"), "grants_usd",
    "expected_grants_usd", "expected_grants_median_usd", "funding_gap_usd", "residual",
    "is_election_year", "months_observed",
    "renter_share", "uninsured_home_share", "uninsured_flood_share"
).write.mode("overwrite").parquet(scored_out)

top20_counties.coalesce(1).write.mode("overwrite").option("header", True).csv(top20_out)
print(f"\nDone! Updated outputs saved to:\n  - {scored_out}\n  - {top20_out}")

if MODE == "dataproc":
    spark.stop()
