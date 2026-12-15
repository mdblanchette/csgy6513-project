"""
Generative AI tools were utilized for initial code drafting, syntax structuring, error handling, and debugging. All final implementations were verified and tested independently.
"""

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

IHP_REG_PATH = "/user/mdb9910_nyu_edu/georisk/silver/fema_ihp_registrations"
OUTPUT_BASE  = "/user/wn2147_nyu_edu/georisk/gold"

spark = (
    SparkSession.builder.appName("GeoRisk_Model3_Household_26M_SparkML")
    .config("spark.sql.debug.maxToStringFields", "200")
    .getOrCreate()
)

def to_binary(col_name):
    """Safely convert boolean, numeric (0/1), or string flags into 1.0 / 0.0."""
    c = F.lower(F.trim(F.col(col_name).cast("string")))
    return F.when(c.isin("1", "true", "t", "y", "yes"), 1.0).otherwise(0.0)

# 1. Read only the required columns from 26.3M Parquet rows (columnar pruning)
raw = spark.read.parquet(IHP_REG_PATH).select(
    "gross_income",
    "own_rent",
    "household_size",
    "homeowners_insurance",
    "flood_insurance",
    "verified_loss_home_usd",
    "verified_loss_belongings_usd",
    "destroyed",
    "ihp_eligible",
    "ihp_usd",
)

# 2. Clean & engineer household-level features
hh_df = (
    raw
    .withColumn("eligible_label", to_binary("ihp_eligible"))
    .withColumn("is_renter", F.when(F.upper(F.trim(F.col("own_rent").cast("string"))).startswith("R"), 1.0).otherwise(0.0))
    .withColumn("has_home_ins", to_binary("homeowners_insurance"))
    .withColumn("has_flood_ins", to_binary("flood_insurance"))
    .withColumn("is_destroyed", to_binary("destroyed"))
    .withColumn("hh_size_clean", F.least(F.greatest(F.coalesce(F.col("household_size").cast("double"), F.lit(1.0)), F.lit(1.0)), F.lit(20.0)))
    .withColumn(
        "total_verified_loss",
        F.greatest(F.coalesce(F.col("verified_loss_home_usd").cast("double"), F.lit(0.0)), F.lit(0.0))
        + F.greatest(F.coalesce(F.col("verified_loss_belongings_usd").cast("double"), F.lit(0.0)), F.lit(0.0))
    )
    .withColumn("log_verified_loss", F.log1p(F.col("total_verified_loss")))
    .withColumn(
        "income_bracket",
        F.when(F.col("gross_income").isNull() | (F.trim(F.col("gross_income").cast("string")) == ""), F.lit("Unknown"))
         .otherwise(F.trim(F.col("gross_income").cast("string")))
    )
    .withColumn("ihp_award_usd", F.greatest(F.coalesce(F.col("ihp_usd").cast("double"), F.lit(0.0)), F.lit(0.0)))
    .select(
        "eligible_label", "is_renter", "has_home_ins", "has_flood_ins",
        "is_destroyed", "hh_size_clean", "log_verified_loss", "income_bracket", "ihp_award_usd"
    )
    .persist(StorageLevel.MEMORY_AND_DISK)
)

total_rows = hh_df.count()
print(f"\n[Model 3] Total FEMA IHP household registrations processed: {total_rows:,}")

# 3. Descriptive socioeconomic summary (for slides & Person 3 charts)
print("\n=== Approval Rate: Renter (1) vs Owner/Other (0) ===")
hh_df.groupBy("is_renter").agg(
    F.count("*").alias("households"),
    F.round(F.avg("eligible_label") * 100, 2).alias("approval_rate_pct"),
    F.round(F.avg("ihp_award_usd"), 2).alias("avg_award_usd")
).orderBy("is_renter").show(truncate=False)

income_summary = (
    hh_df.groupBy("income_bracket")
    .agg(
        F.count("*").alias("households"),
        F.round(F.avg("eligible_label") * 100, 2).alias("approval_rate_pct"),
        F.round(F.avg("ihp_award_usd"), 2).alias("avg_award_usd")
    )
    .orderBy(F.desc("households"))
)
print("=== Approval Rate by Household Gross Income Bracket ===")
income_summary.show(20, truncate=False)

# 4. Train distributed SparkML LogisticRegression on all 26.3M rows (80/20 split)
train_df, test_df = hh_df.randomSplit([0.8, 0.2], seed=42)

inc_indexer   = StringIndexer(inputCol="income_bracket", outputCol="inc_idx", handleInvalid="keep")
inc_encoder   = OneHotEncoder(inputCols=["inc_idx"], outputCols=["inc_vec"])
num_cols      = ["log_verified_loss", "is_destroyed", "is_renter", "has_home_ins", "has_flood_ins", "hh_size_clean"]
assembler     = VectorAssembler(inputCols=num_cols + ["inc_vec"], outputCol="raw_features", handleInvalid="skip")
scaler        = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
lr            = LogisticRegression(featuresCol="features", labelCol="eligible_label", maxIter=30, regParam=0.01)

pipeline = Pipeline(stages=[inc_indexer, inc_encoder, assembler, scaler, lr])
model    = pipeline.fit(train_df)

test_pred = model.transform(test_df)
auc = BinaryClassificationEvaluator(labelCol="eligible_label", metricName="areaUnderROC").evaluate(test_pred)
print(f"\n[Model 3 - 26.3M Households] LogisticRegression Test ROC-AUC: {auc:.4f}")

inc_labels = model.stages[0].labels
all_names  = num_cols + [f"income_{b}" for b in inc_labels]
coefs      = model.stages[-1].coefficients.toArray()

print("\n=== Model 3 Standardized Logit Coefficients (positive = higher odds of FEMA approval) ===")
for i in range(min(len(all_names), len(coefs))):
    print(f"{all_names[i]:32s} | {coefs[i]:+.4f}")

# 5. Export compact summary CSV to HDFS for Person 3
out_path = f"{OUTPUT_BASE}/household_approval_by_income"
income_summary.coalesce(1).write.mode("overwrite").option("header", True).csv(out_path)
print(f"\nDone! Saved household income summary to: {out_path}")

hh_df.unpersist()
spark.stop()
